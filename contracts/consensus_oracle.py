# { "Depends": "py-genlayer:1jb45aa8ynh2a9c9xn3b7qqh8sm5q93hwfp7jqmwsfhh8jpz09h6" }
"""
ConsensusOracle
===============

A reusable multi-source data-feed primitive for GenLayer Intelligent Contracts.

WHY THIS EXISTS
----------------
Two shortcuts are common in AI-chain "oracle" demos, and both are worth
avoiding:

  1. Trusting a single external API call. That reintroduces exactly the
     single-point-of-failure that oracles exist to remove -- one bad/rate
     limited/compromised endpoint and the whole feed is wrong.

  2. Reaching for gl.eq_principle.strict_eq() on that call. Strict equality
     only works when every validator gets a byte-identical response, which
     is unrealistic for live numeric APIs: timestamps, field ordering, or a
     stale mirror will differ between validators even when the underlying
     data is "the same" for practical purposes.

CONSENSUS DESIGN
-----------------
ConsensusOracle instead defines a purpose-built equivalence check via
gl.vm.run_nondet(leader_fn, validator_fn) -- not one of the built-in
principles -- because a numeric-tolerance comparison over an aggregated,
multi-source read isn't expressible with strict_eq or prompt_comparative:

  1. Each feed declares 2+ independent sources (URL + a dot-path into the
     JSON response, e.g. "ethereum.usd" or "data.0.price").
  2. On submit_round(), the LEADER fetches every source, discards sources
     that fail/timeout, and requires at least `min_sources` (a quorum) to
     have resolved -- otherwise the round is rejected outright.
  3. The leader's candidate value is the MEDIAN of the resolved samples, so
     one outlier/compromised source can't unilaterally move the feed.
  4. Each VALIDATOR independently repeats the exact same fetch+median
     pipeline (this is the equivalence check) and accepts the leader's round
     only if:
       a) the leader met quorum, AND
       b) the validator's own independently-computed median is within
          `tolerance_bps` (configurable basis points) of the leader's median.
     This is the "reasonable range" pattern Optimistic Democracy is built
     for, applied to numbers instead of natural language.
  5. Accepted rounds are appended to a bounded, queryable per-feed history
     and a `RoundCommitted` event is emitted so indexers/frontends don't
     need to poll storage.

This file is infrastructure, not a product: it has no UI and encodes no
single business story. It's meant to be imported, forked, or composed into
whatever actually needs tamper-resistant external numbers -- a lending
protocol's price feed, a parametric insurance trigger (rainfall index,
flight-delay minutes), a prediction market's settlement input, a dynamic
NFT's underlying metric, etc.

KNOWN LIMITATIONS (documented deliberately, not hidden)
---------------------------------------------------------
- Values are stored as fixed-point integers (`median_e6` = value * 1e6) to
  respect the storage rule that plain `int`/`float` fields aren't
  persistable; contract, `int` type isn't supported for storage on purpose.
  Consumers should divide by 1_000_000 to recover the decimal value.
- Sources are trusted to serve well-formed JSON; `_extract_path` will raise
  (and that source is simply dropped from the leader's sample set) on
  malformed data rather than corrupting the round.
- On-chain block time is intentionally NOT recorded here (left as
  `timestamp: u256`, populated as 0) because the exact accessor for chain
  time was not verified against the SDK version this will be compiled
  against -- populate it with your runtime's block/context timestamp
  accessor rather than trust a guess baked into a "primitive" other people
  will fork. `round_id` is what should be relied on for ordering.
- History per feed is capped (MAX_HISTORY_PER_FEED) to keep storage bounded;
  raise it, or move old rounds to an archival companion contract, if you
  need deeper history on-chain.
- `tolerance_bps` is a single global band per feed. If you need asymmetric
  bands, per-source weighting, or a stake-weighted quorum, extend
  `validator_fn` -- that's the intended extension point.
"""

from genlayer import *
from dataclasses import dataclass
import typing
import json


# ----------------------------------------------------------------------
# Pure helpers (deterministic, no GenVM calls -- unit-testable in isolation)
# ----------------------------------------------------------------------

def _extract_path(data: typing.Any, path: str) -> float:
    """Walk a dot-separated path (e.g. 'ethereum.usd' or 'data.0.price')
    into a parsed JSON object and return a float leaf value."""
    node = data
    for part in path.split("."):
        if isinstance(node, list):
            node = node[int(part)]
        elif isinstance(node, dict):
            node = node[part]
        else:
            raise ValueError(f"cannot descend into path segment '{part}'")
    return float(node)


def _median(values: list) -> float:
    if not values:
        raise ValueError("cannot take median of an empty sample set")
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return (s[mid - 1] + s[mid]) / 2.0


# ----------------------------------------------------------------------
# Storage schema
# ----------------------------------------------------------------------

@allow_storage
@dataclass
class Source:
    url: str
    json_path: str  # dot-separated JSON path to the numeric leaf


@allow_storage
@dataclass
class FeedConfig:
    name: str
    sources: DynArray[Source]
    min_sources: u256      # quorum: minimum sources that must resolve for a round to count
    tolerance_bps: u256    # max allowed deviation between a validator's median and the leader's
    active: bool


@allow_storage
@dataclass
class RoundResult:
    round_id: u256
    median_e6: i256         # fixed-point: real_value * 1_000_000
    sources_used: u256
    timestamp: u256         # see "KNOWN LIMITATIONS" above -- rely on round_id for ordering
    submitter: Address


class FeedRegistered(gl.Event):
    def __init__(self, feed_id: str, /):
        ...


class RoundCommitted(gl.Event):
    def __init__(self, feed_id: str, round_id: u256, /):
        ...


MAX_HISTORY_PER_FEED = 50
MAX_TOLERANCE_BPS = 5000  # 50% -- a sanity ceiling, not a recommendation


class ConsensusOracle(gl.Contract):
    owner: Address
    feeds: TreeMap[str, FeedConfig]
    latest_round: TreeMap[str, u256]
    history: TreeMap[str, DynArray[RoundResult]]

    def __init__(self):
        self.owner = gl.message.sender_address

    # --------------------------------------------------------------
    # Admin
    # --------------------------------------------------------------

    @gl.public.write
    def register_feed(
        self,
        feed_id: str,
        name: str,
        urls: list[str],
        json_paths: list[str],
        min_sources: int,
        tolerance_bps: int,
    ) -> None:
        """Owner-only. Registers a new feed with N independent sources.

        `urls[i]` is paired with `json_paths[i]`. `min_sources` is the
        quorum required per round (>=2, <= len(urls)). `tolerance_bps` is
        the max allowed deviation between the leader's and a validator's
        independently-computed median, in basis points (100 = 1%).
        """
        if gl.message.sender_address != self.owner:
            raise Exception("only owner can register feeds")
        if feed_id in self.feeds:
            raise Exception(f"feed '{feed_id}' already exists")
        if len(urls) != len(json_paths):
            raise Exception("urls and json_paths must be the same length")
        if len(urls) < 2:
            raise Exception("a feed needs at least 2 independent sources")
        if min_sources < 2 or min_sources > len(urls):
            raise Exception("min_sources must be between 2 and len(urls)")
        if tolerance_bps <= 0 or tolerance_bps > MAX_TOLERANCE_BPS:
            raise Exception(f"tolerance_bps must be in (0, {MAX_TOLERANCE_BPS}]")

        sources = DynArray[Source]()
        for u, p in zip(urls, json_paths):
            sources.append(gl.storage.inmem_allocate(Source, u, p))

        self.feeds[feed_id] = FeedConfig(
            name=name,
            sources=sources,
            min_sources=u256(min_sources),
            tolerance_bps=u256(tolerance_bps),
            active=True,
        )
        self.history[feed_id] = DynArray[RoundResult]()
        self.latest_round[feed_id] = u256(0)
        FeedRegistered(feed_id).emit()

    @gl.public.write
    def set_feed_active(self, feed_id: str, active: bool) -> None:
        """Owner-only. Pauses/resumes a feed without deleting its history."""
        if gl.message.sender_address != self.owner:
            raise Exception("only owner can toggle a feed")
        if feed_id not in self.feeds:
            raise Exception(f"unknown feed '{feed_id}'")
        self.feeds[feed_id].active = active

    # --------------------------------------------------------------
    # Consensus round -- the core primitive
    # --------------------------------------------------------------

    @gl.public.write
    def submit_round(self, feed_id: str) -> dict:
        """Anyone may call this to advance a feed by one round. Validators
        independently re-derive the value; the round is only committed if
        Optimistic Democracy reaches agreement under `validator_fn` below.
        """
        if feed_id not in self.feeds:
            raise Exception(f"unknown feed '{feed_id}'")

        feed = self.feeds[feed_id]
        if not feed.active:
            raise Exception(f"feed '{feed_id}' is not active")

        # Storage objects are unreachable from inside a non-deterministic
        # block -- copy the (small, read-only) feed config into memory first.
        mem_feed = gl.storage.copy_to_memory(feed)

        def leader_fn():
            samples = []
            for src in mem_feed.sources:
                try:
                    resp = gl.nondet.web.get(src.url)
                    data = json.loads(resp.body.decode("utf-8"))
                    samples.append(_extract_path(data, src.json_path))
                except Exception:
                    # A single bad source should not fail the whole round;
                    # it just doesn't count toward quorum.
                    continue
            if len(samples) < int(mem_feed.min_sources):
                raise Exception("quorum not reached")
            med = _median(samples)
            return {
                "median_e6": int(round(med * 1_000_000)),
                "count": len(samples),
            }

        def validator_fn(leaders):
            my_res, leaders_res = gl.advanced.validator_handle_rollbacks_and_errors_default(
                leader_fn, leaders
            )
            if my_res is None or leaders_res is None:
                # One of the two failed/rolled back where the other didn't --
                # can't be equivalent.
                return False
            if leaders_res["count"] < int(mem_feed.min_sources):
                return False

            leader_med = leaders_res["median_e6"]
            my_med = my_res["median_e6"]

            if leader_med == 0:
                return my_med == 0

            deviation_bps = abs(leader_med - my_med) * 10_000 // abs(leader_med)
            return deviation_bps <= int(mem_feed.tolerance_bps)

        consensus = gl.vm.run_nondet(leader_fn, validator_fn)

        round_id = self.latest_round[feed_id] + u256(1)
        result = RoundResult(
            round_id=round_id,
            median_e6=i256(consensus["median_e6"]),
            sources_used=u256(consensus["count"]),
            timestamp=u256(0),  # see KNOWN LIMITATIONS in module docstring
            submitter=gl.message.sender_address,
        )

        hist = self.history[feed_id]
        hist.append(result)
        while len(hist) > MAX_HISTORY_PER_FEED:
            del hist[0]

        self.latest_round[feed_id] = round_id
        RoundCommitted(feed_id, round_id).emit()

        return {
            "round_id": int(round_id),
            "median_e6": consensus["median_e6"],
            "sources_used": consensus["count"],
        }

    # --------------------------------------------------------------
    # Reads
    # --------------------------------------------------------------

    @gl.public.view
    def get_latest(self, feed_id: str) -> dict:
        if feed_id not in self.feeds:
            raise Exception(f"unknown feed '{feed_id}'")
        rid = self.latest_round[feed_id]
        if rid == u256(0):
            return {"round_id": 0}
        hist = self.history[feed_id]
        r = hist[len(hist) - 1]
        return self._round_to_dict(r)

    @gl.public.view
    def get_round(self, feed_id: str, round_id: int) -> dict:
        if feed_id not in self.feeds:
            raise Exception(f"unknown feed '{feed_id}'")
        for r in self.history[feed_id]:
            if int(r.round_id) == round_id:
                return self._round_to_dict(r)
        raise Exception(
            f"round {round_id} not found for feed '{feed_id}' "
            f"(history is capped at {MAX_HISTORY_PER_FEED} rounds)"
        )

    @gl.public.view
    def list_feed_ids(self) -> list[str]:
        return [k for k in self.feeds.keys()]

    @gl.public.view
    def get_feed_config(self, feed_id: str) -> dict:
        if feed_id not in self.feeds:
            raise Exception(f"unknown feed '{feed_id}'")
        f = self.feeds[feed_id]
        return {
            "name": f.name,
            "sources": [{"url": s.url, "json_path": s.json_path} for s in f.sources],
            "min_sources": int(f.min_sources),
            "tolerance_bps": int(f.tolerance_bps),
            "active": f.active,
        }

    # --------------------------------------------------------------
    # Internal
    # --------------------------------------------------------------

    def _round_to_dict(self, r: RoundResult) -> dict:
        return {
            "round_id": int(r.round_id),
            "median_e6": int(r.median_e6),
            "sources_used": int(r.sources_used),
            "timestamp": int(r.timestamp),
            "submitter": r.submitter.as_hex,
        }
