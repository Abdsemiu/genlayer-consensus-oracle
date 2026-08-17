# ConsensusOracle

A reusable **multi-source data-feed primitive** for GenLayer Intelligent
Contracts, submitted as a standalone Contract Primitive.

- **Contract**: [`contracts/consensus_oracle.py`](contracts/consensus_oracle.py)
- **Unit tests** (pure aggregation logic, no GenVM required): [`tests/test_helpers.py`](tests/test_helpers.py)
- **Integration tests** (`gltest`, requires GenLayer Studio/localnet): [`tests/test_consensus_oracle.py`](tests/test_consensus_oracle.py)

## What it is

Most external-data patterns on an AI-chain fall into one of two traps:

1. **Trust one API call.** That reintroduces the exact single-point-of-failure
   oracles exist to remove.
2. **Wrap that one call in `gl.eq_principle.strict_eq()`.** Strict equality
   only works when every validator gets a byte-identical response — unrealistic
   for live numeric data, where timestamps, field order, or a stale mirror
   will differ between validators even when the data is "the same" for
   practical purposes.

`ConsensusOracle` is a small, focused primitive that avoids both: it pulls
from **N independent sources per feed**, requires a **quorum** of them to
resolve, takes the **median** as the candidate value (so one bad source can't
skew a round), and defines a **custom equivalence check** — built with
`gl.vm.run_nondet(leader_fn, validator_fn)` rather than a built-in principle —
where each validator independently repeats the whole fetch-and-median pipeline
and accepts the round only if its own result lands within a configurable
tolerance (in basis points) of the leader's.

This is infrastructure, not a product. It has no UI and tells no single
business story on purpose — it's meant to be forked or imported by anything
that needs a tamper-resistant external number: a lending protocol's price
feed, a parametric insurance trigger (rainfall index, flight-delay minutes),
a prediction market's settlement input, a dynamic NFT's underlying metric,
and so on.

## How consensus is used, specifically

```python
def leader_fn():
    samples = []
    for src in mem_feed.sources:
        try:
            resp = gl.nondet.web.get(src.url)
            data = json.loads(resp.body.decode("utf-8"))
            samples.append(_extract_path(data, src.json_path))
        except Exception:
            continue                      # one bad source doesn't fail the round
    if len(samples) < int(mem_feed.min_sources):
        raise Exception("quorum not reached")
    med = _median(samples)
    return {"median_e6": int(round(med * 1_000_000)), "count": len(samples)}

def validator_fn(leaders):
    my_res, leaders_res = gl.advanced.validator_handle_rollbacks_and_errors_default(
        leader_fn, leaders
    )
    if my_res is None or leaders_res is None:
        return False
    if leaders_res["count"] < int(mem_feed.min_sources):
        return False
    leader_med, my_med = leaders_res["median_e6"], my_res["median_e6"]
    if leader_med == 0:
        return my_med == 0
    deviation_bps = abs(leader_med - my_med) * 10_000 // abs(leader_med)
    return deviation_bps <= int(mem_feed.tolerance_bps)

consensus = gl.vm.run_nondet(leader_fn, validator_fn)
```

Why a custom `run_nondet` instead of `gl.eq_principle.prompt_comparative` or
`strict_eq`: neither built-in principle expresses "accept if within X% of an
independently recomputed aggregate over a multi-source read." `strict_eq`
would reject virtually every round (live APIs never return byte-identical
payloads across two independent fetches taken moments apart), and
`prompt_comparative`/`prompt_non_comparative` hand the comparison to an LLM,
which is the wrong tool for a numeric tolerance check — it should be exact
arithmetic, not judgment. Writing the leader/validator pair directly keeps the
consensus rule auditable and cheap.

## State design

```python
class ConsensusOracle(gl.Contract):
    owner: Address
    feeds: TreeMap[str, FeedConfig]              # feed_id -> config (sources, quorum, tolerance)
    latest_round: TreeMap[str, u256]              # feed_id -> most recent committed round id
    history: TreeMap[str, DynArray[RoundResult]]  # feed_id -> bounded round history (capped at 50)
```

- `FeedConfig` is intentionally small and copied into memory (`gl.storage.copy_to_memory`)
  before entering the non-deterministic block, since storage is unreachable from inside it.
- `RoundResult` stores the committed value as a fixed-point integer
  (`median_e6 = real_value * 1_000_000`) because plain `int`/`float` fields
  aren't persistable in GenVM storage.
- History is capped per feed (`MAX_HISTORY_PER_FEED = 50`) to keep storage
  bounded; raise the constant, or add an archival companion contract, if you
  need deeper on-chain history.
- Two events (`FeedRegistered`, `RoundCommitted`) are emitted so consumers
  don't need to poll storage.

## Public interface

| Method | Type | Notes |
|---|---|---|
| `register_feed(feed_id, name, urls, json_paths, min_sources, tolerance_bps)` | write, owner-only | `urls[i]` paired with `json_paths[i]`; `tolerance_bps` capped at 5000 (50%) as a sanity ceiling |
| `set_feed_active(feed_id, active)` | write, owner-only | pause/resume without deleting history |
| `submit_round(feed_id)` | write, anyone | advances the feed by one round; reverts if quorum/tolerance isn't met |
| `get_latest(feed_id)` | view | latest committed round, or `{"round_id": 0}` before the first round |
| `get_round(feed_id, round_id)` | view | any round still within the history window |
| `list_feed_ids()` | view | all registered feed ids |
| `get_feed_config(feed_id)` | view | sources, quorum, tolerance, active flag |

## Using it

```python
contract.register_feed(
    args=[
        "usdc_usd",
        "USDC/USD stability check",
        [
            "https://api.coingecko.com/api/v3/simple/price?ids=usd-coin&vs_currencies=usd",
            "https://api.coinbase.com/v2/exchange-rates?currency=USDC",
        ],
        ["usd-coin.usd", "data.rates.USD"],
        2,      # min_sources
        100,    # tolerance_bps -> 1%
    ]
).transact()

contract.submit_round(args=["usdc_usd"]).transact()
contract.get_latest(args=["usdc_usd"]).call()
# -> {"round_id": 1, "median_e6": 999800, "sources_used": 2, "timestamp": 0, "submitter": "0x..."}
```

Divide `median_e6` by `1_000_000` to recover the decimal value.

## Tests

- `tests/test_helpers.py` — plain `pytest`, zero GenVM dependency. Covers
  `_median` (odd/even counts, outlier resistance, empty input) and
  `_extract_path` (nested objects, array indices, missing keys, malformed
  paths). Run: `pytest tests/test_helpers.py -v` (12/12 passing, verified
  before submission).
- `tests/test_consensus_oracle.py` — `gltest` integration suite exercising
  the real consensus path against a running Studio/localnet: feed
  registration and its guardrails (owner-only, min 2 sources, matching
  url/path lengths, tolerance bounds), round submission and commitment,
  multi-round history, an inactive-feed rejection, and — importantly — a
  test that an unreasonably tight tolerance **fails to reach consensus**,
  which is the failure mode that actually proves the equivalence check is
  doing something (consensus failing safe, not silently rubber-stamping).
  Run: `gltest --network localnet` (or `studionet`).

## Known limitations (documented, not hidden)

- **No on-chain timestamp is recorded.** `RoundResult.timestamp` is left at
  `0`; the exact chain-time accessor wasn't verified against the SDK version
  this compiles against, and a primitive meant to be forked shouldn't bake in
  a guessed API. Populate it with your runtime's block/context timestamp
  accessor, or rely on `round_id` for ordering (which is what the tests do).
- **Single global tolerance band per feed.** No per-source weighting or
  stake-weighted quorum. `validator_fn` is the intended extension point if
  you need that.
- **Sources are trusted to return well-formed JSON.** A malformed response
  drops that source from the sample set for the round rather than failing
  the whole round — by design, so one flaky endpoint doesn't halt the feed —
  but it also means a source that's *systematically* wrong (not just down)
  still gets equal weight until you raise `min_sources` or replace it.
- **History is bounded (50 rounds/feed).** Extend `MAX_HISTORY_PER_FEED` or
  pair with an archival contract if you need long-run on-chain history.

## Depends header

The contract pins `py-genlayer:1jb45aa8ynh2a9c9xn3b7qqh8sm5q93hwfp7jqmwsfhh8jpz09h6`,
matching current GenLayer documentation examples as of this submission. Check
`docs.genlayer.com` for the current runner tag if it has since been updated.
