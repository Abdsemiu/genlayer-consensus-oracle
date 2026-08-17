"""
Integration tests for ConsensusOracle, using the `gltest` suite (pytest +
genlayer-py) against a running GenLayer Studio / localnet.

Run with:
    gltest --network localnet
    # or: gltest --network studionet

These exercise the actual consensus path -- deployment, quorum handling,
round commitment, and history/read-view correctness -- against real
validators. They intentionally use stable, low-churn public JSON endpoints
so tolerance_bps doesn't need to be unreasonably wide to pass reliably; swap
in your own endpoints (or a local mock server two of your validators can
reach) for CI.
"""

import pytest
from gltest import get_contract_factory, get_default_account, create_account
from gltest.assertions import tx_execution_succeeded


# Two independent, low-volatility JSON endpoints returning the same logical
# figure so the leader/validator median comparison has something meaningful
# to agree on within a tight tolerance.
STABLE_FEED_URLS = [
    "https://api.coingecko.com/api/v3/simple/price?ids=usd-coin&vs_currencies=usd",
    "https://api.coinbase.com/v2/exchange-rates?currency=USDC",
]
STABLE_FEED_PATHS = [
    "usd-coin.usd",
    "data.rates.USD",
]


@pytest.fixture
def deployed_contract():
    factory = get_contract_factory("ConsensusOracle")
    contract = factory.deploy()
    return contract


class TestFeedRegistration:
    def test_owner_can_register_feed(self, deployed_contract):
        tx = deployed_contract.register_feed(
            args=[
                "usdc_usd",
                "USDC/USD stability check",
                STABLE_FEED_URLS,
                STABLE_FEED_PATHS,
                2,      # min_sources: both must resolve
                100,    # tolerance_bps: 1%, tight because USDC should be ~$1
            ]
        ).transact()
        assert tx_execution_succeeded(tx)

        config = deployed_contract.get_feed_config(args=["usdc_usd"]).call()
        assert config["name"] == "USDC/USD stability check"
        assert config["min_sources"] == 2
        assert config["tolerance_bps"] == 100
        assert config["active"] is True
        assert len(config["sources"]) == 2

    def test_non_owner_cannot_register_feed(self, deployed_contract):
        other = create_account()
        tx = deployed_contract.connect(other).register_feed(
            args=["nope", "x", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()
        assert not tx_execution_succeeded(tx)

    def test_cannot_register_duplicate_feed_id(self, deployed_contract):
        deployed_contract.register_feed(
            args=["dup", "first", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()
        tx = deployed_contract.register_feed(
            args=["dup", "second", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()
        assert not tx_execution_succeeded(tx)

    def test_rejects_mismatched_url_and_path_lengths(self, deployed_contract):
        tx = deployed_contract.register_feed(
            args=["bad", "x", STABLE_FEED_URLS, [STABLE_FEED_PATHS[0]], 2, 100]
        ).transact()
        assert not tx_execution_succeeded(tx)

    def test_rejects_single_source_feed(self, deployed_contract):
        tx = deployed_contract.register_feed(
            args=["single", "x", [STABLE_FEED_URLS[0]], [STABLE_FEED_PATHS[0]], 1, 100]
        ).transact()
        assert not tx_execution_succeeded(tx)

    def test_rejects_out_of_range_tolerance(self, deployed_contract):
        tx = deployed_contract.register_feed(
            args=["bad_tol", "x", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 999_999]
        ).transact()
        assert not tx_execution_succeeded(tx)


class TestConsensusRound:
    def test_submit_round_reaches_consensus_and_commits(self, deployed_contract):
        deployed_contract.register_feed(
            args=["usdc_usd", "USDC/USD", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 150]
        ).transact()

        tx = deployed_contract.submit_round(args=["usdc_usd"]).transact()
        assert tx_execution_succeeded(tx)

        latest = deployed_contract.get_latest(args=["usdc_usd"]).call()
        assert latest["round_id"] == 1
        assert latest["sources_used"] == 2
        # USDC should price close to 1.0 -> ~1_000_000 in fixed-point e6.
        assert 950_000 <= latest["median_e6"] <= 1_050_000

    def test_multiple_rounds_increment_and_are_individually_readable(self, deployed_contract):
        deployed_contract.register_feed(
            args=["usdc_usd", "USDC/USD", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 150]
        ).transact()

        deployed_contract.submit_round(args=["usdc_usd"]).transact()
        deployed_contract.submit_round(args=["usdc_usd"]).transact()

        latest = deployed_contract.get_latest(args=["usdc_usd"]).call()
        assert latest["round_id"] == 2

        first_round = deployed_contract.get_round(args=["usdc_usd", 1]).call()
        assert first_round["round_id"] == 1

    def test_submit_round_on_inactive_feed_fails(self, deployed_contract):
        deployed_contract.register_feed(
            args=["usdc_usd", "USDC/USD", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 150]
        ).transact()
        deployed_contract.set_feed_active(args=["usdc_usd", False]).transact()

        tx = deployed_contract.submit_round(args=["usdc_usd"]).transact()
        assert not tx_execution_succeeded(tx)

    def test_submit_round_on_unregistered_feed_fails(self, deployed_contract):
        tx = deployed_contract.submit_round(args=["does_not_exist"]).transact()
        assert not tx_execution_succeeded(tx)

    def test_impossibly_tight_tolerance_fails_to_reach_consensus(self, deployed_contract):
        # With 0 basis points of slack, the leader's and each validator's
        # independently-fetched medians would need to match to the integer
        # micro-unit -- vanishingly unlikely for two live, independently
        # polled market endpoints. This asserts that the round is REJECTED
        # rather than silently accepted, which is the behavior that actually
        # protects the feed: consensus failing safe under an unreasonable
        # tolerance is correct, not a bug.
        deployed_contract.register_feed(
            args=["usdc_usd", "USDC/USD", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 1]
        ).transact()
        tx = deployed_contract.submit_round(args=["usdc_usd"]).transact()
        assert not tx_execution_succeeded(tx)


class TestReadViews:
    def test_list_feed_ids_reflects_registrations(self, deployed_contract):
        deployed_contract.register_feed(
            args=["a", "Feed A", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()
        deployed_contract.register_feed(
            args=["b", "Feed B", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()

        ids = deployed_contract.list_feed_ids(args=[]).call()
        assert set(ids) == {"a", "b"}

    def test_get_latest_before_any_round_reports_round_zero(self, deployed_contract):
        deployed_contract.register_feed(
            args=["fresh", "Fresh feed", STABLE_FEED_URLS, STABLE_FEED_PATHS, 2, 100]
        ).transact()
        latest = deployed_contract.get_latest(args=["fresh"]).call()
        assert latest["round_id"] == 0
