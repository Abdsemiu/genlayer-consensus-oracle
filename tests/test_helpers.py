"""
Unit tests for the pure, deterministic helpers used inside ConsensusOracle's
non-deterministic block. These have no GenVM dependency and no chain
dependency -- they cover the logic that decides whether a round SHOULD reach
consensus before you ever touch a validator set.

Run with:  pytest tests/test_helpers.py

These import directly from the contract module, so `_extract_path` and
`_median` are exercised exactly as GenVM would call them (they're plain
functions, not methods, precisely so they can be unit tested outside GenVM).
"""

import importlib.util
import pathlib
import sys
import types

import pytest


def _load_contract_module():
    """Load contracts/consensus_oracle.py without requiring a genlayer
    runtime to be importable -- we stub out the pieces the module needs at
    import time (the `genlayer` package and its `*` exports) since this test
    only exercises the two pure helper functions, not the gl.Contract class.
    """
    contract_path = (
        pathlib.Path(__file__).resolve().parents[1] / "contracts" / "consensus_oracle.py"
    )
    source = contract_path.read_text()

    # Isolate just the two pure functions rather than importing the whole
    # module, so this test suite has zero dependency on the genlayer package
    # being installed. This mirrors how a reviewer with no GenVM environment
    # set up can still verify the aggregation math is correct.
    import typing  # noqa: F401 - used by the exec'd snippet below

    namespace: dict = {"typing": typing}
    marker_start = source.index("def _extract_path")
    marker_end = source.index("# ---", source.index("def _median"))
    snippet = source[marker_start:marker_end]
    exec(snippet, namespace)  # noqa: S102 - controlled, local test fixture

    module = types.SimpleNamespace(**namespace)
    return module


mod = _load_contract_module()


class TestMedian:
    def test_odd_count(self):
        assert mod._median([1, 3, 2]) == 2

    def test_even_count_averages_middle_two(self):
        assert mod._median([1, 2, 3, 4]) == 2.5

    def test_single_value(self):
        assert mod._median([42.0]) == 42.0

    def test_unordered_input(self):
        assert mod._median([100, 1, 50, 2, 99]) == 50

    def test_empty_raises(self):
        with pytest.raises(ValueError):
            mod._median([])

    def test_outlier_does_not_dominate(self):
        # This is the whole point of using median over mean for the oracle:
        # one wildly wrong source shouldn't move the committed value much.
        normal = [100.0, 101.0, 99.5, 100.5]
        with_outlier = normal + [1_000_000.0]
        assert mod._median(with_outlier) == pytest.approx(100.5)


class TestExtractPath:
    def test_simple_nested_object(self):
        data = {"ethereum": {"usd": 3123.45}}
        assert mod._extract_path(data, "ethereum.usd") == pytest.approx(3123.45)

    def test_array_index_segment(self):
        data = {"data": [{"price": 55.2}, {"price": 56.1}]}
        assert mod._extract_path(data, "data.0.price") == pytest.approx(55.2)
        assert mod._extract_path(data, "data.1.price") == pytest.approx(56.1)

    def test_top_level_scalar(self):
        data = {"value": 7}
        assert mod._extract_path(data, "value") == 7.0

    def test_missing_key_raises(self):
        data = {"ethereum": {"usd": 1.0}}
        with pytest.raises(KeyError):
            mod._extract_path(data, "ethereum.eur")

    def test_bad_array_index_raises(self):
        data = {"data": [1, 2]}
        with pytest.raises(IndexError):
            mod._extract_path(data, "data.5")

    def test_descending_into_scalar_raises(self):
        data = {"value": 7}
        with pytest.raises(ValueError):
            mod._extract_path(data, "value.nested")


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))
