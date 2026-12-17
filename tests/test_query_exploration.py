"""
Integration tests for process_exploration_query() in its three modes.

Requires MinIO at localhost:9000. Uses datasets/test.csv (see test_query_detection.py):
  trace_1 : A B C    trace_2 : A C    trace_3 : B C D    trace_4 : A D
"""
import pytest

from siesta.modules.query.processors.exploration_query import process_exploration_query


def _explore(pattern, ctx, mode, k=10, support_threshold=0.0):
    response = process_exploration_query(
        {"query": {"pattern": pattern, "explore_mode": mode, "explore_k": k},
         "support_threshold": support_threshold},
        ctx["metadata"],
    )
    assert response["code"] == 200
    return {r["next_activity"]: r["support"] for r in response["explored"]}


@pytest.mark.parametrize("mode", ["accurate", "fast", "hybrid"])
class TestAllModes:

    def test_single_activity(self, query_preprocessed, mode):
        """After A: C follows in 2 of 4 traces, B and D in one each."""
        assert _explore("A", query_preprocessed, mode) == {"B": 0.25, "C": 0.5, "D": 0.25}

    def test_threshold(self, query_preprocessed, mode):
        assert _explore("A", query_preprocessed, mode, support_threshold=0.5) == {"C": 0.5}

    def test_unknown_activity(self, query_preprocessed, mode):
        assert _explore("X", query_preprocessed, mode) == {}


class TestEstimate:

    def test_bounded_by_rarest_pair_of_the_pattern(self, query_preprocessed):
        """B->C completes twice, but A->B only once: A B C matches at most one trace."""
        assert _explore("A B", query_preprocessed, "fast")["C"] == 0.25

    def test_pattern_that_never_occurs(self, query_preprocessed):
        """D->A does not occur, so nothing can follow it."""
        assert set(_explore("D A", query_preprocessed, "fast").values()) == {0.0}

    def test_hybrid_replaces_the_estimate(self, query_preprocessed):
        """No trace has A B D: fast can only bound its support, hybrid computes it."""
        assert _explore("A B", query_preprocessed, "fast")["D"] == 0.25
        assert _explore("A B", query_preprocessed, "hybrid")["D"] == 0.0

    def test_hybrid_checks_only_the_top_k(self, query_preprocessed):
        assert _explore("A", query_preprocessed, "hybrid", k=1) == {"C": 0.5}

    @pytest.mark.parametrize("pattern", [
        "A", "B", "A B", "B C", "(A||B) C", "A B* C", "A B+ C", "A !B C",
    ])
    def test_never_below_accurate(self, query_preprocessed, pattern):
        fast = _explore(pattern, query_preprocessed, "fast")
        accurate = _explore(pattern, query_preprocessed, "accurate")
        assert fast.keys() == accurate.keys()
        assert all(accurate[a] <= fast[a] <= 1 for a in fast)


def test_support_stays_within_one_when_a_pair_repeats(siesta_app, tmp_path):
    """A->B completes 3 times in a log of one trace."""
    from siesta.core.storageFactory import get_storage_manager
    from siesta.model.StorageModel import MetaData
    from siesta.modules.index.main import Indexing

    path = tmp_path / "repeats.csv"
    path.write_text("trace_id,activity,timestamp\n" + "".join(
        f"t1,{activity},2025-01-01T09:0{i}:00\n" for i, activity in enumerate("ABABAB")
    ))
    log = {"log_name": "test_exploration_repeats", "storage_namespace": "siesta-test"}
    indexer = Indexing()
    indexer.storage = get_storage_manager()
    indexer._load_index_config({
        **log, "log_path": str(path), "clear_existing": True,
        "field_mappings": {"csv": {
            "trace_id": "trace_id", "activity": "activity", "start_timestamp": "timestamp",
        }},
    })
    indexer.storage.initialize_db(indexer.index_config)
    indexer.begin_builders()

    metadata = indexer.storage.read_metadata_table(MetaData(**log))
    assert _explore("A", {"metadata": metadata}, "fast")["B"] == 1.0
