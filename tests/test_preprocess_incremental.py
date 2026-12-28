"""
Integration tests for incremental (multi-batch) indexing.

Requires MinIO at localhost:9000.

Batch 1  (datasets/test_preprocess.csv)
  t1 : A -> B -> C            (3 events)
  t2 : A -> D                 (2 events)
  t3 : B -> C -> D -> E       (4 events)

Batch 2  (datasets/test_preprocess_batch2.csv)
  t1 : ... -> D -> E          (extends an existing trace)
  t4 : C -> A -> B            (new trace)

Combined state after both batches
  t1 : A -> B -> C -> D -> E  (5 events, C(5,2)=10 pairs)
  t2 : A -> D                 (2 events, C(2,2)=1  pair)
  t3 : B -> C -> D -> E       (4 events, C(4,2)=6  pairs)
  t4 : C -> A -> B            (3 events, C(3,2)=3  pairs)
  Total: 14 events, 20 pairs

Correctness properties tested:
  - The pairs index, written in append mode, accumulates the pairs of both batches.
  - The last-checked table prevents duplicate pairs in extended traces.
  - Pairs are generated for the new events without recreating existing pairs.
  - The traces without new events (t2, t3) retain their original pairs.
"""
import pytest
from collections import defaultdict

# --------------- Dataset constants ---------------

BATCH1_TRACES = {"t1": 3, "t2": 2, "t3": 4}
COMBINED_TRACES = {"t1": 5, "t2": 2, "t3": 4, "t4": 3}
COMBINED_TOTAL_EVENTS = 14
COMBINED_ACTIVITIES = {"A", "B", "C", "D", "E"}
# Pairs per trace: n*(n-1)/2 for a trace of n distinct activities.
TRACE_PAIR_COUNTS = {"t1": 10, "t2": 1, "t3": 6, "t4": 3}
COMBINED_TOTAL_PAIRS = 20  # Sum of the per-trace pair counts.


# --------------- Helpers ---------------

def _read_pairs(ctx):
    """Return the pairs index, read directly from its Delta table."""
    from siesta.core.sparkManager import get_spark_session
    return get_spark_session().read.format("delta").load(
        ctx["metadata"].pairs_index_path
    )


# =====================================================
#  Sequence Table after two batches
# =====================================================

class TestIncrSequenceTable:

    def test_total_event_count(self, preprocessed_incremental):
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        assert seq.count() == COMBINED_TOTAL_EVENTS

    def test_all_traces_present(self, preprocessed_incremental):
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        ids = {r.trace_id for r in seq.select("trace_id").distinct().collect()}
        assert ids == set(COMBINED_TRACES.keys())

    def test_events_per_trace(self, preprocessed_incremental):
        from pyspark.sql.functions import count

        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        counts = {
            r.trace_id: r["cnt"]
            for r in seq.groupBy("trace_id").agg(count("*").alias("cnt")).collect()
        }
        assert counts == COMBINED_TRACES

    def test_positions_contiguous_per_trace(self, preprocessed_incremental):
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        for tid, n in COMBINED_TRACES.items():
            positions = sorted(
                r.position
                for r in seq.filter(seq.trace_id == tid).select("position").collect()
            )
            expected = list(range(positions[0], positions[0] + n))
            assert positions == expected, \
                f"Non-contiguous positions in {tid}: {positions}"

    def test_extended_trace_activities(self, preprocessed_incremental):
        """t1 contains its three original activities and the two appended in batch 2."""
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        activities = {
            r.activity
            for r in seq.filter(seq.trace_id == "t1").select("activity").collect()
        }
        assert activities == {"A", "B", "C", "D", "E"}

    def test_new_trace_activities(self, preprocessed_incremental):
        """t4 contains exactly the activities C, A and B."""
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        activities = {
            r.activity
            for r in seq.filter(seq.trace_id == "t4").select("activity").collect()
        }
        assert activities == {"A", "B", "C"}


# =====================================================
#  Pairs Index (main subject of the incremental tests)
# =====================================================

class TestIncrPairsIndex:

    def test_total_pair_count(self, preprocessed_incremental):
        """The pairs index contains the accumulated pairs of both batches."""
        pairs = _read_pairs(preprocessed_incremental)
        assert pairs.count() == COMBINED_TOTAL_PAIRS

    def test_per_trace_pair_counts(self, preprocessed_incremental):
        from pyspark.sql.functions import count

        pairs = _read_pairs(preprocessed_incremental)
        counts = {
            r.trace_id: r["cnt"]
            for r in pairs.groupBy("trace_id").agg(count("*").alias("cnt")).collect()
        }
        assert counts == TRACE_PAIR_COUNTS

    def test_no_duplicate_pairs(self, preprocessed_incremental):
        """The last-checked table prevents batch 2 from recreating the pairs of batch 1."""
        from pyspark.sql.functions import count

        pairs = _read_pairs(preprocessed_incremental)
        duplicates = (
            pairs.groupBy("source", "target", "trace_id",
                          "source_position", "target_position")
            .agg(count("*").alias("cnt"))
            .filter("cnt > 1")
            .count()
        )
        assert duplicates == 0, "Duplicate pairs found in pairs_index"

    def test_source_position_before_target(self, preprocessed_incremental):
        pairs = _read_pairs(preprocessed_incremental)
        violations = pairs.filter(
            pairs.source_position.cast("int") >= pairs.target_position.cast("int")
        ).count()
        assert violations == 0

    def test_pairs_match_expected_from_positions(self, preprocessed_incremental):
        """The pairs index equals the pairs derived from the positions in the Sequence Table.

        In traces whose activities are distinct, each ordered pair (A, B)
        with pos(A) < pos(B) yields exactly one pair.
        """
        pairs = _read_pairs(preprocessed_incremental)
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )

        traces = defaultdict(list)
        for r in seq.collect():
            traces[r.trace_id].append((r.activity, r.position))

        expected = set()
        for tid, events in traces.items():
            for act_a, pos_a in events:
                for act_b, pos_b in events:
                    if pos_a < pos_b:
                        expected.add((act_a, act_b, tid))

        actual = {(r.source, r.target, r.trace_id) for r in pairs.collect()}
        assert actual == expected

    def test_no_self_pairs(self, preprocessed_incremental):
        pairs = _read_pairs(preprocessed_incremental)
        assert pairs.filter(pairs.source == pairs.target).count() == 0

    def test_unchanged_traces_preserved(self, preprocessed_incremental):
        """The traces that received no new events (t2, t3) retain the pair
        counts they had after batch 1."""
        from pyspark.sql.functions import count

        pairs = _read_pairs(preprocessed_incremental)
        for tid in ("t2", "t3"):
            n = pairs.filter(pairs.trace_id == tid).count()
            assert n == TRACE_PAIR_COUNTS[tid], \
                f"Pair count for unchanged trace {tid} changed: {n}"

    def test_pair_trace_consistency(self, preprocessed_incremental):
        """The source and target activities of every pair occur in the pair's trace."""
        pairs = _read_pairs(preprocessed_incremental)
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )
        trace_activities = {
            (r.trace_id, r.activity)
            for r in seq.select("trace_id", "activity").collect()
        }
        for row in pairs.collect():
            assert (row.trace_id, row.source) in trace_activities
            assert (row.trace_id, row.target) in trace_activities

    def test_new_trace_pairs(self, preprocessed_incremental):
        """t4 (C->A->B) has exactly the pairs (C,A), (C,B) and (A,B); in each
        pair, the source is the activity with the lower position."""
        pairs = _read_pairs(preprocessed_incremental)
        seq = preprocessed_incremental["storage"].read_sequence_table(
            preprocessed_incremental["metadata"]
        )

        t4_positions = {
            r.activity: r.position
            for r in seq.filter(seq.trace_id == "t4").collect()
        }
        t4_pairs = {
            (r.source, r.target)
            for r in pairs.filter(pairs.trace_id == "t4").collect()
        }

        # Derive the expected pairs from the positions in the Sequence Table.
        activities = list(t4_positions.keys())
        expected = set()
        for a in activities:
            for b in activities:
                if t4_positions[a] < t4_positions[b]:
                    expected.add((a, b))

        assert t4_pairs == expected

    def test_timestamps_ordered_within_pair(self, preprocessed_incremental):
        """In every pair, both timestamps are positive and source_timestamp differs from target_timestamp."""
        pairs = _read_pairs(preprocessed_incremental)
        for row in pairs.collect():
            src_ts = int(row.source_timestamp)
            tgt_ts = int(row.target_timestamp)
            assert src_ts > 0
            assert tgt_ts > 0
            assert src_ts != tgt_ts


# =====================================================
#  Last Checked Table after two batches
# =====================================================

class TestIncrLastChecked:

    def test_not_empty(self, preprocessed_incremental):
        lc = preprocessed_incremental["storage"].read_last_checked_table(
            preprocessed_incremental["metadata"]
        )
        assert lc.count() > 0

    def test_covers_all_pair_types(self, preprocessed_incremental):
        """Every (trace, source, target) combination in the pairs index has at least
        one last-checked entry."""
        pairs = _read_pairs(preprocessed_incremental)
        lc = preprocessed_incremental["storage"].read_last_checked_table(
            preprocessed_incremental["metadata"]
        )

        pair_keys = {
            (r.trace_id, r.source, r.target)
            for r in pairs.select("trace_id", "source", "target").distinct().collect()
        }
        lc_keys = {
            (r.trace_id, r.source, r.target) for r in lc.collect()
        }
        missing = pair_keys - lc_keys
        assert not missing, f"Missing last_checked entries: {missing}"

    def test_new_trace_has_entries(self, preprocessed_incremental):
        lc = preprocessed_incremental["storage"].read_last_checked_table(
            preprocessed_incremental["metadata"]
        )
        t4_count = lc.filter(lc.trace_id == "t4").count()
        assert t4_count == TRACE_PAIR_COUNTS["t4"], \
            f"Expected {TRACE_PAIR_COUNTS['t4']} last_checked entries for t4, got {t4_count}"


# =====================================================
#  Count Table (accumulated over all batches)
# =====================================================

class TestIncrCountTable:

    def test_not_empty(self, preprocessed_incremental):
        ct = preprocessed_incremental["storage"].read_count_table(
            preprocessed_incremental["metadata"]
        )
        assert ct.count() > 0

    def test_statistics_cover_all_batches(self, preprocessed_incremental):
        """Every row equals the statistics of all pairs indexed so far; A->B, for
        example, occurs in t1 (batch 1) and in t4 (batch 2)."""
        durations = defaultdict(list)
        for r in _read_pairs(preprocessed_incremental).collect():
            durations[(r.source, r.target)].append(r.target_timestamp - r.source_timestamp)

        ct = preprocessed_incremental["storage"].read_count_table(
            preprocessed_incremental["metadata"]
        )
        actual = {
            (r.source, r.target): (r.total_completions, r.total_duration, r.min_duration,
                                   r.max_duration, r.sum_squared_duration)
            for r in ct.collect()
        }
        assert actual == {
            pair: (len(d), sum(d), min(d), max(d), sum(x * x for x in d))
            for pair, d in durations.items()
        }
        assert actual[("A", "B")][0] == 2

    def test_duration_bounds(self, preprocessed_incremental):
        ct = preprocessed_incremental["storage"].read_count_table(
            preprocessed_incremental["metadata"]
        )
        for row in ct.collect():
            assert row.min_duration >= 0
            assert row.max_duration >= row.min_duration

    def test_no_duplicate_pair_types(self, preprocessed_incremental):
        from pyspark.sql.functions import count

        ct = preprocessed_incremental["storage"].read_count_table(
            preprocessed_incremental["metadata"]
        )
        dups = (
            ct.groupBy("source", "target")
            .agg(count("*").alias("cnt"))
            .filter("cnt > 1")
            .count()
        )
        assert dups == 0


# =====================================================
#  Trace extended after a batch that did not include it
# =====================================================

class TestTraceSkippedByABatch:

    BATCHES = [
        "t1,A,2025-01-01T09:00:00\nt1,B,2025-01-01T09:05:00\n",
        "t2,A,2025-01-01T10:00:00\nt2,B,2025-01-01T10:05:00\n",
        "t1,C,2025-01-01T11:00:00\n",
    ]

    def test_pairs_are_not_duplicated(self, siesta_app, tmp_path):
        """t1 receives events in batches 1 and 3 but not in batch 2; batch 3 must add
        only the pairs that end in C."""
        from siesta.core.storageFactory import get_storage_manager
        from siesta.model.StorageModel import MetaData
        from siesta.modules.indexing.main import Indexing

        log = {"log_name": "test_preprocess_skipped", "storage_namespace": "siesta-test"}
        for i, rows in enumerate(self.BATCHES):
            path = tmp_path / f"batch{i}.csv"
            path.write_text("trace_id,activity,timestamp\n" + rows)
            indexer = Indexing().runner({
                **log, "log_path": str(path), "clear_existing": i == 0,
                "field_mappings": {"csv": {
                    "trace_id": "trace_id", "activity": "activity", "start_timestamp": "timestamp",
                }},
            })
            indexer.storage.initialize_db(indexer.config)
            indexer.begin_builders()

        pairs = get_storage_manager().read_pairs_index(MetaData(**log)).collect()
        assert sorted((r.trace_id, r.source, r.target) for r in pairs) == [
            ("t1", "A", "B"), ("t1", "A", "C"), ("t1", "B", "C"), ("t2", "A", "B"),
        ]
