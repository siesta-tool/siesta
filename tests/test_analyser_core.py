"""
Regression tests for the functions moved, with unchanged logic, from the former
`analyse` and `compare` modules into `siesta.modules.analyser`. The tests run
against the small deterministic log of the `query_preprocessed` fixture
(tests/conftest.py, datasets/test.csv):

    trace_1: A(r1,clerk,5.0)   09:00 -> B(r2,analyst,7.5) 09:05 -> C(r3,system,2.0) 09:10
    trace_2: A(r1,clerk,5.0)   10:00 -> C(r3,system,2.0)  10:07
    trace_3: B(r2,analyst,7.5) 11:00 -> C(r3,system,2.0)  11:03 -> D(r4,manager,12.0) 11:15
    trace_4: A(r1,clerk,5.0)   12:00 -> D(r4,manager,12.0) 12:20

The tests guard against import-path and wiring regressions introduced by the
move; the underlying algorithms were not modified.

Requires MinIO at localhost:9000.
"""
import pytest
from pyspark.sql import functions as F

from siesta.modules.analyser.directly_follows import compute_directly_follows
from siesta.modules.analyser.loop_detection import compute_loop_detection
from siesta.modules.analyser.durations import compute_activity_durations, compute_group_durations
from siesta.modules.analyser.attribute_deviations import compute_attribute_deviations, ALL_STEPS
from siesta.modules.analyser.ngrams import discover_ngrams
from siesta.modules.analyser.dm import discover_rare_rules, discover_targeted_rules
from siesta.modules.analyser.trace_labels import resolve_trace_labels
from siesta.modules.mining.ordered import discover_ordered


def _events(query_preprocessed):
    """Return the events of the fixture log and its number of traces.

    The trace count is computed from the distinct trace_id values of the sequence
    table instead of being read from metadata.trace_count. On the shared,
    persistent test MinIO instance, the metadata table can accumulate a stale count
    across repeated fixture runs; this is an existing issue of the fixture and the
    indexing module, unrelated to the analyser code under test. The sequence table,
    which is the input to every function tested here, reliably contains exactly
    the intended four traces and ten events.

    Returns:
        A tuple (events_df, trace_count).
    """
    storage = query_preprocessed["storage"]
    metadata = query_preprocessed["metadata"]
    metadata = storage.read_metadata_table(metadata)
    events_df = storage.read_sequence_table(metadata)
    trace_count = events_df.select("trace_id").distinct().count()
    return events_df, trace_count


def _by_pair(rows, source, target):
    """Return the row of the given (source, target) pair."""
    return next(r for r in rows if r["source"] == source and r["target"] == target)


class TestComputeDirectlyFollows:

    def test_pairs_and_support(self, query_preprocessed):
        events_df, trace_count = _events(query_preprocessed)
        result = compute_directly_follows(events_df, trace_count).collect()

        pairs = {(r["source"], r["target"]) for r in result}
        assert pairs == {("A", "B"), ("B", "C"), ("A", "C"), ("C", "D"), ("A", "D")}

        # A->B occurs only in trace_1 (1 of 4); B->C occurs in trace_1 and trace_3 (2 of 4).
        assert _by_pair(result, "A", "B")["support"] == pytest.approx(0.25)
        assert _by_pair(result, "B", "C")["support"] == pytest.approx(0.5)

    def test_transition_durations_seconds(self, query_preprocessed):
        events_df, trace_count = _events(query_preprocessed)
        result = compute_directly_follows(events_df, trace_count).collect()

        # A->B occurs only in trace_1: 09:00 to 09:05, i.e. 300 s.
        assert _by_pair(result, "A", "B")["avg_duration_sec"] == pytest.approx(300.0)
        # C->D occurs only in trace_3: 11:03 to 11:15, i.e. 720 s.
        assert _by_pair(result, "C", "D")["avg_duration_sec"] == pytest.approx(720.0)

    def test_support_threshold_filtering(self, query_preprocessed):
        events_df, trace_count = _events(query_preprocessed)
        result = compute_directly_follows(
            events_df, trace_count, support_threshold=0.4
        ).collect()
        # Only B->C reaches the threshold (support 0.5); every other pair has support 0.25.
        assert {(r["source"], r["target"]) for r in result} == {("B", "C")}


class TestComputeLoopDetection:

    def test_no_loops_in_acyclic_traces(self, query_preprocessed):
        events_df, _ = _events(query_preprocessed)
        result = compute_loop_detection(events_df)
        # No activity recurs within any of the four traces.
        assert result["self_loops"] == []
        assert result["non_self_loops"] == []
        assert result["total_groups"] == 4


class TestComputeDurations:

    def test_activity_durations_occurrence_counts(self, query_preprocessed):
        events_df, _ = _events(query_preprocessed)
        result = {
            r["activity"]: r
            for r in compute_activity_durations(events_df).collect()
        }
        # The default (transition-time) mode counts only occurrences that are
        # followed by another event in the same trace. A is never the last event of
        # a trace (three occurrences, each followed by another event). D is always
        # the last event (trace_3, trace_4), so it has no transition-time
        # occurrences and is absent from the result.
        assert result["A"]["occurrence_count"] == 3
        assert "D" not in result

    def test_group_durations_span_per_trace(self, query_preprocessed):
        events_df, _ = _events(query_preprocessed)
        result = {r["trace_id"]: r["duration_sec"] for r in compute_group_durations(events_df).collect()}
        # trace_1 spans 09:00 to 09:10, i.e. 600 s.
        assert result["trace_1"] == pytest.approx(600.0)
        # trace_4 spans 12:00 to 12:20, i.e. 1200 s.
        assert result["trace_4"] == pytest.approx(1200.0)


class TestComputeAttributeDeviations:

    def test_runs_and_returns_expected_shape(self, query_preprocessed):
        events_df, trace_count = _events(query_preprocessed)
        records, active_steps = compute_attribute_deviations(
            events_df=events_df,
            total_traces=trace_count,
            steps=list(ALL_STEPS),
            excluded_keys=None,
            surprise_threshold=4.0,
            zscore_threshold=3.5,
            n_buckets=5,
            ngram_n=2,
            min_group_size=2,
            support_threshold=None,
            filter_out=False,
        )
        assert isinstance(records, list)
        assert set(active_steps) <= {
            "value_freq_inter", "value_freq_intra", "activity_attribute",
            "position_conditioned", "ngram_context", "value_transition",
        }
        for rec in records:
            assert {"trace_id", "position", "activity", "attribute", "value", "flagged_by", "scores"} <= rec.keys()


class TestDiscoverNgrams:

    def test_balance_direction_matches_hand_computed_labels(self, query_preprocessed):
        events_df, _ = _events(query_preprocessed)
        events_df = events_df.dropDuplicates(["trace_id", "activity", "start_timestamp"])

        # Label 1 marks the traces containing D (trace_3, trace_4); label 0 marks the others.
        trace_labels = resolve_trace_labels(events_df, "activity", [["D"]])
        result = {
            r["ngram"]: r
            for r in discover_ngrams(events_df, trace_labels, n=2).collect()
        }

        # A -> B occurs only in trace_1 (label 0).
        assert result["A -> B"]["balance"] == pytest.approx(-0.5)
        assert result["A -> B"]["direction"] == "label_0"
        # C -> D occurs only in trace_3 (label 1).
        assert result["C -> D"]["balance"] == pytest.approx(0.5)
        assert result["C -> D"]["direction"] == "label_1"
        # B -> C occurs once in each group and is therefore balanced.
        assert result["B -> C"]["balance"] == pytest.approx(0.0)
        assert result["B -> C"]["direction"] == "neutral"


class TestDiscoverRulesRelocatedWiring:
    """Smoke tests for discover_ordered combined with discover_rare_rules and
    discover_targeted_rules.

    The rule discovery logic predates the module move and is not re-derived here;
    the tests guard only against import and wiring regressions caused by the move.
    """

    def test_rare_and_targeted_rules_do_not_crash(self, query_preprocessed):
        events_df, trace_count = _events(query_preprocessed)
        events_df = events_df.dropDuplicates(["trace_id", "activity", "start_timestamp"])
        trace_labels = resolve_trace_labels(events_df, "activity", [["D"]])

        storage = query_preprocessed["storage"]
        metadata = storage.read_metadata_table(query_preprocessed["metadata"])
        ordered_constraints_df = discover_ordered(events_df, metadata)

        rare = discover_rare_rules(
            ordered_constraints_df, trace_labels, trace_count, support_pct=0.5
        )
        assert isinstance(rare, list)
        for rule in rare:
            assert {"source", "target", "template", "trace_ids"} <= rule.keys()

        targeted = discover_targeted_rules(
            ordered_constraints_df, trace_labels, target_label=1,
            support_threshold=0.5, filtering_support=0.5,
        )
        assert isinstance(targeted, list)
        for rule in targeted:
            assert {"source", "target", "template", "trace_ids"} <= rule.keys()
