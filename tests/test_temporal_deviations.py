"""
Tests for temporal deviation analysis (``siesta.modules.analyser.temporal_deviations``),
which derives duration-based rules that discriminate between groups of traces.

The test data reproduces the structure of the bank scenario in the specification:
"manual review and credit reassessment within five minutes of each other
correlates with rejection".

Requires MinIO at localhost:9000, because the ``siesta_app`` fixture is skipped otherwise.
"""
import pytest

from siesta.model.DataModel import Event
from siesta.modules.analyser.temporal_deviations import (
    _compute_gaps, _resolve_candidate_pairs, compute_temporal_deviations,
)
from siesta.modules.analyser.trace_labels import resolve_trace_labels

pytestmark = pytest.mark.usefixtures("siesta_app")


def _event(trace_id, activity, position, start_timestamp, attributes=None):
    """Return an event row as a dictionary that conforms to ``Event.get_schema()``."""
    return {
        "trace_id": trace_id, "activity": activity, "position": position,
        "start_timestamp": start_timestamp, "attributes": attributes or {},
    }


def _df(spark, rows):
    """Return a DataFrame of the given event rows with the event schema."""
    return spark.createDataFrame(rows, schema=Event.get_schema())


def _get_spark(siesta_app):
    """Return the Spark session; the ``siesta_app`` argument ensures that it is initialised."""
    from siesta.core.sparkManager import get_spark_session
    return get_spark_session()


REJECTED_GAPS = [100, 150, 250, 270]   # Gaps from ManualReview to CreditReassessment, in seconds.
APPROVED_GAPS = [900, 1000, 1100, 1200]


def _bank_scenario_events(spark):
    """Return a log of four rejected and four approved traces.

    In the rejected traces the gap between ManualReview and CreditReassessment is
    at most 270 s; in the approved traces it is at least 900 s. No gap lies between
    270 s and 900 s, so the two groups are cleanly separated.
    """
    rows = []
    for i, gap in enumerate(REJECTED_GAPS):
        trace = f"rej_{i}"
        rows += [
            _event(trace, "Start", 0, 0),
            _event(trace, "ManualReview", 1, 0),
            _event(trace, "CreditReassessment", 2, gap),
            _event(trace, "End", 3, gap + 50, {"decision": "rejected"}),
        ]
    for i, gap in enumerate(APPROVED_GAPS):
        trace = f"app_{i}"
        rows += [
            _event(trace, "Start", 0, 0),
            _event(trace, "ManualReview", 1, 0),
            _event(trace, "CreditReassessment", 2, gap),
            _event(trace, "End", 3, gap + 50, {"decision": "approved"}),
        ]
    return _df(spark, rows)


class TestResolveCandidatePairs:

    def test_explicit_pairs_used_as_is(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _bank_scenario_events(spark)
        pairs = _resolve_candidate_pairs(
            events_df, trace_count=8,
            activity_pairs=[["ManualReview", "CreditReassessment"]],
            max_auto_pairs=50,
        )
        assert pairs == [("ManualReview", "CreditReassessment")]

    def test_auto_derived_includes_frequent_pair(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _bank_scenario_events(spark)
        pairs = _resolve_candidate_pairs(
            events_df, trace_count=8, activity_pairs=None, max_auto_pairs=50,
        )
        # CreditReassessment directly follows ManualReview in all eight traces
        # (support 1.0), so the pair must be among the automatically derived pairs.
        assert ("ManualReview", "CreditReassessment") in pairs


class TestComputeGaps:

    def test_min_gap_with_repeated_occurrences(self, siesta_app):
        """The gap of a pair is the minimum over all source-before-target combinations.

        S and T each occur twice. The valid combinations are (S@0, T@1) = 50 s,
        (S@0, T@3) = 200 s and (S@2, T@3) = 100 s, so the gap is 50 s.
        """
        spark = _get_spark(siesta_app)
        events_df = _df(spark, [
            _event("t1", "S", 0, 0),
            _event("t1", "T", 1, 50),
            _event("t1", "S", 2, 100),
            _event("t1", "T", 3, 200),
        ])
        result = _compute_gaps(events_df, [("S", "T")]).collect()
        assert len(result) == 1
        assert result[0]["gap_sec"] == pytest.approx(50.0)

    def test_no_gap_when_target_never_follows_source(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _df(spark, [
            _event("t1", "T", 0, 0),
            _event("t1", "S", 1, 50),   # T occurs only before S, so no S -> T gap exists.
        ])
        result = _compute_gaps(events_df, [("S", "T")]).collect()
        assert result == []


class TestComputeTemporalDeviations:

    def test_discovers_the_discriminating_gap_rule(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _bank_scenario_events(spark)
        trace_labels = resolve_trace_labels(events_df, "decision", [["rejected"]])

        result = compute_temporal_deviations(
            events_df=events_df,
            trace_labels=trace_labels,
            trace_count=8,
            activity_pairs=[["ManualReview", "CreditReassessment"]],
            min_group_size=2,
        ).collect()

        assert len(result) > 0
        best = max(result, key=lambda r: abs(r["balance"]))

        assert best["source"] == "ManualReview"
        assert best["target"] == "CreditReassessment"
        # Every threshold in [270, 900) separates the two groups perfectly.
        assert 270 <= best["threshold_sec"] < 900
        assert best["balance"] == pytest.approx(1.0)
        assert best["confidence_1"] == pytest.approx(1.0)
        assert best["support"] == pytest.approx(0.5)
        assert best["direction"] == "label_1"
        assert best["rule"] == f"gap(ManualReview -> CreditReassessment) <= {int(best['threshold_sec'])}s"

    def test_min_group_size_filters_low_count_results(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _bank_scenario_events(spark)
        trace_labels = resolve_trace_labels(events_df, "decision", [["rejected"]])

        result = compute_temporal_deviations(
            events_df=events_df,
            trace_labels=trace_labels,
            trace_count=8,
            activity_pairs=[["ManualReview", "CreditReassessment"]],
            min_group_size=100,  # Cannot be satisfied with eight traces.
        ).collect()
        assert result == []

    def test_top_k_per_pair_caps_output(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _bank_scenario_events(spark)
        trace_labels = resolve_trace_labels(events_df, "decision", [["rejected"]])

        result = compute_temporal_deviations(
            events_df=events_df,
            trace_labels=trace_labels,
            trace_count=8,
            activity_pairs=[["ManualReview", "CreditReassessment"]],
            min_group_size=1,
            top_k_per_pair=2,
        ).collect()
        assert len(result) <= 2
