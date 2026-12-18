"""
Tests for bottleneck detection (``siesta.modules.analyser.bottlenecks``).

The tests construct small in-memory DataFrames with the Spark session of the
``siesta_app`` fixture instead of reading a preprocessed log from S3, so that the
exact durations and frequencies are determined by the test.

Requires MinIO at localhost:9000, because the ``siesta_app`` fixture is skipped otherwise.
"""
import pytest

from siesta.model.DataModel import Event
from siesta.modules.analyser.bottlenecks import compute_bottlenecks

pytestmark = pytest.mark.usefixtures("siesta_app")


def _event(trace_id, activity, position, start_timestamp, attributes=None):
    """Return an event row as a dictionary that conforms to ``Event.get_schema()``."""
    # A dictionary is used instead of pyspark.sql.Row: a Row built from keyword
    # arguments is matched to an explicit schema by position rather than by name,
    # which silently swaps columns whose order differs from the schema.
    # Dictionaries are matched by key.
    return {
        "trace_id": trace_id, "activity": activity, "position": position,
        "start_timestamp": start_timestamp, "attributes": attributes or {},
    }


def _df(spark, rows):
    """Return a DataFrame of the given event rows with the event schema."""
    return spark.createDataFrame(rows, schema=Event.get_schema())


def _make_events(spark):
    """
    Return an event log of three traces A -> B -> C and one trace A -> D:

      trace_1: A(t=0) -> B(t=10s)  -> C(t=1810s)   [B->C: 1800s, slow]
      trace_2: A(t=0) -> B(t=10s)  -> C(t=1810s)   [B->C: 1800s, slow]
      trace_3: A(t=0) -> B(t=10s)  -> C(t=1810s)   [B->C: 1800s, slow]
      trace_4: A(t=0) -> D(t=3600s)                [A->D: 3600s, slower but rare]

    B->C is both slow and frequent (three occurrences) and is therefore expected to
    have the highest impact_score. A->D is slower but occurs only once, so its
    impact_score is lower despite the longer duration, because
    impact_score = avg_duration_sec * occurrence_count.
    """
    rows = []
    for i in range(1, 4):
        trace = f"trace_{i}"
        rows += [
            _event(trace, "A", 0, 0),
            _event(trace, "B", 1, 10),
            _event(trace, "C", 2, 1810),
        ]
    rows += [
        _event("trace_4", "A", 0, 0),
        _event("trace_4", "D", 1, 3600),
    ]
    return _df(spark, rows)


def _get_spark(siesta_app):
    """Return the Spark session; the ``siesta_app`` argument ensures that it is initialised."""
    from siesta.core.sparkManager import get_spark_session
    return get_spark_session()


class TestComputeBottlenecks:

    def test_impact_score_ranks_frequent_slow_pair_first(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _make_events(spark)

        result = {
            (r["source"], r["target"]): r
            for r in compute_bottlenecks(events_df, trace_count=4).collect()
        }

        assert set(result.keys()) == {("A", "B"), ("B", "C"), ("A", "D")}
        assert result[("B", "C")]["avg_duration_sec"] == pytest.approx(1800.0)
        assert result[("B", "C")]["occurrence_count"] == 3
        assert result[("A", "D")]["avg_duration_sec"] == pytest.approx(3600.0)
        assert result[("A", "D")]["occurrence_count"] == 1

        # impact_score = avg_duration_sec * occurrence_count:
        #   B->C: 1800 * 3 = 5400   A->D: 3600 * 1 = 3600
        # B->C therefore ranks above A->D, although the single A->D instance is slower.
        assert result[("B", "C")]["impact_score"] == pytest.approx(5400.0)
        assert result[("A", "D")]["impact_score"] == pytest.approx(3600.0)
        assert result[("B", "C")]["impact_score"] > result[("A", "D")]["impact_score"]

    def test_ordering_is_impact_score_desc(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _make_events(spark)

        rows = compute_bottlenecks(events_df, trace_count=4).collect()
        scores = [r["impact_score"] for r in rows]
        assert scores == sorted(scores, reverse=True)

    def test_top_k_limits_output(self, siesta_app):
        spark = _get_spark(siesta_app)
        events_df = _make_events(spark)

        rows = compute_bottlenecks(events_df, trace_count=4, top_k=1).collect()
        assert len(rows) == 1
        assert (rows[0]["source"], rows[0]["target"]) == ("B", "C")

    def test_zscore_flags_extreme_outlier(self, siesta_app):
        """Only an extreme outlier is flagged at the default z-score threshold.

        Of six pair-level average durations, five are clustered (100-120 s) and one
        is an outlier (10000 s). Only the outlier is flagged, and its z-score exceeds
        that of every other pair.
        """
        spark = _get_spark(siesta_app)
        normal_durations = [100, 105, 110, 115, 120]
        rows = []
        for i, dur in enumerate(normal_durations):
            trace = f"norm_{i}"
            rows += [_event(trace, f"P{i}", 0, 0), _event(trace, f"Q{i}", 1, dur)]
        # The outlier duration of 10000 s is approximately 83 times the largest regular duration.
        rows += [_event("outlier", "X", 0, 0), _event("outlier", "Y", 1, 10000)]
        events_df = _df(spark, rows)

        result = compute_bottlenecks(events_df, trace_count=6).collect()  # Default zscore_threshold of 3.5.
        by_pair = {(r["source"], r["target"]): r for r in result}

        assert by_pair[("X", "Y")]["flagged"] is True
        assert all(
            by_pair[("X", "Y")]["zscore"] > by_pair[(f"P{i}", f"Q{i}")]["zscore"]
            for i in range(len(normal_durations))
        )
        assert all(by_pair[(f"P{i}", f"Q{i}")]["flagged"] is False for i in range(len(normal_durations)))
