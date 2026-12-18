"""Discover duration-based rules that discriminate between two groups of traces.

The discriminative statistics of ``ngrams.py`` (balance, confidence and support
between the traces labelled 1 and those labelled 0) are generalised from the
condition "the n-gram occurs" to the condition "the time gap between two
activities does not exceed a threshold". In a banking scenario, for example, the
analysis can reveal that applications in which a manual review and a credit
reassessment occur within five minutes of each other are significantly more
likely to be rejected. A purely sequence-based comparison, such as the n-gram
analysis, cannot express such a duration-conditioned pattern.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Optional
import logging

from siesta.modules.analyser.directly_follows import compute_directly_follows

logger = logging.getLogger(__name__)

_DECILES = [i / 10 for i in range(1, 10)]


def _resolve_candidate_pairs(
    events_df: DataFrame,
    trace_count: int,
    activity_pairs: Optional[list],
    max_auto_pairs: int,
) -> list[tuple[str, str]]:
    """Return the candidate (source, target) pairs of the analysis.

    The explicit pairs are returned if given. Otherwise the ``max_auto_pairs``
    directly-follows pairs with the highest support are selected, which keeps the cost
    of the self-join in ``_compute_gaps`` predictable regardless of the number of
    distinct activities.
    """
    if activity_pairs:
        return [tuple(p) for p in activity_pairs]

    pairs_df = compute_directly_follows(
        events_df=events_df,
        trace_count=trace_count,
        end_time=None,
        support_threshold=None,
        filter_out=False,
        include_traces=False,
    )
    rows = (
        pairs_df.orderBy(F.col("support").desc())
        .limit(max_auto_pairs)
        .select("source", "target")
        .collect()
    )
    return [(r["source"], r["target"]) for r in rows]


def _compute_gaps(events_df: DataFrame, candidate_pairs: list[tuple[str, str]]) -> DataFrame:
    """Compute, per trace and candidate pair, the minimum gap from source to a later target.

    The gap is measured in seconds between an occurrence of the source activity and an
    occurrence of the target activity at a later position in the same trace. The two
    activities need not be adjacent, in line with the condition "occur within N minutes
    of each other", which imposes no adjacency requirement.

    The computation is a self-join restricted by the small, broadcast list of candidate
    pairs, rather than over all O(|activities|^2) pairs. Within a trace with many
    repeated occurrences of a candidate source or target activity, the join produces up
    to (occurrences of the source in the trace) * (occurrences of the target in the
    trace) rows. This is acceptable for typical logs and is not mitigated further.

    Args:
        events_df: Event DataFrame with columns trace_id, activity, position and
            start_timestamp.
        candidate_pairs: The (source, target) activity pairs to evaluate.

    Returns:
        DataFrame with columns (trace_id, source_act, target_act, gap_sec).
    """
    sources = sorted({p[0] for p in candidate_pairs})
    targets = sorted({p[1] for p in candidate_pairs})

    src_df = events_df.filter(F.col("activity").isin(sources)).select(
        "trace_id",
        F.col("activity").alias("source_act"),
        F.col("position").alias("source_pos"),
        F.col("start_timestamp").alias("source_ts"),
    )
    tgt_df = events_df.filter(F.col("activity").isin(targets)).select(
        "trace_id",
        F.col("activity").alias("target_act"),
        F.col("position").alias("target_pos"),
        F.col("start_timestamp").alias("target_ts"),
    )
    pairs_df = events_df.sparkSession.createDataFrame(
        [(s, t) for s, t in candidate_pairs], ["source_act", "target_act"]
    )

    joined = (
        src_df
        .join(F.broadcast(pairs_df), on="source_act")
        .join(tgt_df, on=["trace_id", "target_act"])
        .filter(F.col("target_pos") > F.col("source_pos"))
        .withColumn(
            "gap_sec",
            F.col("target_ts").cast("double") - F.col("source_ts").cast("double"),
        )
    )

    return joined.groupBy("trace_id", "source_act", "target_act").agg(
        F.min("gap_sec").alias("gap_sec")
    )


def compute_temporal_deviations(
    events_df: DataFrame,
    trace_labels: DataFrame,
    trace_count: int,
    activity_pairs: Optional[list] = None,
    max_auto_pairs: int = 50,
    min_group_size: int = 5,
    top_k_per_pair: Optional[int] = None,
) -> DataFrame:
    """Discover duration-based rules that discriminate between two groups of traces.

    Each rule has the form "gap(source -> target) <= threshold_sec". The candidate
    thresholds of each pair are the deciles of its gap distribution.

    Args:
        events_df: Sequence table DataFrame with columns activity, trace_id, position,
            start_timestamp and attributes.
        trace_labels: DataFrame with columns (trace_id, label), where label is 0 or 1;
            see ``trace_labels.resolve_trace_labels``.
        trace_count: Total number of distinct traces, used to derive the candidate pairs
            when ``activity_pairs`` is not given.
        activity_pairs: Optional explicit list of [source, target] pairs to evaluate. If
            ``None``, the ``max_auto_pairs`` most frequent directly-follows pairs are used.
        max_auto_pairs: Maximum number of automatically derived candidate pairs.
        min_group_size: Minimum value of ``count_1 + count_0`` for a (pair, threshold)
            result to be kept; it has the same role as ``min_group_size`` in
            ``attribute_deviations.py``.
        top_k_per_pair: Number of thresholds with the highest ``|balance|`` to keep per
            (source, target) pair; ``None`` keeps all decile thresholds.

    Returns:
        DataFrame with columns source, target, threshold_sec, count_1, count_0, balance,
        confidence_1, confidence_0, support_1, support_0, support, direction and rule,
        ordered by ``|balance|`` in descending order. The statistics use the same
        formulas as ``ngrams.discover_ngrams``, with the condition "the n-gram occurs"
        replaced by "gap <= threshold":

          balance      = (count_1/total_1) - (count_0/total_0)        in [-1, 1]
          confidence_1 = count_1 / (count_1 + count_0)                 P(label_1 | gap<=t)
          confidence_0 = count_0 / (count_1 + count_0)                 P(label_0 | gap<=t)
          support_1    = count_1 / total_1
          support_0    = count_0 / total_0
          support      = (count_1 + count_0) / (total_1 + total_0)

        If a label has no traces, its total is taken as 1 to avoid division by zero.
    """
    candidate_pairs = _resolve_candidate_pairs(events_df, trace_count, activity_pairs, max_auto_pairs)
    if not candidate_pairs:
        return events_df.sparkSession.createDataFrame([], schema=(
            "source string, target string, threshold_sec double, count_1 long, count_0 long, "
            "balance double, confidence_1 double, confidence_0 double, support_1 double, "
            "support_0 double, support double, direction string, rule string"
        ))

    gaps = _compute_gaps(events_df, candidate_pairs).join(trace_labels, on="trace_id")

    label_counts = {r["label"]: r["total"] for r in trace_labels.groupBy("label").agg(F.count("trace_id").alias("total")).collect()}
    total_1 = label_counts.get(1, 0) or 1
    total_0 = label_counts.get(0, 0) or 1

    deciles = (
        gaps.groupBy("source_act", "target_act")
        .agg(F.percentile_approx("gap_sec", _DECILES).alias("thresholds"))
    )
    candidates = (
        deciles
        .withColumn("threshold_sec", F.explode("thresholds"))
        .select("source_act", "target_act", "threshold_sec")
        .distinct()
    )

    below = (
        gaps.join(F.broadcast(candidates), on=["source_act", "target_act"])
        .filter(F.col("gap_sec") <= F.col("threshold_sec"))
    )
    counts = below.groupBy("source_act", "target_act", "threshold_sec").agg(
        F.countDistinct(F.when(F.col("label") == 1, F.col("trace_id"))).alias("count_1"),
        F.countDistinct(F.when(F.col("label") == 0, F.col("trace_id"))).alias("count_0"),
    )

    result = (
        counts
        .withColumn("balance", F.col("count_1") / F.lit(total_1) - F.col("count_0") / F.lit(total_0))
        .withColumn("confidence_1", F.col("count_1") / (F.col("count_1") + F.col("count_0")))
        .withColumn("confidence_0", F.col("count_0") / (F.col("count_1") + F.col("count_0")))
        .withColumn("support_1", F.col("count_1") / F.lit(total_1))
        .withColumn("support_0", F.col("count_0") / F.lit(total_0))
        .withColumn("support", (F.col("count_1") + F.col("count_0")) / F.lit(total_1 + total_0))
        .withColumn(
            "direction",
            F.when(F.col("balance") > 0, F.lit("label_1"))
             .when(F.col("balance") < 0, F.lit("label_0"))
             .otherwise(F.lit("neutral")),
        )
        .filter((F.col("count_1") + F.col("count_0")) >= min_group_size)
        .withColumn(
            "rule",
            F.concat(
                F.lit("gap("), F.col("source_act"), F.lit(" -> "), F.col("target_act"),
                F.lit(") <= "), F.col("threshold_sec").cast("int"), F.lit("s"),
            ),
        )
        .withColumnRenamed("source_act", "source")
        .withColumnRenamed("target_act", "target")
    )

    if top_k_per_pair is not None:
        w = Window.partitionBy("source", "target").orderBy(F.abs(F.col("balance")).desc())
        result = (
            result
            .withColumn("_rank", F.row_number().over(w))
            .filter(F.col("_rank") <= top_k_per_pair)
            .drop("_rank")
        )

    # The window function repartitions the rows, so the result is sorted only after it.
    return result.orderBy(F.abs(F.col("balance")).desc())
