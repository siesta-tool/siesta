"""
Scoring of mined constraints.

Computes the support, confidence and interest of the constraints discovered by the miners,
applies the optional branching stage, and filters the constraints by the configured thresholds.
"""
from typing import Any, Dict

from pyspark.sql import DataFrame, functions as F

from siesta.modules.mining.branching import apply_branching


def score_constraints(constraints_df: DataFrame, trace_count: int, activity_counts: DataFrame,
                      config: Dict[str, Any]) -> DataFrame:
    """Aggregate, score and filter mined constraints.

    Args:
        constraints_df: The mined constraints, one row per trace, following the
            ``ConstraintEntry`` schema (template, source, target, occurrences, trace_id) with an
            additional ``category`` column.
        trace_count: The number of traces in the log.
        activity_counts: The number of traces containing each activity, with the columns
            ``activity`` and ``activity_trace_count``.
        config: The mining configuration (thresholds, branching options and
            ``include_trace_lists``).

    Returns:
        The constraints that satisfy the thresholds, with all columns cast to strings for
        CSV output.
    """
    # Aggregate trace_ids for the same (template, source, target, occurrences) tuples
    # Handle pre-aggregated constraints (support-only negation mode) separately
    has_precomputed = "_support_count" in constraints_df.columns

    if has_precomputed:
        precomputed = constraints_df.filter(F.col("_support_count").isNotNull())
        trace_level = constraints_df.filter(F.col("_support_count").isNull()).drop("_support_count")
    else:
        trace_level = constraints_df
        precomputed = None

    grouped_constraints = trace_level.groupBy(
        "category", "template", "source", "target", "occurrences"
    ).agg(
        F.collect_list("trace_id").alias("trace_ids")
    )

    # Track the actual match count separately from trace_ids, since precomputed
    # negation rows have no trace_id list (only an aggregate support count).
    grouped_constraints = grouped_constraints.withColumn(
        "match_count", F.size(F.col("trace_ids"))
    )

    # Optional branching stage: merge singular constraints that share a fixed
    # activity into a single branched constraint over the variable activity
    # side, under the configured logical policy. Pair constraints (ordered,
    # unordered) branch over the selected source/target side; existential
    # extends the activity per occurrence count; positional extends the
    # activity (OR/XOR only); negations are never branched. Merged singulars
    # are replaced by their branched constraint; unmerged singulars pass
    # through. Branched rows carry a multi-activity source/target ("A|B|C")
    # and report support only. When branching is off, every row is flagged
    # not-branched.
    branching_type = config.get("branching_type", "none")
    if branching_type in ("source", "target"):
        grouped_constraints = apply_branching(
            grouped_constraints,
            branching_type=branching_type,
            branching_policy=config.get("branching_policy", "or"),
            branching_approach=config.get("branching_approach", "auto"),
            branching_bound=int(config.get("branching_bound", 0)),
            trace_count=trace_count,
            support_threshold=config.get("support_threshold", 0.0),
            include_trace_lists=config.get("include_trace_lists", False),
        )
    else:
        grouped_constraints = grouped_constraints.withColumn("is_branched", F.lit(False))

    # Calculate support: len(trace_ids) / trace_count
    grouped_constraints = grouped_constraints.withColumn(
        "support",
        (F.col("match_count") / F.lit(trace_count))
    )

    if precomputed is not None:
        grouped_pre = precomputed.select(
            F.col("category"), F.col("template"), F.col("source"),
            F.col("target"), F.col("occurrences"),
            (F.col("_support_count") / F.lit(trace_count)).alias("support"),
            F.array().cast("array<string>").alias("trace_ids"),
            F.col("_support_count").alias("match_count"),
            F.lit(False).alias("is_branched"),
        )
        grouped_constraints = grouped_constraints.unionByName(grouped_pre)

    grouped_constraints = grouped_constraints.filter(F.col("support") >= config.get("support_threshold", 0.0))

    # Calculate confidence:
    #   for ordered: #traces_ab / #traces_a                          (P(target|source))
    #   for unordered: #traces_ab / sqrt(#traces_a * #traces_b)      (geometric mean of both directed confidences)
    #   for negation: match_count is the *complement* of coexistence (N - #traces_ab), so the
    #     coexistence count must be recovered as N - match_count before reusing the directed
    #     formulas, applied to the negated events P(not target|source) and P(not source|target).
    grouped_constraints = grouped_constraints.join(
        activity_counts.withColumnRenamed("activity", "source").withColumnRenamed("activity_trace_count", "source_trace_count"),
        on="source",
        how="left"
    ).join(
        activity_counts.withColumnRenamed("activity", "target").withColumnRenamed("activity_trace_count", "target_trace_count"),
        on="target",
        how="left"
    )

    coexist_count = F.lit(trace_count) - F.col("match_count")
    negation_confidence = F.sqrt(
        ((F.col("source_trace_count") - coexist_count) / F.col("source_trace_count"))
        * ((F.col("target_trace_count") - coexist_count) / F.col("target_trace_count"))
    )

    # Branched constraints combine multiple activities on one side, so the
    # single-activity confidence/interest formulas do not apply: they report
    # support only, with confidence/interest left null.
    grouped_constraints = grouped_constraints.withColumn(
        "confidence",
        F.when(
            F.col("is_branched"), F.lit(None)
        ).when(
            F.col("category") == "unordered",
            F.col("match_count") / F.sqrt(F.col("source_trace_count") * F.col("target_trace_count"))
        ).when(
            F.col("category") == "negation",
            negation_confidence
        ).when(
            (F.col("category") == "ordered") | (F.col("category") == "positional") | (F.col("category") == "existential"),
            F.col("match_count") / F.col("source_trace_count")
        )
        .otherwise(F.lit(None))
    )

    # A null confidence never satisfies `>=`; branched rows (and any other
    # null-confidence rows) must pass through rather than being dropped.
    grouped_constraints = grouped_constraints.filter(
        F.col("confidence").isNull() | (F.col("confidence") >= config.get("confidence_threshold", 0.0))
    )

    # Calculate interest = support(rule) / (expected support under independence).
    # For positive-event categories the independence baseline is P(source) * P(target).
    # For negation the mined event is "source and target do NOT coexist", whose independence
    # baseline is 1 - P(source) * P(target), not P(source) * P(target).
    independence_support = (F.col("source_trace_count") / F.lit(trace_count)) * (F.col("target_trace_count") / F.lit(trace_count))
    expected_support = F.when(F.col("category") == "negation", F.lit(1.0) - independence_support).otherwise(independence_support)
    grouped_constraints = grouped_constraints.withColumn(
        "interest",
        F.when(
            (F.col("source_trace_count") != 0) & (F.col("target_trace_count") != 0) & (expected_support != 0),
            F.col("support") / expected_support
        )
        .otherwise(F.lit(None))
    )

    # Interest is only defined for categories with a target (ordered/unordered/negation);
    # for unary categories (positional/existential) it's NULL by design, and a NULL
    # never satisfies `>=`, so those rows must pass through rather than being dropped.
    grouped_constraints = grouped_constraints.filter(
        F.col("interest").isNull() | (F.col("interest") >= config.get("interest_threshold", 0.0))
    )

    # Prepare a CSV-friendly DataFrame
    select_cols = [
        F.col("category"),
        F.col("template"),
        F.col("source"),
        F.col("target"),
        F.col("occurrences").cast("string"),
        F.col("support").cast("string"),
        F.col("confidence").cast("string"),
        F.col("interest").cast("string"),
    ]

    # Optionally include the list of trace_ids supporting each constraint, serialized as a pipe-delimited string. 
    if config.get("include_trace_lists", False):
        select_cols.append(F.concat_ws("|", F.col("trace_ids")).alias("trace_ids"))

    constraints_csv = grouped_constraints.select(*select_cols)
    return constraints_csv
