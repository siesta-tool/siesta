"""Detection of anomalous event attribute values, implemented in PySpark.

Each step scores every (event, attribute) pair in a given context and flags
the pair as a deviation when its score reaches the step's threshold. The
steps are selected through the ``steps`` parameter of
:func:`compute_attribute_deviations`:

  0  value_freq_inter     - Global rarity: inter-trace support surprise per
                            (attribute, value).
  0  value_freq_intra     - Within-trace overuse: robust z-score of the number
                            of occurrences of a value within a trace.
  1  activity_attribute   - Distribution per (activity, attribute): surprise
                            or z-score.
  2  position_conditioned - Distribution per (activity, relative position
                            bucket, attribute): surprise or z-score.
  3  ngram_context        - Distribution per (n-gram of activities ending at
                            the event, attribute): surprise or z-score.
  4  value_transition     - Rarity of the (previous -> current) value
                            transition; intended for categorical attributes.

Categorical attributes are scored by Laplace-smoothed surprise (-log2 of the
smoothed relative frequency); numeric attributes are scored by the robust,
MAD-based z-score. Attribute keys that contain the whole word time, timestamp
or date are excluded automatically. Attribute values are stored as strings;
an attribute key is treated as numeric when at least 90% of its values can be
cast to double.
"""
from __future__ import annotations

import logging
from functools import reduce
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Step Name Constants
# ---------------------------------------------------------------------------

STEP_FREQ_INTER    = "value_freq_inter"
STEP_FREQ_INTRA    = "value_freq_intra"
STEP_ACTIVITY_ATTR = "activity_attribute"
STEP_POSITION      = "position_conditioned"
STEP_NGRAM         = "ngram_context"
STEP_TRANSITION    = "value_transition"

_STEP_TO_NAMES: Dict[int, List[str]] = {
    0: [STEP_FREQ_INTER, STEP_FREQ_INTRA],
    1: [STEP_ACTIVITY_ATTR],
    2: [STEP_POSITION],
    3: [STEP_NGRAM],
    4: [STEP_TRANSITION],
}

ALL_STEPS: List[int] = list(_STEP_TO_NAMES.keys())

# ---------------------------------------------------------------------------
# Low-level Helpers
# ---------------------------------------------------------------------------

# Attribute keys whose names denote a timestamp: "time" as a whole word (e.g. the XES key
# "time:timestamp"), and "timestamp", "datetime" or "date" as a name component, where
# underscores, other punctuation and camel case separate components (e.g. "timestamp_end",
# "start_date", "createdDate"). A component "time" alone is not sufficient, because keys such
# as "waiting_time" usually hold durations; keys of that form whose values are timestamps are
# detected by value instead.
# Case-insensitivity is scoped with (?i:...), because a bare (?i) would also apply to the
# camel-case alternative, which must remain case-sensitive.
_TIMESTAMP_KEY = (
    r"(?i:\btime\b)"
    r"|(?i:(^|[^a-z0-9])(timestamp|datetime|date)([^a-z0-9]|$))"
    r"|[a-z0-9](Timestamp|DateTime|Datetime|Date)([^a-z]|$)"
)


def _explode_attrs(events_df: DataFrame, excluded_keys: Optional[List[str]]) -> DataFrame:
    """Explode the attributes map into one row per (event, attribute).

    The result has the columns ``trace_id``, ``position``, ``activity``,
    ``attr_key`` and ``attr_value``. Null keys and values are dropped, as are
    the keys listed in ``excluded_keys`` and the keys whose names denote a
    timestamp (see ``_TIMESTAMP_KEY``). Keys whose values are timestamps are
    removed separately by ``_detect_timestamp_keys``.
    """
    result = (
        events_df
        .select(
            "trace_id", "position", "activity",
            F.explode_outer("attributes").alias("attr_key", "attr_value"),
        )
        .filter(F.col("attr_key").isNotNull() & F.col("attr_value").isNotNull())
        .filter(~F.col("attr_key").rlike(_TIMESTAMP_KEY))
    )
    if excluded_keys:
        result = result.filter(~F.col("attr_key").isin(excluded_keys))
    return result


def _detect_timestamp_keys(exploded: DataFrame) -> List[str]:
    """Return the attribute keys for which at least 90% of the values are timestamps.

    A value counts as a timestamp if it casts to a timestamp but not to a number; values such
    as "2024", which Spark also casts to a timestamp, therefore count as numeric.
    """
    is_timestamp = F.expr("try_cast(attr_value as timestamp)").isNotNull() \
        & F.expr("try_cast(attr_value as double)").isNull()
    rows = (
        exploded
        .groupBy("attr_key")
        .agg((F.sum(is_timestamp.cast("integer")) / F.count("*")).alias("_frac"))
        .filter(F.col("_frac") >= 0.9)
        .select("attr_key")
        .collect()
    )
    return [r.attr_key for r in rows]


def _detect_numeric_keys(exploded: DataFrame) -> List[str]:
    """Return the attribute keys for which at least 90% of the values cast to double."""
    rows = (
        exploded
        .withColumn("_n", F.expr("try_cast(attr_value as double)").isNotNull().cast("integer"))
        .groupBy("attr_key")
        .agg((F.sum("_n") / F.count("*")).alias("_frac"))
        .filter(F.col("_frac") >= 0.9)
        .select("attr_key")
        .collect()
    )
    return [r.attr_key for r in rows]


def _dev_record(df: DataFrame, step: str, ctx_expr: Any, threshold: float) -> DataFrame:
    """Project a scored DataFrame onto the standard deviation record schema.

    The record contains the event and attribute identifiers, the step name,
    a context string, the score, the threshold and the boolean
    ``is_deviation`` (score >= threshold).

    Args:
        df: DataFrame with the event and attribute columns and ``score``.
        step: Name of the step that produced the scores.
        ctx_expr: Spark Column expression that becomes the ``context`` field.
        threshold: Score at or above which a record is a deviation.

    Returns:
        The projected DataFrame.
    """
    return df.select(
        F.col("trace_id"),
        F.col("position"),
        F.col("activity"),
        F.col("attr_key"),
        F.col("attr_value"),
        F.lit(step).alias("step"),
        ctx_expr.cast("string").alias("context"),
        F.col("score").cast("double"),
        F.lit(float(threshold)).alias("threshold"),
        (F.col("score").cast("double") >= float(threshold)).alias("is_deviation"),
    )


def _score_cat(
    df: DataFrame,
    group_cols: List[str],
    threshold: float,
    step: str,
    ctx_expr: Any,
    alpha: float,
) -> DataFrame:
    """Score categorical values by Laplace-smoothed surprise within each group.

    For every (group_cols, attr_key) group, the score of a value is
    ``-log2((count + alpha) / (total + alpha * (vocabulary + 1)))``, where
    ``vocabulary`` is the number of distinct values in the group; the extra
    vocabulary slot reserves probability mass for unseen values.
    """
    cnt = df.groupBy(*group_cols, "attr_key", "attr_value").agg(
        F.count("*").alias("_cnt")
    )
    stats = df.groupBy(*group_cols, "attr_key").agg(
        F.count("*").alias("_total"),
        F.countDistinct("attr_value").alias("_vocab"),
    )
    scored = (
        cnt.join(F.broadcast(stats), group_cols + ["attr_key"])
        .withColumn(
            "score",
            -F.log2(
                (F.col("_cnt") + alpha)
                / (F.col("_total") + alpha * (F.col("_vocab") + 1))
            ),
        )
        .select(*group_cols, "attr_key", "attr_value", "score")
    )
    return _dev_record(df.join(scored, group_cols + ["attr_key", "attr_value"]), step, ctx_expr, threshold)


def _score_num(
    df: DataFrame,
    group_cols: List[str],
    threshold: float,
    step: str,
    ctx_expr: Any,
) -> DataFrame:
    """Score numeric values by the robust, MAD-based z-score within each group.

    For every (group_cols, attr_key) group, the score of a value v is
    ``|0.6745 * (v - median) / MAD|``, where MAD is the median absolute
    deviation; the score is 0 when MAD is 0. Medians are approximate
    (``percentile_approx``). Values that cannot be parsed as double are
    ignored.
    """
    # try_cast is safe under ANSI mode: malformed values become NULL instead of raising an error.
    num = df.withColumn("_v", F.expr("try_cast(attr_value as double)")).filter(F.col("_v").isNotNull())

    med = num.groupBy(*group_cols, "attr_key").agg(
        F.percentile_approx("_v", 0.5).alias("_med")
    )
    with_med = (
        num.join(F.broadcast(med), group_cols + ["attr_key"])
        .withColumn("_ad", F.abs(F.col("_v") - F.col("_med")))
    )
    mad = with_med.groupBy(*group_cols, "attr_key").agg(
        F.percentile_approx("_ad", 0.5).alias("_mad")
    )
    scored = (
        with_med.join(F.broadcast(mad), group_cols + ["attr_key"])
        .withColumn(
            "score",
            F.when(F.col("_mad") == 0, F.lit(0.0)).otherwise(
                F.abs(F.lit(0.6745) * (F.col("_v") - F.col("_med")) / F.col("_mad"))
            ),
        )
    )
    return _dev_record(scored, step, ctx_expr, threshold)


def _add_bucket_col(events_df: DataFrame, n_buckets: int) -> DataFrame:
    """Assign each event to an equal-width bucket of its relative position in the trace.

    The relative position is ``position / max_position`` within the trace (0
    for single-event traces), and the bucket is
    ``min(floor(relative * n_buckets), n_buckets - 1)``.

    Returns:
        DataFrame with the columns ``trace_id``, ``position`` and ``_bucket``.
    """
    w = Window.partitionBy("trace_id")
    return (
        events_df.select("trace_id", "position")
        .withColumn("_mxp", F.max("position").over(w))
        .withColumn(
            "_rel",
            F.when(F.col("_mxp") == 0, F.lit(0.0))
             .otherwise(F.col("position").cast("double") / F.col("_mxp").cast("double")),
        )
        .withColumn(
            "_bucket",
            F.least(
                F.floor(F.col("_rel") * n_buckets).cast("integer"),
                F.lit(n_buckets - 1),
            ),
        )
        .select("trace_id", "position", "_bucket")
    )


def _add_ngram_col(events_df: DataFrame, n: int) -> DataFrame:
    """Attach to each event the n-gram of the n activities ending at that event.

    Activities are joined by ``"->"``. The n-gram is null for the first
    n - 1 events of a trace; for ``n <= 1`` it is the activity itself.

    Returns:
        DataFrame with the columns ``trace_id``, ``position`` and ``_ngram``.
    """
    if n <= 1:
        return events_df.select("trace_id", "position", F.col("activity").alias("_ngram"))

    w = Window.partitionBy("trace_id").orderBy("position")
    df = events_df.select("trace_id", "position", "activity")
    lag_cols: List[str] = []
    for i in range(n - 1, 0, -1):
        c = f"_lag_{i}"
        df = df.withColumn(c, F.lag("activity", i).over(w))
        lag_cols.append(c)

    all_valid = reduce(lambda a, b: a & b, [F.col(c).isNotNull() for c in lag_cols])
    df = df.withColumn(
        "_ngram",
        F.when(all_valid, F.concat_ws("->", *[F.col(c) for c in lag_cols], F.col("activity"))),
    )
    return df.select("trace_id", "position", "_ngram")


# ---------------------------------------------------------------------------
# Step Implementations
# ---------------------------------------------------------------------------

def _step0a(exploded: DataFrame, total_traces: int, threshold: float, alpha: float) -> DataFrame:
    """Score each value by its inter-trace support surprise (step 0, value_freq_inter).

    The score is ``-log2(n_traces_with_value / total_traces)``, with the
    support clamped below at 1e-9. The ``alpha`` argument is accepted for
    signature uniformity but is not used.
    """
    support = (
        exploded.groupBy("attr_key", "attr_value")
        .agg(
            (F.countDistinct("trace_id") / F.lit(float(max(total_traces, 1)))).alias("_sup")
        )
        .withColumn("score", -F.log2(F.greatest(F.col("_sup").cast("double"), F.lit(1e-9))))
        .select("attr_key", "attr_value", "score")
    )
    result = exploded.join(F.broadcast(support), ["attr_key", "attr_value"])
    return _dev_record(result, STEP_FREQ_INTER, F.lit("inter_trace_support"), threshold)


def _step0b(exploded: DataFrame, threshold: float) -> DataFrame:
    """Score each value by the robust z-score of its per-trace count (step 0, value_freq_intra).

    The number of occurrences of a value in a trace is compared with the
    median count of the same (attribute, value) over the traces in which it
    occurs, using the same MAD-based z-score as :func:`_score_num`.
    """
    intra = (
        exploded.groupBy("trace_id", "attr_key", "attr_value")
        .agg(F.count("*").alias("_cnt"))
    )
    med = intra.groupBy("attr_key", "attr_value").agg(
        F.percentile_approx("_cnt", 0.5).alias("_med")
    )
    with_med = (
        intra.join(F.broadcast(med), ["attr_key", "attr_value"])
        .withColumn("_ad", F.abs(F.col("_cnt") - F.col("_med")))
    )
    mad = with_med.groupBy("attr_key", "attr_value").agg(
        F.percentile_approx("_ad", 0.5).alias("_mad")
    )
    scored = (
        with_med.join(F.broadcast(mad), ["attr_key", "attr_value"])
        .withColumn(
            "_z",
            F.when(F.col("_mad") == 0, F.lit(0.0)).otherwise(
                F.abs(F.lit(0.6745) * (F.col("_cnt") - F.col("_med")) / F.col("_mad"))
            ),
        )
        .select("trace_id", "attr_key", "attr_value", F.col("_z").alias("score"))
    )
    result = exploded.join(F.broadcast(scored), ["trace_id", "attr_key", "attr_value"])
    return _dev_record(result, STEP_FREQ_INTRA, F.lit("intra_trace_count"), threshold)


def _step1(
    cat_exp: DataFrame, num_exp: DataFrame,
    s_thr: float, z_thr: float, alpha: float,
) -> DataFrame:
    """Score attribute values against their distribution per activity (step 1)."""
    parts = [
        _score_cat(cat_exp, ["activity"], s_thr, STEP_ACTIVITY_ATTR, F.col("activity"), alpha),
        _score_num(num_exp, ["activity"], z_thr, STEP_ACTIVITY_ATTR, F.col("activity")),
    ]
    return parts[0].unionByName(parts[1])


def _step2(
    cat_exp: DataFrame, num_exp: DataFrame,
    n_buckets: int, s_thr: float, z_thr: float, alpha: float,
    events_df: DataFrame,
) -> DataFrame:
    """Score attribute values against their distribution per activity and position bucket (step 2)."""
    buckets = _add_bucket_col(events_df, n_buckets)
    ctx = F.concat_ws("|", F.concat(F.lit("act="), F.col("activity")),
                      F.concat(F.lit("bucket="), F.col("_bucket").cast("string")))

    cat_b = cat_exp.join(buckets, ["trace_id", "position"])
    num_b = num_exp.join(buckets, ["trace_id", "position"])

    return _score_cat(cat_b, ["activity", "_bucket"], s_thr, STEP_POSITION, ctx, alpha) \
        .unionByName(_score_num(num_b, ["activity", "_bucket"], z_thr, STEP_POSITION, ctx))


def _step3(
    cat_exp: DataFrame, num_exp: DataFrame,
    n: int, min_grp: int, s_thr: float, z_thr: float, alpha: float,
    events_df: DataFrame,
) -> DataFrame:
    """Score attribute values against their distribution per preceding n-gram (step 3).

    Events without a complete n-gram are skipped, as are (n-gram, attribute)
    groups with fewer than ``min_grp`` rows.
    """
    ngrams = _add_ngram_col(events_df, n)

    cat_ng = cat_exp.join(ngrams, ["trace_id", "position"]).filter(F.col("_ngram").isNotNull())
    num_ng = num_exp.join(ngrams, ["trace_id", "position"]).filter(F.col("_ngram").isNotNull())

    # Small (n-gram, attribute) groups yield unreliable distributions and are discarded.
    valid_ng_cat = (
        cat_ng.groupBy("_ngram", "attr_key").agg(F.count("*").alias("_gc"))
        .filter(F.col("_gc") >= min_grp).select("_ngram", "attr_key")
    )
    valid_ng_num = (
        num_ng.groupBy("_ngram", "attr_key").agg(F.count("*").alias("_gc"))
        .filter(F.col("_gc") >= min_grp).select("_ngram", "attr_key")
    )

    cat_valid = cat_ng.join(F.broadcast(valid_ng_cat), ["_ngram", "attr_key"])
    num_valid = num_ng.join(F.broadcast(valid_ng_num), ["_ngram", "attr_key"])

    return _score_cat(cat_valid, ["_ngram"], s_thr, STEP_NGRAM, F.col("_ngram"), alpha) \
        .unionByName(_score_num(num_valid, ["_ngram"], z_thr, STEP_NGRAM, F.col("_ngram")))


def _step4(
    cat_exp: DataFrame, min_grp: int, s_thr: float, alpha: float,
) -> DataFrame:
    """Score the rarity of consecutive value transitions within traces (step 4).

    For each attribute, the transition from the previous value of the same
    attribute in the trace to the current value is scored by Laplace-smoothed
    surprise, as in :func:`_score_cat`. Attributes with fewer than
    ``min_grp`` transitions in total are skipped. The record context is the
    previous value.
    """
    w = Window.partitionBy("trace_id", "attr_key").orderBy("position")
    trans = (
        cat_exp
        .withColumn("_prev", F.lag("attr_value", 1).over(w))
        .filter(F.col("_prev").isNotNull())
        .withColumn("_trans", F.concat_ws("->", F.col("_prev"), F.col("attr_value")))
    )
    # Attributes with too few transitions yield unreliable frequencies and are discarded.
    valid_keys = (
        trans.groupBy("attr_key").agg(F.count("*").alias("_n"))
        .filter(F.col("_n") >= min_grp).select("attr_key")
    )
    trans = trans.join(F.broadcast(valid_keys), "attr_key")

    trans_cnt = trans.groupBy("attr_key", "_trans").agg(F.count("*").alias("_cnt"))
    trans_stats = trans.groupBy("attr_key").agg(
        F.count("*").alias("_total"),
        F.countDistinct("_trans").alias("_vocab"),
    )
    scored = (
        trans_cnt.join(F.broadcast(trans_stats), "attr_key")
        .withColumn(
            "score",
            -F.log2(
                (F.col("_cnt") + alpha)
                / (F.col("_total") + alpha * (F.col("_vocab") + 1))
            ),
        )
        .select("attr_key", "_trans", "score")
    )
    result = trans.join(scored, ["attr_key", "_trans"])
    return _dev_record(result, STEP_TRANSITION, F.col("_prev"), s_thr)


# ---------------------------------------------------------------------------
# Output Assembly
# ---------------------------------------------------------------------------

def _assemble(
    flagged_df: DataFrame,
    exploded: DataFrame,
    total_traces: int,
    support_threshold: Optional[float],
    filter_out: bool,
) -> List[Dict[str, Any]]:
    """Collect the flagged rows and merge them into one summary record per event attribute.

    Each flagged row is enriched with ``inter_trace_support`` (fraction of
    traces containing the value) and ``intra_trace_support`` (fraction of the
    events of the same activity in the same trace whose value for the
    attribute equals this value). If ``support_threshold`` is set, rows are
    kept when ``inter_trace_support <= support_threshold`` if ``filter_out``
    is true (common values are removed), and when
    ``inter_trace_support >= support_threshold`` otherwise.

    Returns:
        One record per (trace_id, position, activity, attribute, value)
        listing the steps that flagged it and the maximum score per step.
    """
    support = (
        exploded.groupBy("attr_key", "attr_value")
        .agg(
            (F.countDistinct("trace_id") / F.lit(float(max(total_traces, 1))))
            .alias("inter_trace_support")
        )
    )
    # Relative frequency of a value among the events of the same activity in the same trace.
    intra_base = (
        exploded.groupBy("trace_id", "activity", "attr_key")
        .agg(F.count("*").alias("_intra_total"))
    )
    intra_val = (
        exploded.groupBy("trace_id", "activity", "attr_key", "attr_value")
        .agg(F.count("*").alias("_intra_cnt"))
    )
    intra_support = (
        intra_val.join(
            F.broadcast(intra_base),
            ["trace_id", "activity", "attr_key"],
        )
        .withColumn(
            "intra_trace_support",
            (F.col("_intra_cnt").cast("double") / F.greatest(F.col("_intra_total").cast("double"), F.lit(1.0))),
        )
        .select("trace_id", "activity", "attr_key", "attr_value", "intra_trace_support")
    )

    df = (
        flagged_df
        .join(F.broadcast(support), ["attr_key", "attr_value"])
        .join(F.broadcast(intra_support), ["trace_id", "activity", "attr_key", "attr_value"])
    )

    if support_threshold is not None:
        cond = (
            F.col("inter_trace_support") <= support_threshold
            if filter_out
            else F.col("inter_trace_support") >= support_threshold
        )
        df = df.filter(cond)

    rows = df.collect()
    if not rows:
        return []

    # Merge the rows of different steps into one record per (trace_id, position, activity, attr_key, attr_value).
    summary: Dict[tuple, Dict[str, Any]] = {}
    for r in rows:
        key = (r.trace_id, r.position, r.activity, r.attr_key, r.attr_value)
        if key not in summary:
            summary[key] = {
                "inter_trace_support": round(float(r.inter_trace_support), 4),
                "intra_trace_support": round(float(r.intra_trace_support), 4),
                "flagged_by": set(),
                "scores": {},
            }
        d = summary[key]
        d["flagged_by"].add(r.step)
        d["scores"][r.step] = round(max(d["scores"].get(r.step, 0.0), float(r.score)), 4)

    return [
        {
            "trace_id": k[0],
            "position": int(k[1]),
            "activity": k[2],
            "attribute": k[3],
            "value": str(k[4]),
            "inter_trace_support": v["inter_trace_support"],
            "intra_trace_support": v["intra_trace_support"],
            "flagged_by": sorted(v["flagged_by"]),
            "scores": v["scores"],
        }
        for k, v in summary.items()
    ]


# ---------------------------------------------------------------------------
# HTML Report
# ---------------------------------------------------------------------------

_STEP_LABELS = {
    STEP_FREQ_INTER:    "Step 0a - Inter-trace rarity",
    STEP_FREQ_INTRA:    "Step 0b - Intra-trace count",
    STEP_ACTIVITY_ATTR: "Step 1 - Activity × Attribute",
    STEP_POSITION:      "Step 2 - Position-conditioned",
    STEP_NGRAM:         "Step 3 - N-gram context",
    STEP_TRANSITION:    "Step 4 - Value transitions",
}

_STEP_TIPS = {
    STEP_FREQ_INTER:    "Score = −log₂(fraction of traces containing this value). High = globally rare.",
    STEP_FREQ_INTRA:    "Robust z-score of how many times the value appears within one trace vs. typically.",
    STEP_ACTIVITY_ATTR: "Laplace-surprise (categorical) or MAD z-score (numeric) per (activity, attribute) pair.",
    STEP_POSITION:      "Same as Step 1 but conditioned on the relative position bucket within the trace.",
    STEP_NGRAM:         "Same as Step 1 but conditioned on the n-gram of activities ending at this event.",
    STEP_TRANSITION:    "Surprise of the (prev_value->curr_value) transition for categorical attributes.",
}


def render_html(records: List[Dict[str, Any]], log_name: str, active_steps: List[str]) -> str:
    """Render an interactive HTML deviation report from the summary records.

    Args:
        records: Summary records as returned by
            :func:`compute_attribute_deviations`.
        log_name: Name of the event log, shown in the title.
        active_steps: Names of the steps that were executed; one score column
            is shown per step.

    Returns:
        The complete HTML document as a string.
    """
    import json as _json

    step_cols   = [s for s in _STEP_LABELS if s in active_steps]
    disp_cols   = ["trace_id", "position", "activity", "attribute", "value",
                   "inter_trace_support", "intra_trace_support"] + step_cols

    rows_data = []
    for rec in records:
        r: Dict[str, Any] = {
            "trace_id": rec["trace_id"], "position": rec["position"],
            "activity": rec["activity"], "attribute": rec["attribute"],
            "value": rec["value"],
            "inter_trace_support": rec.get("inter_trace_support"),
            "intra_trace_support": rec.get("intra_trace_support"),
        }
        for sc in step_cols:
            r[sc] = rec["scores"].get(sc)
        rows_data.append(r)

    all_scores  = [r[s] for r in rows_data for s in step_cols if r.get(s) is not None]
    min_s       = round(min(all_scores, default=3.0), 1)
    max_s       = round(max(all_scores, default=10.0), 1)
    slider_max  = round(max(max_s + 1.0, 10.0), 1)

    n_rec    = len(records)
    n_traces = len({r["trace_id"] for r in records})
    n_attrs  = len({r["attribute"] for r in records})

    col_tips = {
        "trace_id": "Unique process instance identifier.",
        "position": "0-based event index within the trace.",
        "activity": "Activity type of the event.",
        "attribute": "Attribute whose value was flagged.",
        "value": "Actual attribute value at this event.",
        "inter_trace_support": "Fraction of traces containing this value [0-1]. Lower = rarer.",
        "intra_trace_support": "Within this trace and activity, fraction of events with this attribute key that take this value [0-1]. Higher = more frequent in local activity context.",
        **_STEP_TIPS,
    }

    data_j  = _json.dumps(rows_data, ensure_ascii=False)
    scols_j = _json.dumps(step_cols)
    dcols_j = _json.dumps(disp_cols)
    labs_j  = _json.dumps(_STEP_LABELS)
    tips_j  = _json.dumps(col_tips)

    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>Attribute Deviations - {log_name}</title>
<style>
*,*::before,*::after{{box-sizing:border-box}}
body{{font-family:sans-serif;padding:20px;background:#f7f8fc;color:#222;margin:0}}
.banner{{background:#1a1a2e;color:#fff;padding:14px 20px;border-radius:8px;margin-bottom:14px}}
.banner h2{{margin:0 0 10px;font-size:18px}}
.stats{{font-size:13px;display:flex;flex-wrap:wrap;gap:4px 0;align-items:center}}
.stats .sep{{margin:0 10px;opacity:.4}}
.ctrl-bar{{background:#fff;border:1px solid #e0e4ef;border-radius:8px;padding:14px 18px;
  margin-bottom:12px;display:flex;flex-wrap:wrap;gap:18px;align-items:flex-end}}
.ctrl{{display:flex;flex-direction:column;gap:5px}}
.ctrl>label{{font-size:12px;font-weight:600;color:#555}}
.ctrl input[type=range]{{width:220px;accent-color:#1a1a2e;cursor:pointer}}
.ctrl input[type=text]{{padding:5px 10px;border:1px solid #ccc;border-radius:5px;font-size:13px;width:220px}}
.ctrl input[type=text]:focus{{outline:none;border-color:#1a1a2e}}
.step-group{{display:flex;flex-wrap:wrap;gap:6px}}
.slbl{{display:flex;align-items:center;gap:5px;font-size:12px;cursor:pointer;
  background:#f0f2f8;padding:4px 10px;border-radius:12px;user-select:none}}
.slbl:hover{{background:#dde2f0}}
.slbl input{{accent-color:#1a1a2e;cursor:pointer}}
.tv{{display:inline-block;background:#1a1a2e;color:#fff;
  padding:2px 9px;border-radius:4px;font-size:13px;min-width:40px;text-align:center}}
.rc{{font-size:13px;color:#555;margin-left:auto;align-self:center}}
.rc b{{color:#1a1a2e;font-size:17px}}
.legend{{font-size:12px;color:#666;margin-bottom:10px;display:flex;gap:6px;flex-wrap:wrap}}
.legend span{{padding:3px 10px;border-radius:4px}}
.tw{{overflow-x:auto;border-radius:6px;box-shadow:0 1px 4px rgba(0,0,0,.08)}}
table{{border-collapse:collapse;width:100%;font-size:12px;background:#fff}}
th{{background:#1a1a2e;color:#fff;padding:8px 11px;text-align:left;white-space:nowrap;position:sticky;top:0;z-index:2}}
td{{padding:6px 11px;border-bottom:1px solid #eef0f5;white-space:nowrap}}
tr:hover td{{background:#e8f0fe!important}}
.sm{{background:#ffe066}}.sh{{background:#ffa500;color:#fff}}.sc{{background:#ff4c4c;color:#fff;font-weight:bold}}
.sn{{background:#f5f5f5;color:#bbb;text-align:center}}
#tt{{display:none;position:fixed;background:#1a1a2e;color:#fff;font-size:12px;line-height:1.6;
  padding:9px 13px;border-radius:6px;width:300px;white-space:normal;
  box-shadow:0 4px 16px rgba(0,0,0,.3);z-index:99999;pointer-events:none}}
.tip{{cursor:help}}
</style></head><body>
<div class="banner">
  <h2>Attribute Deviation Report - {log_name}</h2>
  <div class="stats">
    <span>Flagged records: <b>{n_rec}</b></span><span class="sep">|</span>
    <span>Affected traces: <b>{n_traces}</b></span><span class="sep">|</span>
    <span>Affected attributes: <b>{n_attrs}</b></span>
  </div>
</div>
<div class="ctrl-bar">
  <div class="ctrl">
    <label>Min score threshold &nbsp;<span class="tv" id="tv">{min_s}</span></label>
    <input type="range" id="ts" min="{min_s}" max="{slider_max}" step="0.1" value="{min_s}"
           oninput="onT(this.value)">
  </div>
  <div class="ctrl"><label>Active steps</label><div class="step-group" id="sg"></div></div>
  <div class="ctrl">
    <label>Search</label>
    <input type="text" id="sr" placeholder="trace / activity / attribute / value…" oninput="render()">
  </div>
  <div class="rc">Showing <b id="rc">0</b> rows</div>
</div>
<div class="legend">
  <span class="sm">moderate (≥ threshold)</span>
  <span class="sh">high (≥ 4.0)</span>
  <span class="sc">critical (≥ 6.0)</span>
  <span class="sn">- absent / below threshold</span>
</div>
<div class="tw"><table><thead><tr id="hd"></tr></thead><tbody id="tb"></tbody></table></div>
<div id="tt"></div>
<script>
var _tt=document.getElementById('tt');
document.addEventListener('mouseover',function(e){{
  var el=e.target.closest('.tip');if(!el){{_tt.style.display='none';return;}}
  var t=el.getAttribute('data-tip');if(!t){{_tt.style.display='none';return;}}
  _tt.textContent=t;_tt.style.display='block';pos(e);
}});
document.addEventListener('mousemove',function(e){{if(_tt.style.display==='block')pos(e);}});
document.addEventListener('mouseout',function(e){{if(!e.target.closest('.tip'))_tt.style.display='none';}});
function pos(e){{var x=e.clientX+14,y=e.clientY-10;
  if(x+310>window.innerWidth)x=e.clientX-310;
  if(y+_tt.offsetHeight>window.innerHeight)y=e.clientY-_tt.offsetHeight-10;
  _tt.style.left=x+'px';_tt.style.top=y+'px';}}
const D={data_j};const SC={scols_j};const DC={dcols_j};const SL={labs_j};const TP={tips_j};
SC.forEach(function(c){{
  var l=document.createElement('label');l.className='slbl';
  var cb=document.createElement('input');cb.type='checkbox';cb.id='cb-'+c;cb.checked=true;
  cb.addEventListener('change',render);l.appendChild(cb);
  l.appendChild(document.createTextNode(' '+(SL[c]||c)));
  document.getElementById('sg').appendChild(l);
}});
DC.forEach(function(c){{
  var th=document.createElement('th');var tip=TP[c];
  if(tip){{th.className='tip';th.setAttribute('data-tip',tip);th.textContent=c;
    var h=document.createElement('span');h.style.cssText='opacity:.5;font-size:10px;margin-left:4px';
    h.textContent='(?)';th.appendChild(h);}}else{{th.textContent=c;}}
  document.getElementById('hd').appendChild(th);
}});
function onT(v){{document.getElementById('tv').textContent=parseFloat(v).toFixed(1);render();}}
function asc(){{return SC.filter(function(c){{var cb=document.getElementById('cb-'+c);return cb&&cb.checked;}});}}
function cls(v,t){{if(v===null||v===undefined)return'sn';if(v>=6)return'sc';if(v>=4)return'sh';if(v>=t)return'sm';return'sn';}}
function esc(s){{return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}}
function render(){{
  var t=parseFloat(document.getElementById('ts').value);
  var ac=asc();var sr=document.getElementById('sr').value.toLowerCase().trim();
  var rows=[];
  D.forEach(function(row){{
    var mx=-Infinity;ac.forEach(function(c){{if(row[c]!==null&&row[c]>mx)mx=row[c];}});
    if(mx<t)return;
    if(sr){{var h=['trace_id','activity','attribute','value'].map(function(k){{return(row[k]||'').toLowerCase();}}).join(' ');if(h.indexOf(sr)===-1)return;}}
    var cells='';
    DC.forEach(function(c){{
            if(SC.indexOf(c)>=0){{var v=row[c];cells+='<td class="'+cls(v,t)+'">'+(v===null||v===undefined?'&ndash;':v.toFixed(3))+'</td>';}}
      else{{var v=row[c];cells+='<td>'+(v===null||v===undefined?'':esc(String(v)))+'</td>';}}
    }});
    rows.push('<tr>'+cells+'</tr>');
  }});
  document.getElementById('tb').innerHTML=rows.join('');
  document.getElementById('rc').textContent=rows.length;
}}
render();
</script></body></html>"""


# ---------------------------------------------------------------------------
# Public Entry Point
# ---------------------------------------------------------------------------

def compute_attribute_deviations(
    events_df: DataFrame,
    total_traces: int,
    steps: List[int],
    excluded_keys: Optional[List[str]],
    surprise_threshold: float,
    zscore_threshold: float,
    n_buckets: int,
    ngram_n: int,
    min_group_size: int,
    support_threshold: Optional[float],
    filter_out: bool,
    alpha: float = 1.0,
) -> tuple[List[Dict[str, Any]], List[str]]:
    """Run the attribute deviation pipeline on a Spark sequence table.

    Args:
        events_df: Sequence table with the columns ``trace_id``,
            ``position``, ``activity`` and ``attributes`` (a map).
        total_traces: Number of traces in the log, used to compute supports.
        steps: Step numbers to execute (0-4, see the module docstring).
        excluded_keys: Attribute keys to ignore in addition to the
            automatically excluded time-related keys.
        surprise_threshold: Deviation threshold for surprise scores
            (categorical values, inter-trace rarity and transitions).
        zscore_threshold: Deviation threshold for robust z-scores (numeric
            values and intra-trace counts).
        n_buckets: Number of relative-position buckets for step 2.
        ngram_n: Length of the activity n-gram context for step 3.
        min_group_size: Minimum group size for steps 3 and 4.
        support_threshold: Optional inter-trace support bound applied to the
            flagged records; see ``filter_out``.
        filter_out: If true, keep only records whose inter-trace support is at
            most ``support_threshold``; otherwise keep only records whose
            support is at least ``support_threshold``.
        alpha: Laplace smoothing constant for surprise scores.

    Returns:
        A tuple ``(records, active_step_names)``, where ``records`` is the list
        of deviation summary dictionaries and ``active_step_names`` lists the
        executed steps, as required by :func:`render_html`.
    """
    exploded = _explode_attrs(events_df, excluded_keys)
    exploded.cache()
    cached = exploded  # Released at the end; ``exploded`` may be filtered below.
    # Timestamps are unique per event and would be reported as deviations throughout.
    timestamp_keys = _detect_timestamp_keys(exploded)
    if timestamp_keys:
        logger.info(f"Excluding attributes whose values are timestamps: {sorted(timestamp_keys)}")
        exploded = exploded.filter(~F.col("attr_key").isin(timestamp_keys))

    numeric_keys = _detect_numeric_keys(exploded) if any(s in steps for s in [1, 2, 3]) else []

    cat_exp = exploded.filter(~F.col("attr_key").isin(numeric_keys)) if numeric_keys else exploded
    num_exp = exploded.filter(F.col("attr_key").isin(numeric_keys)) if numeric_keys else exploded.filter(F.lit(False))

    parts: List[DataFrame] = []
    active: List[str] = []

    if 0 in steps:
        logger.info("Step 0 - value frequency …")
        parts.append(_step0a(exploded, total_traces, surprise_threshold, alpha))
        parts.append(_step0b(exploded, zscore_threshold))
        active += [STEP_FREQ_INTER, STEP_FREQ_INTRA]

    if 1 in steps:
        logger.info("Step 1 - activity × attribute …")
        parts.append(_step1(cat_exp, num_exp, surprise_threshold, zscore_threshold, alpha))
        active.append(STEP_ACTIVITY_ATTR)

    if 2 in steps:
        logger.info("Step 2 - position-conditioned …")
        parts.append(_step2(cat_exp, num_exp, n_buckets, surprise_threshold, zscore_threshold, alpha, events_df))
        active.append(STEP_POSITION)

    if 3 in steps:
        logger.info("Step 3 - %d-gram context …", ngram_n)
        parts.append(_step3(cat_exp, num_exp, ngram_n, min_group_size, surprise_threshold, zscore_threshold, alpha, events_df))
        active.append(STEP_NGRAM)

    if 4 in steps:
        logger.info("Step 4 - value transitions …")
        parts.append(_step4(cat_exp, min_group_size, surprise_threshold, alpha))
        active.append(STEP_TRANSITION)

    if not parts:
        cached.unpersist()
        return [], []

    combined = reduce(lambda a, b: a.unionByName(b), parts)
    flagged  = combined.filter(F.col("is_deviation"))
    flagged.cache()

    records = _assemble(flagged, exploded, total_traces, support_threshold, filter_out)

    flagged.unpersist()
    cached.unpersist()

    logger.info("Attribute deviation pipeline complete - %d flagged records.", len(records))
    return records, active
