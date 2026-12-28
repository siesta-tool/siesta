"""Statistical profile of a reference log.

The profile is learnt with distributed Spark aggregations; only aggregates are collected to the
driver, never the events themselves:

- control flow: the counts of the k-grams of activities (for a k-order Markov chain, with start
  padding and an end token), the directly-follows graph with start and end activities (for
  process discovery), and the most frequent variants;
- time: per pair of consecutive activities, the quantiles of the time between them; the
  quantiles of the time between trace starts; the first timestamp;
- attributes: per attribute, whether it is trace-level (constant within every trace and present
  on all its events) or event-level, numeric or categorical, and its distribution, for event
  attributes conditioned on the activity.
"""
import logging
from collections import defaultdict
from dataclasses import dataclass, field

import numpy as np
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window

from siesta.core.taskManager import check_cancelled
from siesta.modules.generation.distributions import QUANTILE_PROBS, Categorical, Empirical, Parametric

logger = logging.getLogger(__name__)

START = "\u0002start"   # Padding before the first activity of a trace in Markov states.
END = "\u0003end"       # Token that ends a trace.

VARIANT_CAP = 100_000   # Most frequent variants collected.
VALUE_CAP = 1_000       # Most frequent values collected per attribute (and activity).
NUMERIC_MIN_DISTINCT = 20  # An attribute with fewer distinct values is categorical even if numeric.


@dataclass
class AttributeModel:
    """How the values of one attribute are drawn."""
    name: str
    level: str                       # "event" or "trace"
    kind: str                        # "categorical" or "numeric"
    overall: Categorical | Empirical | Parametric
    by_activity: dict = field(default_factory=dict)   # activity -> distribution (event level)
    presence: dict = field(default_factory=dict)      # activity (or "*" for trace level) -> P(value present)
    default_presence: float = 1.0                      # for activities missing from ``presence``
    decimals: int = 2

    def distribution(self, activity: str):
        return self.by_activity.get(activity, self.overall)

    def presence_of(self, activity: str) -> float:
        return self.presence.get(activity, self.default_presence)


@dataclass
class LogProfile:
    """The learnt profile of a reference log."""
    num_traces: int
    num_events: int
    activity_counts: dict
    order: int
    transitions: dict                # state tuple -> {next activity or END: count}
    dfg: dict                        # (source, target) -> count
    start_activities: dict
    end_activities: dict
    variants: dict                   # tuple of activities -> count (the most frequent VARIANT_CAP)
    num_variants: int
    length_counts: dict              # trace length -> number of traces
    durations: dict                  # (previous, activity) -> Empirical seconds
    duration_overall: Empirical | None
    interarrival: Empirical | None
    first_timestamp: int | None
    last_timestamp: int | None
    attributes: dict                 # name -> AttributeModel

    @property
    def variants_complete(self) -> bool:
        return self.num_variants <= len(self.variants)

    @property
    def max_length(self) -> int:
        return max(self.length_counts) if self.length_counts else 0


def fit_profile(events: DataFrame, order: int) -> LogProfile:
    """Learn the profile of a log.

    Args:
        events: The events (Event schema); positions are consecutive within each trace.
        order: The order of the Markov chain whose transitions are counted.
    """
    w = Window.partitionBy("trace_id").orderBy("position")
    lagged = events.select(
        "trace_id", "position", "activity", "start_timestamp",
        *[F.lag("activity", i, START).over(w).alias(f"h{i}") for i in range(1, order + 1)],
        F.lead("activity").over(w).alias("next_activity"),
        F.lag("start_timestamp").over(w).alias("previous_timestamp"),
    ).persist()
    try:
        return _fit(events, lagged, order)
    finally:
        lagged.unpersist()


def _fit(events: DataFrame, lagged: DataFrame, order: int) -> LogProfile:
    activity_counts = {r["activity"]: int(r["count"]) for r in events.groupBy("activity").count().collect()}
    num_events = sum(activity_counts.values())

    # Markov k-grams: the state is the k preceding activities, oldest first.
    steps = lagged.select(F.array(*[F.col(f"h{i}") for i in range(order, 0, -1)]).alias("state"),
                          F.col("activity").alias("next"))
    ends = lagged.filter(F.col("next_activity").isNull()).select(
        F.array(*[F.col(f"h{i}") for i in range(order - 1, 0, -1)], F.col("activity")).alias("state"),
        F.lit(END).alias("next"))
    transitions = defaultdict(dict)
    for r in steps.unionByName(ends).groupBy("state", "next").count().collect():
        transitions[tuple(r["state"])][r["next"]] = int(r["count"])
    check_cancelled()

    dfg = {(r["h1"], r["activity"]): int(r["count"])
           for r in lagged.filter(F.col("h1") != START).groupBy("h1", "activity").count().collect()}
    start_activities = {r["activity"]: int(r["count"])
                        for r in lagged.filter(F.col("h1") == START).groupBy("activity").count().collect()}
    end_activities = {r["activity"]: int(r["count"])
                      for r in lagged.filter(F.col("next_activity").isNull()).groupBy("activity").count().collect()}
    check_cancelled()

    # Times between consecutive events, per pair of activities and overall.
    gaps = lagged.filter(F.col("previous_timestamp").isNotNull() & F.col("start_timestamp").isNotNull()) \
        .withColumn("gap", (F.col("start_timestamp") - F.col("previous_timestamp")).cast("double"))
    probs = F.array(*[F.lit(p) for p in QUANTILE_PROBS])
    durations = {(r["h1"], r["activity"]): Empirical(r["q"])
                 for r in gaps.groupBy("h1", "activity").agg(F.percentile_approx("gap", probs, 10_000).alias("q")).collect()
                 if r["q"]}
    overall = gaps.agg(F.percentile_approx("gap", probs, 10_000).alias("q")).collect()[0]["q"]
    duration_overall = Empirical(overall) if overall else None
    check_cancelled()

    # Traces: lengths, start times and variants.
    traces = events.groupBy("trace_id").agg(
        F.count(F.lit(1)).alias("length"), F.min("start_timestamp").alias("t0"), F.max("start_timestamp").alias("t1"),
        F.sort_array(F.collect_list(F.struct("position", "activity"))).alias("seq"),
    ).persist()
    try:
        length_counts = {int(r["length"]): int(r["count"]) for r in traces.groupBy("length").count().collect()}
        bounds = traces.agg(F.min("t0").alias("first"), F.max("t1").alias("last")).collect()[0]
        starts = traces.filter(F.col("t0").isNotNull()).select("t0")
        arrival = starts.withColumn("gap", (F.col("t0") - F.lag("t0").over(Window.orderBy("t0"))).cast("double")) \
            .filter(F.col("gap").isNotNull()).agg(F.percentile_approx("gap", probs, 10_000).alias("q")).collect()[0]["q"]
        variant_df = traces.select(F.col("seq.activity").alias("variant")).groupBy("variant").count()
        num_variants = variant_df.count()
        variants = {tuple(r["variant"]): int(r["count"])
                    for r in variant_df.orderBy(F.desc("count")).limit(VARIANT_CAP).collect()}
        check_cancelled()
        attributes = _fit_attributes(events, traces.select("trace_id", "length"), activity_counts, sum(length_counts.values()))
    finally:
        traces.unpersist()

    return LogProfile(
        num_traces=sum(length_counts.values()), num_events=num_events, activity_counts=activity_counts, order=order,
        transitions=dict(transitions), dfg=dfg, start_activities=start_activities, end_activities=end_activities,
        variants=variants, num_variants=num_variants, length_counts=length_counts, durations=durations,
        duration_overall=duration_overall, interarrival=Empirical(arrival) if arrival else None,
        first_timestamp=bounds["first"], last_timestamp=bounds["last"], attributes=attributes,
    )


def _fit_attributes(events: DataFrame, trace_lengths: DataFrame, activity_counts: dict, num_traces: int) -> dict:
    """Learn the distribution of each attribute (see the module docstring)."""
    attrs = events.select("trace_id", "activity", F.explode("attributes").alias("key", "value")) \
        .filter(F.col("value").isNotNull() & (F.col("value") != "")) \
        .withColumn("number", F.col("value").try_cast("double")).persist()
    try:
        stats = attrs.groupBy("key").agg(
            F.count(F.lit(1)).alias("n"),
            F.sum(F.col("number").isNull().cast("int")).alias("non_numeric"),
            F.approx_count_distinct("value").alias("distinct"),
            F.max(F.when(F.col("value").contains("."), F.length(F.substring_index("value", ".", -1)))).alias("decimals"),
        ).collect()
        if not stats:
            return {}
        per_trace = attrs.groupBy("trace_id", "key").agg(F.countDistinct("value").alias("dv"), F.count(F.lit(1)).alias("c")) \
            .join(trace_lengths, "trace_id")
        levels = {r["key"]: r for r in per_trace.groupBy("key").agg(
            F.max("dv").alias("max_dv"), F.sum((F.col("c") == F.col("length")).cast("int")).alias("full"),
            F.count(F.lit(1)).alias("traces"), F.max("length").alias("max_length")).collect()}

        models = {}
        for s in sorted(stats, key=lambda s: s["key"]):
            check_cancelled()
            key = s["key"]
            lv = levels[key]
            level = "trace" if lv["max_dv"] == 1 and lv["full"] == lv["traces"] and lv["max_length"] > 1 else "event"
            numeric = s["non_numeric"] == 0 and s["distinct"] >= NUMERIC_MIN_DISTINCT
            decimals = min(int(s["decimals"] or 0), 6)
            rows = attrs.filter(F.col("key") == key)
            if level == "trace":
                rows = rows.groupBy("trace_id").agg(F.first("value").alias("value"), F.first("number").alias("number"))
                presence = {"*": lv["traces"] / max(num_traces, 1)}
                if numeric:
                    overall = _quantiles(rows)
                    models[key] = AttributeModel(key, "trace", "numeric", overall, presence=presence, decimals=decimals)
                else:
                    models[key] = AttributeModel(key, "trace", "categorical", _categorical(rows), presence=presence)
                continue
            presence = {r["activity"]: r["count"] / activity_counts[r["activity"]]
                        for r in rows.groupBy("activity").count().collect()}
            if numeric:
                probs = F.array(*[F.lit(p) for p in QUANTILE_PROBS])
                by_activity = {r["activity"]: Empirical(r["q"]) for r in rows.groupBy("activity").agg(
                    F.percentile_approx("number", probs, 10_000).alias("q")).collect()}
                models[key] = AttributeModel(key, "event", "numeric", _quantiles(rows), by_activity, presence,
                                             default_presence=0.0, decimals=decimals)
            else:
                ranked = rows.groupBy("activity", "value").count().withColumn(
                    "rank", F.row_number().over(Window.partitionBy("activity").orderBy(F.desc("count"), "value"))) \
                    .filter(F.col("rank") <= VALUE_CAP).collect()
                grouped = defaultdict(lambda: ([], []))
                for r in sorted(ranked, key=lambda r: (r["activity"], r["rank"])):
                    grouped[r["activity"]][0].append(r["value"])
                    grouped[r["activity"]][1].append(r["count"])
                by_activity = {a: Categorical(v, c) for a, (v, c) in grouped.items()}
                models[key] = AttributeModel(key, "event", "categorical", _categorical(rows), by_activity, presence,
                                             default_presence=0.0)
        return models
    finally:
        attrs.unpersist()


def _quantiles(rows: DataFrame) -> Empirical:
    probs = F.array(*[F.lit(p) for p in QUANTILE_PROBS])
    return Empirical(rows.agg(F.percentile_approx("number", probs, 10_000).alias("q")).collect()[0]["q"])


def _categorical(rows: DataFrame) -> Categorical:
    top = rows.groupBy("value").count().orderBy(F.desc("count"), "value").limit(VALUE_CAP).collect()
    return Categorical([r["value"] for r in top], [r["count"] for r in top])
