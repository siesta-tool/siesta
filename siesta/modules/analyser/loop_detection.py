"""Detect loops in the traces of a log and report their support and cost.

Three kinds of loop are detected per group (by default, per trace): self-loops, non-self-loops
(minimal cycles) and maximal repeated patterns. For each loop, the number of events and the time
that it consumes are also measured.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType, DoubleType
from typing import Optional, Union
from collections import defaultdict
import logging

from siesta.modules.analyser.duration_format import format_duration

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# UDF Output Schema
# Each loop detected in one group (trace) is a struct that records both its presence
# (pattern and loop_type) and its cost (the share of the trace that it consumes, in
# events and in time).
# ---------------------------------------------------------------------------

_LOOP_SCHEMA = ArrayType(StructType([
    StructField("pattern", StringType(), False),
    StructField("loop_type", StringType(), False),
    StructField("occurrences", IntegerType(), False),
    StructField("events_consumed", IntegerType(), False),
    StructField("time_consumed_sec", DoubleType(), False),
    # Relative to the sequence of the group (the trace, under the default trace_id
    # grouping); null when the denominator (length or time span) is zero or unknown.
    StructField("pct_trace_events", DoubleType(), True),
    StructField("pct_trace_time", DoubleType(), True),
]))


def _merge_intervals(intervals: list) -> list:
    """Merge inclusive (start, end) position intervals that share at least one position.

    Two occurrences that share a boundary position, such as the self-loop instances
    (0, 1) and (1, 2) in "A A A", which both cover the middle A, must not have that
    position counted twice in ``events_consumed``. The cost is therefore measured on
    the merged intervals rather than summed over the occurrences.
    """
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged = [list(ordered[0])]
    for start, end in ordered[1:]:
        if start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return [(s, e) for s, e in merged]


def _interval_cost(intervals: list, timestamps: list) -> tuple:
    """Return ``(events_consumed, time_consumed_sec)`` for a list of merged intervals.

    The time is ``None`` if any interval boundary lacks a timestamp.
    """
    events = sum(e - s + 1 for s, e in intervals)
    time_sec = 0.0
    has_time = True
    for s, e in intervals:
        ts_s, ts_e = timestamps[s], timestamps[e]
        if ts_s is None or ts_e is None:
            has_time = False
            break
        time_sec += float(ts_e) - float(ts_s)
    return events, (time_sec if has_time else None)


def _find_repeated_patterns(activities: list, max_len: int) -> list:
    """Find the maximal contiguous blocks of length 2 to ``max_len`` that recur in the trace.

    A block qualifies if it occurs at least twice without overlap. For each length L,
    every contiguous window is mapped to its start positions, and a window with at
    least two non-overlapping occurrences, selected greedily from left to right,
    becomes a candidate. Windows that consist of a single repeated activity are
    skipped, because self-loop detection covers that case.

    Maximality: a shorter candidate is discarded if a longer retained candidate
    contains it at a fixed offset, with the same number of occurrences and the same
    start positions shifted by that offset. In that case the longer pattern fully
    accounts for the repetition.

    Args:
        activities: The activities of the trace, ordered by position.
        max_len: Maximum block length; the effective maximum is also limited to half
            the trace length.

    Returns:
        A list of dictionaries with keys ``length``, ``pattern`` (a tuple of
        activities) and ``starts`` (the selected start positions).
    """
    n = len(activities)
    candidates = []
    max_l = min(max_len, n // 2)
    for length in range(2, max_l + 1):
        windows = defaultdict(list)
        for p in range(0, n - length + 1):
            windows[tuple(activities[p:p + length])].append(p)
        for pattern, starts in windows.items():
            if len(set(pattern)) == 1:
                continue
            chosen = []
            last_end = -1
            for s in starts:
                if s > last_end:
                    chosen.append(s)
                    last_end = s + length - 1
            if len(chosen) >= 2:
                candidates.append({"length": length, "pattern": pattern, "starts": chosen})

    candidates.sort(key=lambda c: -c["length"])
    kept = []
    for c in candidates:
        subsumed = False
        for k in kept:
            if k["length"] <= c["length"] or len(k["starts"]) != len(c["starts"]):
                continue
            for offset in range(0, k["length"] - c["length"] + 1):
                if (k["pattern"][offset:offset + c["length"]] == c["pattern"]
                        and [ks + offset for ks in k["starts"]] == c["starts"]):
                    subsumed = True
                    break
            if subsumed:
                break
        if not subsumed:
            kept.append(c)
    return kept


def _find_loops(sequence, max_pattern_length: int) -> list:
    """Detect the loops of one group's event sequence, with occurrence and cost data.

    A self-loop is an activity immediately followed by itself. Occurrences that share
    a position (three or more consecutive repetitions) are merged before their cost is
    measured, so "A A A" yields one self-loop entry with 2 occurrences and
    ``events_consumed`` equal to 3 rather than 4, because the shared middle event is
    counted once.

    A non-self-loop is a minimal cycle A -> ... -> A in which A does not occur in the
    body. All instances of the same cycle in one trace are collected into one entry,
    and their cost is merged in the same way.

    A repeated pattern is a contiguous block of length 2 to ``max_pattern_length``
    that recurs verbatim at least twice without overlap; only maximal patterns are
    reported (see ``_find_repeated_patterns``). A ``max_pattern_length`` below 2
    disables this search.

    Args:
        sequence: Rows with fields activity, position and start_timestamp, in any order.
        max_pattern_length: Maximum length of a repeated pattern.

    Returns:
        A list of dictionaries matching ``_LOOP_SCHEMA``, with at most one entry per
        (pattern, loop_type).
    """
    if not sequence or len(sequence) < 2:
        return []

    ordered = sorted(sequence, key=lambda r: r["position"])
    activities = [r["activity"] for r in ordered]
    timestamps = [r["start_timestamp"] for r in ordered]
    n = len(activities)
    group_len = n
    if timestamps[0] is not None and timestamps[-1] is not None:
        group_span = float(timestamps[-1]) - float(timestamps[0])
    else:
        group_span = None

    results = []

    def emit(pattern, loop_type, intervals):
        merged = _merge_intervals(intervals)
        events_consumed, time_consumed = _interval_cost(merged, timestamps)
        results.append({
            "pattern": pattern,
            "loop_type": loop_type,
            "occurrences": len(intervals),
            "events_consumed": events_consumed,
            "time_consumed_sec": time_consumed if time_consumed is not None else 0.0,
            "pct_trace_events": (events_consumed / group_len) if group_len else None,
            "pct_trace_time": (
                (time_consumed / group_span) if (time_consumed is not None and group_span) else None
            ),
        })

    # --- Self-loops: a is immediately followed by a. ---
    self_raw = defaultdict(list)
    for i in range(n - 1):
        if activities[i] == activities[i + 1]:
            self_raw[activities[i]].append((i, i + 1))
    for pattern, intervals in self_raw.items():
        emit(pattern, "self_loop", intervals)

    # --- Non-self-loops: minimal cycles A -> ... -> A. ---
    nsl_raw = defaultdict(list)
    for i in range(n - 1):
        for j in range(i + 2, n):
            if activities[i] == activities[j] and activities[i] not in activities[i + 1:j]:
                pattern = " -> ".join(activities[i:j + 1])
                nsl_raw[pattern].append((i, j))
    for pattern, intervals in nsl_raw.items():
        emit(pattern, "non_self_loop", intervals)

    # --- Repeated patterns: maximal blocks that recur verbatim. ---
    if max_pattern_length and max_pattern_length >= 2:
        for candidate in _find_repeated_patterns(activities, max_pattern_length):
            pattern = " -> ".join(candidate["pattern"])
            intervals = [(s, s + candidate["length"] - 1) for s in candidate["starts"]]
            emit(pattern, "repeated_pattern", intervals)

    return results


_find_loops_udf = F.udf(_find_loops, _LOOP_SCHEMA)


# ---------------------------------------------------------------------------
# Public Entry Point
# ---------------------------------------------------------------------------

def compute_loop_detection(
    events_df: DataFrame,
    grouping_key: Optional[Union[str, list]] = None,
    grouping_value: Optional[Union[str, list]] = None,
    support_threshold: Optional[float] = None,
    filter_out: bool = False,
    top_k: Optional[int] = None,
    trace_based: bool = False,
    max_pattern_length: Union[int, str] = 8,
    include_repeats: bool = True,
    with_time_stats: bool = True,
    with_distribution: bool = False,
) -> dict:
    """Detect loops in an indexed event log with distributed Spark processing.

    Args:
        events_df: Sequence table DataFrame with columns activity, trace_id, position,
            start_timestamp and attributes.
        grouping_key: Attribute key or keys to group by instead of trace_id. A string
            denotes a single key and a list denotes a composite key; ``None`` selects
            trace_id.
        grouping_value: Optional value or values to retain after the group column is
            extracted; events whose group value is not among them are removed before
            detection. For a composite key, a dictionary that maps each key to its
            permitted value or values is expected.
        support_threshold: Support threshold as a fraction in [0, 1]; ``None`` disables
            the filtering.
        filter_out: If ``True``, loops with support at most the threshold (rare loops)
            are kept. If ``False`` (the default), loops with support at least the
            threshold (frequent loops) are kept.
        top_k: Number of loops with the highest support to keep, applied after the
            threshold filter and across all loop types; ``None`` keeps all loops.
        trace_based: Whether to add a ``trace_ids`` field listing the traces that
            contain each loop. It applies only when grouping by trace_id.
        max_pattern_length: Maximum length of a repeated pattern, as an integer, or
            ``"auto"`` to derive ``clamp(round(avg_group_length / 2), 2, 8)`` from the
            data. Since a pattern requires two non-overlapping copies, half the average
            group length is the natural upper limit.
        include_repeats: Whether to search for repeated patterns. Self-loops and
            non-self-loops are always detected.
        with_time_stats: Whether to include the occurrence and cost statistics of each
            pattern (average and median events, time and their share of the trace).
            If ``False``, each entry contains only pattern, support and group_count,
            and the more expensive percentile aggregations are skipped.
        with_distribution: Whether to add the distribution of the per-trace time
            consumed by each pattern: minimum, p10, p25, p50, p75, p90, maximum and
            population standard deviation, both in seconds and as a share of the trace
            duration. The option only adds fields and requires ``with_time_stats``.

    Returns:
        A dictionary with the following keys:

            total_groups      - number of distinct groups evaluated.
            grouping_key      - effective grouping key or keys.
            self_loops        - list of loop entries, sorted by descending support.
            non_self_loops    - list of loop entries, sorted by descending support.
            repeated_patterns - list of loop entries, sorted by descending support.

        Each loop entry is a dictionary with the following keys:

            pattern      - activity name (self-loop) or "A -> B -> ... -> A".
            support      - fraction of groups that contain the loop, in [0, 1].
            group_count  - number of groups that contain the loop.
            trace_ids    - list of trace identifiers (only if ``trace_based`` is set
                           and the grouping is by trace_id).

        If ``with_time_stats`` is set, each entry additionally contains
        avg_occurrences, avg/median_events_consumed, avg/median_pct_trace_events,
        avg/median_time_consumed_sec and avg/median_pct_trace_time (see
        ``_find_loops`` for their meaning), as well as
        avg/median_time_consumed_human, the ``*_sec`` values formatted by
        ``duration_format.format_duration`` (for example ``"2.5h"``).

        If ``with_distribution`` is also set, each entry contains the dictionaries
        time_distribution_sec, time_distribution_human (the same keys, formatted) and
        pct_trace_time_distribution, each with keys min, p10, p25, p50, p75, p90, max
        and stddev.
    """
    # --- 1. Resolution of the grouping columns ---
    keys = [] if grouping_key is None else (
        [grouping_key] if isinstance(grouping_key, str) else list(grouping_key)
    )
    is_trace_grouping = not keys or keys == ["trace_id"]

    if is_trace_grouping:
        group_cols = ["trace_id"]
    else:
        existing_cols = set(events_df.columns)
        group_cols = []
        for key in keys:
            if key in existing_cols:
                group_cols.append(key)           # Top-level column, for example activity.
            else:
                col_name = f"_grp_{key}"
                events_df = events_df.withColumn(col_name, F.col("attributes").getItem(key))
                group_cols.append(col_name)

    # --- 2. Group-value filter ---
    if grouping_value is not None:
        if isinstance(grouping_value, dict):
            # Composite key: a mapping from each key to its permitted value or values. Each
            # key must be one of the grouping keys; its column is either a top-level column
            # or the attribute column extracted in step 1.
            key_cols = dict(zip(keys or ["trace_id"], group_cols))
            unknown = [key for key in grouping_value if key not in key_cols]
            if unknown:
                raise ValueError(f"grouping_value refers to keys that are not grouping keys: {unknown}")
            for key, vals in grouping_value.items():
                col_name = key_cols[key]
                allowed = [vals] if isinstance(vals, str) else list(vals)
                events_df = events_df.filter(F.col(col_name).isin(allowed))
        else:
            # Single key: a string or a list of strings, applied to the first group column.
            allowed = [grouping_value] if isinstance(grouping_value, str) else list(grouping_value)
            events_df = events_df.filter(F.col(group_cols[0]).isin(allowed))

    # --- 3. Number of groups ---
    total_groups = events_df.select(*group_cols).distinct().count()

    empty_result = {
        "total_groups": 0,
        "grouping_key": "trace_id" if is_trace_grouping else grouping_key,
        "self_loops": [],
        "non_self_loops": [],
        "repeated_patterns": [],
    }
    if total_groups == 0:
        return empty_result

    # --- 3.5. Maximum length of repeated patterns ---
    effective_max_len = 0
    if include_repeats:
        if isinstance(max_pattern_length, str):
            if max_pattern_length != "auto":
                raise ValueError(
                    f"max_pattern_length must be an int or 'auto', got {max_pattern_length!r}"
                )
            total_events = events_df.count()
            avg_len = (total_events / total_groups) if total_groups else 0
            effective_max_len = max(2, min(8, round(avg_len / 2)))
        else:
            effective_max_len = int(max_pattern_length)

    # --- 4. Collection of the sequence of each group and loop detection by UDF ---
    seq_df = events_df.groupBy(*group_cols).agg(
        F.collect_list(
            F.struct(F.col("activity"), F.col("position"), F.col("start_timestamp"))
        ).alias("sequence")
    )

    loops_df = seq_df.withColumn("loops", _find_loops_udf(F.col("sequence"), F.lit(effective_max_len)))

    # Explode to one row per (group, pattern, loop_type). The rows are unique per group,
    # because _find_loops emits at most one entry per (pattern, loop_type).
    loop_cols = ["pattern", "loop_type", "occurrences", "events_consumed",
                 "time_consumed_sec", "pct_trace_events", "pct_trace_time"]
    exploded = (
        loops_df
        .select(*group_cols, F.explode("loops").alias("loop"))
        .select(*group_cols, *[F.col(f"loop.{c}").alias(c) for c in loop_cols])
    )
    exploded.cache()

    # --- 5. Aggregation of the group count and cost statistics per loop ---
    agg_exprs = [F.count("*").alias("group_count")]
    if with_time_stats:
        agg_exprs += [
            F.avg("occurrences").alias("avg_occurrences"),
            F.avg("events_consumed").alias("avg_events_consumed"),
            F.percentile_approx("events_consumed", 0.5).alias("median_events_consumed"),
            F.avg("pct_trace_events").alias("avg_pct_trace_events"),
            F.percentile_approx("pct_trace_events", 0.5).alias("median_pct_trace_events"),
            F.avg("time_consumed_sec").alias("avg_time_consumed_sec"),
            F.percentile_approx("time_consumed_sec", 0.5).alias("median_time_consumed_sec"),
            F.avg("pct_trace_time").alias("avg_pct_trace_time"),
            F.percentile_approx("pct_trace_time", 0.5).alias("median_pct_trace_time"),
        ]
    if with_distribution and with_time_stats:
        _qs = [0.1, 0.25, 0.5, 0.75, 0.9]
        agg_exprs += [
            F.min("time_consumed_sec").alias("time_dist_min"),
            F.percentile_approx("time_consumed_sec", _qs).alias("time_dist_pcts"),
            F.max("time_consumed_sec").alias("time_dist_max"),
            F.stddev_pop("time_consumed_sec").alias("time_dist_stddev"),
            F.min("pct_trace_time").alias("pct_time_dist_min"),
            F.percentile_approx("pct_trace_time", _qs).alias("pct_time_dist_pcts"),
            F.max("pct_trace_time").alias("pct_time_dist_max"),
            F.stddev_pop("pct_trace_time").alias("pct_time_dist_stddev"),
        ]
    if trace_based and is_trace_grouping:
        agg_exprs.append(F.collect_list(F.col("trace_id")).alias("trace_ids"))

    result_df = (
        exploded
        .groupBy("pattern", "loop_type")
        .agg(*agg_exprs)
        .withColumn("support", F.col("group_count") / F.lit(total_groups))
    )

    # --- 6. Support threshold ---
    if support_threshold is not None:
        if filter_out:
            result_df = result_df.filter(F.col("support") <= F.lit(support_threshold))
        else:
            result_df = result_df.filter(F.col("support") >= F.lit(support_threshold))

    # --- 7. Ordering and truncation ---
    result_df = result_df.orderBy(F.col("support").desc())
    if top_k is not None:
        result_df = result_df.limit(top_k)

    # --- 8. Collection on the driver and construction of the output dictionary ---
    rows = result_df.collect()
    exploded.unpersist()

    self_loops = []
    non_self_loops = []
    repeated_patterns = []

    def _rounded(value, digits=6):
        return round(float(value), digits) if value is not None else None

    for row in rows:
        entry = {
            "pattern": row["pattern"],
            "support": round(float(row["support"]), 6),
            "group_count": int(row["group_count"]),
        }
        if with_time_stats:
            entry.update({
                "avg_occurrences": _rounded(row["avg_occurrences"], 3),
                "avg_events_consumed": _rounded(row["avg_events_consumed"], 3),
                "median_events_consumed": _rounded(row["median_events_consumed"], 3),
                "avg_pct_trace_events": _rounded(row["avg_pct_trace_events"]),
                "median_pct_trace_events": _rounded(row["median_pct_trace_events"]),
                "avg_time_consumed_sec": _rounded(row["avg_time_consumed_sec"], 3),
                "avg_time_consumed_human": format_duration(row["avg_time_consumed_sec"]),
                "median_time_consumed_sec": _rounded(row["median_time_consumed_sec"], 3),
                "median_time_consumed_human": format_duration(row["median_time_consumed_sec"]),
                "avg_pct_trace_time": _rounded(row["avg_pct_trace_time"]),
                "median_pct_trace_time": _rounded(row["median_pct_trace_time"]),
            })
        if with_distribution and with_time_stats:
            t_pcts = row["time_dist_pcts"] or [None] * 5
            p_pcts = row["pct_time_dist_pcts"] or [None] * 5
            entry["time_distribution_sec"] = {
                "min": _rounded(row["time_dist_min"], 3),
                "p10": _rounded(t_pcts[0], 3), "p25": _rounded(t_pcts[1], 3),
                "p50": _rounded(t_pcts[2], 3), "p75": _rounded(t_pcts[3], 3),
                "p90": _rounded(t_pcts[4], 3), "max": _rounded(row["time_dist_max"], 3),
                "stddev": _rounded(row["time_dist_stddev"], 3),
            }
            entry["time_distribution_human"] = {
                "min": format_duration(row["time_dist_min"]),
                "p10": format_duration(t_pcts[0]), "p25": format_duration(t_pcts[1]),
                "p50": format_duration(t_pcts[2]), "p75": format_duration(t_pcts[3]),
                "p90": format_duration(t_pcts[4]), "max": format_duration(row["time_dist_max"]),
                "stddev": format_duration(row["time_dist_stddev"]),
            }
            entry["pct_trace_time_distribution"] = {
                "min": _rounded(row["pct_time_dist_min"]),
                "p10": _rounded(p_pcts[0]), "p25": _rounded(p_pcts[1]),
                "p50": _rounded(p_pcts[2]), "p75": _rounded(p_pcts[3]),
                "p90": _rounded(p_pcts[4]), "max": _rounded(row["pct_time_dist_max"]),
                "stddev": _rounded(row["pct_time_dist_stddev"]),
            }
        if trace_based and is_trace_grouping:
            entry["trace_ids"] = sorted(row["trace_ids"])

        if row["loop_type"] == "self_loop":
            self_loops.append(entry)
        elif row["loop_type"] == "non_self_loop":
            non_self_loops.append(entry)
        else:
            repeated_patterns.append(entry)

    return {
        "total_groups": int(total_groups),
        "grouping_key": "trace_id" if is_trace_grouping else grouping_key,
        "self_loops": self_loops,
        "non_self_loops": non_self_loops,
        "repeated_patterns": repeated_patterns,
    }
