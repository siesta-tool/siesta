"""Merge singular declarative constraints into branched constraints.

Singular mining produces one constraint per (template, source, target) together
with the set of traces that satisfy it. Branching merges several of these
singular constraints into a single branched constraint whose variable side is a
set of activities. The satisfying trace sets are combined under a logical
policy:

    - AND: intersection of the satisfying trace sets.
    - OR: union of the satisfying trace sets.
    - XOR: symmetric difference of the satisfying trace sets.

The merge is greedy and Apriori-based, and proceeds in one of two directions:

    - bottomup: start from the 2-activity pair with the highest combined
      support and add one activity at a time while the combined support
      strictly increases (for AND, while it remains above the support floor).
    - topdown: start from all activities and remove the least useful one at a
      time until the bound or the support floor is reached.

Bound semantics:
    - ``branching_bound > 0``: maximum number of activities in the branched set.
    - ``branching_bound == 0``: unbounded; the merge stops only when the support
      would fall below the support floor (``support_threshold * trace_count``).

Scope per category:
    - Pair categories (ordered, unordered) relate a source to a target and are
      branched over the side selected by ``branching_type``.
    - Existential constraints (activity, number of occurrences) are branched
      over the activity (source) only and grouped by (template, occurrences), so
      that activities with the same occurrence count merge into one set.
    - Positional constraints (Init or End of an activity) have no target, so the
      activity is extended into a set, which yields one branched Init and one
      branched End constraint. Only OR and XOR branching are permitted.
    - Negation constraints are never branched.

Unary branching (existential, positional) always extends the activity side and
runs whenever branching is enabled, independently of ``branching_type``.
Branched constraints report support only; confidence and interest are undefined
for an activity set and are left null, consistent with the standalone miners.
"""

from typing import Dict, List, Optional, Set

import pandas as pd
from siesta.modules.mining.pandas_udf_utils import (
    sanitize_udf_output, find_chunked_output_columns,
)
from pyspark.sql import DataFrame, Column, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType,
    BooleanType, ArrayType,
)

import logging
logger = logging.getLogger(__name__)


# Pair categories relate a source activity to a target activity and are branched over
# the side selected by the configuration.
PAIR_CATEGORIES = ("ordered", "unordered")

# Unary categories carry a single activity in ``source``, which branching extends into a
# set. The positional category additionally restricts the admissible policies.
UNARY_CATEGORIES = ("existential", "positional")

# Policies permitted for positional (Init and End) constraints: OR (union) and XOR
# (symmetric difference).
POSITIONAL_POLICIES = ("or", "xor")

# Default merge direction per policy. OR coverage is best pruned downwards from the full
# union, whereas AND and XOR are best grown upwards from the strongest pair.
_DEFAULT_APPROACH = {"or": "topdown", "and": "bottomup", "xor": "bottomup"}


def _branched_schema() -> StructType:
    """Return the output schema of the per-group branching UDF."""
    return StructType([
        StructField("category", StringType(), False),
        StructField("template", StringType(), False),
        StructField("source", StringType(), True),
        StructField("target", StringType(), True),
        StructField("occurrences", IntegerType(), True),
        StructField("trace_ids", ArrayType(StringType()), True),
        StructField("match_count", LongType(), True),
        StructField("is_branched", BooleanType(), False),
    ])


def _combine(sets: List[Set[str]], policy: str) -> Set[str]:
    """Combine a list of trace sets under the (associative) branching policy."""
    if not sets:
        return set()
    acc = set(sets[0])
    for s in sets[1:]:
        if policy == "and":
            acc &= s
        elif policy == "or":
            acc |= s
        else:  # XOR.
            acc ^= s
    return acc


def _branch_bottomup(
    elements: Dict[str, Set[str]], policy: str, bound: int, min_traces: int
) -> Optional[Set[str]]:
    """Grow the branched set from the strongest pair, adding one activity at a time.

    Args:
        elements: Mapping from each candidate activity to its satisfying trace set.
        policy: Branching policy: ``"and"``, ``"or"`` or ``"xor"``.
        bound: Maximum size of the branched set, or 0 for no bound.
        min_traces: Support floor; a branched set must exceed this number of traces.

    Returns:
        The selected activities, or ``None`` if the greedy search yields no set of at least
        two activities whose support exceeds the floor.
    """
    keys = list(elements.keys())
    if len(keys) < 2:
        return None

    # Select the starting pair with the maximum combined support.
    best_pair = None
    best_support = -1
    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            support = len(_combine([elements[keys[i]], elements[keys[j]]], policy))
            if support > best_support:
                best_support = support
                best_pair = (keys[i], keys[j])

    if best_pair is None or best_support <= min_traces:
        return None

    current = list(best_pair)
    current_set = _combine([elements[k] for k in current], policy)
    remaining = [k for k in keys if k not in current]

    while remaining:
        if bound and len(current) >= bound:
            break

        best_add = None
        best_new = -1
        best_new_set: Optional[Set[str]] = None
        for cand in remaining:
            new_set = _combine([current_set, elements[cand]], policy)
            new_support = len(new_set)
            # Under AND, adding an activity can only shrink the intersection, so candidates
            # that would bring it to or below the floor are rejected.
            if policy == "and" and new_support <= min_traces:
                continue
            if new_support > best_new:
                best_new = new_support
                best_add = cand
                best_new_set = new_set

        if best_add is None:
            break

        # Under OR and XOR, expansion continues only while the support strictly increases.
        if policy in ("or", "xor") and best_new <= len(current_set):
            break

        current.append(best_add)
        current_set = best_new_set  # type: ignore[assignment]
        remaining.remove(best_add)

    if len(current) < 2 or len(current_set) <= min_traces:
        return None
    return set(current)


def _branch_topdown(
    elements: Dict[str, Set[str]], policy: str, bound: int, min_traces: int
) -> Optional[Set[str]]:
    """Shrink the branched set from all activities, removing the least useful one at a time.

    Args:
        elements: Mapping from each candidate activity to its satisfying trace set.
        policy: Branching policy: ``"and"``, ``"or"`` or ``"xor"``.
        bound: Maximum size of the branched set, or 0 for no bound.
        min_traces: Support floor; a branched set must exceed this number of traces.

    Returns:
        The selected activities, or ``None`` if the greedy search yields no set of at least
        two activities whose support exceeds the floor.
    """
    keys = list(elements.keys())
    if len(keys) < 2:
        return None

    current = list(keys)
    current_set = _combine([elements[k] for k in current], policy)
    if len(current_set) <= min_traces:
        return None

    # Without a bound, pruning continues down to the minimum branchable size of 2; in
    # practice the support floor usually stops it earlier.
    target_bound = max(2, bound) if bound else 2

    while len(current) > target_bound:
        pick = None
        best_metric = None
        best_without: Optional[Set[str]] = None
        for k in current:
            without = _combine([elements[o] for o in current if o != k], policy)
            w = len(without)
            if policy == "or":
                # Remove the activity whose removal loses the fewest traces.
                metric = len(current_set) - w
                better = best_metric is None or metric < best_metric
            elif policy == "and":
                # Remove the activity whose removal gains the most traces.
                metric = w - len(current_set)
                better = best_metric is None or metric > best_metric
            else:  # XOR.
                # Remove the activity whose removal changes the support least.
                metric = abs(w - len(current_set))
                better = best_metric is None or metric < best_metric
            if better:
                best_metric = metric
                pick = k
                best_without = without

        if pick is None:
            break
        # Under OR and XOR a removal can reduce the support to or below the floor, in which
        # case pruning stops before the removal.
        if policy in ("or", "xor") and len(best_without) <= min_traces:  # type: ignore[arg-type]
            break

        current = [o for o in current if o != pick]
        current_set = best_without  # type: ignore[assignment]

    if len(current) < 2 or len(current_set) <= min_traces:
        return None
    return set(current)


def _select_branch(
    elements: Dict[str, Set[str]], policy: str, approach: str, bound: int, min_traces: int
) -> Optional[Set[str]]:
    """Run the greedy merge in the configured direction (or the policy default)."""
    if approach == "topdown":
        return _branch_topdown(elements, policy, bound, min_traces)
    return _branch_bottomup(elements, policy, bound, min_traces)


def _make_branching_udf(fixed_col: Optional[str], branch_col: str, policy: str,
                        approach: str, bound: int, min_traces: int,
                        emit_trace_ids: bool):
    """Build the grouped-map pandas function that is applied to each branching group.

    The full trace sets are always consumed inside the UDF to score the greedy merge, but
    they are returned in the output only when ``emit_trace_ids`` is set. High-support
    constraints carry millions of trace identifiers in that list column, and the output of
    a single group can exceed the 2 GiB contiguous-buffer limit of PyArrow, which causes
    the ``StructArray.from_arrays`` step of the Spark Arrow serializer to fail. Because the
    downstream scores are computed from ``match_count``, which this function computes, the
    lists are omitted unless the caller requests them.

    Args:
        fixed_col: Activity column held constant across the group, or ``None`` for unary
            categories, which have no second activity.
        branch_col: Activity column that varies within the group and is merged into a set.
        policy: Branching policy: ``"and"``, ``"or"`` or ``"xor"``.
        approach: Merge direction: ``"bottomup"`` or ``"topdown"``.
        bound: Maximum size of a branched set, or 0 for no bound.
        min_traces: Support floor, in traces.
        emit_trace_ids: Whether to include the ``trace_ids`` lists in the output.

    Returns:
        A function that maps the constraints of one group to the branched constraint, if
        any, followed by the singular constraints that were not merged.
    """
    def _udf(pdf: pd.DataFrame) -> pd.DataFrame:
        category = pdf["category"].iloc[0]
        template = pdf["template"].iloc[0]
        occ_raw = pdf["occurrences"].iloc[0]
        occ = None if pd.isna(occ_raw) else int(occ_raw)
        fixed_val = pdf[fixed_col].iloc[0] if fixed_col else None

        elements: Dict[str, Set[str]] = {}
        originals: Dict[str, pd.Series] = {}
        for _, row in pdf.iterrows():
            el = row[branch_col]
            traces = set(row["trace_ids"]) if row["trace_ids"] is not None else set()
            elements[el] = traces
            originals[el] = row

        selected = _select_branch(elements, policy, approach, bound, min_traces)

        rows: List[dict] = []
        if selected and len(selected) >= 2:
            combined = _combine([elements[k] for k in selected], policy)
            branch_label = "|".join(sorted(selected))
            branched = {
                "category": category,
                "template": template,
                "source": None,
                "target": None,
                "occurrences": occ,
                "trace_ids": sorted(combined) if emit_trace_ids else [],
                "match_count": len(combined),
                "is_branched": True,
            }
            if fixed_col:
                branched[fixed_col] = fixed_val
            branched[branch_col] = branch_label
            rows.append(branched)
            leftover = [k for k in elements if k not in selected]
        else:
            # Without a viable branch, every singular constraint is returned unchanged.
            leftover = list(elements.keys())

        for k in leftover:
            r = originals[k]
            r_occ = r["occurrences"]
            rows.append({
                "category": category,
                "template": template,
                "source": r["source"],
                "target": r["target"],
                "occurrences": None if pd.isna(r_occ) else int(r_occ),
                "trace_ids": (list(r["trace_ids"]) if r["trace_ids"] is not None else []) if emit_trace_ids else [],
                "match_count": int(r["match_count"]),
                "is_branched": False,
            })

        result_df = pd.DataFrame(rows, columns=[
            "category", "template", "source", "target",
            "occurrences", "trace_ids", "match_count", "is_branched",
        ])

        # Unary categories (existential, positional) are branched in a separate stream in
        # which ``target`` is always None; pandas infers float64 for that all-None column,
        # and other string columns can have a multi-chunk PyArrow backing. Both serialise to
        # a ChunkedArray, which the PySpark Arrow output cannot handle, so the string and
        # array columns of the schema are coerced to object dtype.
        # TEMP: log the columns that would have caused the serializer to fail, in order to
        # confirm the fix in production; remove once validated.
        schema = _branched_schema()
        offenders = find_chunked_output_columns(result_df, schema)
        if offenders:
            logger.error(
                "branching-udf pre-sanitize ChunkedArray offenders category=%s "
                "template=%s fixed[%s]=%s rows=%d: %s",
                category, template, fixed_col, fixed_val, len(result_df),
                " | ".join(offenders),
            )
        return sanitize_udf_output(result_df, schema)

    return _udf


def _branch_stream(branchable: DataFrame, group_keys: List[str],
                   fixed_col: Optional[str], branch_col: str, policy: str,
                   approach: str, bound: int, min_traces: int,
                   emit_trace_ids: bool) -> DataFrame:
    """Apply the branching UDF to each group of a filtered constraint stream."""
    udf = _make_branching_udf(fixed_col, branch_col, policy, approach, bound,
                              min_traces, emit_trace_ids)
    return branchable.groupBy(*group_keys).applyInPandas(udf, _branched_schema())


def apply_branching(
    grouped_constraints: DataFrame,
    branching_type: str,
    branching_policy: str,
    branching_approach: Optional[str],
    branching_bound: int,
    trace_count: int,
    support_threshold: float,
    include_trace_lists: bool = False,
) -> DataFrame:
    """Merge singular constraints into branched constraints.

    Args:
        grouped_constraints: Aggregated constraints with columns (category, template,
            source, target, occurrences, trace_ids, match_count).
        branching_type: ``"source"`` or ``"target"``, the side of pair constraints that
            varies. Unary categories always vary the activity.
        branching_policy: ``"and"``, ``"or"`` or ``"xor"``.
        branching_approach: ``"bottomup"``, ``"topdown"``, or ``None`` for the default of
            the policy.
        branching_bound: Maximum number of activities in a branched set, or 0 for no bound.
        trace_count: Total number of traces, used to compute the support floor.
        support_threshold: Minimum support as a fraction of the traces; it defines the
            support floor of the branching.
        include_trace_lists: Whether to keep the ``trace_ids`` lists in the output of the
            branching UDF, for both branched and unmerged constraints. If ``False`` (the
            default), only ``match_count`` is retained, which avoids materialising
            multi-gigabyte list columns that exceed the contiguous-buffer limit of PyArrow
            during Arrow serialisation.

    Returns:
        The aggregated constraints in which the merged singular constraints are replaced by
        their branched constraint, with an additional boolean column ``is_branched``.
    """
    policy = branching_policy.lower()
    approach = (branching_approach or _DEFAULT_APPROACH[policy]).lower()
    bound = branching_bound if branching_bound and branching_bound > 0 else 0
    min_traces = int(support_threshold * trace_count)

    large_var = grouped_constraints.sparkSession.conf.get(
        "spark.sql.execution.arrow.useLargeVarTypes", "false"
    )
    logger.info(
        "Applying %s-branching (policy=%s, approach=%s, bound=%s, floor=%d traces, "
        "include_trace_lists=%s, arrow.useLargeVarTypes=%s).",
        branching_type, policy, approach, bound if bound else "unbounded", min_traces,
        include_trace_lists, large_var,
    )
    if include_trace_lists and large_var.lower() != "true":
        logger.warning(
            "Branching will emit full trace_ids lists but arrow.useLargeVarTypes is "
            "off; large groups may overflow PyArrow's 2 GiB buffer and abort the "
            "Arrow output serializer. Restart the driver so the config takes effect."
        )

    # Cast occurrences to a nullable integer so that the branched and pass-through streams
    # share a type when unioned. Upstream, occurrences is added as a string placeholder when
    # no category supplies it.
    grouped_constraints = grouped_constraints.withColumn(
        "occurrences", F.col("occurrences").cast("int")
    )

    has_traces = F.size(F.col("trace_ids")) > 0

    # --- Pair branching (ordered, unordered) over the selected side ----------
    pair_pred: Column = (
        F.col("category").isin(list(PAIR_CATEGORIES))
        & F.col("source").isNotNull()
        & F.col("target").isNotNull()
        & has_traces
    )
    if branching_type == "target":
        pair_fixed, pair_branch = "source", "target"
        pair_keys = ["category", "template", "source", "occurrences"]
    else:  # Source branching.
        pair_fixed, pair_branch = "target", "source"
        pair_keys = ["category", "template", "target", "occurrences"]

    pair_out = _branch_stream(
        grouped_constraints.filter(pair_pred), pair_keys,
        pair_fixed, pair_branch, policy, approach, bound, min_traces,
        include_trace_lists,
    )

    # --- Unary branching (existential, positional) over the activity --------
    # Positional constraints admit only OR and XOR; under AND they remain singular.
    unary_categories = ["existential"]
    if policy in POSITIONAL_POLICIES:
        unary_categories.append("positional")

    unary_pred: Column = (
        F.col("category").isin(unary_categories)
        & F.col("target").isNull()
        & has_traces
    )
    # Existential constraints merge activities with the same occurrence count. Positional
    # constraints are grouped by template alone, since occurrences is null, which yields one
    # branched Init and one branched End constraint.
    unary_out = _branch_stream(
        grouped_constraints.filter(unary_pred),
        ["category", "template", "occurrences"],
        None, "source", policy, approach, bound, min_traces,
        include_trace_lists,
    )

    # --- Pass-through of constraints not eligible for branching --------------
    passthrough = grouped_constraints.filter(~(pair_pred | unary_pred)) \
        .withColumn("is_branched", F.lit(False)) \
        .withColumn("match_count", F.col("match_count").cast("long"))

    return pair_out.unionByName(unary_out, allowMissingColumns=True) \
                   .unionByName(passthrough, allowMissingColumns=True)
