"""Discover the ordered Declare templates and their negative counterparts.

The positive templates are the Response, Precedence and Succession families, including their
Alternate and Chain variants; the negative templates are Not Succession and Not Chain
Succession. All templates are mined per trace with a grouped-map pandas UDF.
"""
from typing import Dict, List
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from siesta.model.StorageModel import ConstraintEntry, MetaData
from siesta.core.storageFactory import get_storage_manager
from siesta.modules.mining.pandas_udf_utils import sanitize_udf_output


# ---------------------------------------------------------------------------
# Pandas UDF for the Ordered Templates of a Single Trace
# ---------------------------------------------------------------------------
def _mine_trace_pandas(pdf: pd.DataFrame) -> pd.DataFrame:
    """Mine the ordered constraints of a single trace.

    Args:
        pdf: The events of one trace, with columns ``trace_id``, ``activity`` and ``position``.

    Returns:
        DataFrame with columns (template, source, trace_id, target, occurrences), containing
        one row per satisfied template and ordered activity pair. Traces with fewer than two
        events yield no rows.
    """
    trace_id = pdf["trace_id"].iloc[0]
    pdf = pdf.sort_values("position").reset_index(drop=True)
    activities = pdf["activity"].values
    n = len(activities)

    if n < 2:
        return pd.DataFrame(columns=["template", "source", "trace_id", "target", "occurrences"])

    # Precompute the sorted event indices of each activity for constant-time lookup.
    act_positions: Dict[str, np.ndarray] = {}
    for act in np.unique(activities):
        act_positions[act] = np.where(activities == act)[0]

    next_activity = np.empty(n, dtype=object)
    next_activity[:-1] = activities[1:]
    next_activity[-1] = None

    prev_activity = np.empty(n, dtype=object)
    prev_activity[1:] = activities[:-1]
    prev_activity[0] = None

    rows: List = []

    # Every ordered (source, target) pair over the activities of the trace is examined,
    # including pairs whose source and target are the same activity.
    unique_acts = np.unique(activities)
    for src_act in unique_acts:
        src_indices = act_positions[src_act]
        for tgt_act in unique_acts:
            tgt_indices = act_positions[tgt_act]

            # Determine whether some source occurrence precedes some target occurrence. The
            # indices are sorted, so min(src) >= max(tgt) implies that no source precedes any
            # target.
            any_src_before_tgt = src_indices[0] < tgt_indices[-1]

            # --- Not Succession: a never occurs before b. ---
            is_not_succession = not any_src_before_tgt

            # --- Not Chain Succession: a is never immediately followed by b. ---
            is_not_chain_succession = not any(
                next_activity[s] == tgt_act for s in src_indices
            )

            if not any_src_before_tgt:
                # No positive ordered template can hold, but the negative templates may.
                if is_not_succession:
                    rows.append(("not_succession", src_act, trace_id, tgt_act, None))
                if is_not_chain_succession:
                    rows.append(("not_chain_succession", src_act, trace_id, tgt_act, None))
                continue

            # --- Response: every a is eventually followed by b. ---
            is_response = True
            is_alt_response = True
            for i, s_idx in enumerate(src_indices):
                later = tgt_indices[tgt_indices > s_idx]
                if len(later) == 0:
                    is_response = False
                    is_alt_response = False
                    break
                # Alternate Response additionally requires the nearest later b to precede the
                # next a.
                if is_alt_response and i + 1 < len(src_indices):
                    next_src_idx = src_indices[i + 1]
                    if later[0] >= next_src_idx:
                        is_alt_response = False

            # --- Precedence: every b is preceded by a. ---
            is_precedence = True
            is_alt_precedence = True
            for j, t_idx in enumerate(tgt_indices):
                earlier = src_indices[src_indices < t_idx]
                if len(earlier) == 0:
                    is_precedence = False
                    is_alt_precedence = False
                    break
                # Alternate Precedence additionally requires the nearest earlier a to follow the
                # previous b.
                if is_alt_precedence and j > 0:
                    prev_tgt_idx = tgt_indices[j - 1]
                    if earlier[-1] <= prev_tgt_idx:
                        is_alt_precedence = False

            # --- Chain Response: every a is immediately followed by b. ---
            is_chain_response = all(
                next_activity[s] == tgt_act for s in src_indices
            )

            # --- Chain Precedence: every b is immediately preceded by a. ---
            is_chain_precedence = all(
                prev_activity[t] == src_act for t in tgt_indices
            )

            if not any([
                is_response, is_precedence,
                is_alt_response, is_alt_precedence,
                is_chain_response, is_chain_precedence,
                is_not_chain_succession,
            ]):
                continue

            if is_response:
                rows.append(("response", src_act, trace_id, tgt_act, None))
            if is_precedence:
                rows.append(("precedence", src_act, trace_id, tgt_act, None))
            if is_response and is_precedence:
                rows.append(("succession", src_act, trace_id, tgt_act, None))
            if is_alt_response:
                rows.append(("alternate_response", src_act, trace_id, tgt_act, None))
            if is_alt_precedence:
                rows.append(("alternate_precedence", src_act, trace_id, tgt_act, None))
            if is_chain_response:
                rows.append(("chain_response", src_act, trace_id, tgt_act, None))
            if is_chain_precedence:
                rows.append(("chain_precedence", src_act, trace_id, tgt_act, None))
            if is_chain_response and is_chain_precedence:
                rows.append(("chain_succession", src_act, trace_id, tgt_act, None))
            if is_not_chain_succession:
                rows.append(("not_chain_succession", src_act, trace_id, tgt_act, None))

    return sanitize_udf_output(
        pd.DataFrame(rows, columns=["template", "source", "trace_id", "target", "occurrences"]),
        ConstraintEntry.get_schema(),
    )


def discover_ordered(evolved_df: DataFrame, metadata: MetaData) -> DataFrame:
    """Discover the ordered constraints of the evolved traces and update the stored ones.

    Tight semantics are applied: a relation holds in a trace only if it holds for all
    occurrences of the source and target activities in that trace. The following templates
    are discovered per activity pair and per trace:

    1. Response(a, b): every ``a`` is eventually followed by ``b``.
    2. Precedence(a, b): every ``b`` is preceded by ``a``.
    3. Succession(a, b): Response(a, b) and Precedence(a, b).
    4. Alternate Response(a, b): every ``a`` is followed by ``b`` before the next ``a``.
    5. Alternate Precedence(a, b): every ``b`` is preceded by ``a`` after the previous ``b``.
    6. Chain Response(a, b): every ``a`` is immediately followed by ``b``.
    7. Chain Precedence(a, b): every ``b`` is immediately preceded by ``a``.
    8. Chain Succession(a, b): Chain Response(a, b) and Chain Precedence(a, b).
    9. Not Succession(a, b): no ``a`` occurs before any ``b``.
    10. Not Chain Succession(a, b): no ``a`` is immediately followed by ``b``.

    The update is incremental: the stored constraints of the traces that appear in
    ``evolved_df`` are discarded and mined again from all of their events, and the other traces
    keep their stored constraints.

    Args:
        evolved_df: DataFrame of ``Event`` rows containing all events of the evolved traces.
        metadata: Metadata of the log, which locates the stored constraints.

    Returns:
        DataFrame with columns (template, source, target, trace_id, occurrences) holding the
        ordered constraints of all traces.
    """
    storage = get_storage_manager()
    old_constraints_df = storage.read_ordered_constraints(metadata).cache()
    old_constraints_df.count()

    # Discard the stored constraints of the traces that have evolved.
    evolved_trace_ids = evolved_df.select("trace_id").distinct()
    unchanged_constraints = old_constraints_df.join(
        evolved_trace_ids, on="trace_id", how="left_anti"
    )

    new_constraints = evolved_df.select("trace_id", "activity", "position")\
        .groupBy("trace_id")\
        .applyInPandas(_mine_trace_pandas, ConstraintEntry.get_schema())


    ordered_constraints = unchanged_constraints.unionByName(new_constraints, allowMissingColumns=True)

    # Materialise the result before the stored constraints are overwritten.
    ordered_constraints = ordered_constraints.cache()
    ordered_constraints.count()
    old_constraints_df.unpersist()

    storage.write_ordered_constraints(metadata, ordered_constraints)

    return ordered_constraints
