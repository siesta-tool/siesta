"""Discover the unordered Declare templates Co-existence, Choice and Exclusive Choice.

These templates relate pairs of activities irrespective of the order of their occurrences
within a trace. They are mined per trace with a grouped-map pandas UDF.
"""
from typing import List, Set
import pandas as pd
from pyspark.sql import DataFrame, functions as F
from siesta.model.StorageModel import ConstraintEntry, MetaData
from siesta.core.storageFactory import get_storage_manager
from siesta.modules.mining.pandas_udf_utils import sanitize_udf_output

import logging
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pandas UDF for the Unordered Templates of a Single Trace
# ---------------------------------------------------------------------------
def _mine_trace_unordered_pandas(pdf: pd.DataFrame) -> pd.DataFrame:
    """Mine the unordered constraints of a single trace.

    Args:
        pdf: The distinct activities of one trace, with columns ``trace_id``, ``activity`` and
            ``all_activities_str``. The last column holds the same comma-separated list of all
            activities of the log in every row.

    Returns:
        DataFrame with columns (template, source, trace_id, target, occurrences), containing
        one row per satisfied template and activity pair ``(a, b)`` with ``a < b``.
    """
    if pdf.empty:
        return pd.DataFrame(columns=["template", "source", "trace_id", "target", "occurrences", "count_source", "count_target"])
    
    trace_id = pdf["trace_id"].iloc[0]
    trace_activities: Set[str] = set(pdf["activity"].unique())
    
    # Read the activities of the log from the constant column.
    all_activities_str = pdf["all_activities_str"].iloc[0]
    all_activities: List[str] = sorted(all_activities_str.split(",")) if all_activities_str else []
    
    rows: List = []
    
    # Each unordered pair is visited once, as (a, b) with a < b in lexicographic order.
    for i, a in enumerate(all_activities):
        a_in = a in trace_activities
        for b in all_activities[i + 1:]:
            b_in = b in trace_activities
            
            # No template applies to a pair of which neither activity occurs in the trace.
            if not a_in and not b_in:
                continue
            
            # Co-existence: both a and b occur in the trace.
            if a_in and b_in:
                rows.append(("coexistence", a, trace_id, b, None))
            
          
            # Choice: at least one of a and b occurs in the trace.
            if a_in or b_in:
                rows.append(("choice", a, trace_id, b, None))
            
            # Exclusive Choice: exactly one of a and b occurs in the trace.
            if a_in != b_in:
                rows.append(("exclusive_choice", a, trace_id, b, None))
    
    return sanitize_udf_output(
        pd.DataFrame(rows, columns=["template", "source", "trace_id", "target", "occurrences"]),
        ConstraintEntry.get_schema(),
    )


def _new_pair_constraints(activity_index: DataFrame, activities: DataFrame, stored: DataFrame,
                          evolved_trace_ids: DataFrame) -> DataFrame:
    """Compute the constraints of new activity pairs for the traces that did not evolve.

    A pair is new if it does not occur in the stored constraints. Every pair of activities that
    occur in the log appears in the stored Choice constraints of some trace, so a pair is
    absent only if one of its activities occurred for the first time since the last mining run.
    Only the traces that contain at least one activity of a new pair are considered, so the
    full product of new pairs and traces is never materialised.

    Args:
        activity_index: The activity index of the log, with columns ``trace_id`` and ``activity``.
        activities: The distinct activities of the log, in a column ``activity``.
        stored: The stored unordered constraints, read before this mining run.
        evolved_trace_ids: The ids of the evolved traces, whose constraints are mined in full.

    Returns:
        DataFrame with columns (template, source, trace_id, target).
    """
    all_pairs = activities.alias("a").crossJoin(activities.alias("b")) \
        .filter(F.col("a.activity") < F.col("b.activity")) \
        .select(F.col("a.activity").alias("source"), F.col("b.activity").alias("target"))
    # Computed eagerly, because the stored constraints are overwritten later in the mining run.
    new_pairs = all_pairs.join(stored.select("source", "target").distinct(), on=["source", "target"],
                               how="left_anti").localCheckpoint(eager=True)

    trace_activities = activity_index.select("trace_id", "activity").distinct() \
        .join(evolved_trace_ids, on="trace_id", how="left_anti")
    # One row per trace and new pair for each activity of the pair that occurs in the trace.
    hits = trace_activities.join(new_pairs, F.col("activity") == F.col("source")) \
        .select("trace_id", "source", "target") \
        .unionByName(trace_activities.join(new_pairs, F.col("activity") == F.col("target"))
                     .select("trace_id", "source", "target"))
    present = hits.groupBy("trace_id", "source", "target").agg(F.count("*").alias("present"))

    def rows(template: str, condition) -> DataFrame:
        """Select the pairs that satisfy the condition as constraints of the given template."""
        return present.where(condition).select(F.lit(template).alias("template"), "source", "trace_id", "target")

    return rows("coexistence", F.col("present") == 2) \
        .unionByName(rows("choice", F.lit(True))) \
        .unionByName(rows("exclusive_choice", F.col("present") == 1))


def discover_unordered(evolved_df: DataFrame, metadata: MetaData) -> DataFrame:
    """Discover the unordered constraints of the evolved traces and update the stored ones.

    Unordered constraints are symmetric relations between pairs of activities that do not
    depend on the order of events within a trace. The following templates are discovered per
    activity pair and per trace:

    1. Co-existence(a, b): both ``a`` and ``b`` occur in the trace.
    2. Choice(a, b): at least one of ``a`` and ``b`` occurs in the trace.
    3. Exclusive Choice(a, b): exactly one of ``a`` and ``b`` occurs in the trace.

    The update is incremental:

    - The stored constraints of the traces that appear in ``evolved_df`` are discarded.
    - The complete activity set of each evolved trace is read from the activity index
      (SingleTable), which already contains the new events.
    - The constraints of the evolved traces are mined again from their complete activity sets.
    - The traces that did not evolve keep their stored constraints, and receive the
      constraints of the activity pairs that are new to the log, i.e. pairs absent from the
      stored constraints because one of their activities occurred for the first time.

    Args:
        evolved_df: DataFrame of ``Event`` rows containing all events of the evolved traces.
        metadata: Metadata of the log, which locates the stored constraints and indices.

    Returns:
        DataFrame with columns (template, source, target, trace_id, occurrences) holding the
        unordered constraints of all traces.
    """
    
    storage = get_storage_manager()

    # The stored constraints are cached and materialised because the same path is overwritten
    # later in this function.
    old_constraints_df = storage.read_unordered_constraints(metadata).cache()
    old_constraints_df.count()

    # Retain the stored constraints of the traces that did not evolve.
    evolved_trace_ids = evolved_df.select("trace_id").distinct()
    unchanged_constraints = old_constraints_df.join(
        evolved_trace_ids, on="trace_id", how="left_anti"
    )

    single_table = storage.read_activity_index(metadata)
    
    # Complete activity set of each evolved trace.
    complete_activities = single_table.join(
        evolved_trace_ids, on="trace_id", how="inner"
    ).select("trace_id", "activity").distinct()

    # The activity set of the log determines the candidate pairs.
    global_activities = single_table.select("activity").distinct()
    
    # Collect the activities into a single sorted, comma-separated string.
    global_activities_str = global_activities.agg(
        F.concat_ws(",", F.sort_array(F.collect_set("activity")))
    ).first()[0]
    
    if evolved_trace_ids.count() == 0:
        unordered_constraints = unchanged_constraints
    else:
        # Attach the activity list as a constant column so that each UDF call receives it.
        complete_activities_with_global = complete_activities.withColumn(
            "all_activities_str", F.lit(global_activities_str)
        )
        
        new_constraints = complete_activities_with_global \
            .groupBy("trace_id") \
            .applyInPandas(_mine_trace_unordered_pandas, ConstraintEntry.get_schema())
        
        unordered_constraints = unchanged_constraints.unionByName(
            new_constraints, allowMissingColumns=True
        ).unionByName(
            _new_pair_constraints(single_table, global_activities, old_constraints_df, evolved_trace_ids),
            allowMissingColumns=True,
        )

    # Materialise the result before the stored constraints are overwritten.
    unordered_constraints = unordered_constraints.cache()
    unordered_constraints.count()
    old_constraints_df.unpersist()

    storage.write_unordered_constraints(metadata, unordered_constraints)

    return unordered_constraints
