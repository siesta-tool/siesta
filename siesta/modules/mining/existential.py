"""Discover the existential Declare templates Existence, Absence and Exactly.

Only Exactly constraints are persisted, one per (trace, activity) pair; the Existence and
Absence constraints are derived from them on each mining run.
"""
from pyspark.sql import DataFrame, functions as F
from siesta.model.StorageModel import MetaData
from siesta.core.storageFactory import get_storage_manager

def discover_existential(evolved_df, metadata: MetaData) -> DataFrame:
    """Discover the existential constraints of the evolved traces and update the stored ones.

    The templates are defined per trace as follows:

    1. Existence(a, n): activity ``a`` occurs at least ``n`` times in the trace.
    2. Absence(a, n): activity ``a`` occurs at most ``n - 1`` times in the trace.
    3. Exactly(a, n): activity ``a`` occurs exactly ``n`` times in the trace.

    The occurrences of each activity are counted per evolved trace. The resulting Exactly
    constraints replace the stored constraints of the evolved traces, and the Existence and
    Absence constraints are derived from the updated Exactly constraints.

    Args:
        evolved_df: DataFrame of ``Event`` rows containing all events of the evolved traces.
        metadata: Metadata of the log, which locates the stored constraints.

    Returns:
        DataFrame of ``ConstraintEntry`` rows holding the Exactly, Existence and Absence
        constraints of all traces.
    """
    storage = get_storage_manager()

    # The stored constraints are cached and materialised immediately, because the same path is
    # overwritten later in this function.
    old_constraints_df = storage.read_existential_constraints(metadata).cache()
    old_constraints_df.count()

    # Count the occurrences of each activity in each evolved trace as Exactly constraints.
    new_constraints_df = evolved_df.groupBy("trace_id", "activity") \
        .agg(F.count("*").alias("occurrences")) \
        .withColumn("template", F.lit("exactly")) \
        .withColumn("source",F.col("activity")) \
        .withColumn("trace_id", F.col("trace_id")) \
        .select("template", "source", "trace_id", "occurrences")
    
    # Discard the stored constraints of the evolved traces, whose counts are superseded. For
    # example, a stored Exactly(a, 2) is invalid for a trace in which ``a`` now occurs 3 times.
    old_constraints_df = old_constraints_df.join(evolved_df.select("trace_id").distinct(), on="trace_id", how="left_anti") \
        .select("template", "source", "trace_id", "occurrences")
    
    # Only Exactly constraints are stored, because Existence and Absence can be derived from
    # them: Existence(a, n) holds in a trace if it has no Exactly(a, m) constraint with m < n,
    # and Absence(a, n) holds if it has no Exactly(a, m) constraint with m >= n.
    exactly_df = old_constraints_df.unionByName(new_constraints_df)

    # Materialise the result before the stored constraints are overwritten.
    exactly_df = exactly_df.cache()
    exactly_df.count()
    old_constraints_df.unpersist()

    storage.write_existential_constraints(metadata, exactly_df)

    # Derive Existence and Absence from the Exactly constraints. An Existence row carries the
    # observed count n (the largest n for which Existence(a, n) holds), and an Absence row
    # carries n + 1 (the smallest n for which Absence(a, n) holds).
    existence_df = exactly_df.withColumn("template", F.lit("existence")) \
        .select("template", "source", "trace_id", "occurrences")
    absence_df = exactly_df.withColumn("template", F.lit("absence")) \
        .withColumn("occurrences", F.col("occurrences") + 1) \
        .select("template", "source", "trace_id", "occurrences")
    
    result = exactly_df.unionByName(existence_df).unionByName(absence_df)
    result = result.cache()
    result.count()
    exactly_df.unpersist()

    return result