"""Discover the positional Declare templates Init and End.

A constraint is recorded per trace: Init for the activity at the first position and End for
the activity at the last position.
"""
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, max as _max, min as _min, lit


def discover_positional(evolved: DataFrame, metadata: MetaData) -> DataFrame:
    """Discover the positional constraints of the evolved traces and update the stored ones.

    Two templates are discovered:

    1. Init(a): the trace starts with activity ``a``.
    2. End(a): the trace ends with activity ``a``.

    The stored constraints of the evolved traces are discarded, and their Init and End
    constraints are recomputed from the lowest and highest positions of each trace. The traces
    that did not evolve keep their stored constraints.

    Args:
        evolved: DataFrame of ``Event`` rows containing all events of the evolved traces.
        metadata: Metadata of the log, which locates the stored constraints.

    Returns:
        DataFrame of ``ConstraintEntry`` rows (template, source, trace_id) holding the
        positional constraints of all traces.
    """
    storage = get_storage_manager()

    # Read the stored constraints of the traces that did not evolve. They are materialised
    # because the same path is overwritten at the end of this function.
    old_valid = storage.read_positional_constraints(metadata) \
        .join(evolved.select("trace_id").distinct(), on="trace_id", how="left_anti").cache()
    old_valid.count()

    # Init and End constraints: the activities at the lowest and highest position of each
    # evolved trace.
    bounds = evolved.groupBy("trace_id").agg(_min("position").alias("first_position"),
                                             _max("position").alias("last_position"))
    bounded = evolved.join(bounds, on="trace_id")
    init_constraints = bounded.where(col("position") == col("first_position")) \
        .select(lit("init").alias("template"), col("activity").alias("source"), col("trace_id"))
    end_constraints = bounded.where(col("position") == col("last_position")) \
        .select(lit("end").alias("template"), col("activity").alias("source"), col("trace_id"))

    # Combine the new constraints with the retained stored constraints.
    new_constraints = init_constraints.unionByName(end_constraints)
    positional_constraints = old_valid.unionByName(new_constraints)

    # Materialise the result before the stored constraints are overwritten.
    positional_constraints = positional_constraints.cache()
    positional_constraints.count()
    old_valid.unpersist()

    storage.write_positional_constraints(metadata, positional_constraints)
    
    return positional_constraints