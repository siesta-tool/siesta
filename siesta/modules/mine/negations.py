"""Discover the negative Declare template Not Co-existence.

Not Co-existence is derived as the complement of the Co-existence constraints produced by the
unordered miner, over the set of all activity pairs of the log.
"""
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit, coalesce, count_distinct

import logging
logger = logging.getLogger(__name__)


def _update_all_activity_pairs(metadata: MetaData) -> tuple[DataFrame, DataFrame]:
    """Update the stored table of all activity pairs and return the current and new pairs.

    The pairs are generated from the activities of the current activity index, and the pairs
    that are absent from the stored table are identified as new. The stored table is then
    overwritten with the complete set of pairs.

    Args:
        metadata: Metadata of the log, which locates the activity index and the pairs table.

    Returns:
        A tuple ``(all_pairs, new_pairs)`` of DataFrames with columns (source, target), each
        pair in canonical order ``source < target``. ``all_pairs`` holds every pair of the log
        and ``new_pairs`` holds the pairs that were absent from the stored table.
    """
    storage = get_storage_manager()

    all_activities = storage.read_activity_index(metadata) \
        .select("activity").distinct()

    stored_pairs = storage.read_all_activity_pairs(metadata)

    # Complete set of pairs, in canonical order source < target.
    current_all_pairs = all_activities.alias("a").crossJoin(all_activities.alias("b")) \
        .filter(col("a.activity") < col("b.activity")) \
        .select(col("a.activity").alias("source"), col("b.activity").alias("target")) \
        .localCheckpoint(eager=True)

    # Pairs that are not yet present in the stored table. They are computed eagerly, because
    # the stored table is overwritten below; a lazy evaluation would read the overwritten
    # table and find no new pairs.
    new_pairs = current_all_pairs.join(stored_pairs, on=["source", "target"], how="left_anti") \
        .localCheckpoint(eager=True)

    # The table is small, so it is overwritten in full rather than appended to.
    storage.write_all_activity_pairs(metadata, current_all_pairs)

    return current_all_pairs, new_pairs


def discover_negations(evolved_df: DataFrame, metadata: MetaData,
                       include_trace_lists: bool = False) -> DataFrame:
    """Discover the Not Co-existence constraints of the log.

    Not Co-existence(a, b) holds in a trace if ``a`` and ``b`` do not both occur in it. The
    template is the exact complement of the Co-existence template produced by the unordered
    miner. Two execution modes are selected by ``include_trace_lists``:

    Support-only mode (``include_trace_lists=False``, the default):
        The support count ``total_traces - coex_count`` of each pair is computed with a single
        aggregation and join, without a cross join or a per-trace enumeration; the support is
        this count divided by ``total_traces``. One row is returned per pair, with a
        ``_support_count`` column and a null ``trace_id``.

    Trace-list mode (``include_trace_lists=True``):
        One row per (pair, trace) is maintained incrementally in storage. Cross joins are
        restricted to the evolved traces and to the newly discovered pairs, so that the full
        product of pairs and traces is not materialised.

    Args:
        evolved_df: DataFrame of ``Event`` rows containing all events of the evolved traces.
        metadata: Metadata of the log, which locates the stored constraints and indices.
        include_trace_lists: Whether to produce one ``ConstraintEntry`` row per (pair, trace)
            instead of one row per pair with ``_support_count``.

    Returns:
        DataFrame of Not Co-existence constraints, compatible with the mining output pipeline.
    """
    storage = get_storage_manager()

    # --- 1. Incremental maintenance of the activity pairs ----------------
    all_pairs, new_pairs = _update_all_activity_pairs(metadata)

    # --- 2. Current Co-existence constraints -----------------------------
    # The unordered miner has already updated them in this mining run.
    unordered = storage.read_unordered_constraints(metadata)
    coex = unordered.filter(col("template") == "coexistence") \
        .select("source", "target", "trace_id")

    # ------------------------------------------------------------------
    # Support-Only Mode
    # ------------------------------------------------------------------
    if not include_trace_lists:
        coex_counts = coex.groupBy("source", "target").agg(
            count_distinct("trace_id").alias("coex_count")
        )

        total_traces = metadata.trace_count

        not_coex = all_pairs.join(coex_counts, on=["source", "target"], how="left") \
            .withColumn("coex_count", coalesce(col("coex_count"), lit(0))) \
            .withColumn("_support_count", lit(total_traces) - col("coex_count")) \
            .withColumn("template", lit("not_coexistence")) \
            .withColumn("occurrences", lit(None).cast("int")) \
            .withColumn("trace_id", lit(None).cast("string")) \
            .select("template", "source", "trace_id", "target", "occurrences",
                    "_support_count")

        logger.info("Negation mining (support-only mode) complete.")
        return not_coex

    # ------------------------------------------------------------------
    # Trace-List Mode (Incremental)
    # ------------------------------------------------------------------
    all_trace_ids = storage.read_activity_index(metadata) \
        .select("trace_id").distinct()

    # The stored constraints are cached and materialised because the same path is overwritten
    # later in this function.
    old_negation = storage.read_negation_constraints(metadata).cache()
    old_negation.count()

    evolved_trace_ids = evolved_df.select("trace_id").distinct()

    # Retain the stored constraints of the traces that did not evolve, excluding new pairs,
    # which are computed below across all traces.
    unchanged = old_negation \
        .join(evolved_trace_ids, on="trace_id", how="left_anti") \
        .join(new_pairs, on=["source", "target"], how="left_anti")

    # -- Evolved traces × all pairs (restricted cross join) --
    evolved_combos = all_pairs.crossJoin(evolved_trace_ids)
    evolved_coex = coex.join(evolved_trace_ids, on="trace_id", how="inner")
    new_for_evolved = evolved_combos.join(
        evolved_coex, on=["source", "target", "trace_id"], how="left_anti"
    ).withColumn("template", lit("not_coexistence")) \
     .withColumn("occurrences", lit(None).cast("int")) \
     .select("template", "source", "trace_id", "target", "occurrences")

    # -- New pairs × non-evolved traces (restricted cross join) --
    # The evolved traces are excluded because they were already combined with all pairs above.
    non_evolved_traces = all_trace_ids.join(
        evolved_trace_ids, on="trace_id", how="left_anti"
    )
    new_pair_combos = new_pairs.crossJoin(non_evolved_traces)
    new_pair_coex = coex.join(new_pairs, on=["source", "target"], how="inner") \
        .join(non_evolved_traces, on="trace_id", how="inner")
    new_for_new_pairs = new_pair_combos.join(
        new_pair_coex, on=["source", "target", "trace_id"], how="left_anti"
    ).withColumn("template", lit("not_coexistence")) \
     .withColumn("occurrences", lit(None).cast("int")) \
     .select("template", "source", "trace_id", "target", "occurrences")

    negation_constraints = unchanged \
        .unionByName(new_for_evolved, allowMissingColumns=True) \
        .unionByName(new_for_new_pairs, allowMissingColumns=True)

    negation_constraints = negation_constraints.cache()
    negation_constraints.count()
    old_negation.unpersist()

    storage.write_negation_constraints(metadata, negation_constraints)

    logger.info("Negation mining (trace-list mode) complete.")
    return negation_constraints