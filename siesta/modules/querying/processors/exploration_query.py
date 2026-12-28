"""Exploration query processor.

Propose the activities that may extend a SeQL pattern and rank them by support.
Three modes are offered: ``accurate`` evaluates every candidate extension with a
detection query, ``fast`` estimates an upper bound on the support from the Count
table, and ``hybrid`` evaluates only the top-k candidates of the fast mode
accurately.
"""
import time
from typing import Any, Dict, Optional
from siesta.core.timing import timed
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import col
from siesta.modules.querying.parse_seql import extract_responded_pairs, extract_siesta_pairs, split_pattern_to_list
from siesta.modules.querying.processors.detection_query import build_exact_pair_predicate, detect

import logging
logger = logging.getLogger(__name__)


def explore(pattern_suffix: str, config: Dict[str, Any], metadata: MetaData,  candidate_targets: Optional[list] = None) -> DataFrame:
    """Compute the exact support of every pattern extension by a candidate next activity.

    Candidates are the targets of the Count table pairs whose source is
    ``pattern_suffix``. For each candidate, the pattern is extended with it and
    its support is computed with a detection query.

    Args:
        pattern_suffix: Last activity of the current pattern.
        config: Query configuration; the pattern is read from
            ``config["query"]["pattern"]``.
        metadata: Metadata of the log, including its trace count.
        candidate_targets: Optional list of activities that restricts the
            candidates.

    Returns:
        A DataFrame with the columns ``next_activity`` and ``support``,
        sorted by descending support. If the trace count is unknown or zero,
        every candidate has support 0.0.
    """
    candidate_targets_df = get_storage_manager().read_count_table(metadata)\
        .filter(col("source") == pattern_suffix)
    if candidate_targets is not None:
        candidate_targets_df = candidate_targets_df.filter(col("target").isin(candidate_targets))

    spark = get_spark_session()

    target_rows = candidate_targets_df.select("target").distinct().collect()
    targets = [row["target"] for row in target_rows]
    if not targets:
        return spark.createDataFrame([], "next_activity string, support double")

    base_pattern = config.get("query", {}).get("pattern", "").strip()
    trace_count = metadata.trace_count if metadata.trace_count else 0
    if trace_count <= 0:
        return spark.createDataFrame([(t, 0.0) for t in targets], ["next_activity", "support"]) \
            .sort(col("support"), ascending=False)

    candidate_patterns = {target: f"{base_pattern} {target}".strip() for target in targets}

    propositions = []
    for target, pattern in candidate_patterns.items():
        logger.info(f"Exploring candidate target '{target}' with pattern '{pattern}'")
        support = len(detect(pattern, config, metadata))
        propositions.append((target, support))

    # Normalise the number of matching traces by the trace count.
    result_df = spark.createDataFrame(propositions, ["next_activity", "support"]) \
        .withColumn("support", col("support") / trace_count) \
        .sort(col("support"), ascending=False)

    return result_df


def accurate_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """Rank all candidate next activities by their exact support.

    Args:
        config: Query configuration; the pattern is read from
            ``config["query"]["pattern"]``.
        metadata: Metadata of the log, including its trace count.

    Returns:
        A DataFrame with the columns ``next_activity`` and ``support``,
        sorted by descending support.
    """
    # Candidates are the activities that follow the last activity of the pattern.
    pattern_data = split_pattern_to_list(config.get("query", {}).get("pattern", ""))
    activities_pattern = list(map(lambda x: x.get("label"), pattern_data))
    pattern_suffix = activities_pattern[-1] if activities_pattern else ""
    
    return explore(pattern_suffix, config, metadata)


def _max_matching_traces(pattern: str, count_table_df: DataFrame, trace_count: int) -> int:
    """Return an upper bound on the number of traces that match the pattern, using only the Count table.

    A trace matches an OR-branch only if it contains every required pair of
    that branch, so the branch matches at most as many traces as its rarest
    required pair has completions. The bound for the pattern is the sum of the
    branch bounds, capped at ``trace_count``.
    """
    required: Dict[int, set] = {branch_id: set() for branch_id in range(len(extract_siesta_pairs(pattern)))}
    for pair in extract_responded_pairs(pattern):
        if not (pair.source_quantifier.can_skip() or pair.target_quantifier.can_skip()):
            required[pair.branch_id].add((pair.source.label, pair.target.label))

    all_pairs = set().union(*required.values())
    completions = {
        (row["source"], row["target"]): row["total_completions"]
        for row in count_table_df.filter(build_exact_pair_predicate(all_pairs)).collect()
    }
    # A branch without required pairs (e.g. a single activity) is not bounded by the table.
    bound = sum(
        min((completions.get(pair, 0) for pair in pairs), default=trace_count)
        for pairs in required.values()
    )
    return min(bound, trace_count)


def fast_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """Rank all candidate next activities by an estimated support from the Count table.

    The estimated support of a candidate is the smaller of the completions of
    the pair (last activity, candidate) and the upper bound on the traces that
    match the current pattern, divided by the trace count. The estimate is an
    upper bound: the exact support, as computed by ``accurate_exploration``, is
    never higher.

    Args:
        config: Query configuration; the pattern is read from
            ``config["query"]["pattern"]``.
        metadata: Metadata of the log, including its trace count.

    Returns:
        A DataFrame with the columns ``next_activity`` and ``support``,
        sorted by descending support.
    """
    pattern = config.get("query", {}).get("pattern", "")
    activities_pattern = [activity["label"] for activity in split_pattern_to_list(pattern)]
    pattern_suffix = activities_pattern[-1] if activities_pattern else ""

    count_table_df = get_storage_manager().read_count_table(metadata)
    trace_count = metadata.trace_count or 0
    if trace_count > 0:
        upper_bound = _max_matching_traces(pattern, count_table_df, trace_count)
        support = F.least(col("total_completions"), F.lit(upper_bound)) / trace_count
    else:
        support = F.lit(0.0)

    # Candidates are the activities that follow the last activity of the pattern.
    return count_table_df.filter(col("source") == pattern_suffix) \
        .select(col("target").alias("next_activity"), support.alias("support")) \
        .sort(col("support"), ascending=False)


def hybrid_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """Rank candidates with the fast mode and compute exact support for the top k.

    The value k is read from ``config["query"]["explore_k"]``. If k is 0 (the
    default), the fast-mode estimates are returned unchanged; otherwise only
    the k candidates with the highest estimated support are evaluated with
    ``explore`` and returned.

    Args:
        config: Query configuration containing the pattern and ``explore_k``.
        metadata: Metadata of the log, including its trace count.

    Returns:
        A DataFrame with the columns ``next_activity`` and ``support``,
        sorted by descending support.
    """
    pattern_data = split_pattern_to_list(config.get("query", {}).get("pattern", ""))
    activities_pattern = list(map(lambda x: x.get("label"), pattern_data))
    pattern_suffix = activities_pattern[-1] if activities_pattern else ""
    
    # A value of 0 (the default) selects the fast exploration alone.
    k = config.get("query", {}).get("explore_k", 0)

    fast_propositions = fast_exploration(config, metadata)
    if k == 0:
        return fast_propositions
    else:
        top_k = [row["next_activity"] for row in fast_propositions.limit(k).select(col("next_activity")).collect()]
        return explore(pattern_suffix, config, metadata, candidate_targets=top_k)
    

def process_exploration_query(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """Run an exploration query in the mode given by the configuration.

    Args:
        config: Query configuration; the mode is read from
            ``config["query"]["explore_mode"]`` (``fast``, ``accurate`` or
            ``hybrid``; default ``accurate``) and the minimum support from
            ``config["support_threshold"]`` (default 0.0).
        metadata: Metadata of the log, including its trace count.

    Returns:
        A dictionary with the status ``code``, the ``explored`` candidates
        whose support reaches the threshold (each a dictionary with
        ``next_activity`` and ``support``) and the execution ``time`` in
        seconds.

    Raises:
        ValueError: If the exploration mode is not supported.
    """
    mode = config.get("query", {}).get("explore_mode", "accurate")
    support_threshold = config.get("support_threshold", 0.0) 
    result = None

    start = time.time()

    if mode == "fast":
        result = fast_exploration(config, metadata).collect()
    elif mode == "accurate":
        result = accurate_exploration(config, metadata).collect()
    elif mode == "hybrid":
        result = hybrid_exploration(config, metadata).collect()
    else:
        raise ValueError(f"Invalid exploration mode: {mode}. Supported modes are 'fast', 'accurate', and 'hybrid'.")
    
    timedif = time.time() - start

    result = [row.asDict() for row in result if row["support"] >= support_threshold]

    logger.info(f"Exploration query processed in {timedif:.2f} seconds using mode '{mode}'.")

    return {"code": 200, "explored": result, "time": timedif}