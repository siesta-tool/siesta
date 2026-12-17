import time
from typing import Any, Dict, Optional
from siesta.core.logger import timed
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.functions import col
from siesta.modules.query.parse_seql import extract_responded_pairs, extract_siesta_pairs, split_pattern_to_list
from siesta.modules.query.processors.detection_query import build_exact_pair_predicate, detect

import logging
logger = logging.getLogger(__name__)


def explore(pattern_suffix: str, config: Dict[str, Any], metadata: MetaData,  candidate_targets: Optional[list] = None) -> DataFrame:
    """
    Retrieves candidate target activities that follow the given pattern suffix and calculates their support.
    
    :param pattern_suffix: The last activity in the current pattern to find candidate targets for.
    :param config: The current query configuration containing the pattern to explore.
    :param metadata: The metadata containing information about the event log, including trace count.
    :param candidate_targets: Optional list of candidate target activities to filter the results.
    :return: A DataFrame with candidate target activities and their corresponding support values, sorted by support.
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

    # Fix support by dividing by total trace count, and sort by support
    result_df = spark.createDataFrame(propositions, ["next_activity", "support"]) \
        .withColumn("support", col("support") / trace_count) \
        .sort(col("support"), ascending=False)

    return result_df


def accurate_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """
    Retrieves candidate target activities based on the last activity in the current pattern 
    and calculates their support using the detection query.

    :param config: The current query configuration containing the pattern to explore.
    :param metadata: The metadata containing information about the event log, including trace count.
    :return: A DataFrame with candidate target activities and their corresponding support values, sorted by support.
    """
    # Extract the current pattern from the config and determine the last activity to find candidate targets
    pattern_data = split_pattern_to_list(config.get("query", {}).get("pattern", ""))
    activities_pattern = list(map(lambda x: x.get("label"), pattern_data))
    pattern_suffix = activities_pattern[-1] if activities_pattern else ""
    
    # Retrieve candidate target activities that follow the last activity in the pattern and calculate their support
    return explore(pattern_suffix, config, metadata)


def _max_matching_traces(pattern: str, count_table_df: DataFrame, trace_count: int) -> int:
    """
    Upper bound on the number of traces that match the pattern, from the count table only.

    A trace matches an OR-branch only if it contains every required pair of that branch, so
    the branch matches at most as many traces as its rarest required pair has completions.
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
    # A branch without required pairs (e.g. a single activity) is not bounded by the table
    bound = sum(
        min((completions.get(pair, 0) for pair in pairs), default=trace_count)
        for pairs in required.values()
    )
    return min(bound, trace_count)


def fast_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """
    Retrieves candidate target activities based on the last activity in the current pattern 
    and estimates their support using pre-aggregated counts.

    The estimate is an upper bound: the real support, as computed by accurate_exploration,
    is never higher.

    :param config: The current query configuration containing the pattern to explore.
    :param metadata: The metadata containing information about the event log, including trace count.
    :return: A DataFrame with candidate target activities and their estimated support values, sorted by support.
    """
    # Extract the current pattern from the config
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

    # Find candidate target activities that follow the last activity in the pattern
    return count_table_df.filter(col("source") == pattern_suffix) \
        .select(col("target").alias("next_activity"), support.alias("support")) \
        .sort(col("support"), ascending=False)


def hybrid_exploration(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    # Extract the current pattern from the config
    pattern_data = split_pattern_to_list(config.get("query", {}).get("pattern", ""))
    activities_pattern = list(map(lambda x: x.get("label"), pattern_data))
    pattern_suffix = activities_pattern[-1] if activities_pattern else ""
    
    # Determine the exploration method based on the config (default to fast exploration (0))
    k = config.get("query", {}).get("explore_k", 0)

    fast_propositions = fast_exploration(config, metadata)
    if k == 0:
        return fast_propositions
    else:
        top_k = [row["next_activity"] for row in fast_propositions.limit(k).select(col("next_activity")).collect()]
        return explore(pattern_suffix, config, metadata, candidate_targets=top_k)
    

def process_exploration_query(config: Dict[str, Any], metadata: MetaData) -> DataFrame:
    """
    Process an exploration query based on the specified method in the config.
    
    :param config: The query configuration containing the method and pattern to explore.
    :param metadata: The metadata containing information about the event log, including trace count.
    :return: A dict with the exploration results and execution time (sec).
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