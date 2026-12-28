"""Statistics query processor.

Decompose a SeQL pattern into its consecutive activity pairs and return the
pre-aggregated statistics stored in the Count table for each pair.
"""
import time
from typing import Dict, Any
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.modules.querying.parse_seql import extract_responded_pairs
from siesta.model.StorageModel import MetaData

import logging
logger = logging.getLogger(__name__)


def process_stats_query(config: Dict[str, Any], metadata: MetaData) -> Dict[str, Any]:
    """Return the Count table statistics for every activity pair of the query pattern.

    Args:
        config: Query configuration; the pattern is read from
            ``config["query"]["pattern"]``.
        metadata: Metadata of the log, used to locate the Count table.

    Returns:
        A dictionary with the status ``code``, the execution ``time`` in
        seconds and the ``pairs``: one entry per pair, with its ``source``,
        ``target`` and the remaining Count table columns, ordered by source and
        target. Pairs that do not appear in the Count table are omitted.
    """
    spark = get_spark_session()
    count_table = get_storage_manager().read_count_table(metadata)

    start_time = time.time()
    pair_branches = set([(x.source.label, x.target.label) for x in extract_responded_pairs(config.get("query", {}).get("pattern", ""))])
    
    
    # An explicit schema is given, because Spark cannot infer one from an empty list.
    pairs_df = spark.createDataFrame(list(pair_branches), "source string, target string")
    rows = count_table.join(pairs_df, on=["source", "target"], how="inner").orderBy("source", "target").collect()

    end_time = time.time()
    logger.info(f"Stats Query completed in {end_time - start_time:.2f} seconds")

    return {"code": 200, "time": end_time - start_time, "pairs": [row.asDict() for row in rows]}