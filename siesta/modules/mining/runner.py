"""
Execution of mining runs.

``MiningRun`` performs incremental constraint discovery: only the traces that have evolved since
the previous run are mined, and the stored constraints are updated accordingly. The scored
constraints are written to a CSV file through the file manager.
"""
import csv
import json
import logging
from pathlib import Path
from typing import Any, Callable, Dict, Iterator

from pyspark.sql import DataFrame, functions as F

from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import release_spark_memory
from siesta.model.StorageModel import MetaData
from siesta.modules.mining.existential import discover_existential
from siesta.modules.mining.negations import discover_negations
from siesta.modules.mining.ordered import discover_ordered
from siesta.modules.mining.positional import discover_positional
from siesta.modules.mining.scoring import score_constraints
from siesta.modules.mining.unordered import discover_unordered

logger = logging.getLogger(__name__)

CATEGORIES = ("positional", "existential", "ordered", "unordered", "negation")


class MiningRun:
    """A single mining run of a log.

    Args:
        module: The mining module, which provides access to storage and the file manager.
        config: The merged mining configuration (see ``siesta.modules.mining.config.MiningConfig``).
    """

    def __init__(self, module: SiestaModule, config: Dict[str, Any]):
        self.config = config
        self.storage = module.storage
        self.files = module.files
        self.metadata: MetaData = module.log_of(config)
        self.name = module.result_name(config, "mining_results")
        self.mined_traces: int | None = None  # Set by mine(): the number of evolved traces mined.

    def _miners(self) -> list[tuple[str, Callable[[DataFrame, MetaData], DataFrame]]]:
        """Return the miners of the requested categories, in a fixed order."""
        include_trace_lists = self.config["include_trace_lists"]
        miners = {
            "positional": discover_positional,
            "existential": discover_existential,
            "ordered": discover_ordered,
            "unordered": discover_unordered,
            "negation": lambda e, m: discover_negations(e, m, include_trace_lists),
        }
        selected = self.config["categories"]
        return [(category, miners[category]) for category in CATEGORIES if category in selected or "*" in selected]

    def mine(self) -> Path:
        """Mine the log incrementally and write the scored constraints to a CSV file.

        A trace has evolved if it received events after the last mining run; with
        ``force_recompute``, or if the log has not been mined yet, every trace counts as evolved.
        The miners receive all events of the evolved traces, not only the new ones, because the
        constraints of a trace depend on all of its events. The stored constraints of the other
        traces are retained.

        Returns:
            The path of the CSV file.
        """
        logger.info(f"Mining log '{self.metadata.log_name}'.")
        self.metadata = self.storage.read_metadata_table(self.metadata)
        incremental = not self.config["force_recompute"] and self.metadata.last_mined_timestamp is not None
        evolved_df = self.storage.read_sequence_table(self.metadata)
        if incremental:
            new_events = self.storage.read_sequence_table(self.metadata, filter_out="mined")
            evolved_df = evolved_df.join(new_events.select("trace_id").distinct(), on="trace_id", how="left_semi")

        # The miners update the stored constraints one category at a time. The mining watermark is
        # cleared until all categories have completed, so that a run that fails, is cancelled or is
        # killed causes the next run to mine all traces again.
        last_mined_timestamp = self.metadata.last_mined_timestamp
        self.metadata.last_mined_timestamp = None
        self.storage.write_metadata_table(self.metadata)

        # The miners do not use the per-event attributes, which are large. Projecting them away
        # before caching also allows Catalyst to prune them from the Delta scan.
        evolved_df = evolved_df.select("trace_id", "activity", "position", "start_timestamp").cache()
        self.mined_traces = evolved_df.select("trace_id").distinct().count()
        logger.info(f"Mining {self.mined_traces} of {self.metadata.trace_count} traces "
                    f"({'evolved since the last mining' if incremental else 'all'}).")

        raw_results = [(category, miner(evolved_df, self.metadata)) for category, miner in self._miners()]
        constraints_df = None
        for category, result in raw_results:
            result = result.withColumn("category", F.lit(category))
            constraints_df = result if constraints_df is None else constraints_df.unionByName(result, allowMissingColumns=True)
        for col_name in ["target", "occurrences"]:
            if col_name not in constraints_df.columns:
                constraints_df = constraints_df.withColumn(col_name, F.lit(None).cast("string"))

        # Advance the watermark to the latest event of the mined traces.
        self.metadata.last_mined_timestamp = evolved_df.agg({"start_timestamp": "max"}).collect()[0][0] \
            if not evolved_df.rdd.isEmpty() else last_mined_timestamp
        evolved_df.unpersist()
        self.storage.write_metadata_table(self.metadata)

        activity_counts = self.storage.read_activity_index(metadata=self.metadata) \
            .groupBy("activity").agg(F.count_distinct("trace_id").alias("activity_trace_count"))
        scored = score_constraints(constraints_df, self.metadata.trace_count, activity_counts, self.config)
        path = self.files.write_csv(scored, self.name)

        for _, result in raw_results:
            result.unpersist(blocking=False)
        release_spark_memory()
        return path


def stream_results(path: Path, elapsed: float) -> Iterator[str]:
    """Stream the mining CSV as a JSON response body without loading it into memory.

    Constraints with high support may list tens of thousands of trace ids in a single
    ``trace_ids`` field, which exceeds the default field size limit of the ``csv`` module
    (128 KiB); the limit is therefore raised.

    Args:
        path: The CSV file produced by ``MiningRun.mine``.
        elapsed: The mining duration in seconds, included in the response body.

    Yields:
        Fragments of the JSON body.
    """
    csv.field_size_limit(10_000_000)
    yield f'{{"code": 200, "time": {json.dumps(elapsed)}, "mined": ['
    try:
        with open(path, "r", newline="") as f:
            for i, row in enumerate(csv.DictReader(f)):
                yield ("," if i else "") + json.dumps(row)
    except Exception:
        logger.exception(f"Failed to parse mining results from {path} while streaming.")
        raise
    yield "]}"
