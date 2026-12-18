"""
Execution of analyser methods.

``AnalysisRun`` holds the state of a single analysis request: it reads the events of the log,
invokes the analysis algorithm, writes the result through the file manager, and returns either
the data or a file, depending on the request.
"""
import datetime
import logging
from pathlib import Path
from typing import Any, Callable, Dict

from pyspark.sql import DataFrame, functions as F

from siesta.core.interfaces import SiestaModule
from siesta.core.taskManager import log_lock
from siesta.modules.analyser.attribute_deviations import ALL_STEPS, compute_attribute_deviations, render_html
from siesta.modules.analyser.bottlenecks import compute_bottlenecks
from siesta.modules.analyser.directly_follows import compute_directly_follows
from siesta.modules.analyser.dm import discover_rare_rules, discover_targeted_rules, save_dm_results
from siesta.modules.analyser.durations import compute_activity_durations, compute_group_durations
from siesta.modules.analyser.loop_detection import compute_loop_detection
from siesta.modules.analyser.ngrams import create_network, discover_ngrams, save_ngram_results
from siesta.modules.analyser.process_model import discover_process_model
from siesta.modules.analyser.temporal_deviations import compute_temporal_deviations
from siesta.modules.analyser.trace_labels import resolve_trace_labels
from siesta.modules.mine.ordered import discover_ordered

logger = logging.getLogger(__name__)


def parse_min_timestamp(iso_str: str | None) -> int | None:
    """Convert an ISO 8601 datetime string to epoch milliseconds.

    Returns:
        The timestamp in milliseconds, or ``None`` if ``iso_str`` is ``None``.
    """
    if iso_str is None:
        return None
    parsed = datetime.datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    return int(parsed.timestamp() * 1000)


class AnalysisRun:
    """A single execution of an analyser method.

    The object is created per request, so that concurrent requests do not share state. Spark
    DataFrames cached during the run are released when it ends.

    Args:
        module: The analyser module, which provides access to storage and the file manager.
        config: The merged configuration of the method (see ``SiestaModule.merge_config``).
        api: ``True`` for an API request, which receives the data or a file response;
            ``False`` for a command-line run, which receives the path of the result file.
    """

    def __init__(self, module: SiestaModule, config: Dict[str, Any], api: bool):
        self.config = config
        self.api = api
        self.storage = module.storage
        self.files = module.files
        self.metadata = module.load_metadata(config)
        self.name = module.result_name(config, "analyser_results")
        self._cached: list[DataFrame] = []

    def run(self, method: str) -> Any:
        """Execute an analysis method by name (e.g. ``directly_follows``).

        Raises:
            ValueError: If the method does not exist.
        """
        handler: Callable[[], Any] | None = getattr(self, f"_{method}", None)
        if handler is None:
            raise ValueError(f"Unknown analyser method: '{method}'")
        logger.info(f"Running {method} on log '{self.metadata.log_name}'.")
        try:
            return handler()
        finally:
            for df in self._cached:
                df.unpersist()

    # ------------------------------------------------------------------
    # Common steps
    # ------------------------------------------------------------------

    def _events(self, dedup: bool = False) -> DataFrame:
        """Read the events of the log, filtered by ``min_timestamp`` and cached for the run.

        Args:
            dedup: Whether to remove events with identical trace, activity and timestamp.
        """
        events_df = self.storage.read_sequence_table(self.metadata)
        if dedup:
            events_df = events_df.dropDuplicates(["trace_id", "activity", "start_timestamp"])
        min_ts = parse_min_timestamp(self.config.get("min_timestamp"))
        if min_ts is not None:
            events_df = events_df.filter(F.col("start_timestamp") >= min_ts)
        return self._cache(events_df)

    def _cache(self, df: DataFrame) -> DataFrame:
        """Cache a DataFrame and register it for release at the end of the run."""
        self._cached.append(df.cache())
        return df

    def _trace_labels(self, events_df: DataFrame) -> DataFrame:
        """Label each trace with its group, as defined by ``separating_key`` and ``separating_groups``."""
        return resolve_trace_labels(events_df, self.config["separating_key"], self.config["separating_groups"])

    def _discover_ordered(self, events_df: DataFrame) -> DataFrame:
        """Discover the ordered constraints of the log.

        The discovery also updates the stored constraints of the log, which the mining module
        modifies as well; the log lock serialises the two.
        """
        with log_lock(self.metadata.storage_namespace, self.metadata.log_name):
            return discover_ordered(events_df, self.metadata)

    def _table(self, result: Any, name: str | None = None) -> Any:
        """Write a tabular result to CSV and return it in the form the caller expects.

        Args:
            result: A pandas DataFrame or an iterable of row dictionaries.
            name: The file name; defaults to the result name of the run.

        Returns:
            For the command line, the file path. For the API, a CSV file response if
            ``return_csv`` is set, otherwise the rows as ``{"code": 200, "data": [...]}``.
        """
        path = self.files.write_csv(result, name or self.name)
        logger.info(f"Completed. Results written to {path}.")
        if not self.api:
            return path
        if self.config.get("return_csv"):
            return self.files.file_response(path, "text/csv")
        return {"code": 200, "data": self.files.read_csv(path)}

    def _json(self, body: Dict[str, Any], file_body: Any = None, suffix: str = "") -> Any:
        """Return a JSON result.

        Args:
            body: The response body returned to API requests.
            file_body: The content written to file for command-line runs; defaults to ``body``.
            suffix: A suffix appended to the result file name.

        Returns:
            ``body`` for the API, or the path of the written file for the command line.
        """
        if self.api:
            return body
        path = self.files.write_json(body if file_body is None else file_body, self.name + suffix)
        logger.info(f"Results written to {path}.")
        return path

    def _file(self, path: Path, media_type: str) -> Any:
        """Return a file response for the API, or the file path for the command line."""
        return self.files.file_response(path, media_type) if self.api else path

    # ------------------------------------------------------------------
    # Core analysis
    # ------------------------------------------------------------------

    def _directly_follows(self) -> Any:
        result_df = compute_directly_follows(
            events_df=self._events(),
            trace_count=self.metadata.trace_count,
            end_time=self.config["end_time"],
            support_threshold=self.config["support_threshold"],
            filter_out=self.config["filter_out"],
            include_traces=self.config["include_traces"],
        )
        result_pd = result_df.toPandas()
        if self.config["include_traces"] and "trace_ids" in result_pd.columns:
            result_pd["trace_ids"] = result_pd["trace_ids"].apply(lambda x: ",".join(sorted(x)) if x else "")
        return self._table(result_pd)

    def _loop_detection(self) -> Any:
        result = compute_loop_detection(
            events_df=self._events(),
            grouping_key=self.config["grouping_key"],
            grouping_value=self.config["grouping_value"],
            support_threshold=self.config["support_threshold"],
            filter_out=self.config["filter_out"],
            top_k=self.config["top_k"],
            trace_based=self.config["trace_based"],
            max_pattern_length=self.config["max_pattern_length"],
            include_repeats=self.config["include_repeats"],
            with_time_stats=self.config["with_time_stats"],
            with_distribution=self.config["with_distribution"],
        )
        logger.info(
            f"Completed. Found {len(result['self_loops'])} self-loop type(s), "
            f"{len(result['non_self_loops'])} non-self-loop type(s), and "
            f"{len(result['repeated_patterns'])} repeated-pattern type(s)."
        )
        return self._json({"code": 200, **result}, file_body=result)

    def _durations(self) -> Any:
        events_df = self._events()
        common = dict(events_df=events_df, end_time=self.config["end_time"],
                      grouping_key=self.config["grouping_key"], grouping_value=self.config["grouping_value"])
        if self.config["duration_mode"] == "group":
            result_df = compute_group_durations(**common)
        else:
            result_df = compute_activity_durations(**common, per_group=self.config["per_group"])
        return self._table(result_df.toPandas())

    def _attribute_deviations(self) -> Any:
        events_df = self._events()
        total_traces = self.metadata.trace_count
        if self.config["on_rare"] is not None:
            events_df, total_traces = self._rare_traces(events_df, float(self.config["on_rare"]))

        records, active_steps = compute_attribute_deviations(
            events_df=events_df,
            total_traces=total_traces,
            steps=self.config.get("steps", list(ALL_STEPS)),
            excluded_keys=self.config["excluded_attributes"],
            surprise_threshold=self.config["surprise_threshold"],
            zscore_threshold=self.config["zscore_threshold"],
            n_buckets=self.config["n_buckets"],
            ngram_n=self.config["ngram_n"],
            min_group_size=self.config["min_group_size"],
            support_threshold=self.config["support_threshold"],
            filter_out=self.config["filter_out"],
        )
        logger.info(f"Completed. {len(records)} deviation records found.")

        log_name = self.config["log_name"]
        name = f"{self.name}_deviations"
        match self.config["output_format"]:
            case "csv":
                step_keys = sorted({key for rec in records for key in rec.get("scores", {})})
                rows = [{
                    **{k: v for k, v in rec.items() if k not in ("flagged_by", "scores")},
                    "flagged_by": "|".join(rec.get("flagged_by", [])),
                    **{f"score_{key}": rec["scores"].get(key, "") for key in step_keys},
                } for rec in records]
                return self._file(self.files.write_csv(rows, name), "text/csv")
            case "html":
                return self._file(self.files.write_text(render_html(records, log_name, active_steps), name, ".html"), "text/html")
            case _:
                return self._json({"code": 200, "log_name": log_name, "total_deviations": len(records),
                                   "deviations": records}, suffix="_deviations")

    def _rare_traces(self, events_df: DataFrame, threshold: float) -> tuple[DataFrame, int]:
        """Select the events of traces that violate a frequent ordered constraint.

        A trace is selected if it does not satisfy at least one ordered constraint whose support
        is at least ``threshold``. If no constraint reaches the threshold, all events are kept.

        Returns:
            The selected events and the number of selected traces.
        """
        logger.info("on_rare set: discovering ordered constraints and filtering to non-satisfying traces "
                    f"for support >= {threshold}.")
        ordered_constraints = self._cache(self._discover_ordered(events_df).select("template", "source", "target", "trace_id"))
        high_supported = (
            ordered_constraints
            .groupBy("template", "source", "target")
            .agg(F.countDistinct("trace_id").alias("support_count"))
            .withColumn("support", F.col("support_count") / F.lit(self.metadata.trace_count))
            .filter(F.col("support") >= F.lit(threshold))
            .select("template", "source", "target")
        )
        high_constraint_count = high_supported.count()
        if high_constraint_count == 0:
            logger.info("on_rare set: no high-support ordered constraints found; running deviations on all traces.")
            return events_df, self.metadata.trace_count

        satisfied_counts = (
            ordered_constraints
            .join(F.broadcast(high_supported), on=["template", "source", "target"], how="inner")
            .select("trace_id", "template", "source", "target")
            .distinct()
            .groupBy("trace_id")
            .agg(F.count(F.lit(1)).alias("satisfied_high_constraints"))
        )
        rare_trace_ids = (
            events_df.select("trace_id").distinct()
            .join(satisfied_counts, on="trace_id", how="left")
            .fillna({"satisfied_high_constraints": 0})
            .filter(F.col("satisfied_high_constraints") < F.lit(high_constraint_count))
            .select("trace_id")
        )
        filtered = self._cache(events_df.join(F.broadcast(rare_trace_ids), on="trace_id", how="inner"))
        total_traces = rare_trace_ids.count()
        logger.info(f"on_rare set: selected {total_traces} non-satisfying trace(s) out of {self.metadata.trace_count}.")
        return filtered, total_traces

    # ------------------------------------------------------------------
    # Comparison
    # ------------------------------------------------------------------

    def _ngrams(self) -> Any:
        events_df = self._events(dedup=True)
        params = self.config["method_params"]
        results = discover_ngrams(events=events_df, trace_labels=self._trace_labels(events_df), n=params.get("n", 2))
        path = self.files.output_path(self.name, ".csv")
        save_ngram_results(results, str(path), fmt="csv")
        if params.get("vis", False):
            self.files.write_text(create_network(str(path)), self.name, ".html")
        logger.info(f"Completed. Results written to {path}.")
        return {"code": 200, "data": self.files.read_csv(path)} if self.api else path

    def _rare_rules(self) -> Any:
        events_df = self._events(dedup=True)
        result_list = discover_rare_rules(
            ordered_constraints_df=self._discover_ordered(events_df),
            trace_labels=self._trace_labels(events_df),
            trace_count=self.metadata.trace_count,
            support_pct=self.config["support_threshold"],
        )
        return self._rules(result_list)

    def _targeted_rules(self) -> Any:
        events_df = self._events(dedup=True)
        params = self.config["method_params"]
        result_list = discover_targeted_rules(
            ordered_constraints_df=self._discover_ordered(events_df),
            trace_labels=self._trace_labels(events_df),
            target_label=params.get("target_label", 1),
            support_threshold=self.config["support_threshold"],
            filtering_support=params.get("filtering_support", 1),
        )
        return self._rules(result_list)

    def _rules(self, result_list: list) -> Any:
        """Return discovered rules as data for the API, or as a JSON file for the command line."""
        if self.api:
            return {"code": 200, "data": result_list}
        path = self.files.output_path(self.name, ".json")
        save_dm_results(result_list, str(path))
        logger.info(f"Completed. Results written to {path}.")
        return path

    # ------------------------------------------------------------------
    # Process model discovery
    # ------------------------------------------------------------------

    def _dfg_model(self) -> Any:
        return self._process_model("dfg")

    def _bpmn(self) -> Any:
        return self._process_model("bpmn")

    def _petri_net(self) -> Any:
        return self._process_model("petri_net")

    def _process_model(self, algo: str) -> Any:
        """Discover a process model and return the artefact selected by ``output_format``.

        The model file, its PNG rendering and its HTML visualisation are all stored with the
        task; the command line receives the path of the model file.

        Args:
            algo: The discovery algorithm: ``dfg``, ``bpmn`` or ``petri_net``.
        """
        model_path, fmt, png_path, html_path = discover_process_model(
            self._events(), algo=algo, end_time=self.config["end_time"],
            noise_threshold=self.config["noise_threshold"],
        )
        model_out = self.files.copy_in(model_path, self.name, f".{fmt}")
        png_out = self.files.copy_in(png_path, self.name, ".png")
        html_out = self.files.copy_in(html_path, self.name, ".html")
        logger.info(f"{algo} model -> {model_out}  PNG -> {png_out}  HTML -> {html_out}")
        if not self.api:
            return model_out
        output_format = self.config["output_format"]
        if output_format == "png" and png_out:
            return self.files.file_response(png_out, "image/png")
        if output_format == "html" and html_out:
            return self.files.file_response(html_out, "text/html")
        return self.files.file_response(model_out, "application/octet-stream")

    # ------------------------------------------------------------------
    # Bottlenecks and temporal deviations
    # ------------------------------------------------------------------

    def _bottlenecks(self) -> Any:
        result_df = compute_bottlenecks(
            events_df=self._events(),
            trace_count=self.metadata.trace_count,
            end_time=self.config["end_time"],
            grouping_key=self.config["grouping_key"],
            grouping_value=self.config["grouping_value"],
            zscore_threshold=self.config["zscore_threshold"],
            top_k=self.config["top_k"],
            support_threshold=self.config["support_threshold"],
            sigma_multiplier=self.config["sigma_multiplier"],
            order_by=self.config["order_by"],
        )
        return self._table(result_df.toPandas())

    def _temporal_deviations(self) -> Any:
        events_df = self._events()
        result_df = compute_temporal_deviations(
            events_df=events_df,
            trace_labels=self._trace_labels(events_df),
            trace_count=self.metadata.trace_count,
            activity_pairs=self.config["activity_pairs"],
            max_auto_pairs=self.config["max_auto_pairs"],
            min_group_size=self.config["min_group_size"],
            top_k_per_pair=self.config["top_k_per_pair"],
        )
        return self._table(result_df.toPandas())
