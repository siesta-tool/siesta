"""
Execution of analyser methods.

``AnalysisRun`` holds the state of a single analysis request. ``compute`` reads the events of the
log and invokes the analysis algorithm, returning the result as data (an ``AnalysisResult``);
``present`` writes it through the file manager and returns either the data or a file, depending
on the request. ``run`` does both. Pipelines (``siesta.modules.pipelines``) use ``compute`` alone.
"""
import datetime
import logging
import zoneinfo
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List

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
from siesta.modules.mining.ordered import discover_ordered

logger = logging.getLogger(__name__)


def parse_min_timestamp(iso_str: str | None) -> float | None:
    """Convert an ISO 8601 datetime string to epoch seconds, the unit of ``start_timestamp``.

    Milliseconds are kept as the fraction. A datetime without an offset is in the time zone of the
    Spark session, as the indexer reads timestamps without an offset in it.

    Returns:
        The timestamp in seconds, or ``None`` if ``iso_str`` is ``None``.
    """
    if iso_str is None:
        return None
    parsed = datetime.datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_session_time_zone())
    return parsed.timestamp()


def _session_time_zone() -> datetime.tzinfo | None:
    """The time zone of the Spark session, or ``None`` (local time) if Python does not know it."""
    from siesta.core.sparkManager import get_spark_session
    name = get_spark_session().conf.get("spark.sql.session.timeZone", None)
    try:
        return zoneinfo.ZoneInfo(name) if name else None
    except (zoneinfo.ZoneInfoNotFoundError, ValueError):
        return None


# ----------------------------------------------------------------------
# Results of the analysis methods, as data
# ----------------------------------------------------------------------

@dataclass
class TableResult:
    """A tabular result: a pandas DataFrame or a list of row dictionaries, or a CSV file
    already written to ``path``."""
    rows: Any = None
    path: Path | None = None


@dataclass
class JsonResult:
    """A structured result. ``body`` is the response body for the API; ``file_body`` the
    content written to file on the command line (defaults to ``body``)."""
    body: Dict[str, Any]
    file_body: Any = None
    suffix: str = ""


@dataclass
class RulesResult:
    """Discovered rules, as a list of dictionaries."""
    rules: List[Dict[str, Any]]


@dataclass
class DeviationsResult:
    """Attribute deviation records and the steps that produced them."""
    records: List[Dict[str, Any]]
    active_steps: Any
    log_name: str


@dataclass
class ModelResult:
    """A discovered process model: its native file, PNG rendering and HTML visualisation."""
    model: Path
    png: Path | None
    html: Path | None
    algo: str
    extras: Dict[str, Any] = field(default_factory=dict)


AnalysisResult = TableResult | JsonResult | RulesResult | DeviationsResult | ModelResult


class AnalysisRun:
    """A single execution of an analyser method.

    The object is created per request, so that concurrent requests do not share state. Spark
    DataFrames cached during the run are released when it ends.

    Args:
        module: The analyser module, which provides access to storage and the file manager.
        config: The merged configuration of the method (see ``SiestaModule.merge_config``).
        api: ``True`` for an API request, which receives the data or a file response;
            ``False`` for a command-line run, which receives the path of the result file.
        use_stored_constraints: Whether the methods that need the ordered constraints of the
            log (``rare_rules``, ``targeted_rules`` and ``attribute_deviations`` with
            ``on_rare``) read the stored constraints, kept up to date incrementally by the
            mining module, instead of discovering them again from all events.
        target_traces: A DataFrame with a ``trace_id`` column. If given, it defines the target
            group of the comparative methods (label 1) instead of ``separating_key`` and
            ``separating_groups``.
    """

    def __init__(self, module: SiestaModule, config: Dict[str, Any], api: bool,
                 use_stored_constraints: bool = False, target_traces: DataFrame | None = None):
        self.config = config
        self.api = api
        self.storage = module.storage
        self.files = module.files
        self.metadata = module.load_metadata(config)
        self.name = module.result_name(config, "analyser_results")
        self.use_stored_constraints = use_stored_constraints
        self.target_traces = target_traces
        self._cached: list[DataFrame] = []
        self._events_cache: Dict[bool, DataFrame] = {}
        self._trace_count: int | None = None

    def run(self, method: str) -> Any:
        """Execute an analysis method by name (e.g. ``directly_follows``) and present its result.

        Raises:
            ValueError: If the method does not exist.
        """
        return self.present(self.compute(method))

    def compute(self, method: str) -> AnalysisResult:
        """Execute an analysis method by name and return its result as data.

        Raises:
            ValueError: If the method does not exist.
        """
        handler: Callable[[], AnalysisResult] | None = getattr(self, f"_{method}", None)
        if handler is None:
            raise ValueError(f"Unknown analyser method: '{method}'")
        logger.info(f"Running {method} on log '{self.metadata.log_name}'.")
        try:
            return handler()
        finally:
            for df in self._cached:
                df.unpersist()
            self._cached.clear()
            self._events_cache.clear()

    def present(self, result: AnalysisResult) -> Any:
        """Return a result in the form the caller expects (see ``_table``, ``_json`` and ``_file``)."""
        match result:
            case TableResult():
                return self._table(result)
            case JsonResult():
                return self._json(result.body, result.file_body, result.suffix)
            case RulesResult():
                return self._rules(result.rules)
            case DeviationsResult():
                return self._present_deviations(result)
            case ModelResult():
                return self._present_model(result)
        raise TypeError(f"Unknown analysis result: {type(result).__name__}")

    # ------------------------------------------------------------------
    # Common steps
    # ------------------------------------------------------------------

    def _events(self, dedup: bool = False) -> DataFrame:
        """Read the events of the log, filtered by ``min_timestamp`` and cached for the run.

        Args:
            dedup: Whether to remove events with identical trace, activity and timestamp.
        """
        if dedup in self._events_cache:
            return self._events_cache[dedup]
        events_df = self.storage.read_sequence_table(self.metadata)
        if dedup:
            events_df = events_df.dropDuplicates(["trace_id", "activity", "start_timestamp"])
        min_ts = parse_min_timestamp(self.config.get("min_timestamp"))
        if min_ts is not None:
            events_df = events_df.filter(F.col("start_timestamp") >= min_ts)
        self._events_cache[dedup] = self._cache(events_df)
        return self._events_cache[dedup]

    @property
    def trace_count(self) -> int:
        """The number of traces the method analyses, the denominator of trace supports.

        It is the trace count of the log, unless ``min_timestamp`` excludes events; then it is
        the number of traces that still have events.
        """
        if self._trace_count is None:
            if parse_min_timestamp(self.config.get("min_timestamp")) is None:
                self._trace_count = self.metadata.trace_count
            else:
                self._trace_count = self._events().select("trace_id").distinct().count()
        return self._trace_count

    def _cache(self, df: DataFrame) -> DataFrame:
        """Cache a DataFrame and register it for release at the end of the run."""
        self._cached.append(df.cache())
        return df

    def _trace_labels(self, events_df: DataFrame) -> DataFrame:
        """Label each trace with its group (1 for the target group, 0 otherwise).

        The target group is ``target_traces`` if given, otherwise as defined by
        ``separating_key`` and ``separating_groups``.
        """
        if self.target_traces is not None:
            targets = self.target_traces.select("trace_id").distinct().withColumn("_target", F.lit(1))
            return (events_df.select("trace_id").distinct()
                    .join(F.broadcast(targets), on="trace_id", how="left")
                    .select("trace_id", F.coalesce(F.col("_target"), F.lit(0)).alias("label")))
        return resolve_trace_labels(events_df, self.config["separating_key"], self.config["separating_groups"])

    def _discover_ordered(self, events_df: DataFrame) -> DataFrame:
        """Return the ordered constraints of the log, one row per constraint and trace.

        With ``use_stored_constraints``, the stored constraints are read; they are maintained
        incrementally by the mining module. Otherwise they are discovered from ``events_df``,
        which also updates the stored constraints of the log, which the mining module modifies
        as well; the log lock serialises the two.
        """
        if self.use_stored_constraints:
            return self.storage.read_ordered_constraints(self.metadata)
        with log_lock(self.metadata.storage_namespace, self.metadata.log_name):
            return discover_ordered(events_df, self.metadata)

    def _table(self, result: TableResult) -> Any:
        """Write a tabular result to CSV, unless already written, and return it in the form the
        caller expects.

        Returns:
            For the command line, the file path. For the API, a CSV file response if
            ``return_csv`` is set, otherwise the rows as ``{"code": 200, "data": [...]}``.
        """
        path = result.path or self.files.write_csv(result.rows, self.name)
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

    def _directly_follows(self) -> TableResult:
        result_df = compute_directly_follows(
            events_df=self._events(),
            trace_count=self.trace_count,
            end_time=self.config["end_time"],
            support_threshold=self.config["support_threshold"],
            filter_out=self.config["filter_out"],
            include_traces=self.config["include_traces"],
        )
        result_pd = result_df.toPandas()
        if self.config["include_traces"] and "trace_ids" in result_pd.columns:
            result_pd["trace_ids"] = result_pd["trace_ids"].apply(lambda x: ",".join(sorted(x)) if x else "")
        return TableResult(result_pd)

    def _loop_detection(self) -> JsonResult:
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
        return JsonResult({"code": 200, **result}, file_body=result)

    def _durations(self) -> TableResult:
        events_df = self._events()
        common = dict(events_df=events_df, end_time=self.config["end_time"],
                      grouping_key=self.config["grouping_key"], grouping_value=self.config["grouping_value"])
        if self.config["duration_mode"] == "group":
            result_df = compute_group_durations(**common)
        else:
            result_df = compute_activity_durations(**common, per_group=self.config["per_group"])
        return TableResult(result_df.toPandas())

    def _attribute_deviations(self) -> DeviationsResult:
        events_df = self._events()
        total_traces = self.trace_count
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
        return DeviationsResult(records, active_steps, self.config["log_name"])

    @staticmethod
    def deviation_rows(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Flatten deviation records into CSV rows, one ``score_<step>`` column per step."""
        step_keys = sorted({key for rec in records for key in rec.get("scores", {})})
        return [{
            **{k: v for k, v in rec.items() if k not in ("flagged_by", "scores")},
            "flagged_by": "|".join(rec.get("flagged_by", [])),
            **{f"score_{key}": rec["scores"].get(key, "") for key in step_keys},
        } for rec in records]

    def _present_deviations(self, result: DeviationsResult) -> Any:
        records = result.records
        name = f"{self.name}_deviations"
        match self.config["output_format"]:
            case "csv":
                return self._file(self.files.write_csv(self.deviation_rows(records), name), "text/csv")
            case "html":
                return self._file(self.files.write_text(render_html(records, result.log_name, result.active_steps), name, ".html"), "text/html")
            case _:
                return self._json({"code": 200, "log_name": result.log_name, "total_deviations": len(records),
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
            return events_df, self.trace_count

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

    def _ngrams(self) -> TableResult:
        events_df = self._events(dedup=True)
        params = self.config["method_params"]
        results = discover_ngrams(events=events_df, trace_labels=self._trace_labels(events_df), n=params.get("n", 2))
        path = self.files.output_path(self.name, ".csv")
        save_ngram_results(results, str(path), fmt="csv")
        if params.get("vis", False):
            self.files.write_text(create_network(str(path)), self.name, ".html")
        return TableResult(path=path)

    def _rare_rules(self) -> RulesResult:
        events_df = self._events(dedup=True)
        result_list = discover_rare_rules(
            ordered_constraints_df=self._discover_ordered(events_df),
            trace_labels=self._trace_labels(events_df),
            trace_count=self.trace_count,
            support_pct=self.config["support_threshold"],
        )
        return RulesResult(result_list)

    def _targeted_rules(self) -> RulesResult:
        events_df = self._events(dedup=True)
        params = self.config["method_params"]
        result_list = discover_targeted_rules(
            ordered_constraints_df=self._discover_ordered(events_df),
            trace_labels=self._trace_labels(events_df),
            target_label=params.get("target_label", 1),
            support_threshold=self.config["support_threshold"],
            filtering_support=params.get("filtering_support", 1),
        )
        return RulesResult(result_list)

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

    def _dfg_model(self) -> ModelResult:
        return self._process_model("dfg")

    def _bpmn(self) -> ModelResult:
        return self._process_model("bpmn")

    def _petri_net(self) -> ModelResult:
        return self._process_model("petri_net")

    def _process_model(self, algo: str) -> ModelResult:
        """Discover a process model and store the model file, its PNG rendering and its HTML
        visualisation with the task.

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
        return ModelResult(model_out, png_out, html_out, algo)

    def _present_model(self, result: ModelResult) -> Any:
        """Return the artefact selected by ``output_format``; the command line receives the
        path of the model file."""
        if not self.api:
            return result.model
        output_format = self.config["output_format"]
        if output_format == "png" and result.png:
            return self.files.file_response(result.png, "image/png")
        if output_format == "html" and result.html:
            return self.files.file_response(result.html, "text/html")
        return self.files.file_response(result.model, "application/octet-stream")

    # ------------------------------------------------------------------
    # Bottlenecks and temporal deviations
    # ------------------------------------------------------------------

    def _bottlenecks(self) -> TableResult:
        result_df = compute_bottlenecks(
            events_df=self._events(),
            trace_count=self.trace_count,
            end_time=self.config["end_time"],
            grouping_key=self.config["grouping_key"],
            grouping_value=self.config["grouping_value"],
            zscore_threshold=self.config["zscore_threshold"],
            top_k=self.config["top_k"],
            support_threshold=self.config["support_threshold"],
            sigma_multiplier=self.config["sigma_multiplier"],
            order_by=self.config["order_by"],
        )
        return TableResult(result_df.toPandas())

    def _temporal_deviations(self) -> TableResult:
        events_df = self._events()
        result_df = compute_temporal_deviations(
            events_df=events_df,
            trace_labels=self._trace_labels(events_df),
            trace_count=self.trace_count,
            activity_pairs=self.config["activity_pairs"],
            max_auto_pairs=self.config["max_auto_pairs"],
            min_group_size=self.config["min_group_size"],
            top_k_per_pair=self.config["top_k_per_pair"],
        )
        return TableResult(result_df.toPandas())
