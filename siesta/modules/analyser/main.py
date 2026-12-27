"""
Analyser module: process analysis methods over indexed event logs.

Each method is exposed as ``POST /analyser/<method>`` and through the command line. The request
models are defined in ``siesta.modules.analyser.config``, and the methods are executed by
``siesta.modules.analyser.runner.AnalysisRun``.
"""
import logging
from typing import Annotated, Any, Dict

from fastapi import Body
from pydantic import BaseModel, ValidationError

from siesta.api.contract import AttributeDeviationsResponse, LoopDetectionResponse, RowsResponse
from siesta.core.interfaces import SiestaModule, bad_request
from siesta.modules.analyser.config import (
    AttributeDeviationsConfig, BottlenecksConfig, ComparisonConfig, DirectlyFollowsConfig, DurationsConfig,
    LoopDetectionConfig, ProcessModelConfig, TemporalDeviationsConfig, example, media_type,
)
from siesta.modules.analyser.runner import AnalysisRun

logger = logging.getLogger(__name__)

# Request model of each analysis method, keyed by method name.
METHODS: Dict[str, type[BaseModel]] = {
    "directly_follows": DirectlyFollowsConfig,
    "loop_detection": LoopDetectionConfig,
    "durations": DurationsConfig,
    "attribute_deviations": AttributeDeviationsConfig,
    "ngrams": ComparisonConfig,
    "rare_rules": ComparisonConfig,
    "targeted_rules": ComparisonConfig,
    "dfg_model": ProcessModelConfig,
    "bpmn": ProcessModelConfig,
    "petri_net": ProcessModelConfig,
    "bottlenecks": BottlenecksConfig,
    "temporal_deviations": TemporalDeviationsConfig,
}


class Analyser(SiestaModule):
    """Analysis methods over indexed event logs."""

    name = "analyser"
    version = "1.0.0"
    route_prefix = "analyser"

    def startup(self):
        logger.info("Analyser startup complete.")

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        rows = {"response": RowsResponse}
        # Methods that return a CSV file instead of JSON rows with return_csv.
        table = {**rows, "media_type": media_type, "media_types": ("text/csv",)}
        # Methods that return only a file, selected by output_format.
        model = {"media_type": media_type, "media_types": ("application/octet-stream", "image/png", "text/html")}
        return {
            "directly_follows":      ("POST", self.api_directly_follows, table),
            "loop_detection":        ("POST", self.api_loop_detection, {"response": LoopDetectionResponse}),
            "durations":             ("POST", self.api_durations, table),
            "attribute_deviations":  ("POST", self.api_attribute_deviations, {
                "response": AttributeDeviationsResponse, "media_type": media_type, "media_types": ("text/csv", "text/html")}),
            "ngrams":                ("POST", self.api_ngrams, rows),
            "rare_rules":            ("POST", self.api_rare_rules, rows),
            "targeted_rules":        ("POST", self.api_targeted_rules, rows),
            "dfg_model":             ("POST", self.api_dfg_model, model),
            "bpmn":                  ("POST", self.api_bpmn, model),
            "petri_net":             ("POST", self.api_petri_net, model),
            "bottlenecks":           ("POST", self.api_bottlenecks, table),
            "temporal_deviations":   ("POST", self.api_temporal_deviations, table),
        }

    def _api(self, method: str, analyser_config: BaseModel) -> Any:
        """Validate an API request and execute the analysis method.

        Returns:
            The result of the method, or a 400 response body if the request is invalid or the
            log does not exist.
        """
        logger.info(f"{self.name} running {method} via API.")
        try:
            config = self.merge_config(METHODS[method], analyser_config)
            self.require_log(config)
        except (ValueError, ValidationError) as e:
            logger.error(f"Invalid config for {method}: {e}")
            return bad_request(f"Invalid config: {e}")
        return AnalysisRun(self, config, api=True).run(method)

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Run the analysis method named by ``method`` in the file given by ``--analyser_config``.

        Returns:
            The path of the result file, exported to ``output_path`` if configured.
        """
        logger.info(f"{self.name} is running with args: {args}")
        user_config = self.cli_config(args, "analyser_config")
        method = user_config.get("method", "directly_follows")
        if method not in METHODS:
            raise ValueError(f"Unknown analyser method: '{method}'")
        config = self.merge_config(METHODS[method], user_config)
        self.require_log(config)
        self.storage.initialize_db(config)
        return self.export(AnalysisRun(self, config, api=False).run(method), config)

    # ------------------------------------------------------------------
    # API endpoints
    # ------------------------------------------------------------------

    def api_directly_follows(self, analyser_config: Annotated[DirectlyFollowsConfig, Body(
            openapi_examples=example(DirectlyFollowsConfig, "Find directly-following pairs with default settings"))]) -> Any:
        """Find directly-following activity pairs in an indexed event log.

        Returns pairs of consecutive activities with support (fraction of traces where A
        is directly followed by B) and duration statistics in seconds.

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp` as ISO 8601 with millisecond precision.
        - `end_time` *(str | null, default: `null`)* - attribute key for event end timestamp.
            If set, duration = `end_time - start_timestamp` (activity duration).
            If null, duration = `next_start - start_timestamp` (transition time).
        - `support_threshold` *(float [0,1] | null, default: `null`)* - keep pairs with support ≥ threshold. `null` = no filtering.
        - `filter_out` *(bool, default: `false`)* - when `true`, keeps pairs with support ≤ threshold instead.
        - `include_traces` *(bool, default: `false`)* - append a `trace_ids` column to the output.
        - `return_csv` *(bool, default: `false`)* - return a CSV file download instead of a JSON list.
            """
        return self._api("directly_follows", analyser_config)

    def api_loop_detection(self, analyser_config: Annotated[LoopDetectionConfig, Body(
            openapi_examples=example(LoopDetectionConfig, "Detect loops with default settings"))]) -> Any:
        """Detect self-loops, non-self-loops and repeated patterns in an indexed event log.

        A **self-loop** is an activity immediately followed by itself.
        A **non-self-loop** is a minimal cycle A -> … -> A where A does not appear in the body.
        A **repeated pattern** is any contiguous block of 2..max_pattern_length activities
        (e.g. A -> B -> C) that recurs verbatim, non-overlapping, at least twice in a trace;
        only maximal patterns are reported (a shorter pattern fully explained by a longer,
        equally-recurring one is omitted).

        Returns JSON with `self_loops`, `non_self_loops` and `repeated_patterns` arrays. Each
        entry contains the activity pattern, its support fraction across groups, and - when
        `with_time_stats` is true - how much of the trace it typically consumes: average/median
        occurrence count, events consumed (absolute and as a share of the trace length), and
        time consumed (absolute seconds and as a share of the trace's span).

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `grouping_key` *(str | list | null, default: `null`)* - attribute key(s) to group by. `null` = `trace_id`.
        - `grouping_value` *(str | list | dict | null, default: `null`)* - restrict to specific group values.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `support_threshold` *(float [0,1] | null, default: `null`)* - keep loops with support ≥ threshold. `null` = no filtering.
        - `filter_out` *(bool, default: `false`)* - when `true`, keeps loops with support ≤ threshold (rare loops).
        - `top_k` *(int | null, default: `null`)* - keep only the k most-supported loops across all three types. `null` = all.
        - `trace_based` *(bool, default: `false`)* - add a `trace_ids` list to each loop entry (only when grouping by `trace_id`).
        - `max_pattern_length` *(int | "auto", default: `8`)* - longest repeated-pattern block to search for.
            `"auto"` derives `clamp(round(avg_group_length / 2), 2, 8)` from the data.
        - `include_repeats` *(bool, default: `true`)* - when `false`, skip the repeated-pattern search.
        - `with_time_stats` *(bool, default: `true`)* - include the occurrence/cost statistics above.
        - `with_distribution` *(bool, default: `false`)* - additionally emit `time_distribution_sec` and
            `pct_trace_time_distribution` per entry: the min/p10/p25/p50/p75/p90/max/stddev spread of the
            per-trace time each pattern consumes, in absolute seconds and as a share of the trace. Requires
            `with_time_stats`.
        """
        return self._api("loop_detection", analyser_config)

    def api_durations(self, analyser_config: Annotated[DurationsConfig, Body(
            openapi_examples=example(DurationsConfig, "Compute duration statistics with default settings"))]) -> Any:
        """Compute duration statistics for activities or groups in an indexed event log.

        Two modes controlled by `duration_mode`:
        - **`activity`**: avg / min / max duration per activity type; optionally per group when `per_group=true`.
        - **`group`**: total duration per group instance (e.g. per trace).

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `duration_mode` *(str, default: `"activity"`)* - `"activity"` or `"group"`.
        - `end_time` *(str | null, default: `null`)* - attribute key for event end timestamp.
            Activity mode: `end_time - start_timestamp`; group mode: sum of per-event durations.
            If null - activity mode uses transition time; group mode uses `last_start - first_start`.
        - `grouping_key` *(str | list | null, default: `null`)* - attribute key(s) defining groups. `null` = `trace_id`.
        - `grouping_value` *(str | list | null, default: `null`)* - restrict to groups with matching key value(s).
        - `per_group` *(bool, default: `false`)* - `activity` mode only: produce one row per (group, activity).
        - `return_csv` *(bool, default: `false`)* - return a CSV file download instead of a JSON list.
        """
        return self._api("durations", analyser_config)

    def api_attribute_deviations(self, analyser_config: Annotated[AttributeDeviationsConfig, Body(
            openapi_examples=example(AttributeDeviationsConfig, "Detect attribute deviations with default settings"))]) -> Any:
        """Detect anomalous attribute values in an indexed event log using a multi-step pipeline.

        Five steps (all on by default; select via `steps`):
        - **Step 0** - Value frequency: flags values that are globally rare across traces
            (`value_freq_inter`) or appear unusually often within a single trace (`value_freq_intra`).
        - **Step 1** - Activity × Attribute: flags values whose distribution within an activity type
            is anomalous (Laplace surprise for categorical, MAD z-score for numeric).
        - **Step 2** - Position-conditioned: same as step 1 but conditioned on relative position
            within the trace (bucketed).
        - **Step 3** - N-gram context: same as step 1 but conditioned on the n-gram of activities
            ending at this event.
        - **Step 4** - Value transitions: flags rare (prev_value -> curr_value) transitions
            within a trace (categorical attributes only).

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `steps` *(list[int], default: `[0,1,2,3,4]`)* - which steps to run.
        - `excluded_attributes` *(list[str] | null)* - attribute keys to skip (auto-excludes timestamp keys).
        - `surprise_threshold` *(float, default: `4.0`)* - categorical anomaly threshold (−log₂ score).
        - `zscore_threshold` *(float, default: `3.5`)* - numeric anomaly threshold (|robust z-score|).
        - `ngram_n` *(int, default: `2`)* - n-gram length for step 3.
        - `min_group_size` *(int, default: `5`)* - minimum group size for steps 3 and 4.
        - `n_buckets` *(int, default: `5`)* - position buckets for step 2.
        - `support_threshold` *(float | null)* - filter output by inter-trace support [0,1].
        - `filter_out` *(bool, default: `false`)* - when true, keep deviations with support ≤ threshold.
        - `on_rare` *(float [0,1] | null, default: `null`)* - rare-mode threshold.
                When set, run analysis only on traces violating at least one ordered constraint
                whose support is ≥ `on_rare`.
        - `output_format` *(str, default: `"json"`)* - `"json"`, `"csv"`, or `"html"`.
        """
        return self._api("attribute_deviations", analyser_config)

    def api_ngrams(self, analyser_config: Annotated[ComparisonConfig, Body(
            openapi_examples=example(ComparisonConfig, "Compare n-gram frequencies with default settings"))]) -> Any:
        """Compare n-gram frequency distributions between two trace groups.

        Splits traces into two groups based on `separating_key`/`separating_groups` and
        computes n-gram frequency differences (balance/confidence/support statistics).

        **Config fields:**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `method_params` *(object, default: `{"n": 2}`)* - `n` (int) = gram length; `vis` (bool) = generate HTML network.
        - `separating_key` *(str, default: `"activity"`)* - column or attribute key used to label traces into groups.
        - `separating_groups` *(list[list[str]])* - group definitions, e.g. `[["fail", "error"]]`.
        - `support_threshold` *(float [0,1], default: `0.0`)* - minimum support fraction for results.
        """
        return self._api("ngrams", analyser_config)

    def api_rare_rules(self, analyser_config: Annotated[ComparisonConfig, Body(
            openapi_examples=example(ComparisonConfig, "Discover rare rules with default settings", support_threshold=0.1))]) -> Any:
        """Discover directly-following rules that are rare overall but appear in target traces.

        Compares ordered constraints across the two trace groups and returns rules
        whose support is low globally (≤ `support_threshold`) but present in target-group traces.

        **Config fields:**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `separating_key` *(str, default: `"activity"`)* - column or attribute key used to label traces into groups.
        - `separating_groups` *(list[list[str]])* - group definitions, e.g. `[["fail", "error"]]`.
        - `support_threshold` *(float [0,1], default: `0.1`)* - global-support ceiling defining "rare".
        """
        return self._api("rare_rules", analyser_config)

    def api_targeted_rules(self, analyser_config: Annotated[ComparisonConfig, Body(
            openapi_examples=example(ComparisonConfig, "Discover targeted rules with default settings", method_params={"target_label": 1, "filtering_support": 1.0}, support_threshold=0.8))]) -> Any:
        """Discover directly-following rules strongly associated with a target trace group.

        Evaluates which rules are characteristic of the target group using a support-based filter.

        **Config fields:**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `method_params` *(object)* - `target_label` (int, default: `1`), `filtering_support` (float, default: `1`).
        - `separating_key` *(str, default: `"activity"`)* - column or attribute key used to label traces into groups.
        - `separating_groups` *(list[list[str]])* - group definitions, e.g. `[["fail", "error"]]`.
        - `support_threshold` *(float [0,1], default: `0.8`)* - min fraction of target-group traces a rule must cover.
        """
        return self._api("targeted_rules", analyser_config)

    def api_dfg_model(self, analyser_config: Annotated[ProcessModelConfig, Body(
            openapi_examples=example(ProcessModelConfig, "Discover DFG model with default settings"))]) -> Any:
        """Discover a Directly-Follows Graph model from an indexed event log.

        Computes the DFG with our own distributed Spark aggregation (same statistics as
        `directly_follows`, but exported as a process-map model file/visualization
        instead of a stats table).

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `end_time` *(str | null, default: `null`)* - attribute key for activity end timestamp;
            if set, average activity duration is computed and shown inside each node.
        - `noise_threshold` *(float, default: `0.0`)* - fraction of infrequent paths to remove.
        - `output_format` *(str, default: `"model"`)* - `"model"` (native `.xml`), `"png"`, or `"html"`.
        """
        return self._api("dfg_model", analyser_config)

    def api_bpmn(self, analyser_config: Annotated[ProcessModelConfig, Body(
            openapi_examples=example(ProcessModelConfig, "Discover BPMN model with default settings"))]) -> Any:
        """Discover a BPMN process model via pm4py's Inductive Miner, fed by our own
        scalable Spark DFG (no full-log materialization).

        **Config fields:** same as `dfg_model`. `output_format`: `"model"` (native `.bpmn`), `"png"`, or `"html"`.
        """
        return self._api("bpmn", analyser_config)

    def api_petri_net(self, analyser_config: Annotated[ProcessModelConfig, Body(
            openapi_examples=example(ProcessModelConfig, "Discover Petri net model with default settings"))]) -> Any:
        """Discover a (sound, block-structured) Petri net process model via pm4py's
        Inductive Miner, fed by our own scalable Spark DFG (no full-log materialization).

        **Config fields:** same as `dfg_model`. `output_format`: `"model"` (native `.pnml`), `"png"`, or `"html"`.
        """
        return self._api("petri_net", analyser_config)

    def api_bottlenecks(self, analyser_config: Annotated[BottlenecksConfig, Body(
            openapi_examples=example(BottlenecksConfig, "Detect bottleneck activity pairs with default settings"))]) -> Any:
        """Surface activity-pair "regions" that are both common among traces and take
        unusually long relative to other common regions.

        A pair passes two clauses to be flagged `is_bottleneck`: (1) `support` (fraction of
        groups containing the pair) at or above `support_threshold`, i.e. "common"; and
        (2) `avg_duration_sec` above `mean + sigma_multiplier * stddev`, computed over the
        pairs that passed clause 1 - i.e. "unusually long relative to other common regions".
        The response's `bottleneck_cutoff_sec` records that computed threshold.

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `end_time` *(str | null, default: `null`)* - attribute key for event end timestamp.
        - `grouping_key` *(str | list | null, default: `null`)* - attribute key(s) defining what counts as
            "adjacent" events; `null` = `trace_id`.
        - `grouping_value` *(str | list | null, default: `null`)* - restrict to groups with matching key value(s).
        - `zscore_threshold` *(float, default: `3.5`)* - robust (MAD-based) z-score threshold for the separate
            `flagged`/`zscore` columns (kept for backward compatibility; independent of `is_bottleneck`).
        - `top_k` *(int | null, default: `null`)* - keep only the k pairs ranked first by `order_by`.
        - `return_csv` *(bool, default: `false`)* - return a CSV file download instead of a JSON list.
        - `support_threshold` *(float [0,1], default: `0.0`)* - minimum support for a pair to count as "common".
        - `sigma_multiplier` *(float, default: `3.0`)* - standard deviations above the mean required for `is_bottleneck`.
        - `order_by` *(str, default: `"impact_score"`)* - `"impact_score"`, `"avg_duration_sec"`, or `"median_duration_sec"`.
        """
        return self._api("bottlenecks", analyser_config)

    def api_temporal_deviations(self, analyser_config: Annotated[TemporalDeviationsConfig, Body(
            openapi_examples=example(TemporalDeviationsConfig, "Discover duration-based discriminating rules with default settings", separating_groups=[["rejected"]], top_k_per_pair=3))]) -> Any:
        """Discover duration-based discriminating rules between groups of traces.

        For instance, this may reveal that applications in which a manual review and a
        credit reassessment occur within five minutes of each other are significantly
        more likely to be rejected - a pattern conditioned on timing, not just sequence.

        **Config fields:**
        - `log_name` *(str)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `min_timestamp` *(str | null, default: `null`)* - lower bound on `start_timestamp`.
        - `separating_key` *(str, default: `"activity"`)* - column or attribute key used to label traces into groups.
        - `separating_groups` *(list[list[str]])* - group definitions, e.g. `[["rejected"]]`.
        - `activity_pairs` *(list[[str,str]] | null)* - explicit pairs to check; `null` = auto-derive top `max_auto_pairs`.
        - `max_auto_pairs` *(int, default: `50`)* - cap on auto-derived candidate pairs.
        - `min_group_size` *(int, default: `5`)* - minimum combined trace count required to keep a result.
        - `top_k_per_pair` *(int | null, default: `null`)* - keep only the k best thresholds per pair.
        - `return_csv` *(bool, default: `false`)* - return a CSV file download instead of a JSON list.
        """
        return self._api("temporal_deviations", analyser_config)
