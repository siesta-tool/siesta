"""
Mining module: incremental discovery of declarative constraints from indexed event logs.

The request model is defined in ``siesta.modules.mine.config`` and the mining procedure in
``siesta.modules.mine.runner``.
"""
import logging
import time
from typing import Annotated, Any

from fastapi import Body
from fastapi.responses import StreamingResponse
from pydantic import ValidationError

from siesta.api.contract import MiningResponse
from siesta.core.interfaces import SiestaModule, bad_request
from siesta.core.taskManager import log_lock
from siesta.modules.mine.config import DEFAULT_MINING_CONFIG, MiningConfig  # noqa: F401 (re-exported)
from siesta.modules.mine.runner import MiningRun, stream_results

logger = logging.getLogger(__name__)


class Mining(SiestaModule):
    """Declarative constraint mining over indexed event logs."""

    name = "miner"
    version = "1.0.0"
    route_prefix = "mining"

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        return {"run": ("POST", self.api_run, {"response": MiningResponse})}

    def startup(self):
        logger.info("Startup complete.")

    def api_run(self, mining_config: Annotated[MiningConfig, Body(openapi_examples={
        "default": {
            "summary": "Mine all constraint categories with default settings",
            "value": {
                "log_name": "example_log",
                "storage_namespace": "siesta",
                "categories": ["*"],
                "grouping": "trace",
                "window_size": 30,
                "support_threshold": 0.0,
                "include_trace_lists": False,
                "force_recompute": False,
            },
        },
    })]) -> Any:
        """Mine declarative constraints from an indexed event log.

        Performs incremental constraint discovery across the selected categories. Only
        traces that evolved since the last mining run are processed unless
        `force_recompute` is set. Results are written to a CSV file, kept with the task,
        and returned as a list of rows.

        **Config fields:**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `categories` *(list, default: `["*"]`)* - constraint categories to mine.
            `"*"` = all. Options: `"positional"`, `"existential"`, `"ordered"`, `"unordered"`, `"negation"`.
        - `grouping` *(str, default: `"trace"`)* - grouping strategy: `"trace"` or `"window"`.
        - `window_size` *(int, default: `30`)* - position-based window size when `grouping="window"`.
        - `support_threshold` *(float [0,1], default: `0.0`)* - minimum support fraction to retain constraints.
        - `confidence_threshold` *(float [0,1], default: `0.0`)* - minimum confidence fraction to retain constraints.
        - `interest_threshold` *(float [0,1], default: `0.0`)* - minimum interest fraction to retain constraints.
        - `include_trace_lists` *(bool, default: `false`)* - append a pipe-delimited `trace_ids` column per constraint.
        - `force_recompute` *(bool, default: `false`)* - remine all traces ignoring previous mining state.
        - `branching_type` *(str, default: `"none"`)* - branch singular constraints into branched ones:
            `"none"` = off, `"target"` = branch over targets sharing a source, `"source"` = branch over sources sharing a target.
        - `branching_policy` *(str, default: `"or"`)* - logical relation merging the singular trace sets:
            `"and"` (intersection), `"or"` (union), or `"xor"` (exclusive/symmetric difference).
        - `branching_bound` *(int, default: `0`)* - max activities in a branched set; `0` = unbounded (stop on support drop).
        - `branching_approach` *(str, default: `"auto"`)* - greedy merge direction: `"bottomup"`, `"topdown"`,
            or `"auto"` (top-down for OR, bottom-up for AND/XOR). Branched constraints report support only
            (confidence/interest are undefined for an activity set) and replace the singular constraints they absorb.
        """
        logger.info(f"{self.name} is running via API request.")
        try:
            config = self.merge_config(MiningConfig, mining_config)
            self.require_log(config)
        except (ValueError, ValidationError) as e:
            logger.error(f"Invalid mining config: {e}")
            return bad_request(str(e))

        path, elapsed = self._mine(config)
        return StreamingResponse(stream_results(path, elapsed), media_type="application/json")

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Mine the log configured in the file given by ``--mining_config``.

        Returns:
            The path of the result CSV, exported to ``output_path`` if configured.
        """
        logger.info(f"{self.name} is running with args: {args} and kwargs: {kwargs}")
        config = self.merge_config(MiningConfig, self.cli_config(args, "mining_config"))
        self.require_log(config)
        self.storage.initialize_db(config)
        path, _ = self._mine(config)
        return self.export(path, config)

    def _mine(self, config: dict) -> tuple[Any, float]:
        """Run a mining run under the log lock.

        Returns:
            The path of the result CSV and the elapsed time in seconds.
        """
        start_time = time.time()
        with log_lock(config["storage_namespace"], config["log_name"]):
            path = MiningRun(self, config).mine()
        elapsed = time.time() - start_time
        logger.info(f"Completed in {elapsed:.2f} seconds. Results available at {path}.")
        return path, elapsed
