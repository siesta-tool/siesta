"""
Query module: pattern queries over indexed event logs (statistics, detection and exploration).

The request models are defined in ``siesta.modules.query.config`` and the query processors in
``siesta.modules.query.processors``.
"""
import logging
from typing import Any, Annotated, Callable, Dict

from fastapi import Body
from pydantic import BaseModel, ValidationError

from siesta.api.contract import DetectionResponse, ExplorationResponse, StatisticsResponse
from siesta.core.interfaces import SiestaModule, bad_request
from siesta.core.logger import timed
from siesta.modules.query.config import DEFAULT_QUERY_CONFIG, QueryConfig, QueryMethodInput  # noqa: F401 (re-exported)
from siesta.modules.query.processors.detection_query import process_detection_query
from siesta.modules.query.processors.exploration_query import process_exploration_query
from siesta.modules.query.processors.stats_query import process_stats_query

logger = logging.getLogger(__name__)

# Processor of each query method and the prefix of its timing log entry, keyed by method name.
METHODS: Dict[str, tuple[Callable, str]] = {
    "statistics": (process_stats_query, "Stats Query: "),
    "detection": (process_detection_query, "Detection Query: "),
    "exploration": (process_exploration_query, "Exploration Query: "),
}


class Querying(SiestaModule):
    """Execution of pattern queries over indexed event logs."""

    name = "executor"
    version = "1.0.0"
    route_prefix = "querying"

    def startup(self):
        logger.info(f"{self.name} v{self.version} initialized.")

    def register_routes(self) -> SiestaModule.ApiRoutes:
        return {
            "statistics":  ("POST", self.api_statistics, {"response": StatisticsResponse}),
            "detection":   ("POST", self.api_detection, {"response": DetectionResponse}),
            "exploration": ("POST", self.api_exploration, {"response": ExplorationResponse}),
        }

    def _query(self, method: str, query_config: BaseModel | Dict[str, Any]) -> Any:
        """Execute a query with the given method.

        The ``method`` field of the configuration is overwritten by ``method``.

        Raises:
            ValueError: If no query pattern is specified.
            pydantic.ValidationError: If the configuration is invalid.
        """
        config = self.merge_config(QueryConfig, query_config)
        config["method"] = method
        if config["query"].get("pattern") is None:
            raise ValueError("Query pattern not specified in config.")
        logger.info(config)
        processor, prefix = METHODS[method]
        return timed(processor, prefix, config, self.load_metadata(config))

    def _api(self, method: str, query_config: QueryConfig) -> Any:
        """Execute a query for an API request; invalid requests yield a 400 response body."""
        try:
            return self._query(method, query_config)
        except (ValueError, ValidationError) as e:
            logger.exception(f"Error processing query config: {e}")
            return bad_request(f"Invalid query configuration: {e}")

    # ------------------------------------------------------------------
    # Command-line interface
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Execute the query described in the file given by ``--query_config``."""
        logger.info(f"{self.name} is running with args: {args} and kwargs: {kwargs}")
        config = self.cli_config(args, "query_config")
        method = str(config.get("method") or "").lower()
        if method not in METHODS:
            raise ValueError(f"Unknown query method '{config.get('method')}'. Use one of: {', '.join(METHODS)}.")
        result = self._query(method, config)
        if result is not None:
            logger.info(f"Query result: {result}")
        return result

    # ------------------------------------------------------------------
    # API endpoints
    # ------------------------------------------------------------------

    def api_statistics(self, query_config: Annotated[QueryConfig, Body(
        openapi_examples={
            "pair_support": {
                "summary": "Support for a directly-follows pair",
                "value": {"log_name": "example_log", "query": {"pattern": "A B"}, "support_threshold": 0.0},
            },
            "chain_support": {
                "summary": "Support for a longer chain",
                "value": {"log_name": "example_log", "query": {"pattern": "A B C"}, "support_threshold": 0.05},
            },
        }
    )]) -> Any | None:
        """Return the stored statistics of the activity pairs of a pattern.

        Splits the pattern into its consecutive activity pairs and returns, in `pairs`, the
        completions and durations of each pair from the pre-built count table. Pairs that do not
        occur in the log are omitted.

        **Request body (`QueryConfig`):**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `query.pattern` *(str)* - pattern string, e.g. `"A B"` or `"A B C"`.
        """
        return self._api("statistics", query_config)

    def api_detection(self, query_config: Annotated[QueryConfig, Body(
        openapi_examples={
            "simple_sequence": {
                "summary": "Detect traces containing A directly followed by B",
                "value": {"log_name": "example_log", "query": {"pattern": "A B"}, "support_threshold": 0.0},
            },
            "with_quantifiers": {
                "summary": "Detect traces with positional constraints",
                "value": {"log_name": "example_log", "query": {"pattern": "A B* C"}, "support_threshold": 0.1},
            },
        }
    )]) -> Any | None:
        """Retrieve all traces that satisfy a temporal or positional pattern.

        Evaluates the pattern against the sequence index and returns matching
        trace IDs together with the matched positions and the pattern's support, i.e.
        the fraction of the log's traces that match it.

        **Request body (`QueryConfig`):**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `query.pattern` *(str)* - pattern to detect, e.g. `"A B* C"` or `"A[pos=$1]+ B[pos=$1+5]"`.
        - `support_threshold` *(float [0,1], default: `0.0`)* - minimum support of the pattern; below it, no traces are returned.
        """
        return self._api("detection", query_config)

    def api_exploration(self, query_config: Annotated[QueryConfig, Body(
        openapi_examples={
            "accurate": {
                "summary": "Accurate exploration after a prefix",
                "value": {"log_name": "example_log", "query": {"pattern": "A B", "explore_mode": "accurate"}},
            },
            "hybrid": {
                "summary": "Hybrid exploration with candidate cap",
                "value": {"log_name": "example_log", "query": {"pattern": "A", "explore_mode": "hybrid", "explore_k": 5}},
            },
        }
    )]) -> Any | None:
        """Find the most likely activity continuations after a partial pattern.

        Evaluates which activities most commonly follow the given prefix pattern
        and ranks them by support. Three modes trade accuracy for speed.

        **Request body (`QueryConfig`):**
        - `log_name` *(str, default: `"example_log"`)* - name of the indexed log.
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `query.pattern` *(str)* - prefix pattern to continue from, e.g. `"A B"`.
        - `query.explore_mode` *(str, default: `"accurate"`)* - `"accurate"` (full index scan), `"fast"` (count table only; support is an upper bound), or `"hybrid"` (fast pre-filter + accurate top-k).
        - `query.explore_k` *(int, default: `10`)* - number of candidates to evaluate accurately in `"hybrid"` mode (`0` = pure fast mode).
        - `support_threshold` *(float [0,1], default: `0.0`)* - minimum support fraction to include a continuation.
        """
        return self._api("exploration", query_config)
