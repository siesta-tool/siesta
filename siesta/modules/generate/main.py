"""
Generation module: synthetic event logs.

``POST /generation/run`` generates a log, learnt from a reference log (indexed, or only
uploaded) or from a specification, and stores it as an uploaded file of a new log; the file is
indexed with ``/indexing/run`` like any upload, or at once with ``index``.
``GET /generation/download`` serves an uploaded file of a log, such as a generated one. The
request model is defined in ``siesta.modules.generate.config`` and a run in
``siesta.modules.generate.runner``.
"""
import logging
from pathlib import Path
from typing import Annotated, Any

from fastapi import Body, Query
from pydantic import ValidationError

from siesta.api.contract import GenerationResponse
from siesta.core.interfaces import SiestaModule, bad_request
from siesta.model.StorageModel import MetaData
from siesta.modules.generate.config import GenerationConfig
from siesta.modules.generate.runner import GenerationRun

logger = logging.getLogger(__name__)

# Media types of downloaded files. A JSON log is served as a binary file: it may be JSON Lines, and a
# JSON media type would be confused with an error body.
_MEDIA_TYPES = {".csv": "text/csv", ".xes": "application/xml"}


def _download_media_type(batch: str | None = None, **_: Any) -> str:
    return _MEDIA_TYPES.get(Path(batch or "").suffix.lower(), "application/octet-stream")


_EXAMPLES = {
    "reference": {
        "summary": "Learn from an indexed log",
        "value": {
            "log_name": "orders_synthetic",
            "reference": {"log_name": "orders", "sampling_ratio": 0.5},
            "engine": "markov",
            "markov_order": 2,
            "num_traces": 5000,
            "num_variants": 200,
            "timestamps": {"mode": "empirical", "start_time": "2026-01-01T00:00:00Z"},
            "seed": 42,
        },
    },
    "uploaded": {
        "summary": "Learn from an uploaded file that is not indexed",
        "value": {
            "log_name": "sample_synthetic",
            "reference": {"log_name": "sample", "source": "uploaded", "field_mappings": {"csv": {
                "trace_id": "case", "activity": "event", "start_timestamp": "time", "attributes": ["*"]}}},
            "engine": "process_tree",
            "num_traces": 1000,
            "include_reference": True,
            "timestamps": {"mode": "range", "min_duration": 60, "max_duration": 7200},
            "index": True,
        },
    },
    "specification": {
        "summary": "Generate from a specification",
        "value": {
            "log_name": "claims_synthetic",
            "specification": {
                "process_tree": "->('register', X('check basic', 'check full'), +('assess', 'notify'), X('pay', 'reject'))",
            },
            "num_traces": 2000,
            "constraints": [{"template": "not_coexistence", "source": "pay", "target": "reject"}],
            "attributes": [
                {"name": "channel", "level": "trace", "values": ["web", "phone", "branch"], "weights": [6, 3, 1]},
                {"name": "resource", "cardinality": 12, "per_activity_cardinality": 3, "distribution": "zipf"},
                {"name": "amount", "type": "numeric", "level": "trace", "distribution": "lognormal",
                 "mean": 900, "std": 600, "min": 10, "max": 20000, "decimals": 2},
            ],
            "timestamps": {"mode": "range", "min_duration": 300, "max_duration": 172800,
                           "start_time": "2026-01-01T08:00:00Z", "end_time": "2026-03-31T18:00:00Z"},
            "output_format": "xes",
        },
    },
    "random": {
        "summary": "Random process with given sizes",
        "value": {
            "log_name": "random_synthetic",
            "specification": {"structure": {"loop": 0.2, "parallel": 0.1}},
            "num_activities": 15,
            "num_traces": 10000,
            "num_variants": 50,
            "variant_distribution": "zipf",
            "min_trace_length": 3,
            "max_trace_length": 30,
            "timestamps": {"mode": "normalized", "trace_duration": 86400},
        },
    },
}


class Generation(SiestaModule):
    """Generation of synthetic event logs."""

    name = "generator"
    version = "1.0.0"
    route_prefix = "generation"

    def register_routes(self) -> SiestaModule.ApiRoutes | None:
        return {
            "run": ("POST", self.api_run, {"response": GenerationResponse}),
            "download": ("GET", self.api_download, {
                "media_type": _download_media_type,
                "media_types": ("text/csv", "application/xml", "application/octet-stream"),
            }),
        }

    def startup(self):
        logger.info("Generation startup complete.")

    def generate(self, request: GenerationConfig | dict) -> Any:
        """Validate a request and run the generation; invalid requests yield a 400 body."""
        try:
            return GenerationRun(self, self.merge_config(GenerationConfig, request)).run()
        except (ValueError, ValidationError) as e:
            logger.error(f"Generation: {e}")
            return bad_request(f"Generation: {e}")

    # ------------------------------------------------------------------
    # API endpoints
    # ------------------------------------------------------------------

    def api_run(self, generation_config: Annotated[GenerationConfig, Body(openapi_examples=_EXAMPLES)]) -> Any:
        """Generate a synthetic event log and store it as an uploaded file of a new log.

        **Two modes**, give exactly one:
        - `reference` - learn from a log: an indexed log, or the uploaded files of a log that is not
          indexed (with their `field_mappings`). `sampling_ratio` and `max_traces` select the
          reference traces to learn from.
        - `specification` - no log: activities (or `num_activities`), a process tree in pm4py
          notation or the shape of a random one, and `attributes`.

        **Control flow** (`engine`):
        - `markov` - k-order Markov chain over activities (`markov_order`), learnt from the reference.
        - `process_tree` - stochastic process tree: discovered from the reference with the Inductive
          Miner (`noise_threshold`), or from the specification; choice and loop probabilities are
          estimated from activity frequencies, or random.
        - `variants` - resampling of the reference variants by frequency.

        **Size**: `num_traces` (with `include_reference` and `count_reference`), `num_variants` with
        `variant_distribution`, `num_activities`, `min_trace_length`, `max_trace_length`, and Declare
        `constraints` that every new trace satisfies.

        **Time** (`timestamps`): learnt durations per pair of activities (`empirical`), rescaled into
        [`min_duration`, `max_duration`] (`range`), scaled so that each trace lasts `trace_duration`
        (`normalized`), or a fixed `step`; trace starts as learnt, uniform or Poisson, optionally
        spread over [`start_time`, `end_time`].

        **Attributes**: learnt ones are kept (`keep_attributes` selects them) with their distribution
        per activity; `attributes` overrides them (e.g. `cardinality`, `min`/`max`) or defines new
        ones: categorical with `values`/`weights` or `cardinality` and `distribution`, numeric
        uniform, normal or lognormal, event- or trace-level, per-activity subsets, `null_ratio`.

        **Result**: the file is stored as an uploaded file of `log_name` (which must not exist, unless
        `overwrite`), in `output_format`. Index it with `/indexing/run` and the returned
        `index_config`, or set `index`. Download it with `/generation/download`. With a reference,
        `evaluation` compares the new traces with it. `seed` makes the run reproducible.
        """
        logger.info(f"{self.name} generating '{generation_config.log_name}' via API.")
        return self.generate(generation_config)

    def api_download(
        self,
        log_name: str = Query(..., description="Name of the log"),
        storage_namespace: str = Query("siesta", description="Storage namespace"),
        batch: str | None = Query(None, description="File to download, as returned by `run` (any uploaded file of the "
                                                    "log); the latest file of the log if omitted"),
    ) -> Any:
        """Download an uploaded file of a log, such as a generated log.

        The response is the file: CSV as `text/csv`, XES as `application/xml`, JSON as
        `application/octet-stream`. Without `batch`, the media type cannot be known before the file
        is found, and is `application/octet-stream`.

        **Query params:**
        - `log_name` *(str)* - name of the log. **Required.**
        - `storage_namespace` *(str, default: `"siesta"`)* - storage namespace.
        - `batch` *(str)* - file to download; the most recently uploaded file of the log if omitted.
        """
        return self.download(log_name, storage_namespace, batch)

    def download(self, log_name: str, storage_namespace: str = "siesta", batch: str | None = None) -> Any:
        """Copy an uploaded file of a log to the result folder of the task and serve it."""
        meta = MetaData(storage_namespace, self.system_config["storage_type"], log_name)
        files = self.storage.list_batches(meta)
        if not files:
            return {"code": 404, "message": f"Generation: Log '{log_name}' has no files."}
        chosen = files[-1] if batch is None else next((f for f in files if f["batch"] == batch), None)
        if chosen is None:
            return {"code": 404, "message": f"Generation: Log '{log_name}' has no file '{batch}'."}
        suffix = Path(chosen["batch"]).suffix
        name = Path(chosen["batch"]).stem
        path = self.files.output_path(name, suffix)
        self.storage.download_batch(meta, chosen["batch"], str(path))
        return self.files.file_response(path, _MEDIA_TYPES.get(suffix.lower(), "application/octet-stream"))

    # ------------------------------------------------------------------
    # Command-line interface
    # ------------------------------------------------------------------

    def cli_run(self, args: Any, **kwargs: Any) -> Any:
        """Generate a log with the configuration given by ``--generation_config``."""
        logger.info(f"{self.name} is running with args: {args}")
        result = self.generate(self.cli_config(args, "generation_config"))
        logger.info(result.get("message"))
        return result
