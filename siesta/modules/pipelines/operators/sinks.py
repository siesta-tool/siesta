"""
Sink operators: where the results of a pipeline go.

Every output of every node is stored with the run in any case (``GET /pipelines/output``); a
``sink.result`` node additionally names results, so that they are listed in the run's outputs.
``sink.webhook`` and ``sink.kafka`` deliver results and alerts to other systems.
"""
import json
import logging
import time
from typing import Any, Dict, List
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, field_validator

from siesta.core.taskManager import check_cancelled
from siesta.modules.pipelines.artifacts import ALERTS, JSON, MODEL, TABLE, TRACES, Alerts, Table, Traces
from siesta.modules.pipelines.operators.base import NodeContext, Operator, Port, register

logger = logging.getLogger(__name__)


def _items(ctx: NodeContext, max_rows: int | None = None) -> List[Dict[str, Any]]:
    """The artifacts on the ``input`` port, as JSON items labelled with their origin."""
    items = []
    for artifact, origin in zip(ctx.input("input") or [], ctx.sources.get("input", [])):
        data = artifact.as_json()
        truncated = False
        if max_rows is not None and isinstance(data, list) and len(data) > max_rows:
            data, truncated = data[:max_rows], True
        items.append({"from": origin, "type": artifact.type, "data": data, "truncated": truncated})
    return items


def _is_empty(artifact: Any) -> bool:
    if isinstance(artifact, Table):
        return artifact.df.empty
    if isinstance(artifact, Alerts):
        return not artifact.alerts
    if isinstance(artifact, Traces):
        return not artifact.trace_ids
    return False


# ----------------------------------------------------------------------
# Result
# ----------------------------------------------------------------------

class ResultParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str | None = Field(None, description="Name of the result files; defaults to the node id")


@register
class ResultSink(Operator):
    id = "sink.result"
    category = "sink"
    title = "Run result"
    description = "Keeps its inputs as named result files of the run, listed in the run's `outputs`."
    inputs = (Port("input", (TABLE, JSON, TRACES, MODEL, ALERTS), multiple=True),)
    Params = ResultParams

    def run(self, ctx: NodeContext):
        from siesta.core.fileManager import get_file_manager
        files = get_file_manager()
        artifacts = ctx.input("input") or []
        base = ctx.params.get("name") or ctx.node_id
        for i, (artifact, origin) in enumerate(zip(artifacts, ctx.sources.get("input", []))):
            name = base if len(artifacts) == 1 else f"{base}_{i + 1}"
            for stored in artifact.persist(files, name):
                ctx.result_files.append({"name": name, "from": origin, **stored})
        ctx.summary["files"] = len(ctx.result_files)
        return {}


# ----------------------------------------------------------------------
# Webhook
# ----------------------------------------------------------------------

class WebhookParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    url: str = Field(description="http(s) URL that receives a JSON POST")
    headers: Dict[str, str] = Field(default_factory=dict)
    max_rows: int = Field(100, ge=0, description="Rows of each table included in the payload")
    only_if_nonempty: bool = Field(True, description="Do not call the webhook if every input is empty")
    timeout_seconds: float = Field(10, gt=0, le=120)
    retries: int = Field(3, ge=0, le=10)

    @field_validator("url")
    @classmethod
    def _http(cls, url: str) -> str:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("must be an http(s) URL")
        return url


@register
class WebhookSink(Operator):
    id = "sink.webhook"
    category = "sink"
    title = "Webhook"
    description = ("POSTs its inputs (alerts, tables, JSON) as JSON: "
                   "`{pipeline, run, node, items: [{from, type, data, truncated}]}`.")
    inputs = (Port("input", (ALERTS, TABLE, JSON, TRACES), multiple=True),)
    Params = WebhookParams

    def run(self, ctx: NodeContext):
        import httpx
        from siesta.core.config import get_system_config
        params = WebhookParams.model_validate(ctx.params)
        allowed = get_system_config().get("webhook_allowed_hosts") or []
        host = urlparse(params.url).hostname
        if allowed and host not in allowed:
            raise ValueError(f"Host '{host}' is not in webhook_allowed_hosts")
        if params.only_if_nonempty and all(_is_empty(a) for a in ctx.input("input") or []):
            ctx.summary["delivered"] = False
            ctx.summary["reason"] = "all inputs are empty"
            return {}

        payload = {"pipeline": {"id": ctx.pipeline.get("id"), "name": ctx.pipeline.get("name")},
                   "run": ctx.pipeline.get("pid"), "node": ctx.node_id, "items": _items(ctx, params.max_rows)}
        body = json.dumps(payload, default=str)
        headers = {"Content-Type": "application/json", **params.headers}
        error = None
        for attempt in range(params.retries + 1):
            check_cancelled()
            try:
                response = httpx.post(params.url, content=body, headers=headers, timeout=params.timeout_seconds)
                if response.status_code < 500:
                    response.raise_for_status()
                    ctx.summary.update(delivered=True, status=response.status_code, attempts=attempt + 1)
                    return {}
                error = f"HTTP {response.status_code}"
            except httpx.HTTPStatusError as e:  # 4xx: retrying does not help.
                raise ValueError(f"Webhook answered {e.response.status_code}") from e
            except httpx.HTTPError as e:
                error = str(e) or type(e).__name__
            if attempt < params.retries:
                time.sleep(min(2 ** attempt, 30))
        raise RuntimeError(f"Webhook failed after {params.retries + 1} attempt(s): {error}")


# ----------------------------------------------------------------------
# Kafka
# ----------------------------------------------------------------------

class KafkaParams(BaseModel):
    model_config = ConfigDict(extra="forbid")
    topic: str = Field(min_length=1)
    bootstrap_servers: str | None = Field(None, description="Defaults to kafka_bootstrap_servers of the system")
    key_column: str | None = Field(None, description="Column of table rows used as the message key")
    max_rows: int | None = Field(None, ge=1, description="Rows of each table published; null = all")
    only_if_nonempty: bool = True
    flush_timeout_seconds: float = Field(30, gt=0, le=600)


@register
class KafkaSink(Operator):
    id = "sink.kafka"
    category = "sink"
    title = "Kafka topic"
    description = ("Publishes one JSON message per table row and per alert, and one per JSON result. Each message "
                   "carries the pipeline, run, node and origin of the data.")
    inputs = (Port("input", (ALERTS, TABLE, JSON, TRACES), multiple=True),)
    Params = KafkaParams

    def run(self, ctx: NodeContext):
        from siesta.core.config import get_system_config
        try:
            from confluent_kafka import Producer
        except ImportError as e:
            raise RuntimeError("The Kafka sink requires the confluent-kafka package") from e
        params = KafkaParams.model_validate(ctx.params)
        if params.only_if_nonempty and all(_is_empty(a) for a in ctx.input("input") or []):
            ctx.summary.update(published=0, reason="all inputs are empty")
            return {}

        servers = params.bootstrap_servers or get_system_config()["kafka_bootstrap_servers"]
        producer = Producer({"bootstrap.servers": servers, "client.id": "siesta-pipelines"})
        failures: List[str] = []

        def delivered(error, _message):
            if error is not None:
                failures.append(str(error))

        envelope = {"pipeline_id": ctx.pipeline.get("id"), "pipeline": ctx.pipeline.get("name"),
                    "run": ctx.pipeline.get("pid"), "node": ctx.node_id}
        count = 0
        for item in _items(ctx, params.max_rows):
            messages = item["data"] if isinstance(item["data"], list) else [item["data"]]
            for data in messages:
                key = None
                if params.key_column and isinstance(data, dict) and data.get(params.key_column) is not None:
                    key = str(data[params.key_column])
                value = json.dumps({**envelope, "from": item["from"], "type": item["type"], "data": data}, default=str)
                producer.produce(params.topic, value=value.encode(), key=key.encode() if key else None,
                                 on_delivery=delivered)
                producer.poll(0)
                count += 1
        remaining = producer.flush(params.flush_timeout_seconds)
        if remaining or failures:
            raise RuntimeError(f"Kafka: {remaining} message(s) not delivered"
                               + (f"; {failures[0]}" if failures else ""))
        ctx.summary.update(published=count, topic=params.topic)
        return {}

