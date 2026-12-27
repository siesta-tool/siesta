"""
The values that flow along the edges of a pipeline.

Each artifact has a port type, a ``summary`` shown in the run status (counts and a preview), and
``persist``, which stores it as files in the result folder of the run, so that it can be fetched
from ``GET /pipelines/output``.
"""
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Dict, List

import pandas as pd

from siesta.model.StorageModel import MetaData

PREVIEW_ROWS = 20

# Port types.
LOG, TABLE, JSON, TRACES, CONSTRAINTS, MODEL, ALERTS = "log", "table", "json", "traces", "constraints", "model", "alerts"
PORT_TYPES = (LOG, TABLE, JSON, TRACES, CONSTRAINTS, MODEL, ALERTS)
PASSTHROUGH = "passthrough"  # An output whose type is that of the node's input.


def json_safe(value: Any) -> Any:
    """Convert numpy and pandas values (and NaN) into plain JSON values."""
    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(v) for v in value]
    if hasattr(value, "tolist") and not isinstance(value, (str, bytes)):  # numpy scalars and arrays
        return json_safe(value.tolist())
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if isinstance(value, (pd.Timestamp,)):
        return value.isoformat()
    return value


def records(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """Return the rows of a DataFrame as JSON-safe dictionaries."""
    return json.loads(df.to_json(orient="records", date_format="iso", default_handler=str)) if len(df) else []


class Artifact:
    type: ClassVar[str]

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        """Store the artifact in the result folder of the current task.

        Returns:
            The stored files: ``{"path", "media_type"}``.
        """
        return []

    def as_json(self) -> Any:
        """The content of the artifact as a JSON value (e.g. for webhooks and Kafka)."""
        return self.summary()


@dataclass
class LogRef(Artifact):
    type: ClassVar[str] = LOG
    metadata: MetaData

    def summary(self) -> Dict[str, Any]:
        m = self.metadata
        return {"type": self.type, "log_name": m.log_name, "storage_namespace": m.storage_namespace,
                "trace_count": getattr(m, "trace_count", None), "event_count": getattr(m, "event_count", None)}


@dataclass
class Table(Artifact):
    type: ClassVar[str] = TABLE
    df: pd.DataFrame

    @classmethod
    def from_rows(cls, rows: List[Dict[str, Any]] | None) -> "Table":
        return cls(pd.DataFrame(rows or []))

    @property
    def columns(self) -> List[str]:
        return [str(c) for c in self.df.columns]

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type, "rows": int(len(self.df)), "columns": self.columns,
                "preview": records(self.df.head(PREVIEW_ROWS))}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        df = self.df.copy()
        for column in df.columns:  # List cells (e.g. trace ids) are written pipe-delimited.
            if df[column].map(lambda v: isinstance(v, (list, tuple, set))).any():
                df[column] = df[column].map(lambda v: "|".join(map(str, v)) if isinstance(v, (list, tuple, set)) else v)
        return [{"path": str(files.write_csv(df, name)), "media_type": "text/csv"}]

    def as_json(self) -> Any:
        return records(self.df)


@dataclass
class JsonDoc(Artifact):
    type: ClassVar[str] = JSON
    body: Dict[str, Any]

    def summary(self) -> Dict[str, Any]:
        preview = {k: (f"[{len(v)} items]" if isinstance(v, list) and len(v) > PREVIEW_ROWS else v)
                   for k, v in self.body.items()}
        return {"type": self.type, "keys": list(self.body), "preview": json_safe(preview)}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        return [{"path": str(files.write_json(json_safe(self.body), name)), "media_type": "application/json"}]

    def as_json(self) -> Any:
        return json_safe(self.body)


@dataclass
class Traces(Artifact):
    type: ClassVar[str] = TRACES
    trace_ids: List[str]
    support: float | None = None

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type, "count": len(self.trace_ids), "support": self.support,
                "preview": self.trace_ids[:PREVIEW_ROWS]}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        return [{"path": str(files.write_csv([{"trace_id": t} for t in self.trace_ids], name, ["trace_id"])),
                 "media_type": "text/csv"}]

    def as_json(self) -> Any:
        return {"trace_ids": self.trace_ids, "support": self.support}


@dataclass
class ConstraintsRef(Artifact):
    """The stored constraints of a log, just brought up to date by an incremental mining run."""
    type: ClassVar[str] = CONSTRAINTS
    metadata: MetaData
    categories: List[str]

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type, "log_name": self.metadata.log_name,
                "storage_namespace": self.metadata.storage_namespace, "categories": self.categories}


@dataclass
class Model(Artifact):
    type: ClassVar[str] = MODEL
    model: Path
    png: Path | None
    html: Path | None
    algo: str

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type, "algo": self.algo, "model": Path(self.model).name,
                "png": bool(self.png), "html": bool(self.html)}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        # The model files are already stored in the result folder of the run.
        stored = [{"path": str(self.model), "media_type": "application/octet-stream"}]
        if self.png:
            stored.append({"path": str(self.png), "media_type": "image/png"})
        if self.html:
            stored.append({"path": str(self.html), "media_type": "text/html"})
        return stored


@dataclass
class Alerts(Artifact):
    type: ClassVar[str] = ALERTS
    alerts: List[Dict[str, Any]] = field(default_factory=list)

    def summary(self) -> Dict[str, Any]:
        return {"type": self.type, "count": len(self.alerts),
                "preview": [{k: a.get(k) for k in ("alert_id", "severity", "message")} for a in self.alerts]}

    def persist(self, files: Any, name: str) -> List[Dict[str, Any]]:
        return [{"path": str(files.write_json(json_safe(self.alerts), name)), "media_type": "application/json"}]

    def as_json(self) -> Any:
        return json_safe(self.alerts)
