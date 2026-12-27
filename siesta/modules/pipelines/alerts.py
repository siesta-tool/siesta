"""
Alerts raised by the condition nodes of pipelines.

Each alert is stored as ``<pipelines_dir>/alerts/<alert_id>.json``. While an alert is open, a
further alert of the same condition (same pipeline and node) increments its ``occurrences``
instead of creating a new one, so that a condition that keeps holding on a schedule does not flood
the list. Acknowledging an alert closes it; the next alert of the condition is a new one. The most
recent ``alert_history`` alerts are kept.
"""
import uuid
from typing import Any, Callable, Dict, List

from siesta.modules.pipelines.artifacts import json_safe
from siesta.modules.pipelines.store import NotFound, _Locked, _read_json, _write_json, now, valid_id

OPEN, ACKNOWLEDGED = "open", "acknowledged"


class AlertStore:

    def __init__(self, files: Any, history: Callable[[], int] = lambda: 1000):
        self.dir = files.pipelines_folder("alerts")
        self.locked = _Locked(self.dir)
        self.history = history

    def raise_alert(self, *, pipeline_id: str | None, pipeline_name: str, pid: str | None, node_id: str,
                    severity: str, message: str, value: Any = None, threshold: Any = None,
                    details: Dict[str, Any] | None = None) -> Dict[str, Any]:
        """Record an alert, or a further occurrence of the open alert of the same condition."""
        timestamp = now()
        fields = {"pid": pid, "severity": severity, "message": message, "value": json_safe(value),
                  "threshold": json_safe(threshold), "details": json_safe(details or {}), "last_fired_at": timestamp}
        with self.locked():
            current = self._open_alert(pipeline_id, node_id) if pipeline_id else None
            if current is not None:
                current.update(fields, occurrences=current["occurrences"] + 1)
                alert = current
            else:
                alert = {"alert_id": uuid.uuid4().hex, "pipeline_id": pipeline_id, "pipeline_name": pipeline_name,
                         "node_id": node_id, "state": OPEN, "fired_at": timestamp, "occurrences": 1,
                         "acknowledged_at": None, **fields}
            _write_json(self.dir / f"{alert['alert_id']}.json", alert)
            self._evict()
        return alert

    def _open_alert(self, pipeline_id: str, node_id: str) -> Dict[str, Any] | None:
        for alert in self._all():
            if alert["state"] == OPEN and alert["pipeline_id"] == pipeline_id and alert["node_id"] == node_id:
                return alert
        return None

    def _all(self) -> List[Dict[str, Any]]:
        alerts = [a for a in (_read_json(p) for p in self.dir.glob("*.json")) if a is not None]
        return sorted(alerts, key=lambda a: a["last_fired_at"], reverse=True)

    def list(self, pipeline_id: str | None = None, state: str | None = None, since: str | None = None) -> List[Dict[str, Any]]:
        """Alerts, most recently fired first."""
        return [a for a in self._all()
                if (pipeline_id is None or a["pipeline_id"] == pipeline_id)
                and (state is None or a["state"] == state)
                and (since is None or a["last_fired_at"] >= since)]

    def get(self, alert_id: str) -> Dict[str, Any]:
        alert = _read_json(self.dir / f"{alert_id}.json") if valid_id(alert_id) else None
        if alert is None:
            raise NotFound(f"There is no alert '{alert_id}'")
        return alert

    def acknowledge(self, alert_id: str) -> Dict[str, Any]:
        with self.locked():
            alert = self.get(alert_id)
            if alert["state"] != ACKNOWLEDGED:
                alert.update(state=ACKNOWLEDGED, acknowledged_at=now())
                _write_json(self.dir / f"{alert_id}.json", alert)
        return alert

    def _evict(self) -> None:
        for alert in self._all()[max(1, int(self.history())):]:
            (self.dir / f"{alert['alert_id']}.json").unlink(missing_ok=True)
