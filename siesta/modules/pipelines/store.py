"""
Persistence of pipeline definitions and of their state between runs.

Definitions are stored as ``<pipelines_dir>/definitions/<id>.json`` and the state of a pipeline
(what its conditions saw in the last successful run, and what its triggers last observed) as
``<pipelines_dir>/state/<id>.json``. Files are replaced atomically, and changes are serialised
across Siesta processes by a lock file, like the task records.
"""
import fcntl
import json
import os
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List

from siesta.modules.pipelines.spec import PipelineSpec, PipelineTrigger, StoredPipeline


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _write_json(path: Path, data: Any) -> None:
    tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str))
    os.replace(tmp, path)


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None


def valid_id(value: str) -> bool:
    return bool(value) and value.replace("-", "").replace("_", "").isalnum() and len(value) <= 64


class _Locked:
    """Serialises read-modify-write cycles on a directory, within and across processes."""

    def __init__(self, directory: Path):
        self.directory = directory
        self._lock = threading.RLock()

    @contextmanager
    def __call__(self) -> Iterator[None]:
        with self._lock:
            with open(self.directory / ".lock", "w") as f:
                fcntl.flock(f, fcntl.LOCK_EX)
                try:
                    yield
                finally:
                    fcntl.flock(f, fcntl.LOCK_UN)


class PipelineStore:
    """The stored pipeline definitions."""

    def __init__(self, files: Any):
        self.dir = files.pipelines_folder("definitions")
        self.locked = _Locked(self.dir)

    def _path(self, pipeline_id: str) -> Path:
        if not valid_id(pipeline_id):
            raise NotFound(f"There is no pipeline '{pipeline_id}'")
        return self.dir / f"{pipeline_id}.json"

    def create(self, spec: PipelineSpec, pipeline_id: str | None = None) -> StoredPipeline:
        pipeline_id = pipeline_id or uuid.uuid4().hex[:16]
        timestamp = now()
        stored = StoredPipeline(**spec.model_dump(), id=pipeline_id, version=1, created_at=timestamp, updated_at=timestamp)
        with self.locked():
            path = self._path(pipeline_id)
            if path.exists():
                raise Conflict(f"Pipeline '{pipeline_id}' already exists")
            _write_json(path, stored.model_dump(mode="json", by_alias=True))
        return stored

    def get(self, pipeline_id: str) -> StoredPipeline:
        data = _read_json(self._path(pipeline_id))
        if data is None:
            raise NotFound(f"There is no pipeline '{pipeline_id}'")
        return StoredPipeline.model_validate(data)

    def list(self) -> List[StoredPipeline]:
        pipelines = []
        for path in self.dir.glob("*.json"):
            data = _read_json(path)
            if data is not None:
                try:
                    pipelines.append(StoredPipeline.model_validate(data))
                except ValueError:
                    continue
        return sorted(pipelines, key=lambda p: p.created_at)

    def update(self, pipeline_id: str, spec: PipelineSpec, version: int) -> StoredPipeline:
        """Replace a definition.

        Raises:
            NotFound: If there is no such pipeline.
            Conflict: If ``version`` is not the current version (it was changed in the meantime).
        """
        with self.locked():
            current = self.get(pipeline_id)
            if current.version != version:
                raise Conflict(f"Pipeline '{pipeline_id}' is at version {current.version}, not {version}; "
                               "read it again and reapply the change")
            stored = StoredPipeline(**spec.model_dump(), id=pipeline_id, version=version + 1,
                                    created_at=current.created_at, updated_at=now())
            _write_json(self._path(pipeline_id), stored.model_dump(mode="json", by_alias=True))
        return stored

    def set_enabled(self, pipeline_id: str, enabled: bool) -> StoredPipeline:
        with self.locked():
            current = self.get(pipeline_id)
            spec = PipelineSpec.model_validate(current.model_dump(include=set(PipelineSpec.model_fields), by_alias=True))
            spec.enabled = enabled
            stored = StoredPipeline(**spec.model_dump(), id=pipeline_id, version=current.version + 1,
                                    created_at=current.created_at, updated_at=now())
            _write_json(self._path(pipeline_id), stored.model_dump(mode="json", by_alias=True))
        return stored

    def delete(self, pipeline_id: str) -> None:
        with self.locked():
            path = self._path(pipeline_id)
            if not path.exists():
                raise NotFound(f"There is no pipeline '{pipeline_id}'")
            path.unlink()

    def trigger_graph(self) -> Dict[str, List[str]]:
        """For each stored pipeline, the pipelines whose runs trigger it."""
        return {p.id: [t.pipeline_id for t in p.triggers if isinstance(t, PipelineTrigger)] for p in self.list()}


def spec_of(stored: StoredPipeline) -> PipelineSpec:
    """The definition part of a stored pipeline."""
    return PipelineSpec.model_validate(stored.model_dump(include=set(PipelineSpec.model_fields), by_alias=True))


class StateStore:
    """State of each pipeline: ``{"nodes": {node_id: {...}}, "triggers": {trigger_id: {...}}}``."""

    def __init__(self, files: Any):
        self.dir = files.pipelines_folder("state")
        self.locked = _Locked(self.dir)

    def _path(self, pipeline_id: str) -> Path:
        if not valid_id(pipeline_id):
            raise NotFound(f"There is no pipeline '{pipeline_id}'")
        return self.dir / f"{pipeline_id}.json"

    def get(self, pipeline_id: str | None) -> Dict[str, Any]:
        if not pipeline_id:
            return {"nodes": {}, "triggers": {}}
        state = _read_json(self._path(pipeline_id)) or {}
        state.setdefault("nodes", {})
        state.setdefault("triggers", {})
        return state

    def update(self, pipeline_id: str, section: str, values: Dict[str, Dict[str, Any]]) -> None:
        """Replace the entries of ``values`` in a section (``nodes`` or ``triggers``)."""
        if not pipeline_id or not values:
            return
        with self.locked():
            state = self.get(pipeline_id)
            state[section].update(values)
            _write_json(self._path(pipeline_id), state)

    def delete(self, pipeline_id: str) -> None:
        with self.locked():
            self._path(pipeline_id).unlink(missing_ok=True)
