"""
The watchdog: starts pipelines on their triggers.

It runs in the API process only (``SiestaModule.serve``), as one daemon thread. If several Siesta
processes share the output directory, only the one holding ``<pipelines_dir>/watchdog.lock`` acts;
the others keep trying to take over, so that another process continues if it stops.

Triggers:

    schedule  A cron expression (UTC) or an interval. A schedule that was missed, e.g. while Siesta
              was stopped, fires once, not once per missed occurrence.
    data      Events were added to a log: notified at once by indexing in this process
              (``log.indexed``), and noticed by reading the log's metadata every
              ``watchdog_poll_seconds`` otherwise. Fires when at least ``min_new_events`` events
              were added since the trigger last fired, and none for ``debounce_seconds``. The
              events present when the trigger is first seen do not count.
    pipeline  Another pipeline's run terminated (``pipeline.finished``) in one of the states of
              ``on`` (``completed``, ``failed``, ``alerted``).

When a trigger fires while a run of the pipeline is active, the run is skipped (``concurrency:
skip``) or one run is queued until the active one ends (``queue``).
"""
import fcntl
import logging
import os
import queue
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Tuple

from siesta.core import events
from siesta.modules.pipelines.spec import DataTrigger, PipelineTrigger, ScheduleTrigger, StoredPipeline
from siesta.modules.pipelines.store import _write_json

logger = logging.getLogger(__name__)

TICK_SECONDS = 1.0
LEADER_RETRY_SECONDS = 30.0


def next_fire(trigger: ScheduleTrigger, after: float) -> float:
    """The first time a schedule fires strictly after ``after`` (epoch seconds)."""
    if trigger.interval_seconds:
        return after + trigger.interval_seconds
    from croniter import croniter
    return croniter(trigger.cron, datetime.fromtimestamp(after, timezone.utc)).get_next(float)


class Watchdog:
    """Evaluates the triggers of the enabled pipelines and submits their runs.

    Args:
        store: The pipeline store.
        states: The state store, in which the triggers record what they last observed.
        submit: Starts a run: ``submit(pipeline, trigger_info) -> pid``.
        active: Returns whether a run of a pipeline is queued or running.
        read_event_count: Returns the number of events of a log ``(namespace, log_name)``, or
            ``None`` if it cannot be read.
        lock_dir: The directory of the leader lock and the status file.
        settings: Returns ``(enabled, poll_seconds)``.
        clock: The current time in epoch seconds (replaced in tests).
    """

    def __init__(self, store: Any, states: Any, submit: Callable[[StoredPipeline, Dict[str, Any]], str],
                 active: Callable[[str], bool], read_event_count: Callable[[str, str], int | None],
                 lock_dir: Any, settings: Callable[[], Tuple[bool, int]], clock: Callable[[], float] = time.time):
        self.store, self.states, self.submit, self.active = store, states, submit, active
        self.read_event_count, self.lock_dir, self.settings, self.clock = read_event_count, lock_dir, settings, clock
        self.notifications: queue.Queue = queue.Queue()
        self.next_fires: Dict[Tuple[str, str], float] = {}
        self.data: Dict[Tuple[str, str], Dict[str, Any]] = {}   # (pipeline, trigger) -> observation
        self.queued: Dict[str, Dict[str, Any]] = {}             # pipeline -> trigger info of the queued run
        self.last_poll = 0.0
        self.leader = False
        self.started_at: str | None = None
        self._lock_file = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        self._handlers = [("log.indexed", self._notify("data")), ("pipeline.finished", self._notify("pipeline"))]
        for topic, handler in self._handlers:
            events.subscribe(topic, handler)
        self.started_at = datetime.now(timezone.utc).isoformat()
        try:
            self.acquire_leadership()  # At once, so that the status is right from the start.
        except OSError:
            logger.exception("Could not take the watchdog lock; retrying.")
        self._thread = threading.Thread(target=self._loop, name="pipelines-watchdog", daemon=True)
        self._thread.start()
        logger.info("Pipeline watchdog started.")

    def stop(self) -> None:
        for topic, handler in getattr(self, "_handlers", []):
            events.unsubscribe(topic, handler)
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def _notify(self, kind: str):
        def handler(payload: Dict[str, Any]) -> None:
            self.notifications.put((kind, payload))
        return handler

    def _loop(self) -> None:
        last_attempt = -LEADER_RETRY_SECONDS
        while not self._stop.wait(TICK_SECONDS):
            try:
                if not self.leader and time.monotonic() - last_attempt >= LEADER_RETRY_SECONDS:
                    last_attempt = time.monotonic()
                    self.acquire_leadership()
                if self.leader and self.settings()[0]:
                    self.tick()
                else:
                    self._drain()  # Only an enabled leader acts on notifications.
            except Exception:
                logger.exception("Watchdog tick failed.")

    def acquire_leadership(self) -> bool:
        """Take the leader lock if no other process holds it."""
        if self.leader:
            return True
        path = self.lock_dir / "watchdog.lock"
        f = open(path, "a")
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            f.close()
            return False
        self._lock_file, self.leader = f, True
        _write_json(self.lock_dir / "watchdog.json", {"process_id": os.getpid(), "since": datetime.now(timezone.utc).isoformat()})
        logger.info("This process runs the pipeline watchdog.")
        return True

    # ------------------------------------------------------------------
    # Triggers
    # ------------------------------------------------------------------

    def tick(self) -> List[str]:
        """Evaluate every trigger once. Returns the pids of the runs submitted."""
        now = self.clock()
        pipelines = [p for p in self.store.list() if p.enabled]
        notifications = self._drain()
        submitted: List[str] = []

        # Queued runs start once the active run has ended.
        for pipeline in pipelines:
            if pipeline.id in self.queued and not self.active(pipeline.id):
                submitted += self._submit(pipeline, self.queued.pop(pipeline.id))

        poll = now - self.last_poll >= self.settings()[1]
        if poll:
            self.last_poll = now
        counts: Dict[Tuple[str, str], int | None] = {}
        for kind, payload in notifications:
            if kind == "data":
                counts[(payload["storage_namespace"], payload["log_name"])] = payload.get("event_count")

        live = set()
        for pipeline in pipelines:
            for trigger in pipeline.triggers:
                key = (pipeline.id, trigger.id)
                live.add(key)
                info = None
                if isinstance(trigger, ScheduleTrigger):
                    info = self._schedule(key, trigger, now)
                elif isinstance(trigger, DataTrigger):
                    info = self._data(key, trigger, now, counts, poll)
                elif isinstance(trigger, PipelineTrigger):
                    info = self._pipeline(trigger, notifications)
                if info is not None:
                    submitted += self._fire(pipeline, {"type": trigger.type, "trigger_id": trigger.id, **info})
        for key in set(self.next_fires) - live:
            del self.next_fires[key]
        for key in set(self.data) - live:
            del self.data[key]
        return submitted

    def _drain(self) -> List[Tuple[str, Dict[str, Any]]]:
        items = []
        while True:
            try:
                items.append(self.notifications.get_nowait())
            except queue.Empty:
                return items

    def _schedule(self, key: Tuple[str, str], trigger: ScheduleTrigger, now: float) -> Dict[str, Any] | None:
        if key not in self.next_fires:
            last = self.states.get(key[0])["triggers"].get(key[1], {}).get("last_fired_at")
            self.next_fires[key] = next_fire(trigger, last if last is not None else now)
        if now < self.next_fires[key]:
            return None
        due = self.next_fires[key]
        self.next_fires[key] = next_fire(trigger, now)  # Missed occurrences are not repeated.
        self.states.update(key[0], "triggers", {key[1]: {"last_fired_at": now}})
        return {"scheduled_for": datetime.fromtimestamp(due, timezone.utc).isoformat()}

    def _data(self, key, trigger: DataTrigger, now: float, counts: Dict, poll: bool) -> Dict[str, Any] | None:
        log = (trigger.storage_namespace, trigger.log_name)
        observed = counts.get(log)
        if observed is None and poll:
            observed = self.read_event_count(*log)
        entry = self.data.get(key)
        if entry is None:
            stored = self.states.get(key[0])["triggers"].get(key[1], {})
            baseline = stored.get("fired_event_count")
            if baseline is None:
                baseline = observed if observed is not None else self.read_event_count(*log)
                if baseline is None:
                    return None
                self.states.update(key[0], "triggers", {key[1]: {"fired_event_count": baseline}})
            entry = self.data[key] = {"fired": baseline, "seen": baseline, "changed_at": now}
        if observed is not None and observed != entry["seen"]:
            entry["seen"], entry["changed_at"] = observed, now
        if observed is not None and observed < entry["fired"]:  # The log was recreated.
            entry["fired"] = observed
        new_events = entry["seen"] - entry["fired"]
        if new_events < trigger.min_new_events or now - entry["changed_at"] < trigger.debounce_seconds:
            return None
        entry["fired"] = entry["seen"]
        self.states.update(key[0], "triggers", {key[1]: {"fired_event_count": entry["seen"], "last_fired_at": now}})
        return {"log_name": trigger.log_name, "storage_namespace": trigger.storage_namespace, "new_events": new_events}

    @staticmethod
    def _pipeline(trigger: PipelineTrigger, notifications) -> Dict[str, Any] | None:
        for kind, payload in notifications:
            if kind != "pipeline" or payload.get("pipeline_id") != trigger.pipeline_id:
                continue
            states = {payload.get("state")} | ({"alerted"} if payload.get("alerted") else set())
            if states & set(trigger.on):
                return {"upstream_pipeline": trigger.pipeline_id, "upstream_pid": payload.get("pid"),
                        "upstream_state": payload.get("state")}
        return None

    def _fire(self, pipeline: StoredPipeline, info: Dict[str, Any]) -> List[str]:
        if self.active(pipeline.id):
            if pipeline.concurrency == "queue" and pipeline.id not in self.queued:
                self.queued[pipeline.id] = info
                logger.info(f"Watchdog: run of pipeline {pipeline.id} queued ({info['type']} trigger).")
            else:
                logger.info(f"Watchdog: run of pipeline {pipeline.id} skipped, a run is active ({info['type']} trigger).")
            return []
        return self._submit(pipeline, info)

    def _submit(self, pipeline: StoredPipeline, info: Dict[str, Any]) -> List[str]:
        try:
            pid = self.submit(pipeline, info)
        except Exception:
            logger.exception(f"Watchdog: could not start pipeline {pipeline.id}.")
            return []
        logger.info(f"Watchdog: started pipeline {pipeline.id} as task {pid} ({info['type']} trigger).")
        return [pid]

    # ------------------------------------------------------------------
    # Status
    # ------------------------------------------------------------------

    def status(self, pipelines: List[StoredPipeline]) -> Dict[str, Any]:
        enabled, poll = self.settings()
        triggers = []
        for pipeline in pipelines:
            for trigger in pipeline.triggers:
                entry: Dict[str, Any] = {"pipeline_id": pipeline.id, "trigger_id": trigger.id, "type": trigger.type,
                                         "pipeline_enabled": pipeline.enabled, "next_fire_at": None}
                if isinstance(trigger, ScheduleTrigger):
                    when = self.next_fires.get((pipeline.id, trigger.id))
                    if when is None and pipeline.enabled:
                        last = self.states.get(pipeline.id)["triggers"].get(trigger.id, {}).get("last_fired_at")
                        when = next_fire(trigger, last if last is not None else self.clock())
                    entry["next_fire_at"] = datetime.fromtimestamp(when, timezone.utc).isoformat() if when else None
                triggers.append(entry)
        leader = None
        try:
            import json
            leader = json.loads((self.lock_dir / "watchdog.json").read_text())
        except (OSError, ValueError):
            pass
        return {"enabled": enabled, "running": self._thread is not None and self._thread.is_alive(),
                "leader": self.leader, "leader_process": leader, "poll_seconds": poll,
                "queued": sorted(self.queued), "triggers": triggers}

    def next_fire_of(self, pipeline: StoredPipeline) -> str | None:
        times = [t["next_fire_at"] for t in self.status([pipeline])["triggers"] if t["next_fire_at"]]
        return min(times) if times else None
