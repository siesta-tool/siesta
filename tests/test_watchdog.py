"""Tests of the pipeline watchdog with an injected clock; neither Spark nor storage is needed."""
from datetime import datetime, timezone

import pytest

from siesta.core import events
from siesta.core.fileManager import FileManager
from siesta.modules.pipelines.spec import StoredPipeline
from siesta.modules.pipelines.store import StateStore
from siesta.modules.pipelines.watchdog import Watchdog, next_fire

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc).timestamp()


def pipeline(pid, triggers, concurrency="skip", enabled=True):
    return StoredPipeline.model_validate({
        "id": pid, "version": 1, "created_at": "x", "updated_at": "x", "name": pid, "enabled": enabled,
        "concurrency": concurrency, "triggers": triggers,
        "nodes": [{"id": "src", "operator": "source.log", "params": {"log_name": "orders"}}],
    })


class Harness:
    def __init__(self, tmp_path, pipelines, counts=None):
        self.now = T0
        self.pipelines = pipelines
        self.counts = counts if counts is not None else {}
        self.submitted = []
        self.running = set()
        files = FileManager(tmp_path / "output")
        store = type("Store", (), {"list": lambda _: self.pipelines})()
        self.states = StateStore(files)
        self.watchdog = Watchdog(
            store, self.states, submit=self.submit, active=lambda p: p in self.running,
            read_event_count=lambda ns, log: self.counts.get((ns, log)), lock_dir=files.pipelines_folder("."),
            settings=lambda: (True, 30), clock=lambda: self.now,
        )

    def submit(self, stored, info):
        self.submitted.append((stored.id, info))
        return f"pid{len(self.submitted)}"

    def tick(self, advance=0):
        self.now += advance
        return self.watchdog.tick()


def test_next_fire():
    assert next_fire(pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}]).triggers[0], T0) == T0 + 60
    cron = pipeline("p", [{"id": "t", "type": "schedule", "cron": "*/15 * * * *"}]).triggers[0]
    assert next_fire(cron, T0) == T0 + 15 * 60


def test_interval_schedule_without_backfill(tmp_path):
    h = Harness(tmp_path, [pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}])])
    assert h.tick() == []
    assert h.tick(59) == []
    assert len(h.tick(1)) == 1
    # Ten minutes pass: one run, not ten.
    assert len(h.tick(600)) == 1
    assert h.tick(30) == []
    assert h.submitted[0][1]["type"] == "schedule" and h.submitted[0][1]["trigger_id"] == "t"


def test_schedule_survives_restart(tmp_path):
    h = Harness(tmp_path, [pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}])])
    h.tick()
    h.tick(60)
    assert len(h.submitted) == 1
    again = Harness(tmp_path, h.pipelines)
    again.now = h.now + 30
    assert again.tick() == []          # Next fire is computed from the recorded last fire.
    assert len(again.tick(30)) == 1


def test_disabled_pipelines_do_not_fire(tmp_path):
    h = Harness(tmp_path, [pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}], enabled=False)])
    assert h.tick(120) == []


def test_data_trigger_min_new_events_and_debounce(tmp_path):
    log = ("siesta", "orders")
    h = Harness(tmp_path, [pipeline("p", [{"id": "d", "type": "data", "log_name": "orders", "min_new_events": 5,
                                           "debounce_seconds": 10}])], counts={log: 100})
    assert h.tick() == []              # Baseline: the existing events do not count.
    h.watchdog._notify("data")({"storage_namespace": "siesta", "log_name": "orders", "event_count": 103})
    assert h.tick(1) == []             # Fewer than 5 new events.
    h.watchdog._notify("data")({"storage_namespace": "siesta", "log_name": "orders", "event_count": 106})
    assert h.tick(1) == []             # Debounce: events have just arrived.
    assert len(h.tick(10)) == 1
    assert h.submitted[0][1]["new_events"] == 6
    assert h.tick(20) == []


def test_data_trigger_notices_other_processes_by_polling(tmp_path):
    log = ("siesta", "orders")
    h = Harness(tmp_path, [pipeline("p", [{"id": "d", "type": "data", "log_name": "orders"}])], counts={log: 10})
    h.tick()
    h.counts[log] = 12                 # Indexed by another process: no notification.
    assert h.tick(1) == []             # Not polled yet.
    assert len(h.tick(30)) == 1


def test_data_trigger_through_the_event_bus(tmp_path):
    h = Harness(tmp_path, [pipeline("p", [{"id": "d", "type": "data", "log_name": "orders"}])],
                counts={("siesta", "orders"): 4})
    h.watchdog.start()
    h.watchdog._stop.set()             # Ticks are driven by the test.
    try:
        h.tick()
        events.publish("log.indexed", {"storage_namespace": "siesta", "log_name": "orders", "event_count": 9, "batches": ["b"]})
        assert len(h.tick(1)) == 1
    finally:
        h.watchdog.stop()
    events.publish("log.indexed", {"storage_namespace": "siesta", "log_name": "orders", "event_count": 20, "batches": ["c"]})
    assert h.watchdog.notifications.empty()  # Unsubscribed.


def test_pipeline_trigger(tmp_path):
    h = Harness(tmp_path, [pipeline("b", [{"id": "after_a", "type": "pipeline", "pipeline_id": "a", "on": ["alerted"]}])])
    h.watchdog._notify("pipeline")({"pipeline_id": "a", "pid": "x", "state": "completed", "alerted": False})
    assert h.tick() == []
    h.watchdog._notify("pipeline")({"pipeline_id": "a", "pid": "y", "state": "completed", "alerted": True})
    assert len(h.tick()) == 1
    assert h.submitted[0][1]["upstream_pid"] == "y"


@pytest.mark.parametrize("concurrency, expected", [("skip", 0), ("queue", 1)])
def test_concurrency(tmp_path, concurrency, expected):
    h = Harness(tmp_path, [pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}], concurrency)])
    h.running.add("p")
    assert h.tick(60) == []
    assert h.tick(60) == []            # At most one queued run.
    h.running.clear()
    assert len(h.tick(1)) == expected


def test_single_leader(tmp_path):
    first = Harness(tmp_path, [])
    second = Harness(tmp_path, [])
    assert first.watchdog.acquire_leadership()
    assert not second.watchdog.acquire_leadership()
    status = first.watchdog.status([pipeline("p", [{"id": "t", "type": "schedule", "interval_seconds": 60}])])
    assert status["leader"] and status["triggers"][0]["next_fire_at"]
