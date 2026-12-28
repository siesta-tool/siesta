"""
Integration tests for uploading files as pending batches and indexing them later
(POST /indexing/upload and POST /indexing/run), including the deletion of batches and the
cancellation or interruption of indexing and mining.

Requires MinIO at localhost:9000.
"""
import io
import json
import threading
import time

import pytest
from fastapi import UploadFile

import siesta.core.taskManager as TaskManager
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.indexing.main import IndexConfig, Indexing
from siesta.modules.manager.main import Manager
from siesta.modules.mining.main import Mining, MiningConfig
from test_indexing_recovery import (
    MAPPING, NAMESPACE, Crash, _assert_same, _batch, _crash_after, _index_file, _state,
)


def _csv(events):
    """Return the events as CSV content."""
    return "trace_id,activity,timestamp\n" + "".join(",".join(e) + "\n" for e in events)


def _upload(log, content, filename="events.csv", **options):
    """Upload the content as a pending batch of the log through the API."""
    file = UploadFile(io.BytesIO(content.encode()), filename=filename)
    return Indexing().api_upload(file, log_name=log, storage_namespace=NAMESPACE,
                                 clear_existing=options.get("clear_existing", False))


def _run(log, **config):
    """Index the pending batches of the log through the API."""
    return Indexing().api_run(IndexConfig(**{
        "log_name": log, "storage_namespace": NAMESPACE, "lookback": "7d",
        "field_mappings": {"csv": MAPPING, "json": MAPPING}, **config,
    }))


def _pending(log):
    """Return the names of the pending batches of the log, in indexing order."""
    return [b["batch"] for b in Indexing().api_batches(log_name=log, storage_namespace=NAMESPACE)["batches"]]


@pytest.fixture
def new_log(siesta_app):
    """Return the name of a log whose data and pending batches have been deleted."""
    log = "test_batches"
    get_storage_manager().ensure_namespace(NAMESPACE)
    get_storage_manager().delete_log(MetaData(NAMESPACE, log_name=log))
    return log


@pytest.fixture(scope="module")
def reference(siesta_app, tmp_path_factory):
    """Return the table contents of a reference log into which batches 0 and 1 were indexed."""
    log = "test_batches_ref"
    for i in (0, 1):
        _index_file(tmp_path_factory.mktemp("ref"), log, _batch(i), clear_existing=i == 0)
    return _state(log)


def test_run_indexes_all_waiting_files_in_order(new_log, reference):
    """All pending files are indexed in upload order.

    A subsequent run without pending files is rejected and leaves the tables unchanged.
    """
    batches = [_upload(new_log, _csv(_batch(i)))["batch"] for i in (0, 1)]
    assert _pending(new_log) == batches
    response = _run(new_log)
    assert (response["code"], response["batches"]) == (200, batches)
    _assert_same(_state(new_log), reference)

    assert _pending(new_log) == []
    assert _run(new_log)["code"] == 400
    _assert_same(_state(new_log), reference)


def test_uploaded_log_is_not_indexed_yet(new_log):
    """A log with only pending batches does not exist for mining, and deleting it removes the batches."""
    _upload(new_log, _csv(_batch(0)))
    assert not get_storage_manager().log_exists({"log_name": new_log, "storage_namespace": NAMESPACE})
    response = Mining().api_run(MiningConfig(log_name=new_log, storage_namespace=NAMESPACE))
    assert response["code"] == 400
    assert Manager().api_delete_log(log_name=new_log, storage_namespace=NAMESPACE)["deleted"]
    assert _pending(new_log) == []


def test_unsupported_file_is_rejected_before_anything_is_deleted(new_log):
    """An unsupported file is rejected before clear_existing deletes the pending batches."""
    batch = _upload(new_log, _csv(_batch(0)))["batch"]
    for name in ("events.parquet", "events", ""):
        assert _upload(new_log, "x", filename=name, clear_existing=True)["code"] == 400
    assert _pending(new_log) == [batch]


@pytest.mark.slow
def test_clear_existing(new_log, tmp_path):
    """A run with clear_existing is refused while batches are pending, whereas an upload
    with clear_existing replaces the log and its pending batches."""
    _upload(new_log, _csv(_batch(0)))
    assert _run(new_log)["code"] == 200
    waiting = _upload(new_log, _csv(_batch(1)))["batch"]

    before = _state(new_log)
    assert _run(new_log, clear_existing=True)["code"] == 400
    assert _pending(new_log) == [waiting]
    _assert_same(_state(new_log), before)

    new = _upload(new_log, _csv(_batch(2)), clear_existing=True)["batch"]
    assert _pending(new_log) == [new]
    objects = get_storage_manager().s3_client.list_objects_v2(Bucket=NAMESPACE, Prefix=f"{new_log}/")["Contents"]
    assert len(objects) == 2  # The new file and its pending marker.
    assert _run(new_log)["code"] == 200
    _index_file(tmp_path, "test_batches_clear_ref", _batch(2), clear_existing=True)
    _assert_same(_state(new_log), _state("test_batches_clear_ref"))


def test_files_of_earlier_versions_are_not_indexed_again(new_log):
    """A file in the batches folder without a pending marker, as left by earlier versions, is not pending."""
    get_storage_manager().s3_client.put_object(
        Bucket=NAMESPACE, Key=f"{new_log}/batches/1700000000_old.csv", Body=_csv(_batch(0)).encode())
    assert _pending(new_log) == []
    assert _run(new_log)["code"] == 400


def test_failing_file_keeps_waiting(new_log, reference):
    """A file that cannot be indexed remains pending.

    The files before it remain indexed. Once it is deleted, the files after it are indexed.
    """
    good = _upload(new_log, _csv(_batch(0)))["batch"]
    bad = _upload(new_log, '{"trace_id": "t1", "activ', filename="bad.json")["batch"]
    last = _upload(new_log, _csv(_batch(1)))["batch"]

    with pytest.raises(RuntimeError, match=f"{bad}.*keeps waiting.*{good}"):
        _run(new_log)
    assert _pending(new_log) == [bad, last]
    assert _state(new_log)["totals"][0] == 4

    delete = lambda batch: Indexing().api_delete_batch(batch=batch, log_name=new_log, storage_namespace=NAMESPACE)["code"]
    assert (delete(good), delete(bad)) == (404, 200)
    assert _run(new_log)["batches"] == [last]
    _assert_same(_state(new_log), reference)


def test_crash_before_the_batch_leaves_the_queue(new_log, reference, tmp_path, monkeypatch):
    """A batch that was indexed but not removed from the queue is not indexed again."""
    _upload(new_log, _csv(_batch(0)))
    with monkeypatch.context() as m:
        m.setattr(get_storage_manager(), "remove_pending_batch", lambda *args: (_ for _ in ()).throw(Crash()))
        with pytest.raises(Crash):
            _run(new_log)
    assert len(_pending(new_log)) == 1
    # An intervening command-line run overwrites the journal entry of the last upload step,
    # so the queue must be reconciled before that entry is lost.
    _index_file(tmp_path, new_log, _batch(1))
    assert _run(new_log)["code"] == 400
    _assert_same(_state(new_log), reference)


def test_deleting_a_batch_that_was_being_indexed(new_log, monkeypatch):
    """Deleting a batch whose indexing was interrupted without rollback removes its partial writes."""
    _upload(new_log, _csv(_batch(0)))
    _run(new_log)
    before = _state(new_log)
    batch = _upload(new_log, _csv(_batch(1)))["batch"]
    with monkeypatch.context() as m:
        m.setattr(get_storage_manager(), "rollback_indexing_step", lambda *args: None)  # A killed process.
        _crash_after(m, "write_pairs_index")
        with pytest.raises(RuntimeError):
            _run(new_log)
    assert Indexing().api_delete_batch(batch=batch, log_name=new_log, storage_namespace=NAMESPACE)["code"] == 200
    _assert_same(_state(new_log), before)


@pytest.mark.parametrize("layout", ["array", "pretty array", "lines"])
def test_json_files(new_log, layout, tmp_path):
    """JSON arrays, indented arrays with a byte-order mark, and JSON Lines are indexed like CSV."""
    events = [dict(zip(("trace_id", "activity", "timestamp"), e)) for e in _batch(0)]
    content = {
        "array": json.dumps(events),
        "pretty array": "﻿\n " + json.dumps(events, indent=2),
        "lines": "\n".join(map(json.dumps, events)),
    }[layout]
    _upload(new_log, content, filename="my events [1].JSON")
    assert _run(new_log)["code"] == 200
    _index_file(tmp_path, "test_batches_json_ref", _batch(0), clear_existing=True)
    _assert_same(_state(new_log), _state("test_batches_json_ref"))


@pytest.mark.slow
class TestCancel:

    @pytest.fixture
    def manager(self, siesta_app, tmp_path, monkeypatch):
        """Return a task manager with a temporary task directory, installed as the global instance."""
        manager = TaskManager.TaskManager({"task_dir": str(tmp_path / "tasks")})
        monkeypatch.setattr(TaskManager, "_manager", manager)
        return manager

    @staticmethod
    def _cancel_after(manager, monkeypatch, method, func):
        """Run func as a task and cancel it immediately after the given storage method completes.

        Returns:
            The final state of the task.
        """
        storage = get_storage_manager()
        original = getattr(storage, method)
        pids, submitted = [], threading.Event()

        def cancelling(*args, **kwargs):
            result = original(*args, **kwargs)
            submitted.wait(10)
            manager.cancel(pids[0])
            return result

        with monkeypatch.context() as m:
            m.setattr(storage, method, cancelling)
            pids.append(manager.submit("test", func, {}))
            submitted.set()
            deadline = time.time() + 120
            while not manager.get(pids[0])["finished_at"]:
                assert time.time() < deadline
                time.sleep(0.1)
        return manager.get(pids[0])["state"]

    @pytest.mark.parametrize("method", ["write_sequence_table", "write_pairs_index"])
    def test_indexing_is_undone(self, new_log, reference, manager, monkeypatch, method):
        """Cancelled indexing restores the previous tables and leaves the batch pending."""
        _upload(new_log, _csv(_batch(0)))
        _run(new_log)
        before = _state(new_log)
        batch = _upload(new_log, _csv(_batch(1)))["batch"]
        assert self._cancel_after(manager, monkeypatch, method, lambda: _run(new_log)) == "cancelled"
        _assert_same(_state(new_log), before)
        assert _pending(new_log) == [batch]
        assert _run(new_log)["code"] == 200
        _assert_same(_state(new_log), reference)

    @staticmethod
    def _interrupt_after(monkeypatch, method, func):
        """Run func as a command-line job and raise KeyboardInterrupt, as Ctrl+C does, immediately
        after the given storage method completes."""
        storage = get_storage_manager()
        original = getattr(storage, method)

        def interrupted(*args, **kwargs):
            original(*args, **kwargs)
            raise KeyboardInterrupt

        with monkeypatch.context() as m, pytest.raises(KeyboardInterrupt):
            m.setattr(storage, method, interrupted)
            func()

    @pytest.mark.parametrize("stop, method", [
        ("cancel", "read_ordered_constraints"),
        ("cancel", "write_ordered_constraints"),
        ("interrupt", "write_ordered_constraints"),
    ])
    def test_mining_starts_over(self, new_log, manager, monkeypatch, stop, method):
        """Stopped mining neither loses the constraints of unchanged traces nor counts any twice.

        The constraints after the stop must equal those of a complete re-mining.
        """
        def mine():
            """Mine the log and return its ordered, unordered and negation constraints."""
            response = Mining().api_run(MiningConfig(
                log_name=new_log, storage_namespace=NAMESPACE, categories=["ordered", "unordered", "negation"],
                include_trace_lists=True))
            assert response.status_code == 200
            storage, log = get_storage_manager(), MetaData(NAMESPACE, log_name=new_log)
            return [sorted(map(tuple, df.collect())) for df in (
                storage.read_ordered_constraints(log), storage.read_unordered_constraints(log),
                storage.read_negation_constraints(log))]

        _upload(new_log, _csv(_batch(0)))
        _run(new_log)
        mine()
        # Only trace t1 changes, so the constraints of new0 must be preserved.
        _upload(new_log, _csv([e for e in _batch(1) if e[0] == "t1"]))
        _run(new_log)
        if stop == "cancel":
            assert self._cancel_after(manager, monkeypatch, method, mine) == "cancelled"
        else:
            self._interrupt_after(monkeypatch, method, mine)
        after_stop = mine()

        metadata = get_storage_manager().read_metadata_table(MetaData(NAMESPACE, log_name=new_log))
        # Resetting last_mined_timestamp forces a complete re-mining, which serves as the reference.
        metadata.last_mined_timestamp = None
        get_storage_manager().write_metadata_table(metadata)
        assert after_stop == mine()
        assert any("new0" in row for row in after_stop[0])
