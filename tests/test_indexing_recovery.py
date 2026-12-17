"""
Integration tests for interrupted indexing: whatever write a crash follows, repeating the
batch must give the same tables as indexing that was never interrupted.

Requires MinIO at localhost:9000. Streams are fed with files in the collector's folder, the
place where the Kafka collector stores events, so no Kafka is needed.
"""
import json
import time

import pytest

from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.index.main import Indexing

pytestmark = pytest.mark.slow

NAMESPACE = "siesta-test"
MAPPING = {"trace_id": "trace_id", "activity": "activity", "start_timestamp": "timestamp"}
# Every table write of a batch, in order
WRITES = [
    "write_trace_metadata_table", "write_sequence_table", "write_activity_index",
    "write_last_checked_table", "write_pairs_index", "write_count_table",
]


class Crash(Exception):
    pass


def _batch(i):
    """Events that extend t1, which every batch touches, and add a new trace."""
    hour = 9 + i
    return [
        ("t1", "A", f"2025-01-01T{hour:02d}:00:00"),
        ("t1", "B", f"2025-01-01T{hour:02d}:05:00"),
        (f"new{i}", "A", f"2025-01-01T{hour:02d}:10:00"),
        (f"new{i}", "C", f"2025-01-01T{hour:02d}:20:00"),
    ]


def _crash_after(monkeypatch, method, when=lambda *args: True):
    """Make a storage method raise right after it has done its work."""
    storage = get_storage_manager()
    original = getattr(storage, method)
    crashed = []

    def crashing(*args, **kwargs):
        result = original(*args, **kwargs)
        if when(*args):
            crashed.append(method)
            raise Crash(method)
        return result

    monkeypatch.setattr(storage, method, crashing)
    return crashed


def _indexer(log_name, **config):
    indexer = Indexing()
    indexer.storage = get_storage_manager()
    indexer._load_index_config({
        "log_name": log_name, "storage_namespace": NAMESPACE,
        "field_mappings": {"csv": MAPPING, "json": MAPPING}, **config,
    })
    indexer.storage.initialize_db(indexer.index_config)
    return indexer


def _index_file(tmp_path, log_name, events, **config):
    path = tmp_path / "events.csv"
    path.write_text("trace_id,activity,timestamp\n" + "".join(",".join(e) + "\n" for e in events))
    _indexer(log_name, log_path=str(path), **config).begin_builders()


def _state(log_name):
    """Contents of all index tables, and the totals in the metadata."""
    storage = get_storage_manager()
    log = MetaData(NAMESPACE, log_name=log_name)

    def rows(df, *columns):
        return sorted(tuple(r) for r in df.select(*columns).collect())

    event = ("trace_id", "activity", "position", "start_timestamp")
    log = storage.read_metadata_table(log)
    return {
        "sequence_table": rows(storage.read_sequence_table(log), *event),
        "activity_index": rows(storage.read_activity_index(log), *event),
        "trace_metadata_table": rows(storage.read_trace_metadata_table(log), "trace_id", "max_pos"),
        "pairs_index": rows(storage.read_pairs_index(log), "trace_id", "source", "target",
                            "source_position", "target_position"),
        "count_table": rows(storage.read_count_table(log), "source", "target", "total_completions",
                            "total_duration", "min_duration", "max_duration"),
        "last_checked_table": rows(storage.read_last_checked_table(log), "trace_id", "source", "target",
                                   "last_checked_moment", "last_checked_position"),
        "totals": (log.event_count, log.trace_count, log.pair_count, log.first_timestamp, log.last_timestamp),
    }


def _assert_same(actual, expected):
    for table in expected:
        assert actual[table] == expected[table], table


class TestFile:

    def test_failed_file_leaves_no_trace(self, siesta_app, tmp_path, monkeypatch):
        log = "test_recovery_failed"
        _index_file(tmp_path, log, _batch(0), clear_existing=True)
        before = _state(log)

        with monkeypatch.context() as m:
            _crash_after(m, "write_count_table")
            with pytest.raises(Crash):
                _index_file(tmp_path, log, _batch(1))
        _assert_same(_state(log), before)

    def test_first_file_fails(self, siesta_app, tmp_path, monkeypatch):
        """The activity index does not exist before the first file."""
        log = "test_recovery_first"
        with monkeypatch.context() as m:
            _crash_after(m, "write_count_table")
            with pytest.raises(Crash):
                _index_file(tmp_path, log, _batch(0), clear_existing=True)
        _index_file(tmp_path, log, _batch(0))
        _index_file(tmp_path, "test_recovery_first_ref", _batch(0), clear_existing=True)
        _assert_same(_state(log), _state("test_recovery_first_ref"))

    def test_killed_process(self, siesta_app, tmp_path, monkeypatch):
        """A killed process cannot roll back, so the next attempt has to."""
        log, reference = "test_recovery_killed", "test_recovery_killed_ref"
        _index_file(tmp_path, reference, _batch(0) + _batch(1), clear_existing=True)

        _index_file(tmp_path, log, _batch(0), clear_existing=True)
        for method in WRITES:
            with monkeypatch.context() as m:
                m.setattr(get_storage_manager(), "rollback_indexing_step", lambda *args: None)
                _crash_after(m, method)
                with pytest.raises(Crash):
                    _index_file(tmp_path, log, _batch(1))
        _index_file(tmp_path, log, _batch(1))
        _assert_same(_state(log), _state(reference))


class TestStream:

    @pytest.fixture
    def stream(self, siesta_app):
        """Start, feed and wait for the streaming queries of a log."""
        from siesta.core.sparkManager import get_spark_session

        streams = get_spark_session().streams

        class Stream:
            def start(self, log_name, **config):
                indexer = _indexer(log_name, enable_streaming=True, **config)
                # The Kafka collector, which is not running here, would create the folder
                indexer.storage.s3_client.put_object(Bucket=NAMESPACE, Key=f"{log_name}/raw_events/_started", Body=b"")
                indexer.begin_builders()

            def stop(self):
                for query in streams.active:
                    query.stop()

            def feed(self, log_name, i):
                body = "\n".join(json.dumps(dict(zip(("trace_id", "activity", "timestamp"), e))) for e in _batch(i))
                get_storage_manager().s3_client.put_object(
                    Bucket=NAMESPACE, Key=f"{log_name}/raw_events/batch{i:02d}.json", Body=body.encode()
                )

            def wait(self, condition, timeout=90):
                deadline = time.time() + timeout
                while not condition():
                    assert time.time() < deadline, f"timed out; still active: {[q.name for q in streams.active]}"
                    time.sleep(0.5)

            def wait_for_events(self, log_name, n):
                """Wait until n events went through all three streams."""
                log = MetaData(NAMESPACE, log_name=log_name)
                storage = get_storage_manager()
                self.wait(lambda: storage.read_metadata_table(log).event_count == n
                          and storage.read_activity_index(log).count() >= n
                          and not any(storage.get_indexing_step_state(log, s) == "unfinished"
                                      for s in ("stream_sequence", "stream_pairs")))
                for query in streams.active:
                    query.processAllAvailable()

        stream = Stream()
        yield stream
        stream.stop()

    def test_crash_after_every_write(self, stream, tmp_path, monkeypatch):
        log, reference = "test_recovery_stream", "test_recovery_stream_ref"
        stream.start(log, clear_existing=True)
        stream.feed(log, 0)
        stream.wait_for_events(log, 4)

        crashes = [(method, lambda *args: True) for method in WRITES]
        # Everything is written, but Spark has not recorded the batch as finished yet
        crashes += [("end_indexing_step", lambda metadata, step, *args, s=s: step == s)
                    for s in ("stream_sequence", "stream_pairs")]
        for i, (method, when) in enumerate(crashes, start=1):
            with monkeypatch.context() as m:
                crashed = _crash_after(m, method, when)
                stream.feed(log, i)
                stream.wait(lambda: crashed)
                stream.stop()
            stream.start(log)
            stream.wait_for_events(log, 4 * (i + 1))

        events = [event for i in range(len(crashes) + 1) for event in _batch(i)]
        _index_file(tmp_path, reference, events, clear_existing=True)
        _assert_same(_state(log), _state(reference))

    def test_file_is_refused_until_the_stream_has_recovered(self, stream, tmp_path, monkeypatch):
        log = "test_recovery_refused"
        stream.start(log, clear_existing=True)
        with monkeypatch.context() as m:
            crashed = _crash_after(m, "write_pairs_index")
            stream.feed(log, 0)
            stream.wait(lambda: crashed)
            stream.stop()
        with pytest.raises(RuntimeError, match="interrupted"):
            _index_file(tmp_path, log, _batch(1))

        stream.start(log)
        stream.wait_for_events(log, 4)
        stream.stop()
        _index_file(tmp_path, log, _batch(1))
        assert _state(log)["totals"][0] == 8

    def test_files_between_streaming_runs(self, stream, tmp_path, monkeypatch):
        """The streams read from the sequence table, which a file changes, and its rollback too."""
        log, reference = "test_recovery_mixed", "test_recovery_mixed_ref"
        stream.start(log, clear_existing=True)
        stream.feed(log, 0)
        stream.wait_for_events(log, 4)
        stream.stop()
        with monkeypatch.context() as m:
            _crash_after(m, "write_count_table")
            with pytest.raises(Crash):
                _index_file(tmp_path, log, _batch(1))
        _index_file(tmp_path, log, _batch(2))

        stream.start(log)
        stream.feed(log, 3)
        stream.wait_for_events(log, 12)

        _index_file(tmp_path, reference, _batch(0) + _batch(2) + _batch(3), clear_existing=True)
        _assert_same(_state(log), _state(reference))
