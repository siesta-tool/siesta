"""
Tests for the consistency of the index across batches and under storage errors.

Verifies that the extracted pairs do not depend on how the events of a trace are
split into batches, that logs indexed with an older last-checked table schema can
be extended, and that a storage error is never interpreted as an empty table.

``TestBatching`` requires no Spark; the remaining tests require MinIO at localhost:9000.
"""
import random

import pytest

from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.indexing.computations import _calculate_pairs_stnm
from test_indexing_recovery import NAMESPACE, _index_file, _state


class TestBatching:
    """Pairs extracted batch by batch equal those extracted from the whole trace at once.

    These tests call the pair computation directly and do not require Spark.
    """

    @staticmethod
    def _pairs(batches, lookback):
        """Extract the pairs of one trace batch by batch, carrying the last-checked state forward.

        Args:
            batches: The events of the trace, split into consecutive batches.
            lookback: The lookback window as a ``(value, unit)`` tuple.

        Returns:
            The sorted pairs, truncated to their first seven fields, and the final
            last-checked mapping.
        """
        pairs, last_checked, events = [], {}, []
        for batch in batches:
            events += batch
            new_pairs, new_last = _calculate_pairs_stnm(
                ("t", events), [(a, b, *end) for (a, b), end in last_checked.items()], lookback
            )
            pairs += new_pairs
            last_checked.update({(a, b): (ts, pos) for _, a, b, ts, pos in new_last})
        return sorted(p[:7] for p in pairs), last_checked

    def test_repeated_activity(self):
        """Each A event ends one A -> A pair and starts the next, even when the next
        event arrives in a later batch."""
        events = [("A", 10 * i, i, None) for i in range(4)]
        pairs, _ = self._pairs([[e] for e in events], (1000, "time"))
        assert [(p[5], p[6]) for p in pairs] == [(0, 1), (1, 2), (2, 3)]

    def test_same_second(self):
        """Events with equal timestamps remain ordered by position, so a batch boundary
        may fall between them."""
        events = [("A", ts, i, None) for i, ts in enumerate([0, 10, 10, 20])]
        pairs, _ = self._pairs([events[:2], events[2:]], (1000, "time"))
        assert [(p[5], p[6]) for p in pairs] == [(0, 1), (1, 2), (2, 3)]

    @pytest.mark.parametrize("lookback", [(1000, "time"), (30, "time"), (4, "index")])
    def test_random_splits(self, lookback):
        rng = random.Random(1)
        for _ in range(300):
            # Consecutive groups of two or three events share a timestamp.
            events = [(rng.choice("ABC"), 10 * (i * 2 // 5), i, None) for i in range(rng.randint(2, 20))]
            cuts = sorted(rng.sample(range(1, len(events)), rng.randint(1, min(4, len(events) - 1))))
            batches = [events[i:j] for i, j in zip([0] + cuts, cuts + [len(events)])]
            assert self._pairs(batches, lookback) == self._pairs([events], lookback), batches


@pytest.mark.slow
def test_log_without_last_checked_position(siesta_app, tmp_path):
    """A log indexed before the last_checked_position column existed can still be extended.

    The extended index must equal the index obtained by indexing all events at once.
    """
    log = "test_consistency_old_table"
    batches = [[("t1", a, f"2025-01-01T09:0{i}:00") for i, a in part]
               for part in (((0, "A"), (1, "B"), (2, "A")), ((3, "A"), (4, "B")))]
    _index_file(tmp_path, log, batches[0], clear_existing=True)

    storage = get_storage_manager()
    path = MetaData(NAMESPACE, log_name=log).last_checked_table_path
    # Dropping the column reproduces the schema written by earlier versions.
    storage.spark.read.format("delta").load(path).drop("last_checked_position").localCheckpoint() \
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)

    _index_file(tmp_path, log, batches[1])
    extended = _state(log)
    _index_file(tmp_path, log, batches[0] + batches[1], clear_existing=True)
    whole = _state(log)
    assert extended["pairs_index"] == whole["pairs_index"]
    assert extended["count_table"] == whole["count_table"]


class TestStorageErrors:

    READERS = ["read_sequence_table", "read_activity_index", "read_trace_metadata_table",
               "read_last_checked_table", "read_pairs_index", "read_count_table", "read_metadata_table"]

    @pytest.fixture
    def broken_storage(self, siesta_app, monkeypatch):
        """Return a storage manager whose reads fail, simulating a transient MinIO outage."""
        class Unreachable:
            @property
            def read(self):
                raise ConnectionError("storage unreachable")

            # Creating a DataFrame would indicate that the error was handled as a missing table.
            def createDataFrame(self, *args, **kwargs):
                pytest.fail("an error was treated as an empty table")

        storage = get_storage_manager()
        # ``spark`` is a read-only property that returns the current session, so it is replaced
        # on the class for the duration of the test.
        unreachable = Unreachable()
        monkeypatch.setattr(type(storage), "spark", property(lambda self: unreachable))
        return storage

    @pytest.mark.parametrize("reader", READERS)
    def test_reader_raises(self, broken_storage, reader):
        with pytest.raises(ConnectionError):
            getattr(broken_storage, reader)(MetaData("siesta-test", log_name="any"))

    def test_existing_tables_are_not_recreated(self, broken_storage):
        """When the existing tables cannot be read, initialize_db raises instead of recreating them."""
        with pytest.raises(ConnectionError):
            broken_storage.initialize_db({"storage_namespace": "siesta-test", "log_name": "any"})

    @pytest.mark.parametrize("namespace", ["siesta-test", "no-such-namespace"])
    @pytest.mark.parametrize("reader", READERS[:-1])
    def test_missing_table_is_empty(self, siesta_app, reader, namespace):
        """A table of a nonexistent log or namespace is read as an empty DataFrame."""
        df = getattr(get_storage_manager(), reader)(MetaData(namespace, log_name="no_such_log"))
        assert df.count() == 0
