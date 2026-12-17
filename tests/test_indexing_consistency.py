"""
Tests that the index does not depend on how the events were split into batches, and that a
storage error is never mistaken for an empty table.
"""
import random

import pytest

from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.index.computations import _calculate_pairs_stnm
from test_indexing_recovery import NAMESPACE, _index_file, _state


class TestBatching:
    """Pairs extracted batch by batch must equal those of the whole trace at once. No Spark."""

    @staticmethod
    def _pairs(batches, lookback):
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
        """The end of A -> A is also the start of the next one, even if that comes a batch later."""
        events = [("A", 10 * i, i, None) for i in range(4)]
        pairs, _ = self._pairs([[e] for e in events], (1000, "time"))
        assert [(p[5], p[6]) for p in pairs] == [(0, 1), (1, 2), (2, 3)]

    def test_same_second(self):
        """Events with equal timestamps are in order, so a batch may end between them."""
        events = [("A", ts, i, None) for i, ts in enumerate([0, 10, 10, 20])]
        pairs, _ = self._pairs([events[:2], events[2:]], (1000, "time"))
        assert [(p[5], p[6]) for p in pairs] == [(0, 1), (1, 2), (2, 3)]

    @pytest.mark.parametrize("lookback", [(1000, "time"), (30, "time"), (4, "index")])
    def test_random_splits(self, lookback):
        rng = random.Random(1)
        for _ in range(300):
            # Two or three events share a timestamp
            events = [(rng.choice("ABC"), 10 * (i * 2 // 5), i, None) for i in range(rng.randint(2, 20))]
            cuts = sorted(rng.sample(range(1, len(events)), rng.randint(1, min(4, len(events) - 1))))
            batches = [events[i:j] for i, j in zip([0] + cuts, cuts + [len(events)])]
            assert self._pairs(batches, lookback) == self._pairs([events], lookback), batches


@pytest.mark.slow
def test_log_without_last_checked_position(siesta_app, tmp_path):
    """Logs indexed before last_checked_position existed can still be extended."""
    log = "test_consistency_old_table"
    batches = [[("t1", a, f"2025-01-01T09:0{i}:00") for i, a in part]
               for part in (((0, "A"), (1, "B"), (2, "A")), ((3, "A"), (4, "B")))]
    _index_file(tmp_path, log, batches[0], clear_existing=True)

    storage = get_storage_manager()
    path = MetaData(NAMESPACE, log_name=log).last_checked_table_path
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
        """Storage whose reads fail, as when MinIO is unreachable for a moment."""
        class Unreachable:
            @property
            def read(self):
                raise ConnectionError("storage unreachable")

            def createDataFrame(self, *args, **kwargs):
                pytest.fail("an error was treated as an empty table")

        storage = get_storage_manager()
        monkeypatch.setattr(storage, "spark", Unreachable())
        return storage

    @pytest.mark.parametrize("reader", READERS)
    def test_reader_raises(self, broken_storage, reader):
        with pytest.raises(ConnectionError):
            getattr(broken_storage, reader)(MetaData("siesta-test", log_name="any"))

    def test_existing_tables_are_not_recreated(self, broken_storage):
        with pytest.raises(ConnectionError):
            broken_storage.initialize_db({"storage_namespace": "siesta-test", "log_name": "any"})

    @pytest.mark.parametrize("namespace", ["siesta-test", "no-such-namespace"])
    @pytest.mark.parametrize("reader", READERS[:-1])
    def test_missing_table_is_empty(self, siesta_app, reader, namespace):
        df = getattr(get_storage_manager(), reader)(MetaData(namespace, log_name="no_such_log"))
        assert df.count() == 0
