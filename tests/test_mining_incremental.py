"""
Integration tests for incremental mining.

An incremental mining run, which mines only the traces that evolved since the previous run,
must store and return the same constraints as a complete re-mining of the log.

Requires MinIO at localhost:9000.
"""
import pytest

from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.mining.main import Mining, MiningConfig
from test_indexing_batches import _csv, _run, _upload, new_log  # noqa: F401 (fixture)
from test_indexing_recovery import NAMESPACE

pytestmark = pytest.mark.slow

FIRST = [
    ("t1", "A", "2025-01-01T09:00:00"),
    ("t1", "B", "2025-01-01T09:05:00"),
    ("t2", "A", "2025-01-01T09:10:00"),
    ("t2", "A", "2025-01-01T09:20:00"),
]
# Extends t1 with an activity that occurs in it already and one that is new to the trace;
# t2 is unchanged.
SECOND = [
    ("t1", "A", "2025-01-01T10:00:00"),
    ("t1", "C", "2025-01-01T10:05:00"),
]


def _mine(log, **config):
    """Mine all constraint categories of the log and return the stored constraints."""
    response = Mining().api_run(MiningConfig(
        log_name=log, storage_namespace=NAMESPACE, categories=["*"], include_trace_lists=True, **config))
    assert response.status_code == 200
    storage, metadata = get_storage_manager(), MetaData(NAMESPACE, log_name=log)
    reads = {
        "positional": storage.read_positional_constraints,
        "existential": storage.read_existential_constraints,
        "ordered": storage.read_ordered_constraints,
        "unordered": storage.read_unordered_constraints,
        "negation": storage.read_negation_constraints,
    }
    return {name: sorted(tuple(str(v) for v in row) for row in read(metadata).collect())
            for name, read in reads.items()}


def _forget_mining(log):
    """Clear the mining watermark, so that the next run mines every trace again."""
    storage = get_storage_manager()
    metadata = storage.read_metadata_table(MetaData(NAMESPACE, log_name=log))
    metadata.last_mined_timestamp = None
    storage.write_metadata_table(metadata)


def test_incremental_mining_equals_complete_mining(new_log):  # noqa: F811
    """Mining a trace that was extended after the previous run accounts for all its events."""
    _upload(new_log, _csv(FIRST))
    _run(new_log)
    _mine(new_log)
    _upload(new_log, _csv(SECOND))
    _run(new_log)
    incremental = _mine(new_log)

    _forget_mining(new_log)
    complete = _mine(new_log)
    differences = {c: {"incremental only": sorted(set(incremental[c]) - set(complete[c])),
                        "complete only": sorted(set(complete[c]) - set(incremental[c]))}
                   for c in complete if incremental[c] != complete[c]}
    assert differences == {}, differences
    # t1 is A B A C: A occurs twice and C follows both A and B.
    assert any(r[:2] == ("exactly", "A") and "t1" in r and "2" in r for r in complete["existential"])
    assert any(r[0] == "response" and r[1] == "B" and "C" in r for r in complete["ordered"])


def test_force_recompute_does_not_duplicate_constraints(new_log):  # noqa: F811
    """Repeated complete re-minings store each constraint once."""
    _upload(new_log, _csv(FIRST))
    _run(new_log)
    first = _mine(new_log, force_recompute=True)
    second = _mine(new_log, force_recompute=True)
    assert first == second
    for category, rows in second.items():
        assert len(rows) == len(set(rows)), category
