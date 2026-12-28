"""
Tests for the pruning of last-checked entries by the lookback window
(siesta.modules.indexing.computations.update_last_checked).

Requires MinIO at localhost:9000, because the session fixture starts Siesta.
"""
from siesta.core.sparkManager import get_spark_session
from siesta.model.DataModel import Last_Checked_table_schema
from siesta.modules.indexing.computations import _parse_lookback, update_last_checked

DAY = 24 * 60 * 60


def _kept(rows, batch_min_ts, batch_min_pos, lookback):
    """Prune the given last-checked rows and return the trace ids of the rows that remain."""
    current = get_spark_session().createDataFrame(rows, Last_Checked_table_schema)
    pruned = update_last_checked(None, current, batch_min_ts, batch_min_pos, _parse_lookback(lookback))
    return sorted(r.trace_id for r in pruned.collect())


def test_time_lookback_is_in_seconds(siesta_app):
    """Entries within the lookback before the batch are kept; older entries are pruned."""
    start = 100 * DAY
    rows = [
        ("recent", "A", "B", start - 6 * DAY, 3),
        ("boundary", "A", "B", start - 7 * DAY, 3),
        ("old", "A", "B", start - 8 * DAY, 3),
    ]
    assert _kept(rows, start, 0, "7d") == ["boundary", "recent"]


def test_index_lookback_compares_positions(siesta_app):
    """Index lookbacks compare positions, and entries without a position are kept."""
    rows = [
        ("near", "A", "B", 10 ** 9, 95),
        ("far", "A", "B", 10 ** 9, 80),
        ("unknown", "A", "B", 10 ** 9, None),
    ]
    assert _kept(rows, 0, 100, "10i") == ["near", "unknown"]
