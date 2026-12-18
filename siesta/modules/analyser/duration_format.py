"""Format durations in a human-readable form for the analyser reports.

The analyser steps compute durations in seconds: activity durations, transition
times, bottleneck gaps and the time consumed by loops. These values are kept in
the machine-readable outputs (CSV columns and JSON fields), but are difficult to
read for spans of hours, days or weeks. This module renders a value in seconds as
a compact string and, for Spark result tables, adds a ``*_human`` column next to
each ``*_sec`` column.

``format_duration`` selects the largest unit that keeps the number small: seconds
(below one minute), minutes (below one hour), hours (below one day), days (below
one week), and weeks otherwise. It keeps one decimal place, preserves the sign and
returns ``"n/a"`` for ``None``.
"""

from typing import Optional

_SEC_SUFFIX = "_sec"


def format_duration(seconds: Optional[float]) -> str:
    """Return a duration given in seconds as a compact string.

    Examples: ``90 -> "1.5m"``, ``9000 -> "2.5h"``, ``-30 -> "-30.0s"``,
    ``None -> "n/a"``.

    Args:
        seconds: Duration in seconds, or ``None``.

    Returns:
        The formatted duration, or ``"n/a"`` if ``seconds`` is ``None``.
    """
    if seconds is None:
        return "n/a"
    seconds = float(seconds)
    sign = "-" if seconds < 0 else ""
    seconds = abs(seconds)
    if seconds < 60:
        return f"{sign}{seconds:.1f}s"
    if seconds < 3600:
        return f"{sign}{seconds / 60:.1f}m"
    if seconds < 86400:
        return f"{sign}{seconds / 3600:.1f}h"
    if seconds < 604800:
        return f"{sign}{seconds / 86400:.1f}d"
    return f"{sign}{seconds / 604800:.1f}w"


def add_human_duration_columns(df, sec_columns: Optional[list] = None):
    """Add a ``<name>_human`` string column beside every ``<name>_sec`` column.

    Each added column is formatted by :func:`format_duration`, inserted
    immediately after its source column and named by replacing the trailing
    ``_sec`` with ``_human`` (for example ``avg_duration_sec`` becomes
    ``avg_duration_human``). The row order and the original ``*_sec`` columns are
    preserved. PySpark is imported inside the function so that callers that only
    use :func:`format_duration` do not depend on Spark.

    Args:
        df: Spark DataFrame with one or more columns of durations in seconds.
        sec_columns: Columns to format. If ``None`` (the default), every column
            whose name ends in ``_sec`` is formatted.

    Returns:
        The DataFrame with the added columns, or ``df`` unchanged if no column
        is selected.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    if sec_columns is None:
        sec_columns = [c for c in df.columns if c.endswith(_SEC_SUFFIX)]
    if not sec_columns:
        return df

    to_human = F.udf(format_duration, StringType())
    select_exprs = []
    for col in df.columns:
        select_exprs.append(F.col(col))
        if col in sec_columns:
            human_col = col[: -len(_SEC_SUFFIX)] + "_human"
            select_exprs.append(to_human(F.col(col)).alias(human_col))
    return df.select(*select_exprs)
