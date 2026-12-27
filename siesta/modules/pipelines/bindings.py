"""
Turning results into parameter values (binding edges), and the row filters and aggregates shared
with the condition operators.
"""
from typing import Any, Dict, List

import pandas as pd

from siesta.modules.pipelines.artifacts import JsonDoc, Table, Traces, json_safe
from siesta.modules.pipelines.paths import get_path
from siesta.modules.pipelines.spec import BindSpec, RowFilter


class EmptyBinding(Exception):
    """A binding yields no value, e.g. because no row satisfies its filters."""


# ----------------------------------------------------------------------
# Row filters and aggregates
# ----------------------------------------------------------------------

def _truthy(value: Any) -> bool:
    return str(value).strip().lower() in ("true", "1", "yes")


def _coerced(series: pd.Series, value: Any) -> tuple[pd.Series, Any]:
    """Make a column comparable with a filter value (CSV columns may hold strings)."""
    if isinstance(value, bool):
        return series.map(_truthy), value
    if isinstance(value, (int, float)):
        return pd.to_numeric(series, errors="coerce"), value
    if isinstance(value, (list, tuple)):
        return series.astype(str), [str(v) for v in value]
    return series.astype(str), str(value) if value is not None else value


def filter_rows(df: pd.DataFrame, filters: List[RowFilter]) -> pd.DataFrame:
    """Keep the rows that satisfy every filter.

    Raises:
        ValueError: If a filter names a column that the table does not have.
    """
    for f in filters:
        if f.column not in df.columns:
            raise ValueError(f"Column '{f.column}' does not exist; available: {', '.join(map(str, df.columns))}")
        column = df[f.column]
        if f.op == "is_null":
            mask = column.isna()
        elif f.op == "not_null":
            mask = column.notna()
        else:
            column, value = _coerced(column, f.value)
            match f.op:
                case "eq": mask = column == value
                case "ne": mask = column != value
                case "gt": mask = column > value
                case "ge": mask = column >= value
                case "lt": mask = column < value
                case "le": mask = column <= value
                case "in": mask = column.isin(value if isinstance(value, list) else [value])
                case "not_in": mask = ~column.isin(value if isinstance(value, list) else [value])
                case "contains": mask = column.astype(str).str.contains(str(value), regex=False)
                case _: raise ValueError(f"Unknown filter operator '{f.op}'")
        df = df[mask.fillna(False)]
    return df


def aggregate(df: pd.DataFrame, agg: str, column: str | None) -> Any:
    """Aggregate a column of a table; ``count`` counts rows (non-null values if a column is given).

    Raises:
        EmptyBinding: If the aggregate of an empty table is undefined.
        ValueError: If the column is missing.
    """
    if agg == "count":
        return int(len(df) if column is None else df[_column(df, column)].notna().sum())
    if column is None:
        if len(df.columns) != 1:
            raise ValueError(f"Aggregate '{agg}' needs a column")
        column = df.columns[0]
    values = df[_column(df, column)]
    if agg == "first":
        if values.empty:
            raise EmptyBinding("No rows")
        return json_safe(values.iloc[0])
    numbers = pd.to_numeric(values, errors="coerce").dropna()
    if numbers.empty:
        raise EmptyBinding(f"No numeric values in column '{column}'")
    return json_safe({"sum": numbers.sum, "avg": numbers.mean, "min": numbers.min, "max": numbers.max}[agg]())


def _column(df: pd.DataFrame, column: str) -> str:
    if column not in df.columns:
        raise ValueError(f"Column '{column}' does not exist; available: {', '.join(map(str, df.columns))}")
    return column


# ----------------------------------------------------------------------
# Bindings
# ----------------------------------------------------------------------

def resolve(bind: BindSpec, artifact: Any) -> Any:
    """Return the value that a binding produces from an artifact.

    Raises:
        EmptyBinding: If the binding yields no value.
        ValueError: If the binding does not fit the artifact (e.g. a missing column).
    """
    shape = bind.as_
    if isinstance(artifact, Traces):
        ids = list(dict.fromkeys(map(str, artifact.trace_ids)))
        if bind.limit:
            ids = ids[:bind.limit]
        if shape == "value":
            return len(ids)
        if not ids:
            raise EmptyBinding("No traces")
        return ids
    if isinstance(artifact, JsonDoc):
        return _resolve_json(bind, artifact.body)
    if isinstance(artifact, Table):
        return _resolve_table(bind, artifact.df)
    raise ValueError(f"A {artifact.type} result cannot be bound to a parameter")


def _resolve_table(bind: BindSpec, df: pd.DataFrame) -> Any:
    df = filter_rows(df, bind.where)
    if bind.order_by:
        df = df.sort_values(_column(df, bind.order_by), ascending=not bind.descending, kind="stable")
    if bind.limit:
        df = df.head(bind.limit)
    columns = [_column(df, c) for c in bind.columns] or list(df.columns)
    shape = bind.as_
    if shape == "value":
        return aggregate(df, bind.agg, columns[0] if bind.columns or len(columns) == 1 else None)
    if df.empty:
        raise EmptyBinding("No rows satisfy the binding")
    if shape == "list":
        return _unique(json_safe(df[columns[0]].tolist()))
    if shape == "pairs":
        if len(columns) < 2:
            raise ValueError("'pairs' needs two columns")
        return _unique([[str(a), str(b)] for a, b in zip(df[columns[0]], df[columns[1]])])
    if shape == "rows":
        return json_safe(df[columns].to_dict(orient="records"))
    if shape == "format":
        values = [str(v) for v in df[columns[0]].tolist()]
        return _format(bind, values)
    raise ValueError(f"Shape '{shape}' cannot be produced from a table")


def _resolve_json(bind: BindSpec, body: Dict[str, Any]) -> Any:
    value = get_path(body, bind.path) if bind.path else body
    if value is None:
        raise EmptyBinding(f"No value at '{bind.path}'")
    shape = bind.as_
    if shape == "value":
        if isinstance(value, list) and bind.agg == "count":
            return len(value)
        return json_safe(value)
    if shape in ("list", "rows"):
        items = value if isinstance(value, list) else [value]
        if bind.limit:
            items = items[:bind.limit]
        if not items:
            raise EmptyBinding("Empty list")
        return json_safe(items)
    if shape == "format":
        items = value if isinstance(value, list) else [value]
        return _format(bind, [str(v) for v in items])
    raise ValueError(f"Shape '{shape}' cannot be produced from a JSON result")


def _format(bind: BindSpec, values: List[str]) -> str:
    if not values:
        raise EmptyBinding("No values")
    template = bind.template or "{value}"
    return template.replace("{values}", bind.separator.join(values)).replace("{value}", values[0])


def _unique(values: List[Any]) -> List[Any]:
    seen, unique = set(), []
    for v in values:
        key = repr(v)
        if key not in seen:
            seen.add(key)
            unique.append(v)
    return unique
