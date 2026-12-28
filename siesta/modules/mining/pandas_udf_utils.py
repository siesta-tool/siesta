"""Provide shared helpers for the grouped-map pandas UDFs of the mining module.

Returning a pandas DataFrame from ``applyInPandas`` under pandas 3.0 + Spark
4.0.1 can crash the Arrow output serializer with::

    TypeError: Expected Array, got <class 'pyarrow.lib.ChunkedArray'>

raised from ``pyarrow StructArray.from_arrays``. PySpark builds each output
column with ``pa.Array.from_pandas(series, type=<schema arrow type>)`` and then
assembles them with ``StructArray.from_arrays``, which requires every column to
be a contiguous ``Array``; a ``ChunkedArray`` aborts the task. Two independent
pandas 3.0 behaviours produce a ``ChunkedArray`` for a string output column:

1. A column whose value is ``None`` for every row is inferred by pandas as
   ``float64`` (all-NaN). Converting that to the schema's ``StringType`` yields a
   ``ChunkedArray`` (and the NaNs would otherwise serialise as the text
   ``"nan"``). This affects unary branching, where ``target`` is always ``None``.
2. String columns use a PyArrow-backed extension dtype whose storage is a
   ``ChunkedArray``; when a value is carried over from an input group that
   spanned several Arrow batches, the column consists of multiple chunks.

Neither is fixed by ``spark.sql.execution.arrow.useLargeVarTypes``. Coercing the
schema's string/array columns to a plain NumPy ``object`` dtype (with real
``None`` for missing values) rematerialises them as a single contiguous buffer
that serialises to one Arrow ``Array``. Numeric and boolean columns are left
unchanged, because their all-NaN case already serialises correctly as a nullable
Arrow array.
"""
from __future__ import annotations

from typing import List

import pandas as pd
from pyspark.sql.types import ArrayType, StringType, StructType


def sanitize_udf_output(df: pd.DataFrame, schema: StructType) -> pd.DataFrame:
    """Coerce the string and array output columns of a grouped-map UDF to safe dtypes.

    Every ``StringType`` field is converted to object dtype, and each missing value
    (``NaN``, ``NaT`` or ``None``) is replaced with Python ``None`` so that Arrow
    receives a null instead of a float ``NaN``. Every ``ArrayType`` field is converted
    to object dtype, which collapses any multi-chunk Arrow backing. This prevents the
    Arrow output serializer of PySpark from receiving a ``ChunkedArray``.

    Args:
        df: Output DataFrame of the UDF; it is modified in place.
        schema: Spark output schema declared for the UDF.

    Returns:
        The same DataFrame, with the string and array columns coerced.
    """
    for field in schema.fields:
        if isinstance(field.dataType, StringType):
            series = df[field.name]
            if series.dtype != object:
                series = series.astype(object)
            df[field.name] = series.where(series.notna(), None)
        elif isinstance(field.dataType, ArrayType):
            df[field.name] = df[field.name].astype(object)
    return df


def find_chunked_output_columns(df: pd.DataFrame, schema) -> List[str]:
    """Return the output columns that the PySpark Arrow serializer would reject.

    The per-column conversion of ``ArrowStreamPandasSerializer._create_array`` is
    replicated: the pandas-to-Arrow converter is applied, the mask is omitted for
    Arrow-backed series, and ``pa.Array.from_pandas`` is called with the Arrow type
    of the field, under both the regular and the large variable-width types. This
    function is intended for diagnostics only and never raises.

    Args:
        df: Output DataFrame of the UDF.
        schema: Spark output schema declared for the UDF.

    Returns:
        A human-readable description of every column that is converted to a
        ``ChunkedArray`` or whose conversion raises, that is, every column that
        would cause ``StructArray.from_arrays`` to fail. The list is empty if
        PyArrow or the PySpark internals cannot be imported.
    """
    offenders: List[str] = []
    try:
        import pyarrow as pa
        from pyspark.sql.pandas.types import (
            to_arrow_type, from_arrow_type, _create_converter_from_pandas,
        )
    except Exception:  # noqa: BLE001
        return offenders

    for field in schema:
        series = df[field.name]
        for large in (False, True):
            try:
                atype = to_arrow_type(field.dataType, prefers_large_types=large)
                dt = from_arrow_type(atype, prefer_timestamp_ntz=True)
                conv = _create_converter_from_pandas(
                    dt, timezone=None, error_on_duplicated_field_names=False
                )
                s = conv(series)
                mask = None if hasattr(s.array, "__arrow_array__") else s.isnull()
                arr = pa.Array.from_pandas(s, mask=mask, type=atype, safe=False)
                kind = type(arr).__name__
            except Exception as exc:  # noqa: BLE001
                kind = f"RAISED {type(exc).__name__}: {exc}"
            if "Chunked" in kind or kind.startswith("RAISED"):
                offenders.append(f"{field.name}[large={large}] dtype={series.dtype} -> {kind}")
    return offenders
