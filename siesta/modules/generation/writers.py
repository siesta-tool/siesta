"""Writing of generated logs as CSV, JSON Lines or XES, and the field mappings that index them."""
from pathlib import Path
from xml.sax.saxutils import quoteattr

import numpy as np
import pandas as pd

from siesta.modules.generation.synthesis import to_iso

# Field mappings of an indexing request for each output format.
FIELD_MAPPINGS = {
    "csv": {"trace_id": "trace_id", "activity": "activity", "position": "position",
            "start_timestamp": "timestamp", "attributes": ["*"]},
    "json": {"trace_id": "trace_id", "activity": "activity", "position": "position",
             "start_timestamp": "timestamp", "attributes": ["*"]},
    "xes": {"trace_id": "concept:name", "activity": "concept:name", "position": None,
            "start_timestamp": "time:timestamp", "attributes": ["*"]},
}

EXTENSIONS = {"csv": ".csv", "json": ".json", "xes": ".xes"}


def write_log(events: pd.DataFrame, path: Path, output_format: str, numeric: set[str]) -> Path:
    """Write events to ``path``.

    Args:
        events: One row per event, ordered by trace and position; ``timestamp`` in Unix seconds.
        path: The file to write.
        output_format: ``csv``, ``json`` or ``xes``.
        numeric: The attribute columns with numeric values (typed as such in XES).
    """
    events = events.assign(timestamp=to_iso(events["timestamp"]))
    if output_format == "csv":
        events.to_csv(path, index=False)
    elif output_format == "json":
        events.to_json(path, orient="records", lines=True, force_ascii=False)
    else:
        _write_xes(events, path, numeric)
    return path


def _write_xes(events: pd.DataFrame, path: Path, numeric: set[str]) -> None:
    """Write an XES log. All attributes are written at event level, as Siesta stores them."""
    attributes = [c for c in events.columns if c not in ("trace_id", "position", "activity", "timestamp")]
    columns = {c: events[c].to_numpy() for c in events.columns}
    trace_ids = columns["trace_id"]
    with open(path, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<log xes.version="1.0" xes.features="nested-attributes" xmlns="http://www.xes-standard.org/">\n')
        f.write('  <extension name="Concept" prefix="concept" uri="http://www.xes-standard.org/concept.xesext"/>\n')
        f.write('  <extension name="Time" prefix="time" uri="http://www.xes-standard.org/time.xesext"/>\n')
        current = None
        for i in range(len(trace_ids)):
            if trace_ids[i] != current:
                if current is not None:
                    f.write("  </trace>\n")
                current = trace_ids[i]
                f.write(f'  <trace>\n    <string key="concept:name" value={quoteattr(str(current))}/>\n')
            f.write("    <event>\n")
            f.write(f'      <string key="concept:name" value={quoteattr(str(columns["activity"][i]))}/>\n')
            f.write(f'      <date key="time:timestamp" value="{columns["timestamp"][i].replace("Z", ".000+00:00")}"/>\n')
            for name in attributes:
                value = columns[name][i]
                if value is None or (isinstance(value, float) and np.isnan(value)):
                    continue
                if name in numeric:
                    kind = "int" if isinstance(value, (int, np.integer)) else "float"
                else:
                    kind = "string"
                f.write(f'      <{kind} key={quoteattr(name)} value={quoteattr(str(value))}/>\n')
            f.write("    </event>\n")
        if current is not None:
            f.write("  </trace>\n")
        f.write("</log>\n")
