"""
Integration tests for process model discovery on Spark.

Covers the Spark aggregation of the directly-follows graph (``_compute_dfg_dict``)
and the end-to-end ``discover_process_model`` pipeline for each supported
algorithm (DFG, BPMN and Petri net) on the small log of the ``query_preprocessed``
fixture. The aggregated DFG is passed to the pm4py Inductive Miner (IMd variant).
Rendering falls back from graphviz/pyvis to matplotlib/SVG when those packages are
not installed, so the end-to-end tests verify only that each output file exists
and is non-empty, not its exact content.

Requires MinIO at localhost:9000.
"""
import os

import pytest

from siesta.modules.analyser.process_model import discover_process_model, _compute_dfg_dict


class TestComputeDfgDict:

    def test_matches_known_pairs_and_start_end_activities(self, query_preprocessed):
        storage = query_preprocessed["storage"]
        metadata = storage.read_metadata_table(query_preprocessed["metadata"])
        events_df = storage.read_sequence_table(metadata)

        dfg, start_acts, end_acts = _compute_dfg_dict(events_df)

        assert set(dfg.keys()) == {("A", "B"), ("B", "C"), ("A", "C"), ("C", "D"), ("A", "D")}
        assert dfg[("B", "C")] == 2  # Directly follows in trace_1 and trace_3.
        assert dfg[("A", "B")] == 1  # Directly follows in trace_1 only.

        # Start activities: A (trace_1, trace_2, trace_4) and B (trace_3).
        assert start_acts.get("A") == 3
        assert start_acts.get("B") == 1
        # End activities: C (trace_1, trace_2) and D (trace_3, trace_4).
        assert end_acts.get("C") == 2
        assert end_acts.get("D") == 2


class TestDiscoverProcessModelEndToEnd:

    @pytest.mark.parametrize("algo,ext", [("dfg", "xml"), ("bpmn", "bpmn"), ("petri_net", "pnml")])
    def test_produces_model_and_visualization_files(self, query_preprocessed, algo, ext):
        storage = query_preprocessed["storage"]
        metadata = storage.read_metadata_table(query_preprocessed["metadata"])
        events_df = storage.read_sequence_table(metadata)

        model_path, fmt, png_path, html_path = discover_process_model(events_df, algo=algo)

        assert fmt == ext
        for path in (model_path, png_path, html_path):
            assert os.path.exists(path)
            assert os.path.getsize(path) > 0
