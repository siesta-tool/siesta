"""
Unit tests for the pm4py stage of the process model pipeline.

A directly-follows graph is constructed by hand, bypassing
``process_model._compute_dfg_dict``. The tests verify that a process tree is
discovered from the DFG alone (``variant=Variants.IMd``) and that its conversion
to a Petri net and to BPMN yields valid, non-empty structures. Isolating the pm4py
API from the Spark and S3 infrastructure allows incompatibilities introduced by
pm4py upgrades to be detected independently.

Requires neither Spark nor MinIO.
"""
from pm4py.objects.dfg.obj import DFG
from pm4py.objects.conversion.process_tree import converter as pt_converter

from siesta.modules.analyser.process_model import _discover_process_tree


DFG_GRAPH = {("A", "B"): 5, ("B", "C"): 3, ("A", "C"): 2}
START_ACTS = {"A": 7}
END_ACTS = {"C": 5}


def _leaf_labels(node) -> set[str]:
    """Return the labels of all labelled leaves of a process tree."""
    if not node.children:
        return {node.label} if node.label else set()
    labels: set[str] = set()
    for child in node.children:
        labels |= _leaf_labels(child)
    return labels


def test_discover_process_tree_from_dfg_only():
    tree = _discover_process_tree(DFG_GRAPH, START_ACTS, END_ACTS)
    assert tree is not None
    assert _leaf_labels(tree) == {"A", "B", "C"}


def test_process_tree_to_petri_net():
    tree = _discover_process_tree(DFG_GRAPH, START_ACTS, END_ACTS)
    net, im, fm = pt_converter.apply(tree, variant=pt_converter.Variants.TO_PETRI_NET)

    assert len(net.places) > 0
    assert len(net.transitions) > 0
    assert len(net.arcs) > 0
    assert len(im) > 0
    assert len(fm) > 0

    labels = {t.label for t in net.transitions if t.label is not None}
    assert labels == {"A", "B", "C"}

    # The markings must reference place objects of this net, not merely places with matching names.
    assert all(place in net.places for place in im)
    assert all(place in net.places for place in fm)


def test_process_tree_to_bpmn():
    tree = _discover_process_tree(DFG_GRAPH, START_ACTS, END_ACTS)
    bpmn_model = pt_converter.apply(tree, variant=pt_converter.Variants.TO_BPMN)

    nodes = list(bpmn_model.get_nodes())
    flows = list(bpmn_model.get_flows())
    assert len(nodes) > 0
    assert len(flows) > 0

    task_names = {
        node.get_name() for node in nodes
        if type(node).__name__ == "Task"
    }
    assert task_names == {"A", "B", "C"}


def test_dfg_object_accepts_our_aggregated_shape():
    """The dictionary shape produced by ``_compute_dfg_dict`` is accepted unchanged
    by the pm4py ``DFG`` constructor, i.e. ``dict[(source, target)] -> count``.
    """
    dfg_obj = DFG(graph=DFG_GRAPH, start_activities=START_ACTS, end_activities=END_ACTS)
    assert dict(dfg_obj.graph) == DFG_GRAPH
    assert dict(dfg_obj.start_activities) == START_ACTS
    assert dict(dfg_obj.end_activities) == END_ACTS
