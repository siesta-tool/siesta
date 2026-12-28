"""Process model discovery (DFG, BPMN, Petri net) from an indexed event log.

Graphviz is optional: when it is unavailable, all visualisations are produced
with matplotlib or pyvis.

Scalability: pm4py's own DFG discovery (``pm4py.algo.discovery.dfg``) requires
a materialised pm4py EventLog, i.e. ``events_df.toPandas()`` on the full event
log, which does not scale to the log sizes targeted by this framework. This
module therefore computes the Directly-Follows Graph with a distributed Spark
aggregation (:func:`_compute_dfg_dict`, using the same Window and ``lead``
pattern as ``directly_follows.py``), which collects only the small set of
distinct activity pairs to the driver and never the raw events. The resulting
DFG is passed to pm4py's Inductive Miner in its DFG-only input mode
(``variant=Variants.IMd``). In the installed pm4py version
(``algo/discovery/inductive/algorithm.py``), ``apply()`` routes a ``DFG``
instance to ``IMD(...).apply(IMDataStructureDFG(InductiveDFG(dfg=obj)))``
regardless of the requested variant, falling back to IMd with a warning if a
log-based variant was requested. IMd is thus pm4py's supported path for
discovering a sound, block-structured process tree from an aggregated DFG
alone, without an event log. It is also preferable to pm4py's direct
DFG-to-Petri-net converter (``VERSION_TO_PETRI_NET_INVISIBLES_NO_DUPLICATES``),
which performs no detection of concurrency or choice blocks.

Outputs:
    Model files: DFG as XML (.xml), Petri net as PNML (.pnml), and BPMN
        (via the Inductive Miner) as BPMN 2.0 (.bpmn).
    PNG: rendered with pm4py and graphviz if available; otherwise with a
        matplotlib left-to-right layered layout and orthogonal edge routing.
    HTML: an interactive pyvis graph with physics simulation if pyvis is
        installed; otherwise a static matplotlib SVG.
"""
import io
import logging
import math
from xml.sax.saxutils import quoteattr
from siesta.core.fileManager import get_file_manager
from collections import defaultdict

import networkx as nx
import matplotlib.patches as mpatches
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.backends.backend_svg import FigureCanvasSVG
from matplotlib.figure import Figure

from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from siesta.core.taskManager import check_cancelled

from pm4py.objects.dfg.obj import DFG
from pm4py.algo.discovery.inductive import algorithm as inductive_miner
from pm4py.objects.conversion.process_tree import converter as pt_converter
from pm4py.objects.bpmn.exporter import exporter as bpmn_exporter
from pm4py.objects.petri_net.exporter import exporter as pnml_exporter

logger = logging.getLogger(__name__)

# ── Geometry Constants (in Data-coordinate Units) ─────────────────────────────
_TASK_W  = 1.8    # Full width of a task rectangle.
_TASK_H  = 0.6    # Full height of a task rectangle.
_EVENT_R = 0.28   # Radius of a start or end event circle.
_GW_SIZE = 0.32   # Half-diagonal of a gateway diamond.
_PLACE_R = 0.14   # Radius of a Petri net place circle.
_SILENT_W = 0.6   # Width of a Petri net silent (tau) transition bar.
_SILENT_H = 0.18  # Height of a Petri net silent (tau) transition bar.
_X_GAP   = 3.0    # Horizontal distance between consecutive layers.
_Y_GAP   = 1.2    # Vertical distance between nodes in the same layer.


# ── Generic Utilities ─────────────────────────────────────────────────────────

# The duration formatter is defined in duration_format.format_duration, where
# it is shared with the bottleneck and loop reports and also supports weeks.
# It is imported under a local alias so that the call sites in this module
# are independent of its location.
from siesta.modules.analyser.duration_format import format_duration as _format_duration


def _new_tempfile(suffix: str) -> str:
    """Return a path for a temporary file in the scratch folder of the current task.

    The file is removed when the task terminates.
    """
    return str(get_file_manager().temp_path(suffix))


# ── Layout ────────────────────────────────────────────────────────────────────

def _layered_layout(G: nx.DiGraph) -> dict:
    """Compute a left-to-right layered layout by longest-path layering.

    Cycles (loop constructs) are broken before layering by repeatedly
    removing the closing edge of a detected cycle until the graph is acyclic.
    The removed edges affect only the layering; they remain in ``G`` and are
    drawn as back edges. The nodes of each layer are centred vertically
    around y = 0.

    Returns:
        A mapping from node to its (x, y) position in data coordinates.
    """
    if not G.nodes:
        return {}

    # Remove the closing edge of one cycle at a time until the copy is acyclic.
    dag = G.copy()
    while True:
        try:
            cycle = nx.find_cycle(dag)
            dag.remove_edge(cycle[-1][0], cycle[-1][1])
        except nx.exception.NetworkXNoCycle:
            break

    topo = list(nx.topological_sort(dag))
    layer: dict = defaultdict(int)
    for n in topo:
        for s in dag.successors(n):
            layer[s] = max(layer[s], layer[n] + 1)

    by_layer: dict = defaultdict(list)
    for n in G.nodes():
        by_layer[layer.get(n, 0)].append(n)

    pos = {}
    for l, nodes in by_layer.items():
        x = float(l) * _X_GAP
        for i, n in enumerate(nodes):
            y = (float(i) - (len(nodes) - 1) / 2.0) * _Y_GAP
            pos[n] = (x, y)
    return pos


# ── Node Boundary Margins ─────────────────────────────────────────────────────

def _rect_margin(hw: float, hh: float, ux: float, uy: float) -> float:
    """Return the distance from a rectangle's centre to its boundary in direction (ux, uy)."""
    t = []
    if abs(ux) > 1e-9:
        t.append(hw / abs(ux))
    if abs(uy) > 1e-9:
        t.append(hh / abs(uy))
    return min(t) if t else 0.0


def _diamond_margin(size: float, ux: float, uy: float) -> float:
    """Return the distance from a diamond's centre to its boundary in direction (ux, uy)."""
    d = abs(ux) + abs(uy)
    return size / d if d > 1e-9 else size


def _margin(kind: str, ux: float, uy: float) -> float:
    """Return the distance from the centre of a node of ``kind`` to its boundary in direction (ux, uy)."""
    if kind == 'task':
        return _rect_margin(_TASK_W / 2, _TASK_H / 2, ux, uy)
    if kind in ('start', 'end'):
        return _EVENT_R
    if kind == 'place':
        return _PLACE_R
    if kind == 'silent':
        return _rect_margin(_SILENT_W / 2, _SILENT_H / 2, ux, uy)
    # All remaining kinds are gateways (xor, and, or).
    return _diamond_margin(_GW_SIZE, ux, uy)


# ── Drawing Primitives ────────────────────────────────────────────────────────

def _draw_node(ax, x: float, y: float, kind: str, label: str, marked: bool = False):
    """Draw a node of the given kind centred at (x, y); ``marked`` fills a Petri net place."""
    if kind == 'task':
        ax.add_patch(mpatches.FancyBboxPatch(
            (x - _TASK_W / 2, y - _TASK_H / 2), _TASK_W, _TASK_H,
            boxstyle="round,pad=0.06",
            facecolor='#2E6DA4', edgecolor='#1A4A75', lw=1.5, zorder=3,
        ))
        lines = label.split('\n')
        lines[0] = lines[0] if len(lines[0]) <= 20 else lines[0][:18] + '…'
        ax.text(x, y, '\n'.join(lines), ha='center', va='center',
                fontsize=7.5, color='white', fontweight='bold',
                linespacing=1.3, zorder=4)

    elif kind == 'start':
        ax.add_patch(mpatches.Circle((x, y), _EVENT_R,
                                     fc='white', ec='black', lw=2, zorder=3))
        ax.text(x, y - _EVENT_R - 0.14, 'start',
                ha='center', va='top', fontsize=6.5, zorder=4)

    elif kind == 'end':
        ax.add_patch(mpatches.Circle((x, y), _EVENT_R,
                                     fc='white', ec='black', lw=4, zorder=3))
        ax.add_patch(mpatches.Circle((x, y), _EVENT_R * 0.55,
                                     fc='black', ec='none', zorder=4))
        ax.text(x, y - _EVENT_R - 0.14, 'end',
                ha='center', va='top', fontsize=6.5, zorder=4)

    elif kind == 'place':
        ax.add_patch(mpatches.Circle((x, y), _PLACE_R,
                                     fc='black' if marked else 'white',
                                     ec='black', lw=1.5, zorder=3))

    elif kind == 'silent':
        ax.add_patch(mpatches.FancyBboxPatch(
            (x - _SILENT_W / 2, y - _SILENT_H / 2), _SILENT_W, _SILENT_H,
            boxstyle="square,pad=0", facecolor='black', edgecolor='black', zorder=3,
        ))

    else:  # Gateway.
        symbol = {'xor': '×', 'and': '+', 'or': 'O'}.get(kind, '?')
        ax.add_patch(mpatches.Polygon(
            [(x, y + _GW_SIZE), (x + _GW_SIZE, y),
             (x, y - _GW_SIZE), (x - _GW_SIZE, y)],
            fc='white', ec='black', lw=2, zorder=3,
        ))
        ax.text(x, y, symbol, ha='center', va='center',
                fontsize=11, fontweight='bold', zorder=4)


def _draw_edge(ax, p1, k1: str, p2, k2: str, label: str = ''):
    """Draw a directed edge between two nodes, clipped at the node boundaries.

    Self-loops are drawn as an arc above the node, forward edges with
    orthogonal routing, and backward or same-layer edges as curved arcs.
    """
    x1, y1 = p1
    x2, y2 = p2
    dx, dy = x2 - x1, y2 - y1
    dist = math.sqrt(dx ** 2 + dy ** 2)

    if dist < 1e-10:
        # Self-loop: an arc that leaves the top of the node and returns to it.
        top_m = _margin(k1, 0, 1)
        offset = 0.15
        ax.add_patch(mpatches.FancyArrowPatch(
            posA=(x1 - offset, y1 + top_m),
            posB=(x1 + offset, y1 + top_m),
            connectionstyle='arc3,rad=1.8',
            arrowstyle='->',
            color='#555555', lw=1.4, mutation_scale=11, zorder=2,
        ))
        if label:
            ax.text(x1, y1 + top_m + 0.55, str(label),
                    ha='center', va='bottom', fontsize=6.5, zorder=5,
                    bbox=dict(boxstyle='round,pad=0.1', fc='white', ec='none', alpha=0.85))
        return

    if x2 > x1 + 0.5:
        # Forward edge: orthogonal horizontal-vertical-horizontal routing that
        # leaves the source on the right and enters the target on the left.
        sx = x1 + _margin(k1, 1, 0)
        tx = x2 - _margin(k2, 1, 0)
        mid_x = (sx + tx) / 2
        # The first two segments (horizontal, then vertical) are a plain line without an arrowhead.
        ax.plot([sx, mid_x, mid_x], [y1, y1, y2],
                color='#555555', lw=1.4, zorder=2, solid_capstyle='butt')
        # The final horizontal segment is drawn by annotate, which adds the arrowhead.
        ax.annotate('', xy=(tx, y2), xytext=(mid_x, y2),
                    arrowprops=dict(arrowstyle='->', color='#555555', lw=1.4,
                                    mutation_scale=11), zorder=3)
        if label:
            ax.text(sx + 0.12, y1 + 0.08, str(label), ha='left', va='bottom',
                    fontsize=6.5, zorder=5,
                    bbox=dict(boxstyle='round,pad=0.1', fc='white', ec='none', alpha=0.85))
    else:
        # Backward and same-layer edges are curved so that they do not overlap the nodes.
        ux, uy = dx / dist, dy / dist
        sx = x1 + _margin(k1, ux, uy) * ux
        sy = y1 + _margin(k1, ux, uy) * uy
        tx = x2 - _margin(k2, ux, uy) * ux
        ty = y2 - _margin(k2, ux, uy) * uy
        ax.annotate('', xy=(tx, ty), xytext=(sx, sy),
                    arrowprops=dict(arrowstyle='->', color='#888888', lw=1.2,
                                    mutation_scale=11,
                                    connectionstyle='arc3,rad=0.4'),
                    zorder=2)
        if label:
            mx, my = (sx + tx) / 2, (sy + ty) / 2
            ax.text(mx, my + 0.07, str(label), ha='center', va='bottom',
                    fontsize=6.5, zorder=5,
                    bbox=dict(boxstyle='round,pad=0.1', fc='white', ec='none', alpha=0.85))


# ── Figure Construction ───────────────────────────────────────────────────────

def _build_figure(G: nx.DiGraph, pos: dict, node_info: dict, edge_labels: dict) -> Figure:
    """Draw the graph with the given layout into a new matplotlib Figure."""
    if not pos:
        return Figure(figsize=(4, 2))

    xs = [p[0] for p in pos.values()]
    ys = [p[1] for p in pos.values()]
    x_pad = _TASK_W * 1.4
    y_pad = _TASK_H * 3.5

    xlim = (min(xs) - x_pad, max(xs) + x_pad)
    ylim = (min(ys) - y_pad, max(ys) + y_pad)

    # The figure size in inches equals the data range (subject to a minimum
    # size), so that one data unit spans about one inch on both axes; patch
    # shapes thereby remain undistorted without set_aspect('equal').
    fig_w = max(8.0, xlim[1] - xlim[0])
    fig_h = max(4.0, ylim[1] - ylim[0])

    fig = Figure(figsize=(fig_w, fig_h), facecolor='white')
    ax = fig.add_subplot(111)
    ax.set_xlim(*xlim)
    ax.set_ylim(*ylim)
    ax.axis('off')

    # Edges are drawn first so that the nodes are rendered above them.
    for src, tgt in G.edges():
        _draw_edge(ax, pos[src], node_info[src]['kind'],
                   pos[tgt], node_info[tgt]['kind'],
                   edge_labels.get((src, tgt), ''))

    for nid, (x, y) in pos.items():
        _draw_node(ax, x, y, node_info[nid]['kind'], node_info[nid]['label'],
                   marked=node_info[nid].get('marked', False))

    return fig


# ── Output Writers ────────────────────────────────────────────────────────────

def _save_png(fig: Figure, path: str):
    """Write the figure to ``path`` as a 150 dpi PNG."""
    FigureCanvasAgg(fig)
    fig.savefig(path, dpi=150, bbox_inches='tight')


def _patch_gviz_durations(gviz, activity_durations: dict = None):
    """Add activity durations to the labels of a graphviz Digraph before rendering.

    Each ``label="<act>"`` in the DOT body is replaced by
    ``label="<act>\\n(<duration>)"``. Activities are processed from the longest
    name to the shortest so that a short name is not matched inside a longer
    one.
    """
    if not activity_durations or not hasattr(gviz, 'body'):
        return
    for act, dur in sorted(activity_durations.items(), key=lambda x: -len(x[0])):
        dur_str = _format_duration(dur)
        for i in range(len(gviz.body)):
            gviz.body[i] = gviz.body[i].replace(
                f'label="{act}"',
                f'label="{act}\\n({dur_str})"',
            )


def _pm4py_png_dfg(dfg: dict, start_acts: dict, end_acts: dict, png_path: str,
                   activity_durations: dict = None) -> bool:
    """Render the DFG as PNG with pm4py's graphviz-based visualiser.

    Returns:
        True on success; False on any failure, typically because graphviz is
        not installed.
    """
    try:
        from pm4py.visualization.dfg import visualizer as dfg_visualizer
        if activity_durations:
            def _ann(a):
                return f"{a}\n({_format_duration(activity_durations[a])})" if a in activity_durations else a
            dfg_disp    = {(_ann(s), _ann(t)): v for (s, t), v in dfg.items()}
            start_disp  = {_ann(a): v for a, v in start_acts.items()}
            end_disp    = {_ann(a): v for a, v in end_acts.items()}
        else:
            dfg_disp, start_disp, end_disp = dfg, start_acts, end_acts
        gviz = dfg_visualizer.apply(dfg_disp, parameters={
            "start_activities": start_disp,
            "end_activities": end_disp,
        })
        dfg_visualizer.save(gviz, png_path)
        return True
    except Exception as e:
        logger.debug("PM4Py DFG visualizer unavailable (%s); falling back to matplotlib.", e)
        return False


def _pm4py_png_bpmn(bpmn_model, png_path: str, activity_durations: dict = None) -> bool:
    """Render the BPMN model as PNG with pm4py's graphviz-based visualiser.

    Returns:
        True on success; False on any failure, typically because graphviz is
        not installed.
    """
    try:
        from pm4py.visualization.bpmn import visualizer as bpmn_visualizer
        gviz = bpmn_visualizer.apply(bpmn_model)
        _patch_gviz_durations(gviz, activity_durations)
        bpmn_visualizer.save(gviz, png_path)
        return True
    except Exception as e:
        logger.debug("PM4Py BPMN visualizer unavailable (%s); falling back to matplotlib.", e)
        return False


def _pm4py_png_petri_net(net, im, fm, png_path: str, activity_durations: dict = None) -> bool:
    """Render the Petri net as PNG with pm4py's graphviz-based visualiser.

    Returns:
        True on success; False on any failure, typically because graphviz is
        not installed.
    """
    try:
        from pm4py.visualization.petri_net import visualizer as pn_visualizer
        gviz = pn_visualizer.apply(net, im, fm)
        _patch_gviz_durations(gviz, activity_durations)
        pn_visualizer.save(gviz, png_path)
        return True
    except Exception as e:
        logger.debug("PM4Py Petri net visualizer unavailable (%s); falling back to matplotlib.", e)
        return False


def _save_html_static(fig: Figure, path: str, title: str = 'Process Model'):
    """Write a standalone HTML file that embeds the figure as SVG (fallback when pyvis is unavailable)."""
    buf = io.StringIO()
    FigureCanvasSVG(fig).print_svg(buf)
    svg = buf.getvalue()
    html = (
        '<!DOCTYPE html><html>'
        f'<head><meta charset="utf-8"><title>{title}</title>'
        '<style>body{margin:0;background:#fff;overflow:auto}</style></head>'
        f'<body>{svg}</body></html>'
    )
    with open(path, 'w', encoding='utf-8') as f:
        f.write(html)


def _save_html_pyvis(G: nx.DiGraph, node_info: dict, edge_labels: dict,
                     path: str, title: str = 'Process Model'):
    """Write an interactive pyvis HTML graph with physics simulation.

    Returns:
        True on success; False if pyvis is not installed or the HTML
        generation fails.
    """
    try:
        from pyvis.network import Network
    except ImportError:
        logger.info("pyvis not installed — HTML will be static SVG. "
                    "Install with: pip install pyvis")
        return False

    try:
        net = Network(height='100vh', width='100%', bgcolor='#ffffff',
                      directed=True, notebook=False)
        # pyvis's set_options expects the options in the form 'var options = {...}'.
        net.set_options("""var options = {
          "physics": {
            "solver": "barnesHut",
            "barnesHut": {
              "gravitationalConstant": -8000,
              "springLength": 160,
              "springConstant": 0.04,
              "damping": 0.15
            }
          },
          "edges": {
            "arrows": {"to": {"enabled": true}},
            "smooth": {"type": "curvedCW", "roundness": 0.2}
          },
          "interaction": {"hover": true, "navigationButtons": true}
        }""")

        _SHAPE = {
            'task':   ('box',     '#2E6DA4', '#1A4A75', 'white'),
            'start':  ('dot',     'white',   'black',   'black'),
            'end':    ('dot',     'black',   'black',   'white'),
            'xor':    ('diamond', 'white',   'black',   'black'),
            'and':    ('diamond', 'white',   'black',   'black'),
            'or':     ('diamond', 'white',   'black',   'black'),
            'place':  ('dot',     'white',   'black',   'black'),
            'silent': ('box',     'black',   'black',   'white'),
        }
        _GW_SYMBOL = {'xor': '×', 'and': '+', 'or': 'O'}

        for nid, info in node_info.items():
            kind  = info['kind']
            label = info['label'] or _GW_SYMBOL.get(kind, '')
            shape, bg, border, fc = _SHAPE.get(kind, ('box', '#aaa', '#666', 'black'))
            if kind == 'place' and info.get('marked'):
                bg = 'black'
            net.add_node(str(nid), label=label, shape=shape,
                         color={'background': bg, 'border': border},
                         font={'color': fc, 'size': 13},
                         size=20 if kind == 'task' else 12)

        for src, tgt in G.edges():
            lbl = edge_labels.get((src, tgt), '')
            net.add_edge(str(src), str(tgt),
                         label=str(lbl) if lbl else '',
                         color='#555555')

        # generate_html() is preferred because it is the most reliable way to
        # write the HTML across pyvis versions; write_html() is used otherwise.
        if hasattr(net, 'generate_html'):
            html_str = net.generate_html()
            with open(path, 'w', encoding='utf-8') as f:
                f.write(html_str)
        else:
            net.write_html(path)

        return True

    except Exception:
        logger.exception("pyvis HTML generation failed; falling back to static SVG.")
        return False


# ── DFG ───────────────────────────────────────────────────────────────────────

def _compute_dfg_dict(events_df: SparkDataFrame, end_time: str = None):
    """Compute a pm4py-compatible DFG with a distributed Spark aggregation.

    This replaces pm4py's log-based discovery: only the distinct activity
    pairs and activities, not the events, are collected to the driver. The
    ``end_time`` argument is currently unused.

    Returns:
        A tuple ``(dfg, start_activities, end_activities)``, where ``dfg``
        maps ``(source, target)`` to the number of direct successions, and
        the other two map an activity to the number of traces that start or
        end with it.
    """
    w = Window.partitionBy("trace_id").orderBy("position")
    pairs = (
        events_df
        .withColumn("target", F.lead("activity").over(w))
        .filter(F.col("target").isNotNull())
    )
    freq_rows = (
        pairs.groupBy("activity", "target")
        .agg(F.count(F.lit(1)).alias("freq"))
        .withColumnRenamed("activity", "source")
        .collect()
    )
    dfg = {(r["source"], r["target"]): int(r["freq"]) for r in freq_rows}

    w2 = Window.partitionBy("trace_id")
    bounded = (
        events_df
        .withColumn("_minp", F.min("position").over(w2))
        .withColumn("_maxp", F.max("position").over(w2))
    )
    start_rows = (
        bounded.filter(F.col("position") == F.col("_minp"))
        .groupBy("activity").agg(F.count(F.lit(1)).alias("freq")).collect()
    )
    end_rows = (
        bounded.filter(F.col("position") == F.col("_maxp"))
        .groupBy("activity").agg(F.count(F.lit(1)).alias("freq")).collect()
    )
    start_activities = {r["activity"]: int(r["freq"]) for r in start_rows}
    end_activities = {r["activity"]: int(r["freq"]) for r in end_rows}

    return dfg, start_activities, end_activities


def _apply_noise_filter(dfg: dict, start_acts: dict, end_acts: dict, noise_threshold: float):
    """Prune infrequent DFG paths with pm4py's path-percentage filter, keeping a share of 1 - noise_threshold."""
    from pm4py.algo.filtering.dfg import dfg_filtering
    return dfg_filtering.filter_dfg_on_paths_percentage(
        dfg, start_acts, end_acts, 1.0 - noise_threshold
    )


def _export_dfg_xml(dfg: dict, start_activities: dict, end_activities: dict, path: str):
    """Write the DFG, with start and end activity frequencies, to ``path`` as XML.

    Activity names are escaped and quoted with ``quoteattr``, so that names containing ``&``,
    ``<`` or quotation marks yield well-formed XML.
    """
    activities = sorted({a for pair in dfg for a in pair})
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<directly-follows-graph>',
        '  <nodes>',
        *[f'    <node id={quoteattr(str(a))}/>' for a in activities],
        '  </nodes>',
        '  <start-activities>',
        *[f'    <activity id={quoteattr(str(a))} frequency="{f}"/>' for a, f in sorted(start_activities.items())],
        '  </start-activities>',
        '  <end-activities>',
        *[f'    <activity id={quoteattr(str(a))} frequency="{f}"/>' for a, f in sorted(end_activities.items())],
        '  </end-activities>',
        '  <edges>',
        *[f'    <edge source={quoteattr(str(s))} target={quoteattr(str(t))} frequency="{f}"/>'
          for (s, t), f in sorted(dfg.items())],
        '  </edges>',
        '</directly-follows-graph>',
    ]
    with open(path, 'w', encoding='utf-8') as fh:
        fh.write('\n'.join(lines))


def _build_dfg_graph(dfg: dict, start_activities: dict, end_activities: dict,
                     activity_durations: dict):
    """Build a NetworkX graph of the DFG with artificial start and end nodes.

    Returns:
        A tuple ``(G, node_info, edge_labels)``; edges are labelled with
        their frequencies and task labels include the average duration when
        available.
    """
    G = nx.DiGraph()
    node_info: dict = {}
    edge_labels: dict = {}

    START, END = '__start__', '__end__'
    G.add_node(START)
    node_info[START] = {'kind': 'start', 'label': ''}
    G.add_node(END)
    node_info[END] = {'kind': 'end', 'label': ''}

    for act in {a for pair in dfg for a in pair}:
        G.add_node(act)
        lbl = act
        if activity_durations and act in activity_durations:
            lbl += f'\n({_format_duration(activity_durations[act])})'
        node_info[act] = {'kind': 'task', 'label': lbl}

    for act, freq in start_activities.items():
        G.add_edge(START, act)
        edge_labels[(START, act)] = str(freq)

    for act, freq in end_activities.items():
        G.add_edge(act, END)
        edge_labels[(act, END)] = str(freq)

    for (src, tgt), freq in dfg.items():
        G.add_edge(src, tgt)
        edge_labels[(src, tgt)] = str(freq)

    return G, node_info, edge_labels


def _discover_dfg(dfg: dict, start_acts: dict, end_acts: dict, activity_durations: dict = None):
    """Export the DFG as XML and render it as PNG and HTML.

    Visualisation failures are logged and do not prevent the model export.

    Returns:
        A tuple ``(model_path, 'xml', png_path, html_path)``.
    """
    model_path = _new_tempfile('.xml')
    png_path   = _new_tempfile('.png')
    html_path  = _new_tempfile('.html')

    _export_dfg_xml(dfg, start_acts, end_acts, model_path)

    try:
        G, node_info, edge_labels = _build_dfg_graph(dfg, start_acts, end_acts,
                                                      activity_durations or {})
        pos = _layered_layout(G)
        mpl_fig = None

        # PNG: pm4py with graphviz (highest quality), with matplotlib as fallback.
        if not _pm4py_png_dfg(dfg, start_acts, end_acts, png_path, activity_durations):
            mpl_fig = _build_figure(G, pos, node_info, edge_labels)
            _save_png(mpl_fig, png_path)

        # HTML: interactive pyvis graph, with a static matplotlib SVG as fallback.
        if not _save_html_pyvis(G, node_info, edge_labels, html_path, 'Directly-Follows Graph'):
            if mpl_fig is None:
                mpl_fig = _build_figure(G, pos, node_info, edge_labels)
            _save_html_static(mpl_fig, html_path, 'Directly-Follows Graph')
    except Exception:
        logger.exception("DFG visualization failed.")

    return model_path, 'xml', png_path, html_path


# ── BPMN ──────────────────────────────────────────────────────────────────────

def _classify_bpmn_node(node) -> tuple[str, str]:
    """Return the drawing kind and label of a BPMN node, based on its class name."""
    cls = type(node).__name__
    if 'StartEvent' in cls:
        return 'start', ''
    if 'EndEvent' in cls:
        return 'end', ''
    if 'Exclusive' in cls or 'XOR' in cls:
        return 'xor', ''
    if 'Parallel' in cls:
        return 'and', ''
    if 'Inclusive' in cls or 'OR' in cls:
        return 'or', ''
    label = (node.get_name() if hasattr(node, 'get_name') else '') or cls
    return 'task', label


def _build_bpmn_graph(bpmn_model, activity_durations: dict = None):
    """Build a NetworkX graph of the BPMN model.

    Returns:
        A tuple ``(G, node_info)`` with nodes keyed by the ``id()`` of the
        BPMN objects.
    """
    G = nx.DiGraph()
    node_info: dict = {}

    for node in bpmn_model.get_nodes():
        nid = id(node)
        kind, label = _classify_bpmn_node(node)
        if kind == 'task' and activity_durations and label in activity_durations:
            label = f"{label}\n({_format_duration(activity_durations[label])})"
        G.add_node(nid)
        node_info[nid] = {'kind': kind, 'label': label}

    for flow in bpmn_model.get_flows():
        src_id = id(flow.get_source())
        tgt_id = id(flow.get_target())
        if src_id in node_info and tgt_id in node_info:
            G.add_edge(src_id, tgt_id)

    return G, node_info


def _export_bpmn_model(bpmn_model, activity_durations: dict = None):
    """Export the BPMN model as BPMN 2.0 XML and render it as PNG and HTML.

    Visualisation failures are logged and do not prevent the model export.

    Returns:
        A tuple ``(model_path, 'bpmn', png_path, html_path)``.
    """
    model_path = _new_tempfile('.bpmn')
    png_path   = _new_tempfile('.png')
    html_path  = _new_tempfile('.html')

    bpmn_exporter.apply(bpmn_model, model_path)

    try:
        G, node_info = _build_bpmn_graph(bpmn_model, activity_durations)
        pos = _layered_layout(G)
        mpl_fig = None

        # PNG: pm4py with graphviz (standard BPMN notation), with matplotlib as fallback.
        if not _pm4py_png_bpmn(bpmn_model, png_path, activity_durations):
            mpl_fig = _build_figure(G, pos, node_info, {})
            _save_png(mpl_fig, png_path)

        # HTML: interactive pyvis graph, with a static matplotlib SVG as fallback.
        if not _save_html_pyvis(G, node_info, {}, html_path, 'BPMN Process Model'):
            if mpl_fig is None:
                mpl_fig = _build_figure(G, pos, node_info, {})
            _save_html_static(mpl_fig, html_path, 'BPMN Process Model')
    except Exception:
        logger.exception("BPMN visualization failed.")

    return model_path, 'bpmn', png_path, html_path


# ── Petri Net ─────────────────────────────────────────────────────────────────

def _build_petri_net_graph(net, im, fm, activity_durations: dict = None):
    """Build a NetworkX graph of the Petri net.

    Places in the initial marking are marked; transitions without a label
    become silent transitions.

    Returns:
        A tuple ``(G, node_info)`` with nodes keyed by the ``id()`` of the
        places and transitions.
    """
    G = nx.DiGraph()
    node_info: dict = {}

    for p in net.places:
        nid = id(p)
        G.add_node(nid)
        node_info[nid] = {'kind': 'place', 'label': '', 'marked': p in im}

    for t in net.transitions:
        nid = id(t)
        if t.label is None:
            node_info[nid] = {'kind': 'silent', 'label': ''}
        else:
            label = t.label
            if activity_durations and label in activity_durations:
                label = f"{label}\n({_format_duration(activity_durations[label])})"
            node_info[nid] = {'kind': 'task', 'label': label}
        G.add_node(nid)

    for arc in net.arcs:
        src_id = id(arc.source)
        tgt_id = id(arc.target)
        if src_id in node_info and tgt_id in node_info:
            G.add_edge(src_id, tgt_id)

    return G, node_info


def _export_petri_net(net, im, fm, activity_durations: dict = None):
    """Export the Petri net as PNML and render it as PNG and HTML.

    Visualisation failures are logged and do not prevent the model export.

    Returns:
        A tuple ``(model_path, 'pnml', png_path, html_path)``.
    """
    model_path = _new_tempfile('.pnml')
    png_path   = _new_tempfile('.png')
    html_path  = _new_tempfile('.html')

    # NOTE: The signature is (net, initial_marking, output_filename, final_marking=...);
    # passing the final marking positionally silently corrupts the export.
    pnml_exporter.apply(net, im, model_path, final_marking=fm)

    try:
        G, node_info = _build_petri_net_graph(net, im, fm, activity_durations)
        pos = _layered_layout(G)
        mpl_fig = None

        # PNG: pm4py with graphviz, with matplotlib as fallback.
        if not _pm4py_png_petri_net(net, im, fm, png_path, activity_durations):
            mpl_fig = _build_figure(G, pos, node_info, {})
            _save_png(mpl_fig, png_path)

        # HTML: interactive pyvis graph, with a static matplotlib SVG as fallback.
        if not _save_html_pyvis(G, node_info, {}, html_path, 'Petri Net Process Model'):
            if mpl_fig is None:
                mpl_fig = _build_figure(G, pos, node_info, {})
            _save_html_static(mpl_fig, html_path, 'Petri Net Process Model')
    except Exception:
        logger.exception("Petri net visualization failed.")

    return model_path, 'pnml', png_path, html_path


# ── Inductive Miner (DFG-only Mode) ────────────────────────────────────────────

def _discover_process_tree(dfg: dict, start_acts: dict, end_acts: dict):
    """Discover a sound, block-structured process tree from an aggregated DFG.

    No event log is required; the rationale is given in the module docstring.
    """
    dfg_obj = DFG(graph=dfg, start_activities=start_acts, end_activities=end_acts)
    return inductive_miner.apply(dfg_obj, variant=inductive_miner.Variants.IMd)


# ── Activity Durations ─────────────────────────────────────────────────────────

def compute_activity_durations_map(events_df: SparkDataFrame, end_time: str = None) -> dict | None:
    """Compute the average duration per activity, for annotating model visualisations.

    The duration of an event is its end time minus ``start_timestamp``. The
    end time is read from the attribute ``end_time`` and is interpreted as
    epoch seconds if it consists only of digits, and is parsed as a
    timestamp otherwise. Events without a valid end time are ignored.

    Args:
        events_df: Sequence table with the columns ``activity``,
            ``start_timestamp`` and ``attributes``.
        end_time: Key of the end-timestamp attribute.

    Returns:
        A mapping from activity to its average duration in seconds, or None
        if ``end_time`` is not provided or the computation fails (the
        failure is logged after checking for task cancellation).
    """
    if not end_time:
        return None
    try:
        end_raw = F.col("attributes").getItem(end_time)
        end_ts_expr = F.when(end_raw.isNull(), None).when(
            end_raw.rlike('^[0-9]+$'), end_raw.cast('long')
        ).otherwise(F.unix_timestamp(F.to_timestamp(end_raw)))
        dur_pd = (
            events_df
            .withColumn("_end", end_ts_expr)
            .withColumn("_dur", F.col("_end") - F.col("start_timestamp"))
            .filter(F.col("_dur").isNotNull())
            .groupBy("activity")
            .agg(F.avg("_dur").alias("avg_duration"))
            .toPandas()
        )
        return {
            row["activity"]: float(row["avg_duration"])
            for _, row in dur_pd.dropna(subset=["avg_duration"]).iterrows()
        }
    except Exception:
        check_cancelled()
        logger.exception("Failed to compute activity durations; continuing without.")
        return None


# ── Public Interface ──────────────────────────────────────────────────────────

def discover_process_model(events_df: SparkDataFrame, algo: str = "bpmn",
                           end_time: str = None, noise_threshold: float = 0.0,
                           activity_durations: dict = None):
    """Discover a process model from the Spark sequence table of an indexed event log.

    Args:
        events_df: Sequence table with the columns ``trace_id``,
            ``activity``, ``position``, ``start_timestamp`` and
            ``attributes``.
        algo: Model type to discover:

            - ``'dfg'``: Directly-Follows Graph, exported as XML.
            - ``'bpmn'``: BPMN model discovered by the DFG-based Inductive
              Miner, exported as BPMN 2.0 XML.
            - ``'petri_net'``: Petri net discovered by the same Inductive
              Miner, exported as PNML.
        end_time: Optional key of the end-timestamp attribute. It is used only
            to compute the average duration per activity for the
            visualisation labels and does not affect the DFG.
        noise_threshold: Value in [0.0, 1.0]; higher values prune more
            low-frequency DFG paths before discovery and yield a simpler
            model.
        activity_durations: Optional precomputed mapping from activity to its
            average duration in seconds. If omitted, it is computed from
            ``end_time`` when that is given.

    Returns:
        A tuple ``(model_path, fmt, png_path, html_path)``, where ``fmt`` is
        ``'xml'``, ``'bpmn'`` or ``'pnml'``. The files are created in the
        scratch folder of the current task.

    Raises:
        ValueError: If ``algo`` is not one of the supported values.
    """
    if algo not in ('dfg', 'bpmn', 'petri_net'):
        raise ValueError(f"algo must be 'dfg', 'bpmn' or 'petri_net', got '{algo}'")

    if activity_durations is None:
        activity_durations = compute_activity_durations_map(events_df, end_time)

    dfg, start_acts, end_acts = _compute_dfg_dict(events_df, end_time)

    if noise_threshold > 0.0:
        dfg, start_acts, end_acts = _apply_noise_filter(dfg, start_acts, end_acts, noise_threshold)

    if algo == 'dfg':
        return _discover_dfg(dfg, start_acts, end_acts, activity_durations)

    process_tree = _discover_process_tree(dfg, start_acts, end_acts)

    if algo == 'bpmn':
        bpmn_model = pt_converter.apply(process_tree, variant=pt_converter.Variants.TO_BPMN)
        return _export_bpmn_model(bpmn_model, activity_durations)

    net, im, fm = pt_converter.apply(process_tree, variant=pt_converter.Variants.TO_PETRI_NET)
    return _export_petri_net(net, im, fm, activity_durations)
