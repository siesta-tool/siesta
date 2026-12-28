"""Control-flow engines: models that draw sequences of activities.

- ``MarkovEngine``: a k-order Markov chain over activities, with start padding and an end token,
  learnt from the k-gram counts of a reference log (an n-gram model of the language of the log).
- ``ProcessTreeEngine``: the playout of a stochastic process tree. The tree is discovered from the
  directly-follows graph of a reference with the Inductive Miner (IMd), given in pm4py notation,
  or generated at random in the manner of PTandLogGenerator (Jouck and Depaire). The
  probabilities of choices and loops are estimated from activity frequencies, or drawn at random.
- ``VariantEngine``: resampling of the variants of a reference by their frequency.

Engines sample with a ``random.Random``, which is faster than numpy for scalar draws.
"""
import bisect
import random
from dataclasses import dataclass, field
from itertools import accumulate

from siesta.modules.generation.profile import END, START, LogProfile


class MarkovEngine:
    """A k-order Markov chain over activities."""

    def __init__(self, transitions: dict, order: int, max_length: int):
        self.order = order
        self.max_length = max_length
        self.table = {}
        for state, counts in transitions.items():
            tokens = sorted(counts)  # A fixed order, so that a seed always yields the same traces.
            self.table[state] = (tokens, list(accumulate(counts[t] for t in tokens)))

    @classmethod
    def from_profile(cls, profile: LogProfile, max_length: int) -> "MarkovEngine":
        return cls(profile.transitions, profile.order, max_length)

    def sample(self, r: random.Random) -> tuple | None:
        """Draw a trace; None if it would exceed ``max_length``."""
        state = (START,) * self.order
        trace = []
        while True:
            entry = self.table.get(state)
            if entry is None:
                return tuple(trace) if trace else None
            tokens, cumulative = entry
            token = tokens[bisect.bisect_right(cumulative, r.random() * cumulative[-1])]
            if token == END:
                return tuple(trace)
            trace.append(token)
            if len(trace) > self.max_length:
                return None
            state = state[1:] + (token,)


class VariantEngine:
    """Resampling of the variants of a reference by their frequency."""

    def __init__(self, variants: dict):
        self.variants = sorted(variants, key=lambda v: (-variants[v], v))
        self.cumulative = list(accumulate(variants[v] for v in self.variants))

    def sample(self, r: random.Random) -> tuple:
        return self.variants[bisect.bisect_right(self.cumulative, r.random() * self.cumulative[-1])]


# ----------------------------------------------------------------------
# Stochastic process trees
# ----------------------------------------------------------------------

@dataclass
class Node:
    """A node of a process tree: a leaf (activity, or silent if ``label`` is None) or an operator.

    Operators: ``seq``, ``xor`` (``weights``: probability of each child), ``and`` (interleaving
    of the children's events), ``interleave`` (children one after the other, in random order),
    ``or`` (``weights``: probability that each child is executed, at least one is) and ``loop``
    (``children[0]`` is the body, the others are redo branches chosen by ``weights``; after each
    body, another round follows with probability ``repeat``).
    """
    op: str | None = None
    label: str | None = None
    children: list = field(default_factory=list)
    weights: list = field(default_factory=list)
    repeat: float = 0.0
    freq: float | None = None

    def leaves(self) -> list[str]:
        if self.op is None:
            return [self.label] if self.label is not None else []
        return [a for c in self.children for a in c.leaves()]

    def __str__(self) -> str:
        if self.op is None:
            return repr(self.label) if self.label is not None else "tau"
        symbol = {"seq": "->", "xor": "X", "and": "+", "interleave": "<>", "or": "O", "loop": "*"}[self.op]
        return f"{symbol}( {', '.join(str(c) for c in self.children)} )"


class ProcessTreeEngine:
    """The playout of a stochastic process tree."""

    def __init__(self, root: Node, max_length: int):
        self.root = root
        self.max_length = max_length

    def sample(self, r: random.Random) -> tuple | None:
        out = []
        try:
            self._play(self.root, r, out)
        except _TooLong:
            return None
        return tuple(out)

    def _play(self, node: Node, r: random.Random, out: list) -> None:
        if node.op is None:
            if node.label is not None:
                out.append(node.label)
                if len(out) > self.max_length:
                    raise _TooLong()
        elif node.op == "seq":
            for child in node.children:
                self._play(child, r, out)
        elif node.op == "xor":
            self._play(r.choices(node.children, node.weights)[0], r, out)
        elif node.op == "loop":
            self._play(node.children[0], r, out)
            while len(node.children) > 1 and r.random() < node.repeat:
                self._play(r.choices(node.children[1:], node.weights)[0], r, out)
                self._play(node.children[0], r, out)
        elif node.op == "interleave":
            for child in r.sample(node.children, len(node.children)):
                self._play(child, r, out)
        else:  # "and", "or"
            children = node.children
            if node.op == "or":
                children = [c for c, p in zip(node.children, node.weights) if r.random() < p]
                if not children:
                    children = [r.choices(node.children, node.weights)[0]]
            parts = []
            for child in children:
                part = []
                self._play(child, r, part)
                parts.append(part)
            merged = _interleave(parts, r)
            out.extend(merged)
            if len(out) > self.max_length:
                raise _TooLong()


class _TooLong(Exception):
    pass


def _interleave(parts: list[list], r: random.Random) -> list:
    """Merge sequences uniformly at random, keeping the order within each."""
    parts = [p for p in parts if p]
    if len(parts) <= 1:
        return parts[0] if parts else []
    indices = [0] * len(parts)
    remaining = [len(p) for p in parts]
    out = []
    total = sum(remaining)
    while total:
        i = r.choices(range(len(parts)), remaining)[0]
        out.append(parts[i][indices[i]])
        indices[i] += 1
        remaining[i] -= 1
        total -= 1
    return out


_PM4PY_OPERATORS = {"->": "seq", "X": "xor", "+": "and", "*": "loop", "O": "or", "<>": "interleave", "PO": "and"}


def from_pm4py(tree) -> Node:
    """Convert a pm4py ``ProcessTree`` into a ``Node`` without probabilities."""
    if tree.operator is None:
        return Node(label=tree.label)
    op = _PM4PY_OPERATORS.get(str(tree.operator), "and")
    children = [from_pm4py(c) for c in tree.children]
    if op in ("seq", "and", "interleave", "xor", "or") and len(children) == 1:
        return children[0]
    return Node(op=op, children=children)


def parse_tree(text: str) -> Node:
    """Parse a process tree in pm4py notation, e.g. ``->('a', X('b', 'c'))``."""
    from pm4py.objects.process_tree.utils.generic import parse
    try:
        return from_pm4py(parse(text))
    except Exception as e:
        raise ValueError(f"Invalid process tree '{text}': {e}") from e


def discover_tree(profile: LogProfile, noise_threshold: float) -> Node:
    """Discover a process tree from the directly-follows graph of a profile with IMd."""
    from siesta.modules.analyser.process_model import _apply_noise_filter, _discover_process_tree
    # Sorted, so that the discovered tree does not depend on the order in which Spark returned the rows.
    dfg, start, end = (dict(sorted(d.items())) for d in (profile.dfg, profile.start_activities, profile.end_activities))
    if noise_threshold > 0:
        dfg, start, end = _apply_noise_filter(dfg, start, end, noise_threshold)
    if not start:
        raise ValueError("The reference log has no activities to discover a process tree from.")
    if not dfg:
        # Only traces of one event: a choice among the start activities.
        root = Node(op="xor", children=[Node(label=a) for a in start]) if len(start) > 1 else Node(label=next(iter(start)))
    else:
        root = from_pm4py(_discover_process_tree(dfg, start, end))
    estimate_probabilities(root, profile.activity_counts, profile.num_traces)
    return root


# Repeat probability of a loop none of whose branches has a known frequency.
_UNKNOWN_REPEAT = 0.3


def estimate_probabilities(root: Node, activity_counts: dict, num_traces: int) -> None:
    """Set the probabilities of a tree from the number of occurrences of its activities.

    The number of executions of each node is estimated bottom-up (a leaf: the count of its
    activity; a sequence or parallel block: its most frequent child; a choice: the sum of its
    children). The probabilities are then set top-down, starting from one execution of the root
    per trace: a choice gives each child its share, and the silent or unknown children the
    executions not accounted for; a loop repeats so that its body is executed as often as observed.
    """
    _bottom_up(root, activity_counts)
    _top_down(root, float(num_traces))


def _bottom_up(node: Node, counts: dict) -> float | None:
    if node.op is None:
        node.freq = float(counts[node.label]) if node.label is not None and node.label in counts else None
        return node.freq
    known = [f for f in (_bottom_up(c, counts) for c in node.children) if f is not None]
    if not known:
        node.freq = None
    elif node.op == "xor":
        node.freq = sum(known)
    elif node.op == "loop":
        body = node.children[0].freq
        redo = sum(c.freq or 0.0 for c in node.children[1:])
        node.freq = max(body - redo, 0.0) if body is not None else None
    else:
        node.freq = max(known)
    return node.freq


def _top_down(node: Node, executions: float) -> None:
    if node.op is None:
        return
    if node.op == "xor":
        known = sum(c.freq for c in node.children if c.freq is not None)
        unknown = [c for c in node.children if c.freq is None]
        rest = max(executions - known, 0.0) / len(unknown) if unknown else 0.0
        weights = [c.freq if c.freq is not None else rest for c in node.children]
        if sum(weights) <= 0:
            weights = [1.0] * len(node.children)
        total = sum(weights)
        node.weights = [w / total for w in weights]
        for child, w in zip(node.children, node.weights):
            _top_down(child, executions * w)
    elif node.op == "or":
        node.weights = [min(1.0, c.freq / executions) if c.freq is not None and executions > 0 else 0.5
                        for c in node.children]
        for child, w in zip(node.children, node.weights):
            _top_down(child, executions * w)
    elif node.op == "loop":
        body = node.children[0]
        redo = node.children[1:]
        redo_known = [c.freq for c in redo if c.freq is not None]
        # The body runs once more than the redo branches: body = executions + redo. The rounds per
        # execution follow a geometric distribution with mean 1 / (1 - repeat).
        if body.freq is not None:
            body_executions = max(body.freq, executions)
        elif redo_known:
            body_executions = executions + sum(redo_known)
        else:
            body_executions = executions / (1 - _UNKNOWN_REPEAT)
        node.repeat = min(max(1.0 - executions / body_executions, 0.0), 0.95) if body_executions > 0 else 0.0
        weights = [c.freq if c.freq is not None else 1.0 for c in redo]
        total = sum(weights) or 1.0
        node.weights = [w / total for w in weights] if redo else []
        _top_down(body, body_executions)
        for child, w in zip(redo, node.weights):
            _top_down(child, (body_executions - executions) * w)
    else:
        for child in node.children:
            _top_down(child, executions)


def random_probabilities(node: Node, r: random.Random, loop_probability: float) -> None:
    """Set random probabilities of choices and inclusive choices, and the given loop probability."""
    if node.op is None:
        return
    if node.op == "xor":
        weights = [0.2 + r.random() for _ in node.children]
        node.weights = [w / sum(weights) for w in weights]
    elif node.op == "or":
        node.weights = [r.uniform(0.3, 0.9) for _ in node.children]
    elif node.op == "loop":
        node.repeat = loop_probability
        node.weights = [1.0 / (len(node.children) - 1)] * (len(node.children) - 1) if len(node.children) > 1 else []
    for child in node.children:
        random_probabilities(child, r, loop_probability)


def random_tree(activities: list[str], structure, r: random.Random) -> Node:
    """Generate a random block-structured process tree in which each activity occurs once.

    The activities are shuffled and split recursively into blocks; the operator of each block
    is drawn with the weights of ``structure`` (a ``TreeStructure``), and choices and loops get a
    silent branch with probability ``structure.silent``.
    """
    operators = ["seq", "xor", "and", "loop", "or"]
    weights = [structure.sequence, structure.choice, structure.parallel, structure.loop, structure.inclusive]
    acts = list(activities)
    r.shuffle(acts)

    def build(block: list[str]) -> Node:
        if len(block) == 1:
            leaf = Node(label=block[0])
            return leaf
        op = r.choices(operators, weights)[0]
        if op == "loop":
            if r.random() < structure.silent:
                return Node(op="loop", children=[build(block), Node()])
            cut = r.randint(1, len(block) - 1)
            return Node(op="loop", children=[build(block[:cut]), build(block[cut:])])
        k = min(len(block), r.choice((2, 2, 3)))
        cuts = sorted(r.sample(range(1, len(block)), k - 1))
        children = [build(block[i:j]) for i, j in zip([0] + cuts, cuts + [len(block)])]
        if op == "xor" and r.random() < structure.silent:
            children.append(Node())
        return Node(op=op, children=children)

    root = build(acts)
    random_probabilities(root, r, structure.loop_probability)
    return root
