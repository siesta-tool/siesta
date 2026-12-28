"""Adapter between SeQL patterns and the vendored OpenCEP engine.

``find_occurrences_dsl`` evaluates a SeQL pattern on a single trace: the
pattern is parsed with ``parse_seql``, expanded into variants that OpenCEP can
plan (without ``*`` quantifiers and without OR choices), translated into
OpenCEP pattern structures with attribute conditions, and run on an in-memory
event stream. The positions of the matched events in the input trace are
returned.

The module also contains constraint classes (time, value and relation
constraints) that are translated into native OpenCEP conditions where possible
and otherwise checked on the matches.
"""
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache
from itertools import product
from pathlib import Path
from typing import List


OPENCEP_ROOT = Path(__file__).resolve().parent / "OpenCEP"
if str(OPENCEP_ROOT) not in sys.path:
    sys.path.append(str(OPENCEP_ROOT))

from CEP import CEP
from base.DataFormatter import DataFormatter, EventTypeClassifier
from base.Event import AggregatedEvent, Event
from base.Pattern import Pattern
from base.PatternStructure import (
    KleeneClosureOperator,
    NegationOperator,
    OrOperator,
    PatternStructure,
    PrimitiveEventStructure,
    SeqOperator,
)
from condition.Condition import BinaryCondition, SimpleCondition, TrueCondition, Variable
from condition.KCCondition import KCValueCondition
from stream.Stream import InputStream, OutputStream
from transformation.PatternPreprocessingParameters import PatternPreprocessingParameters
from transformation.PatternTransformationRules import PatternTransformationRules

from siesta.modules.querying.parse_seql import (
    ActivityNode, ElementNode, NegatedNode,
    OrNode, Quantifier, SeqNode, StringLiteral, VarExpr, parse_pattern,
)


class _OpenCEPEventTypeClassifier(EventTypeClassifier):
    """Classify events by the activity name stored under the ``name`` key."""

    def get_event_type(self, event_payload):
        return event_payload["name"]


class _OpenCEPDataFormatter(DataFormatter):
    """Data formatter for event dictionaries whose timestamp is stored under ``ts``."""

    def __init__(self):
        super().__init__(_OpenCEPEventTypeClassifier())

    def parse_event(self, raw_data):
        return dict(raw_data)

    def get_event_timestamp(self, event_payload):
        return event_payload["ts"]


class _MemoryInputStream(InputStream):
    """Closed OpenCEP input stream pre-filled with a list of events."""

    def __init__(self, items):
        super().__init__()
        for item in items:
            self._stream.put(item)
        self.close()

    def add_item(self, item):
        self._stream.put(item)


class _MemoryOutputStream(OutputStream):
    """OpenCEP output stream that also keeps the emitted matches in a list."""

    def __init__(self):
        super().__init__()
        self.items = []

    def add_item(self, item):
        self.items.append(item)
        self._stream.put(item)


class _DSLPatternBuilder:
    """Convert a ``parse_seql`` AST into an OpenCEP PatternStructure.

    The builder operates on the ``parse_seql`` node types (ActivityNode, SeqNode,
    OrNode, NegatedNode, ElementNode).

    After ``build_root()``, ``positive_event_names`` holds, in written order,
    one ``(ActivityNode, opencep_name, or_path)`` tuple per non-negated
    activity; it is used to build the attribute conditions. ``or_path`` is a
    tuple of ``(id(OrNode), branch_index)`` choices on the path from the root
    to the activity. Two events can belong to the same match only if they
    agree on every OrNode they share (see ``_or_compatible``).
    """

    def __init__(self):
        self._counter = 0
        self.top_level_parts: List[PatternStructure] = []
        # One (ActivityNode, opencep_name, or_path) tuple per positive event,
        # in written order; used to resolve $k variables.
        self.positive_event_names: List[tuple] = []
        self._or_path: List[tuple] = []
 
    def _next_name(self) -> str:
        """Return a fresh OpenCEP event name (``e0``, ``e1``, ...)."""
        name = f"e{self._counter}"
        self._counter += 1
        return name
 
    def _build_element(self, elem: ElementNode) -> PatternStructure:
        """Build an element and wrap it in a Kleene closure if its quantifier is ``+``.

        Raises:
            NotImplementedError: If the quantifier is ``*`` or ``?``; ``*`` is
                expected to have been expanded beforehand.
        """
        built = self._build_node(elem.atom, inside_negation=False)
        q = elem.quantifier
        if q == Quantifier.PLUS:
            return KleeneClosureOperator(built, min_size=1)
        if q == Quantifier.STAR:
            raise NotImplementedError(
                "OpenCEP DSL adapter does not support the '*' (STAR) quantifier"
            )
        if q == Quantifier.OPT:
            raise NotImplementedError(
                "OpenCEP DSL adapter does not support the '?' (OPT) quantifier"
            )
        return built  # Quantifier.ONE requires no wrapping.
 
    def _build_node(self, node, inside_negation: bool) -> PatternStructure:
        """Build the PatternStructure of a node and record its positive activities."""
        if isinstance(node, ActivityNode):
            name = self._next_name()
            struct = PrimitiveEventStructure(node.label, name)
            if not inside_negation:
                self.positive_event_names.append(
                    (node, name, tuple(self._or_path))
                )
            return struct

        if isinstance(node, SeqNode):
            return SeqOperator(*(self._build_element(e) for e in node.elements))

        if isinstance(node, OrNode):
            # OrOperator is binary, so multiple branches are chained from left to right.
            branches = []
            for idx, b in enumerate(node.branches):
                self._or_path.append((id(node), idx))
                try:
                    branches.append(self._build_node(b, inside_negation))
                finally:
                    self._or_path.pop()
            result = branches[0]
            for b in branches[1:]:
                result = OrOperator(result, b)
            return result
 
        if isinstance(node, NegatedNode):
            # Activities inside a negation are forbidden markers; they are not
            # recorded in positive_event_names and receive no conditions.
            return NegationOperator(self._build_node(node.inner, inside_negation=True))
 
        raise TypeError(f"Unsupported parse_seql AST node: {type(node).__name__}")
 
    def build_root(self, ast) -> PatternStructure:
        """Build the root PatternStructure and populate ``top_level_parts``.

        ``top_level_parts`` contains only the non-negated top-level elements of
        a SeqNode, so that gap and time constraints can refer to them by index.
        """
        if isinstance(ast, SeqNode):
            args: List[PatternStructure] = []
            self.top_level_parts = []
            for elem in ast.elements:
                built = self._build_element(elem)
                args.append(built)
                if not isinstance(elem.atom, NegatedNode):
                    self.top_level_parts.append(built)
            return SeqOperator(*args)
 
        built = self._build_node(ast, inside_negation=False)
        self.top_level_parts = [] if isinstance(ast, NegatedNode) else [built]
        return built


def _has_or_dsl(node) -> bool:
    """Return True if the parse_seql AST contains any alternation (OrNode)."""
    if isinstance(node, OrNode):
        return True
    if isinstance(node, SeqNode):
        return any(_has_or_dsl(e.atom) for e in node.elements)
    if isinstance(node, NegatedNode):
        return _has_or_dsl(node.inner)
    return False


def _expand_star_dsl(node):
    """Expand every STAR quantifier into two star-free alternatives.

    In one alternative ``x*`` is replaced by ``x+``; in the other ``x`` is
    omitted. Sequences that would become empty are dropped.

    Returns:
        The list of star-free variants of ``node``.
    """
    if isinstance(node, SeqNode):
        per_element = []
        for element in node.elements:
            atom_alternatives = _expand_star_dsl(element.atom)
            if element.quantifier == Quantifier.STAR:
                alternatives = [
                    ElementNode(atom=atom, quantifier=Quantifier.PLUS)
                    for atom in atom_alternatives
                ]
                alternatives.append(None)
            else:
                alternatives = [
                    ElementNode(atom=atom, quantifier=element.quantifier)
                    for atom in atom_alternatives
                ]
            per_element.append(alternatives)

        expanded = []
        for combination in product(*per_element):
            elements = [element for element in combination if element is not None]
            if elements:
                expanded.append(SeqNode(elements))
        return expanded or [node]

    if isinstance(node, OrNode):
        per_branch = [_expand_star_dsl(branch) for branch in node.branches]
        return [OrNode(list(branches)) for branches in product(*per_branch)]

    if isinstance(node, NegatedNode):
        return [NegatedNode(inner) for inner in _expand_star_dsl(node.inner)]

    return [node]


def _as_number(value):
    """Return ``value`` as a float, or None if it is not numeric."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _compare_attr(own, op: str, ref, arith: str | None = None, offset=0) -> bool:
    """Evaluate ``own op ref[+-offset]`` for a SeQL attribute constraint.

    - A missing attribute (None) on either side never satisfies a constraint.
    - With an arithmetic offset, both sides must be numeric.
    - Equality (``=`` and ``!=``) holds if the raw values are equal, or if both
      are numeric and numerically equal (``"10"`` equals ``"10.0"``).
    - Ordering (``<``, ``<=``, ``>``, ``>=``) is numeric when both sides are
      numeric and lexicographic on the string forms otherwise (e.g. ISO
      timestamps).

    Raises:
        ValueError: If ``op`` is not a known comparison operator.
    """
    if own is None or ref is None:
        return False

    own_num, ref_num = _as_number(own), _as_number(ref)
    if arith is not None:
        if own_num is None or ref_num is None:
            return False
        ref_num = ref_num + offset if arith == "+" else ref_num - offset
        ref = ref_num

    if op in ("=", "!="):
        equal = own == ref or (
            own_num is not None and ref_num is not None and own_num == ref_num
        )
        return equal if op == "=" else not equal

    if own_num is not None and ref_num is not None:
        left, right = own_num, ref_num
    else:
        left, right = str(own), str(ref)
    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    if op == ">":
        return left > right
    if op == ">=":
        return left >= right
    raise ValueError(f"Unknown attribute comparison operator {op!r}")


def _attr_getter(attr: str):
    """Build an OpenCEP Variable getter for the attribute ``attr``.

    For an event inside a Kleene closure, OpenCEP binds the list of payloads
    of all iterations; the getter then returns the list of values.
    """
    def get(payload, a=attr):
        if isinstance(payload, list):
            return [p.get(a) for p in payload]
        return payload.get(a)
    return get


def _compare_with_iterations(own, op: str, ref, arith=None, offset=0) -> bool:
    """Apply ``_compare_attr`` to values that may come from Kleene closures.

    A binding inside a repeated element takes the value of its first
    iteration, and a comparison inside a repeated element must hold for every
    iteration.
    """
    if isinstance(ref, list):
        if not ref:
            return False
        ref = ref[0]
    if isinstance(own, list):
        return bool(own) and all(_compare_attr(o, op, ref, arith, offset) for o in own)
    return _compare_attr(own, op, ref, arith, offset)


def _or_compatible(path_a: tuple, path_b: tuple) -> bool:
    """Return True if two events never lie in different alternatives of the same OrNode."""
    chosen = dict(path_a)
    return all(chosen.get(or_id, branch) == branch for or_id, branch in path_b)


def _find_binding(positive_event_names: list, own_idx: int, constraint_idx: int, var_id: int):
    """Locate the occurrence that binds ``$var_id`` for the given constraint.

    The binding occurrence is the first constraint that mentions ``$var_id``,
    in written order, on a positive event that can co-occur with the event of
    the constraint (i.e. lies in compatible OR alternatives).

    Returns:
        ``("self", None)`` if the constraint itself is the first occurrence,
        or ``("bound", (name, attr))`` with the OpenCEP event name and the
        attribute bound to ``$var_id``.
    """
    own_path = positive_event_names[own_idx][2]
    for idx in range(own_idx + 1):
        node, name, path = positive_event_names[idx]
        if not _or_compatible(own_path, path):
            continue
        for ci, c in enumerate(node.constraints):
            if idx == own_idx and ci == constraint_idx:
                return ("self", None)
            if isinstance(c.value, VarExpr) and c.value.var_id == var_id:
                return ("bound", (name, c.name))
    return ("self", None)  # Unreachable, since the constraint itself is always scanned.


def _expand_or_dsl(node):
    """Split every OR that chooses between alternatives of the match into separate variants.

    For example, ``(A||B) C`` yields ``A C`` and ``B C``. This mirrors the
    TOPMOST_OR and INNER_OR transformations of OpenCEP, but performing it in
    advance allows each variant to resolve ``$k`` bindings in written order
    within a single alternative. ORs that do not represent a choice of the
    match are kept: those inside a negation (``!(X||Y)`` forbids both) and
    those inside a repeated element (``(A||B)+`` may mix alternatives across
    iterations).

    Returns:
        The list of variants of ``node``.
    """
    if isinstance(node, OrNode):
        return [variant for branch in node.branches for variant in _expand_or_dsl(branch)]

    if isinstance(node, SeqNode):
        per_element = []
        for element in node.elements:
            if element.quantifier.can_repeat():
                per_element.append([[element]])
            elif element.quantifier == Quantifier.ONE:
                # A parenthesised sequence that occurs exactly once is spliced
                # into its parent, since SEQ(a, SEQ(b, c)) == SEQ(a, b, c).
                # OpenCEP requires a flat top-level sequence, e.g. for negation.
                per_element.append([
                    list(atom.elements) if isinstance(atom, SeqNode)
                    else [ElementNode(atom=atom, quantifier=element.quantifier)]
                    for atom in _expand_or_dsl(element.atom)
                ])
            else:
                per_element.append([
                    [ElementNode(atom=atom, quantifier=element.quantifier)]
                    for atom in _expand_or_dsl(element.atom)
                ])
        return [
            SeqNode([element for part in combination for element in part])
            for combination in product(*per_element)
        ]

    return [node]  # ActivityNode or NegatedNode.


def _build_dsl_attr_conditions(positive_event_names: list) -> List | None:
    """Convert SeQL attribute constraints into native OpenCEP conditions.

    - StringLiteral constraints become a unary SimpleCondition checked per
      event: ``event.attr op "literal"``.
    - VarExpr constraints become a BinaryCondition between the event and the
      event that binds the variable:
      ``event.attr op (binder.bound_attr [+-] n)``.

    ``$k`` is a named variable. Its first occurrence (in written order, among
    events of compatible OR alternatives) must be a plain ``attr=$k``
    binding, which produces no condition; every later occurrence is compared
    with the bound value. ``A[x=$1] B[y=$1]`` therefore means ``B.y == A.x``.

    Args:
        positive_event_names: ``_DSLPatternBuilder.positive_event_names``.

    Returns:
        The list of conditions, or None if the pattern variant is
        unsatisfiable because a variable is compared before it is bound
        (which can occur after ``*`` expansion removes the binding activity).
    """
    conditions: List = []

    for own_idx, (activity_node, own_name, _) in enumerate(positive_event_names):
        for ci, constraint in enumerate(activity_node.constraints):
            attr = constraint.name
            val = constraint.value
            op = constraint.op

            if isinstance(val, StringLiteral):
                conditions.append(
                    SimpleCondition(
                        Variable(own_name, _attr_getter(attr)),
                        relation_op=lambda v, lit=val.value, op=op: _compare_with_iterations(v, op, lit),
                    )
                )
                continue

            if not isinstance(val, VarExpr):
                continue

            kind, binding = _find_binding(positive_event_names, own_idx, ci, val.var_id)
            if kind == "self":
                if constraint.is_binding():
                    continue  # This occurrence binds the variable.
                return None   # Compared before being bound, so no match is possible.

            ref_name, ref_attr = binding
            conditions.append(
                BinaryCondition(
                    Variable(ref_name, _attr_getter(ref_attr)),
                    Variable(own_name, _attr_getter(attr)),
                    relation_op=lambda rv, ov, op=op, arith=val.op, off=(val.offset or 0):
                        _compare_with_iterations(ov, op, rv, arith, off),
                )
            )

    return conditions

def _normalize_events(sequence: List[str], events=None):
    """Return copies of the event dictionaries, checked against the activity sequence.

    If ``events`` is None, one ``{"name": ...}`` dictionary is created per
    activity.

    Raises:
        ValueError: If the lengths or the activity names of ``sequence`` and
            ``events`` differ.
    """
    normalized = []

    if events is None:
        events = [{"name": name} for name in sequence]
    if len(sequence) != len(events):
        raise ValueError("sequence and events must have the same length")

    for i, (name, event) in enumerate(zip(sequence, events)):
        current = dict(event)
        current.setdefault("name", name)
        # Events built from the index carry their time under "timestamp"; the engine and the
        # time constraints read "ts".
        if "ts" not in current and current.get("timestamp") is not None:
            current["ts"] = current["timestamp"]
        if current.get("ts") is not None:
            current["ts"] = _coerce_engine_timestamp(current["ts"], i)
        if current["name"] != name:
            raise ValueError("sequence and events names do not match")
        normalized.append(current)
    return normalized


def _coerce_engine_timestamp(timestamp, fallback_index: int):
    """Convert an event timestamp to a datetime for OpenCEP.

    A missing timestamp is replaced by a synthetic one that increases with
    ``fallback_index``, and numeric timestamps are interpreted as seconds
    after a fixed base date.

    Raises:
        TypeError: If the timestamp type is not supported.
    """
    if timestamp is None:
        return datetime(2024, 1, 1) + timedelta(seconds=fallback_index)
    if isinstance(timestamp, datetime):
        return timestamp
    if isinstance(timestamp, (int, float)):
        return datetime(2024, 1, 1) + timedelta(seconds=float(timestamp))
    raise TypeError(f"Unsupported timestamp type for OpenCEP adapter: {type(timestamp).__name__}")


# Payload key that stores the zero-based position of an event in the input
# sequence. The Event index of OpenCEP is a global creation counter that also
# advances for the aggregated events of Kleene closures, so it diverges from
# the position as soon as a pattern contains '+'.
_POS_KEY = "__siesta_position"


def _build_engine_events(events):
    """Return copies of the events with a datetime ``ts`` and their input position.

    OpenCEP orders a sequence by timestamp and treats equal timestamps as
    unordered, so with coarse timestamps (e.g., dates only) it would accept
    ``A B`` on ``[B, A]``.  SeQL orders events by position, so ties are broken
    by adding the position in microseconds; distinct timestamps keep their
    order, since positions follow timestamps.
    """
    engine_events = []
    for i, event in enumerate(events):
        current = dict(event)
        current["ts"] = _coerce_engine_timestamp(current.get("ts"), i) + timedelta(microseconds=i)
        current[_POS_KEY] = i
        engine_events.append(current)
    return engine_events


def _match_positions(event) -> List[int]:
    """Return the input-sequence positions of a matched event, which may be aggregated."""
    return [e.payload[_POS_KEY] for e in _flatten_match_events([event])]


def _has_kleene(node) -> bool:
    """Return True if a positive part of the AST repeats (``+`` or ``*``)."""
    if isinstance(node, SeqNode):
        return any(
            not isinstance(e.atom, NegatedNode)
            and (e.quantifier.can_repeat() or _has_kleene(e.atom))
            for e in node.elements
        )
    if isinstance(node, OrNode):
        return any(_has_kleene(b) for b in node.branches)
    return False


def _has_group_negation(node) -> bool:
    """Return True if a top-level negation of the sequence covers a group such as ``!(X||Y)``.

    OpenCEP cannot negate an OR and would interpret a negated sequence
    ``!(X Y)`` as "no X followed by Y", whereas SeQL forbids every activity of
    the group (their union). Such negations are therefore checked by the
    adapter.
    """
    return isinstance(node, SeqNode) and any(
        isinstance(e.atom, NegatedNode) and not isinstance(e.atom.inner, ActivityNode)
        for e in node.elements
    )


def _split_top_level_negations(variant):
    """Separate the top-level negations of a sequence variant from its positive elements.

    This is used for variants that OpenCEP cannot plan natively, such as a
    negation combined with a Kleene closure, or a negated group.

    Returns:
        A tuple ``(positive_variant, negations)``, where each negation is a
        tuple ``(number_of_positive_elements_before_it, forbidden_labels)``;
        or None if the variant is not a sequence, or has no negation or no
        positive element.
    """
    if not isinstance(variant, SeqNode):
        return None
    positives, negations = [], []
    for element in variant.elements:
        if isinstance(element.atom, NegatedNode):
            labels = {a.label for a in element.atom.forbidden_activities()}
            negations.append((len(positives), labels))
        else:
            positives.append(element)
    if not negations or not positives:
        return None
    return SeqNode(positives), negations


def _violates_negations(match_events, negations, n_positive: int, constraint_events) -> bool:
    """Return True if a match of the positive variant violates one of the removed negations.

    The negations are those removed by ``_split_top_level_negations``. A
    negation between the positive elements i and i+1 forbids its labels
    strictly between them; a leading negation forbids them before the first
    positive element, and a trailing one after the last.

    OpenCEP reports one entry per top-level element of a sequence (an
    aggregated event for a Kleene closure); ordered by position, the entries
    correspond to the positive elements.

    Raises:
        RuntimeError: If the number of match entries differs from the number
            of positive elements.
    """
    groups = sorted((_match_positions(e) for e in match_events), key=min)
    if len(groups) != n_positive:
        raise RuntimeError("OpenCEP match does not align with the pattern's elements")
    for n_before, labels in negations:
        lo = max(groups[n_before - 1]) if n_before > 0 else -1
        hi = min(groups[n_before]) if n_before < len(groups) else len(constraint_events)
        if any(constraint_events[k]["name"] in labels for k in range(lo + 1, hi)):
            return True
    return False


def _flatten_match_events(events):
    """Return the primitive events of a match, expanding aggregated events recursively."""
    flattened = []
    for event in events:
        if isinstance(event, AggregatedEvent):
            flattened.extend(_flatten_match_events(event.primitive_events))
        else:
            flattened.append(event)
    return flattened


def _pack_result(idxs: List[int], split_matches: List[List[int]], return_split: bool):
    """Return ``idxs``, or ``(idxs, split_matches)`` if ``return_split`` is True."""
    return (idxs, split_matches) if return_split else idxs


def _empty_result(return_split: bool):
    """Return the empty result in the shape selected by ``return_split``."""
    return ([], []) if return_split else []


def _dedupe_and_sort(matches):
    """Remove duplicate matches and sort them by first position, then last position."""
    unique = {tuple(match) for match in matches}
    return [list(match) for match in sorted(unique, key=lambda item: (item[0], item[-1], item))]


@dataclass(frozen=True)
class TimeConstraint:
    """Bound the time elapsed between two top-level elements of a match.

    Deltas given as numbers are interpreted as seconds.
    """
    start_index: int
    end_index: int
    min_delta: timedelta | int | float | None = None
    max_delta: timedelta | int | float | None = None

    def _to_timedelta(self, value):
        """Convert a number of seconds to a timedelta; None and timedeltas are returned unchanged."""
        if value is None or isinstance(value, timedelta):
            return value
        return timedelta(seconds=float(value))

    def check(self, idxs, events):
        """Return True if the elapsed time between the two matched events lies within the bounds."""
        if self.start_index >= len(idxs) or self.end_index >= len(idxs):
            return False
        start_ts = events[idxs[self.start_index]]["ts"]
        end_ts = events[idxs[self.end_index]]["ts"]
        delta = end_ts - start_ts
        min_delta = self._to_timedelta(self.min_delta)
        max_delta = self._to_timedelta(self.max_delta)
        if min_delta is not None and delta < min_delta:
            return False
        if max_delta is not None and delta > max_delta:
            return False
        return True

    def to_opencep_condition(self, top_level_parts):
        """Return the equivalent OpenCEP condition, or None if it cannot be expressed natively."""
        return _build_time_condition(self, top_level_parts)


@dataclass(frozen=True)
class EventValueConstraint:
    """Compare an attribute of one matched event with a constant value."""
    index: int
    attr: str
    relation_op: callable
    value: object

    def check(self, idxs, events):
        """Return True if the attribute of the matched event satisfies the relation."""
        if self.index >= len(idxs):
            return False
        return self.relation_op(events[idxs[self.index]][self.attr], self.value)

    def to_opencep_condition(self, top_level_parts):
        """Return the equivalent OpenCEP condition, or None if it cannot be expressed natively."""
        if self.index >= len(top_level_parts):
            return None
        event_name = _primitive_name_for_part(top_level_parts[self.index])
        if event_name is None:
            return None
        return SimpleCondition(
            Variable(event_name, lambda x, attr=self.attr: x[attr]),
            self.value,
            relation_op=self.relation_op,
        )


@dataclass(frozen=True)
class EventRelationConstraint:
    """Apply a relation to attributes of several matched events, given as ``(index, attr)`` terms."""
    terms: tuple[tuple[int, str], ...]
    relation_op: callable

    def check(self, idxs, events):
        """Return True if the attribute values of the matched events satisfy the relation."""
        values = []
        for index, attr in self.terms:
            if index >= len(idxs):
                return False
            values.append(events[idxs[index]][attr])
        return self.relation_op(*values)

    def to_opencep_condition(self, top_level_parts):
        """Return the equivalent OpenCEP condition, or None if it cannot be expressed natively."""
        variables = []
        for index, attr in self.terms:
            if index >= len(top_level_parts):
                return None
            event_name = _primitive_name_for_part(top_level_parts[index])
            if event_name is None:
                return None
            variables.append(Variable(event_name, lambda x, attr=attr: x[attr]))
        return SimpleCondition(*variables, relation_op=self.relation_op)


@dataclass(frozen=True)
class KleeneValueConstraint:
    """Require every iteration of a Kleene closure to satisfy an attribute relation with a constant."""
    index: int
    attr: str
    relation_op: callable
    value: object

    def check(self, idxs, events, split_matches=None):
        """Return True if every event of the closure's group in ``split_matches`` satisfies the relation."""
        if split_matches is None or self.index >= len(split_matches):
            return False
        group = split_matches[self.index]
        if not group:
            return False
        return all(self.relation_op(events[i][self.attr], self.value) for i in group)

    def to_opencep_condition(self, top_level_parts):
        """Return the equivalent KCValueCondition, or None if the part is not a closure over a single event."""
        if self.index >= len(top_level_parts):
            return None
        part = top_level_parts[self.index]
        if not isinstance(part, KleeneClosureOperator) or not isinstance(part.arg, PrimitiveEventStructure):
            return None
        return KCValueCondition(
            names={part.arg.name},
            getattr_func=lambda x, attr=self.attr: x[attr],
            relation_op=self.relation_op,
            value=self.value,
        )


def _primitive_name_for_part(part: PatternStructure):
    """Return the event name of a primitive part or of a Kleene closure over one, else None."""
    if isinstance(part, PrimitiveEventStructure):
        return part.name
    if isinstance(part, KleeneClosureOperator) and isinstance(part.arg, PrimitiveEventStructure):
        return part.arg.name
    return None


def _build_gap_condition(gap_constraint, top_level_parts):
    """Build an OpenCEP condition on the number of events between two top-level elements.

    Only constraints anchored at the first event of both elements are
    supported.

    Returns:
        A BinaryCondition, or None if the constraint cannot be expressed
        natively.
    """
    if gap_constraint.start_index >= len(top_level_parts) or gap_constraint.end_index >= len(top_level_parts):
        return None

    start_part = top_level_parts[gap_constraint.start_index]
    end_part = top_level_parts[gap_constraint.end_index]

    start_name = _primitive_name_for_part(start_part)
    end_name = _primitive_name_for_part(end_part)
    if start_name is None or end_name is None:
        return None

    if gap_constraint.start_anchor != "first" or gap_constraint.end_anchor != "first":
        return None

    return BinaryCondition(
        Variable(start_name, lambda x: x[_POS_KEY]),
        Variable(end_name, lambda x: x[_POS_KEY]),
        relation_op=lambda x, y, gc=gap_constraint: (
            y - x - 1 >= gc.min_gap and
            (gc.max_gap is None or y - x - 1 <= gc.max_gap)
        ),
    )


def _build_time_condition(time_constraint: TimeConstraint, top_level_parts):
    """Build an OpenCEP condition on the time elapsed between two top-level elements.

    Returns:
        A BinaryCondition, or None if either element is not a primitive event
        or a Kleene closure over one.
    """
    if time_constraint.start_index >= len(top_level_parts) or time_constraint.end_index >= len(top_level_parts):
        return None

    start_name = _primitive_name_for_part(top_level_parts[time_constraint.start_index])
    end_name = _primitive_name_for_part(top_level_parts[time_constraint.end_index])
    if start_name is None or end_name is None:
        return None

    min_delta = time_constraint._to_timedelta(time_constraint.min_delta)
    max_delta = time_constraint._to_timedelta(time_constraint.max_delta)

    return BinaryCondition(
        Variable(start_name, lambda x: x["ts"]),
        Variable(end_name, lambda x: x["ts"]),
        relation_op=lambda start_ts, end_ts, min_d=min_delta, max_d=max_delta: (
            (min_d is None or end_ts - start_ts >= min_d) and
            (max_d is None or end_ts - start_ts <= max_d)
        ),
    )


def _split_constraints(constraints, strict_native: bool = False):
    """Partition constraints into those translatable to OpenCEP conditions and the rest.

    Gap constraints are recognised by their ``start_index``, ``end_index``
    and ``min_gap`` attributes.

    Returns:
        A tuple ``(native, residual)``.

    Raises:
        TypeError: If ``strict_native`` is True and a constraint is not
            translatable.
    """
    native = []
    residual = []
    if not constraints:
        return native, residual
    for constraint in constraints:
        if (
            isinstance(constraint, TimeConstraint)
            or hasattr(constraint, "to_opencep_condition")
            or (
                hasattr(constraint, "start_index")
                and hasattr(constraint, "end_index")
                and hasattr(constraint, "min_gap")
            )
        ):
            native.append(constraint)
        else:
            if strict_native:
                raise TypeError(
                    f"Constraint {type(constraint).__name__} is not translatable to native OpenCEP conditions"
                )
            residual.append(constraint)
    return native, residual



def _attach_native_conditions(pattern, top_level_parts, constraints):
    """Add the translatable constraints to the pattern as OpenCEP conditions.

    Returns:
        The residual constraints, which must be checked on the matches.
    """
    conditions = []
    native_constraints, residual_constraints = _split_constraints(constraints)
    for constraint in native_constraints:
        if hasattr(constraint, "start_index") and hasattr(constraint, "end_index") and hasattr(constraint, "min_gap"):
            condition = _build_gap_condition(constraint, top_level_parts)
            # A gap constraint can be verified only through the positions of the elements it
            # refers to, which a match does not expose; it must therefore be native.
            if condition is None:
                raise NotImplementedError(
                    "Gap constraints are supported only between primitive (or Kleene closure) "
                    "elements and anchored at their first events"
                )
        elif isinstance(constraint, TimeConstraint):
            condition = _build_time_condition(constraint, top_level_parts)
        else:
            condition = constraint.to_opencep_condition(top_level_parts)
        if condition is not None:
            conditions.append(condition)
        else:
            residual_constraints.append(constraint)

    for condition in conditions:
        pattern.condition.add_atomic_condition(condition)

    return residual_constraints


def _check_post_filters(residual_constraints, idxs, constraint_events, split_matches):
    """Return True if a match satisfies every residual constraint."""
    if not residual_constraints:
        return True
    for constraint in residual_constraints:
        try:
            result = constraint.check(idxs, constraint_events, split_matches)
        except TypeError:
            result = constraint.check(idxs, constraint_events)
        if not result:
            return False
    return True


def run_opencep_pattern(pattern: Pattern, events, pattern_preprocessing_params=None):
    """Run a single OpenCEP pattern on a list of events and return the matches.

    The global OpenCEP event counter is reset before each run.
    """
    Event.counter = 0
    output = _MemoryOutputStream()
    CEP([pattern], pattern_preprocessing_params=pattern_preprocessing_params).run(
        _MemoryInputStream(events),
        output,
        _OpenCEPDataFormatter(),
    )
    return output.items


@lru_cache(maxsize=256)
def _compile_dsl_variants(pattern_str: str) -> tuple:
    """Parse a pattern and expand it into the variants evaluated by OpenCEP.

    Every STAR yields two star-free variants (one with PLUS, one without the
    element), and every OR that chooses between alternatives of the match is
    split into OR-free variants, so that each variant has a single binding in
    written order for every ``$k``. OpenCEP cannot plan a negation together
    with a Kleene closure, nor negate a group such as ``!(X||Y)``; for such
    variants, the top-level negations are removed and returned so that the
    adapter can check them on the matches (see ``_violates_negations``).

    The returned ASTs are only read, never mutated, so caching them per
    pattern string is safe.

    Returns:
        A tuple of ``(variant_ast, negations)`` pairs.
    """
    ast = parse_pattern(pattern_str)
    variants = []
    for star_free in _expand_star_dsl(ast):
        for variant in _expand_or_dsl(star_free):
            negations = ()
            needs_check = _has_kleene(variant) or _has_group_negation(variant)
            split = _split_top_level_negations(variant) if needs_check else None
            if split is not None:
                variant, negations = split[0], tuple(split[1])
            variants.append((variant, negations))
    return tuple(variants)


def find_occurrences_dsl(
    sequence: List[str],
    pattern_str: str,
    returnAll: bool = False,
    returnSplit: bool = False,
    constraints=None,
    events=None,
):
    """Find the occurrences of a SeQL pattern in a trace using OpenCEP.

    Supported SeQL features:

    - Sequence: ``'A B C'``
    - Alternation: ``'A (B||C)'``
    - Repetition: ``'A+ B'``, and ``'A* B'`` through star expansion
    - Negation: ``'A !B C'`` (B must not appear between A and C)
    - Literal attributes: ``'A[resource="alice"] B'``,
      ``'A[amount>="100"] B'`` (operators ``= != < <= > >=``)
    - Variables: ``'A[x=$1] B[y=$1]'`` means ``B.y == A.x``, and
      ``'A[amount=$1] B[cost>$1+100]'`` means ``B.cost > A.amount + 100``
      (``$k`` is a named variable bound by its first occurrence, which must
      be a plain ``attr=$k``)

    The optional quantifier (``?``) is not supported.

    Args:
        sequence: Ordered list of activity names of the trace.
        pattern_str: SeQL pattern string.
        returnAll: If True, return all non-overlapping matches, selected
            greedily in order of first position; otherwise, return only the
            first match.
        returnSplit: If True, return ``(idxs, split_matches)`` tuples. The
            ``split_matches`` element is always empty for SeQL patterns.
        constraints: Optional list of time, gap or value constraints, applied
            as native OpenCEP conditions where possible and otherwise checked
            on the matches.
        events: Optional list of event dictionaries aligned with
            ``sequence``; their attributes are used to evaluate the attribute
            constraints.

    Returns:
        If ``returnAll`` is False, the sorted positions of the first match
        (an empty list if there is none); otherwise, a list with the
        positions of every non-overlapping match. Positions are zero-based
        indices into ``sequence``.

    Raises:
        NotImplementedError: If the pattern uses the ``?`` quantifier.
        SyntaxError: If the pattern cannot be parsed.
        ValueError: If ``sequence`` and ``events`` are not aligned.
    """
    # 1. Parse and expand the pattern into OR-free, star-free variants. The
    #    result is cached, since detection calls this once per trace with the
    #    same pattern.
    compiled_variants = _compile_dsl_variants(pattern_str)

    # 2. Prepare the event stream once and reuse it for all variants.
    constraint_events = _normalize_events(sequence, events)
    engine_events = _build_engine_events(constraint_events)

    # 3. Run each variant independently and merge the matches. The
    #    split_matches are always empty, because they were derived from the
    #    legacy main.py AST, which is not available for SeQL patterns; callers
    #    should not rely on returnSplit.
    candidate_matches = []
    for expanded_ast, negations in compiled_variants:
        builder = _DSLPatternBuilder()
        pattern_structure = builder.build_root(expanded_ast)

        pattern = Pattern(
            pattern_structure,
            TrueCondition(),
            timedelta(days=3650),
        )

        attr_conditions = _build_dsl_attr_conditions(builder.positive_event_names)
        if attr_conditions is None:
            continue  # A variable is compared before being bound in this variant.
        for cond in attr_conditions:
            pattern.condition.add_atomic_condition(cond)

        residual_constraints = _attach_native_conditions(
            pattern,
            builder.top_level_parts,
            constraints or [],
        )

        preprocessing_params = (
            PatternPreprocessingParameters([
                PatternTransformationRules.TOPMOST_OR_PATTERN,
                PatternTransformationRules.INNER_OR_PATTERN,
            ])
            if _has_or_dsl(expanded_ast) else None
        )

        output_items = run_opencep_pattern(pattern, engine_events, preprocessing_params)
        for match in output_items:
            if negations and _violates_negations(
                match.events, negations, len(expanded_ast.elements), constraint_events
            ):
                continue
            idxs = sorted(
                pos for event in match.events for pos in _match_positions(event)
            )
            if not _check_post_filters(residual_constraints, idxs, constraint_events, []):
                continue
            candidate_matches.append(idxs)
 
    filtered_matches = _dedupe_and_sort(candidate_matches)
    if not filtered_matches:
        return _empty_result(returnSplit) if not returnAll else []
 
    if not returnAll:
        idxs = filtered_matches[0]
        return _pack_result(idxs, [], returnSplit)
 
    results = []
    last_end = -1
    for idxs in filtered_matches:
        if idxs[0] <= last_end:
            continue
        results.append(_pack_result(idxs, [], returnSplit))
        last_end = idxs[-1]
    return results
 