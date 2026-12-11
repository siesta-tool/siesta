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
from condition.CompositeCondition import AndCondition
from condition.Condition import BinaryCondition, SimpleCondition, TrueCondition, Variable
from condition.KCCondition import KCValueCondition
from stream.Stream import InputStream, OutputStream
from transformation.PatternPreprocessingParameters import PatternPreprocessingParameters
from transformation.PatternTransformationRules import PatternTransformationRules

from siesta.modules.query.parse_seql import (
    ActivityNode, AttrConstraint, ElementNode, NegatedNode,
    OrNode, Quantifier, SeqNode, StringLiteral, VarExpr, parse_pattern,
)


class _OpenCEPEventTypeClassifier(EventTypeClassifier):
    def get_event_type(self, event_payload):
        return event_payload["name"]


class _OpenCEPDataFormatter(DataFormatter):
    def __init__(self):
        super().__init__(_OpenCEPEventTypeClassifier())

    def parse_event(self, raw_data):
        return dict(raw_data)

    def get_event_timestamp(self, event_payload):
        return event_payload["ts"]


class _MemoryInputStream(InputStream):
    def __init__(self, items):
        super().__init__()
        for item in items:
            self._stream.put(item)
        self.close()

    def add_item(self, item):
        self._stream.put(item)


class _MemoryOutputStream(OutputStream):
    def __init__(self):
        super().__init__()
        self.items = []

    def add_item(self, item):
        self.items.append(item)
        self._stream.put(item)


class _PatternBuilder:
    def __init__(self):
        self._counter = 0
        self.top_level_parts = []

    def _next_name(self):
        name = f"e{self._counter}"
        self._counter += 1
        return name

    def build(self, node):
        if isinstance(node, Lit):
            return PrimitiveEventStructure(node.v, self._next_name())
        if isinstance(node, Concat):
            return SeqOperator(*(self.build(part) for part in node.parts))
        if isinstance(node, Alt):
            return OrOperator(self.build(node.left), self.build(node.right))
        if isinstance(node, Plus):
            return KleeneClosureOperator(self.build(node.node), min_size=1)
        if isinstance(node, Not):
            return NegationOperator(self.build(node.node))
        if isinstance(node, Star):
            raise NotImplementedError("OpenCEP adapter does not support '*' expressions")
        raise TypeError(f"Unsupported AST node: {type(node).__name__}")

    def build_root(self, node):
        if isinstance(node, Concat):
            args = []
            self.top_level_parts = []
            for part in node.parts:
                built = self.build(part)
                args.append(built)
                if not isinstance(part, Not):
                    self.top_level_parts.append(built)
            return SeqOperator(*args)
        built = self.build(node)
        self.top_level_parts = [] if isinstance(node, Not) else [built]
        return built


class _DSLPatternBuilder:
    """
    Converts a parse_seql DSL AST into an OpenCEP PatternStructure.
 
    Mirrors _PatternBuilder but operates on parse_seql AST node types
    (ActivityNode, SeqNode, OrNode, NegatedNode, ElementNode) rather than
    the simpler main.py types (Lit, Concat, Alt, Not, Plus, Star).
 
    After calling build_root(), `positive_event_names` holds the ordered
    list of (ActivityNode, assigned_opencep_name, or_path) for every
    non-negated activity, which is used to build attribute conditions.
    `or_path` is a tuple of (id(OrNode), branch_index) choices on the way
    from the root to the activity; two events can belong to the same match
    only if they agree on every OrNode they share (see _or_compatible).
    """

    def __init__(self):
        self._counter = 0
        self.top_level_parts: List[PatternStructure] = []
        # (ActivityNode, opencep_name, or_path) for each positive (non-negated)
        # event, in left-to-right written order - used for $k resolution.
        self.positive_event_names: List[tuple] = []
        self._or_path: List[tuple] = []
 
    def _next_name(self) -> str:
        name = f"e{self._counter}"
        self._counter += 1
        return name
 
    def _build_element(self, elem: ElementNode) -> PatternStructure:
        """Wrap the atom's PatternStructure in a Kleene closure when needed."""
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
        return built  # Quantifier.ONE - pass through unchanged
 
    def _build_node(self, node, inside_negation: bool) -> PatternStructure:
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
            # OrOperator is binary; chain multiple branches left-to-right.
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
            # Activities inside a negation are forbidden markers; they must not
            # be recorded in positive_event_names or used for conditions.
            return NegationOperator(self._build_node(node.inner, inside_negation=True))
 
        raise TypeError(f"Unsupported parse_seql AST node: {type(node).__name__}")
 
    def build_root(self, ast) -> PatternStructure:
        """
        Build the root PatternStructure and populate top_level_parts.
 
        top_level_parts mirrors the logic of _PatternBuilder.build_root:
        it contains only the non-negated, top-level elements of a SeqNode
        so that gap/time constraints can reference them by index.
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
    """
    Expand every STAR quantifier into two star-free alternatives:
    one branch replaces ``x*`` with ``x+`` and the other omits ``x``.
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
    """Return *value* as a float, or None if it is not numeric."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _compare_attr(own, op: str, ref, arith: str | None = None, offset=0) -> bool:
    """
    Evaluate ``own op ref[+-offset]`` for a DSL attribute constraint.

    - A missing attribute (None) on either side never satisfies a constraint.
    - With an arithmetic offset, both sides must be numeric.
    - Equality (= / !=) holds if the raw values are equal or if both are
      numeric and numerically equal ("10" = "10.0").
    - Ordering (< <= > >=) is numeric when both sides are numeric and
      lexicographic on the string forms otherwise (e.g. ISO timestamps).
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
    """
    Build an OpenCEP Variable getter for *attr*.

    For an event inside a Kleene closure OpenCEP binds the list of the
    iterations' payloads; the getter then returns the list of values.
    """
    def get(payload, a=attr):
        if isinstance(payload, list):
            return [p.get(a) for p in payload]
        return payload.get(a)
    return get


def _compare_with_iterations(own, op: str, ref, arith=None, offset=0) -> bool:
    """
    _compare_attr lifted to Kleene closures: a binding inside a repeated
    element takes its first iteration, and a use inside one must hold for
    every iteration.
    """
    if isinstance(ref, list):
        if not ref:
            return False
        ref = ref[0]
    if isinstance(own, list):
        return bool(own) and all(_compare_attr(o, op, ref, arith, offset) for o in own)
    return _compare_attr(own, op, ref, arith, offset)


def _or_compatible(path_a: tuple, path_b: tuple) -> bool:
    """True iff two events never sit in different alternatives of one OrNode."""
    chosen = dict(path_a)
    return all(chosen.get(or_id, branch) == branch for or_id, branch in path_b)


def _find_binding(positive_event_names: list, own_idx: int, constraint_idx: int, var_id: int):
    """
    Locate the occurrence that binds ``$var_id`` for the given constraint.

    The binding occurrence is the first constraint mentioning ``$var_id``,
    in written order, on a positive event that can co-occur with the
    constraint's own event (same OR alternatives).

    Returns
    -------
    ("self", None)            the constraint itself is that first occurrence
    ("bound", (name, attr))   the OpenCEP event name and attribute bound to $k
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
    return ("self", None)  # unreachable: own constraint is always scanned


def _expand_or_dsl(node):
    """
    Split every OR that chooses between alternatives of the match into
    separate OR-free variants, e.g. ``(A||B) C`` -> ``A C`` and ``B C``.

    This mirrors OpenCEP's own TOPMOST_OR / INNER_OR splitting, but doing it
    up front lets each variant resolve ``$k`` bindings in written order
    within a single alternative.  ORs that are not choices of the match are
    kept: inside a negation (``!(X||Y)`` forbids both) and inside a
    repeated element (``(A||B)+`` may mix alternatives across iterations).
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
                # into its parent: SEQ(a, SEQ(b, c)) == SEQ(a, b, c).  OpenCEP
                # requires a flat top-level sequence (e.g. for negation).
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

    return [node]  # ActivityNode, NegatedNode


def _build_dsl_attr_conditions(positive_event_names: list) -> List | None:
    """
    Convert DSL attribute constraints into native OpenCEP conditions.

    StringLiteral constraints  ->  SimpleCondition (unary, per-event check):
                                  event.attr op "literal".
    VarExpr constraints        ->  BinaryCondition between this event and the
                                  event that binds the variable:
                                  event.attr op (binder.bound_attr [+-] n).

    ``$k`` is a named variable.  Its first occurrence (in written order, among
    events of the same OR alternatives) must be a plain ``attr=$k`` binding,
    which produces no condition; every later occurrence is compared against
    the bound value.  ``A[x=$1] B[y=$1]`` therefore means ``B.y == A.x``.

    Returns None when the pattern variant is unsatisfiable: a variable is
    compared before any binding (possible after '*' expansion removes the
    binding activity).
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
                    continue  # this occurrence binds the variable
                return None   # compared before being bound -> no match possible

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

def _has_alt(node):
    if isinstance(node, Alt):
        return True
    if isinstance(node, Concat):
        return any(_has_alt(part) for part in node.parts)
    if isinstance(node, (Plus, Star, Not)):
        return _has_alt(node.node)
    return False


def _normalize_events(sequence: List[str], events=None):
    base_ts = datetime(2024, 1, 1)
    normalized = []

    if events is None:
        events = [{"name": name} for name in sequence]
    if len(sequence) != len(events):
        raise ValueError("sequence and events must have the same length")

    for i, (name, event) in enumerate(zip(sequence, events)):
        current = dict(event)
        current.setdefault("name", name)
        if current["name"] != name:
            raise ValueError("sequence and events names do not match")
        normalized.append(current)
    return normalized


def _coerce_engine_timestamp(timestamp, fallback_index: int):
    if timestamp is None:
        return datetime(2024, 1, 1) + timedelta(seconds=fallback_index)
    if isinstance(timestamp, datetime):
        return timestamp
    if isinstance(timestamp, (int, float)):
        return datetime(2024, 1, 1) + timedelta(seconds=float(timestamp))
    raise TypeError(f"Unsupported timestamp type for OpenCEP adapter: {type(timestamp).__name__}")


# Payload key carrying an event's 0-based position in the input sequence.
# OpenCEP's own Event index is a global creation counter that also advances
# for the aggregated events of Kleene closures, so it drifts from the
# position as soon as a pattern contains '+'.
_POS_KEY = "__siesta_position"


def _build_engine_events(events):
    engine_events = []
    for i, event in enumerate(events):
        current = dict(event)
        current["ts"] = _coerce_engine_timestamp(current.get("ts"), i)
        current[_POS_KEY] = i
        engine_events.append(current)
    return engine_events


def _match_positions(event) -> List[int]:
    """Input-sequence positions of a (possibly aggregated) matched event."""
    return [e.payload[_POS_KEY] for e in _flatten_match_events([event])]


def _has_kleene(node) -> bool:
    """True if a positive part of the AST repeats ('+' or '*')."""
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
    """
    True if a top-level negation of the sequence covers a group such as
    ``!(X||Y)``.  OpenCEP cannot negate an OR, and would read a negated
    sequence ``!(X Y)`` as "no X followed by Y"; SeQL forbids every activity
    of the group (the union F), so the adapter checks these itself.
    """
    return isinstance(node, SeqNode) and any(
        isinstance(e.atom, NegatedNode) and not isinstance(e.atom.inner, ActivityNode)
        for e in node.elements
    )


def _split_top_level_negations(variant):
    """
    Separate the top-level negations of a sequence variant from its positive
    elements, for patterns OpenCEP cannot plan natively (negation together
    with a Kleene closure).

    Returns (positive_variant, negations) or None, where each negation is
    (number_of_positive_elements_before_it, forbidden_labels).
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
    """
    Check the stripped negations of _split_top_level_negations on a match of
    the positive variant.  A negation between positive elements i and i+1
    forbids its labels strictly between them; a leading one forbids them
    before the first positive element, a trailing one after the last.

    OpenCEP reports one entry per top-level element of a sequence (an
    aggregated event for a Kleene closure); ordered by position, the entries
    line up with the positive elements.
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
    flattened = []
    for event in events:
        if isinstance(event, AggregatedEvent):
            flattened.extend(_flatten_match_events(event.primitive_events))
        else:
            flattened.append(event)
    return flattened


def _pack_result(idxs: List[int], split_matches: List[List[int]], return_split: bool):
    return (idxs, split_matches) if return_split else idxs


def _empty_result(return_split: bool):
    return ([], []) if return_split else []


def _dedupe_and_sort(matches):
    unique = {tuple(match) for match in matches}
    return [list(match) for match in sorted(unique, key=lambda item: (item[0], item[-1], item))]


@dataclass(frozen=True)
class TimeConstraint:
    start_index: int
    end_index: int
    min_delta: timedelta | int | float | None = None
    max_delta: timedelta | int | float | None = None

    def _to_timedelta(self, value):
        if value is None or isinstance(value, timedelta):
            return value
        return timedelta(seconds=float(value))

    def check(self, idxs, events):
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
        return _build_time_condition(self, top_level_parts)


@dataclass(frozen=True)
class EventValueConstraint:
    index: int
    attr: str
    relation_op: callable
    value: object

    def check(self, idxs, events):
        if self.index >= len(idxs):
            return False
        return self.relation_op(events[idxs[self.index]][self.attr], self.value)

    def to_opencep_condition(self, top_level_parts):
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
    terms: tuple[tuple[int, str], ...]
    relation_op: callable

    def check(self, idxs, events):
        values = []
        for index, attr in self.terms:
            if index >= len(idxs):
                return False
            values.append(events[idxs[index]][attr])
        return self.relation_op(*values)

    def to_opencep_condition(self, top_level_parts):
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
    index: int
    attr: str
    relation_op: callable
    value: object

    def check(self, idxs, events, split_matches=None):
        if split_matches is None or self.index >= len(split_matches):
            return False
        group = split_matches[self.index]
        if not group:
            return False
        return all(self.relation_op(events[i][self.attr], self.value) for i in group)

    def to_opencep_condition(self, top_level_parts):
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
    if isinstance(part, PrimitiveEventStructure):
        return part.name
    if isinstance(part, KleeneClosureOperator) and isinstance(part.arg, PrimitiveEventStructure):
        return part.arg.name
    return None


def _build_gap_condition(gap_constraint, top_level_parts):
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
    conditions = []
    native_constraints, residual_constraints = _split_constraints(constraints)
    for constraint in native_constraints:
        if hasattr(constraint, "start_index") and hasattr(constraint, "end_index") and hasattr(constraint, "min_gap"):
            condition = _build_gap_condition(constraint, top_level_parts)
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
    if not residual_constraints:
        return True
    for constraint in residual_constraints:
        if hasattr(constraint, "start_index") and hasattr(constraint, "end_index") and hasattr(constraint, "min_gap"):
            if not _check_gap_constraints(split_matches, [constraint]):
                return False
            continue
        try:
            result = constraint.check(idxs, constraint_events, split_matches)
        except TypeError:
            result = constraint.check(idxs, constraint_events)
        if not result:
            return False
    return True


def parse_query(expr: str):
    return Parser(tokenize(expr)).parse()


def translate_query_to_pattern(expr: str):
    ast = parse_query(expr)
    builder = _PatternBuilder()
    pattern = Pattern(
        builder.build_root(ast),
        TrueCondition(),
        timedelta(days=3650),
    )
    return ast, pattern, builder.top_level_parts


def _build_preprocessing_params(ast):
    if not _has_alt(ast):
        return None
    return PatternPreprocessingParameters([
        PatternTransformationRules.TOPMOST_OR_PATTERN,
        PatternTransformationRules.INNER_OR_PATTERN,
    ])


def run_opencep_pattern(pattern: Pattern, events, pattern_preprocessing_params=None):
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
    """
    Parse *pattern_str* and expand it into the variants OpenCEP evaluates.

    Every STAR becomes two star-free variants (one with PLUS, one omitting
    the element), and every OR that chooses between alternatives of the
    match is split into OR-free variants, so each variant has a single,
    written-order binding for every $k.  OpenCEP cannot plan negation
    together with a Kleene closure, nor negate a group such as !(X||Y); for
    such variants the top-level negations are stripped and returned for the
    adapter to check on the matches (see _violates_negations).

    Returns a tuple of (variant_ast, negations).  The ASTs are only read
    afterwards, never mutated, so caching them per pattern string is safe.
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
    """
    Adapter from the parse_seql DSL pattern language into an OpenCEP run.
 
    Accepted DSL features
    ---------------------
    - Sequence:      'A B C'
    - Alternation:   'A (B||C)'
    - Plus:          'A+ B'
    - Negation:      'A !B C'   (B must not appear between A and C)
    - Literal attrs: 'A[resource="alice"] B', 'A[amount>="100"] B'
                     (operators = != < <= > >=)
    - Variables:     'A[x=$1] B[y=$1]'          -> B.y == A.x
                     'A[amount=$1] B[cost>$1+100]' -> B.cost > A.amount + 100
                     ($k is a named variable bound by its first occurrence,
                     which must be a plain 'attr=$k')
 
    Not supported (raises NotImplementedError, matching find_occurrences_opencep):
    - Optional ('?') quantifier
 
    Parameters
    ----------
    sequence     : ordered list of event-type names for the trace
    pattern_str  : parse_seql DSL pattern string
    returnAll    : if True, return all non-overlapping matches; else first only
    returnSplit  : if True, return (idxs, split_matches) tuples
                   (split_matches are [] for DSL paths - no main.py AST)
    constraints  : optional list of TimeConstraint / GapConstraint objects
    events       : optional list of event dicts (must align with sequence)
    """
    # 1. Parse and expand the pattern into OR-free, star-free variants
    #    (cached: detection calls this once per trace with the same pattern).
    compiled_variants = _compile_dsl_variants(pattern_str)

    # 2. Prepare the event stream once and reuse it across the expanded queries.
    constraint_events = _normalize_events(sequence, events)
    engine_events = _build_engine_events(constraint_events)

    # 3. Run each expanded query independently and merge the matches.
    #    split_matches are passed as [] because _extract_split_matches requires
    #    a main.py AST (not available here).  Callers should not rely on
    #    returnSplit when using find_occurrences_dsl.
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
            continue  # variable compared before binding in this variant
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
 