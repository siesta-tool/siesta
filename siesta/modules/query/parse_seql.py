"""Parser for SeQL, the pattern language of Siesta queries.

A SeQL pattern is a regular-expression-like expression over activity labels.
This module tokenises and parses a pattern into an AST, expands OR-alternatives
into linear branches, and derives from each branch the ``RespondedPair``
objects (and auxiliary retrieval pairs) that are looked up in the pairs index
before the candidate traces are validated by the CEP engine.

Grammar::

    pattern    ::= or_expr
    or_expr    ::= seq_expr ('||' seq_expr)*
    seq_expr   ::= element+
    element    ::= neg_atom quantifier?
    neg_atom   ::= ('!' | '^') atom | atom      # negation prefix
    quantifier ::= '*' | '+' | '?'
    atom       ::= activity | '(' or_expr ')'
    activity   ::= (LABEL | STRING) ('[' attr_list ']')?
    attr_list  ::= attr (',' attr)*
    attr       ::= LABEL cmp_op attr_value
    cmp_op     ::= '=' | '!=' | '<' | '<=' | '>' | '>='
    attr_value ::= STRING | var_expr
    var_expr   ::= '$' NUMBER (('+' | '-') NUMBER)?

Variables:
    ``$k`` is a named variable. In every OR-branch, its first occurrence on a
    positive activity must be a plain binding ``attr=$k``, which binds ``$k``
    to the ``attr`` value of that event. Every later occurrence
    ``attr2 op $k[+-n]`` compares the ``attr2`` value of the current event
    with the bound value, plus or minus the offset::

        A[x=$1] B[y=$1]       -> B.y == A.x
        A[x=$1] B[y>=$1+5]    -> B.y >= A.x + 5

Pair semantics:
    For each OR-branch (a fully resolved alternative of the pattern), every
    ordered pair (A, B) of positive activities at distinct positions, where A
    can precede B in a valid trace, is emitted. Self-pairs (A -> A) are
    excluded.

Negation:
    A negated element ``!x`` (or ``^x``) marks activity ``x`` as forbidden
    between its two neighbouring positive activities. Negated activities are
    never pair endpoints; instead, they populate the ``forbidden_between`` set
    of the pair formed by those two neighbours::

        a !b c       -> pair (a,c) with forbidden_between={b}
        a !(b||c) d  -> pair (a,d) with forbidden_between={b,c}   # OR is unioned
        a !b c d     -> (a,c): forbidden={b}; (a,d): forbidden={}; (c,d): forbidden={}

    Every match therefore satisfies the forbidden set of each pair: no
    forbidden activity occurs between the selected source and target events.
    ``a !b c d`` admits a ``b`` between ``c`` and ``d``, so ``(a,d)`` carries
    no forbidden set. Leading or trailing negations (``!b a c``, ``a c !b``)
    lie between no two positive activities and appear in no set; they are
    enforced by the CEP engine.

    Attribute constraints are carried by each pair so that the CEP engine can
    validate them against the candidates retrieved from the index.

Example:
    >>> pairs = extract_responded_pairs("a b*(c||d)")
    >>> [(p.source.label, p.target.label) for p in pairs]
    [('a', 'b'), ('a', 'c'), ('b', 'c'), ('a', 'b'), ('a', 'd'), ('b', 'd')]
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional, Tuple, Union


# ═══════════════════════════════════════════════════════════════════════════
# 1.  Attribute-value AST
# ═══════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class StringLiteral:
    """A literal string attribute value, e.g. ``"nick"``."""
    value: str

    def __str__(self) -> str:
        return f'"{self.value}"'


@dataclass(frozen=True)
class VarExpr:
    """A variable reference with an optional arithmetic offset.

    Examples::

        $1          ->  VarExpr(var_id=1)
        $2+5        ->  VarExpr(var_id=2, op='+', offset=5)
        $3-10       ->  VarExpr(var_id=3, op='-', offset=10)

    The parser does not check whether the arithmetic is applicable to the
    attribute type; this is left to the CEP engine.
    """
    var_id: int
    op: Optional[str] = None      # One of '+', '-' or None.
    offset: Optional[int] = None

    def __str__(self) -> str:
        base = f"${self.var_id}"
        if self.op is not None:
            base += f"{self.op}{self.offset}"
        return base


AttrValue = Union[StringLiteral, VarExpr]

# Attribute comparison operators accepted inside ``[…]``.
COMPARISON_OPS: Tuple[str, ...] = ("=", "!=", "<", "<=", ">", ">=")


@dataclass(frozen=True)
class AttrConstraint:
    """A single ``name op value`` constraint inside an activity's ``[…]``."""
    name: str
    value: AttrValue
    op: str = "="          # One of COMPARISON_OPS.

    def is_binding(self) -> bool:
        """Return True if the constraint has the form ``name=$k`` (without offset)."""
        return (
            self.op == "="
            and isinstance(self.value, VarExpr)
            and self.value.op is None
        )

    def __str__(self) -> str:
        return f"{self.name}{self.op}{self.value}"


# ═══════════════════════════════════════════════════════════════════════════
# 2.  Core pattern AST
# ═══════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class ActivityNode:
    """A single activity label, optionally annotated with attribute constraints.

    Examples::

        a
        Submit_Application[resource="nick"]
        Review[user=$1]
        Approve[amount=$2+100]
    """
    label: str
    constraints: Tuple[AttrConstraint, ...] = ()

    def __str__(self) -> str:
        if not self.constraints:
            return self.label
        cs = ", ".join(str(c) for c in self.constraints)
        return f"{self.label}[{cs}]"


class Quantifier(Enum):
    """Repetition quantifier for a pattern element."""
    ONE  = "1"   # Exactly once (no symbol).
    STAR = "*"   # Zero or more.
    PLUS = "+"   # One or more.
    OPT  = "?"   # Zero or one.

    def can_repeat(self) -> bool:
        """Return True if the element may occur more than once."""
        return self in (Quantifier.STAR, Quantifier.PLUS)

    def can_skip(self) -> bool:
        """Return True if the element may be absent."""
        return self in (Quantifier.STAR, Quantifier.OPT)

    def __str__(self) -> str:
        return "" if self == Quantifier.ONE else self.value


@dataclass
class ElementNode:
    """An atom (possibly negated) with an optional repetition quantifier."""
    atom: Union[ActivityNode, SeqNode, OrNode, NegatedNode]
    quantifier: Quantifier = Quantifier.ONE

    def __str__(self) -> str:
        inner = str(self.atom)
        if isinstance(self.atom, (SeqNode, OrNode)):
            inner = f"({inner})"
        return inner + str(self.quantifier)


@dataclass
class SeqNode:
    """A sequence (concatenation) of pattern elements."""
    elements: List[ElementNode]

    def __str__(self) -> str:
        return "".join(str(e) for e in self.elements)


@dataclass
class OrNode:
    """An alternation of sequences, written ``branch || branch``."""
    branches: List[SeqNode]

    def __str__(self) -> str:
        return " || ".join(str(b) for b in self.branches)


@dataclass
class NegatedNode:
    """A negated atom (an activity or an OR-group) introduced by ``!`` or ``^``.

    The activities inside must not appear between the positive activities
    that surround this node in the sequence. When the inner node is an
    ``OrNode``, all of its alternatives are forbidden (the alternatives are
    unioned, not expanded into separate branches).

    Examples::

        !b          -> activity b is forbidden
        ^b          -> equivalent; the caret is an alias for !
        !(b||c)     -> both b and c are forbidden (union)
        !Validate   -> activity Validate is forbidden
    """
    inner: PatternNode      # An ActivityNode or an OrNode of activities.

    def forbidden_activities(self) -> List[ActivityNode]:
        """Return every ``ActivityNode`` contained in this negation.

        OR-alternatives are unioned rather than split into branches:
        ``!(a||b)`` yields ``[a, b]``, both forbidden in the same sequence
        slot.
        """
        return _collect_forbidden(self.inner)

    def __str__(self) -> str:
        inner = str(self.inner)
        if isinstance(self.inner, (SeqNode, OrNode)):
            inner = f"({inner})"
        return f"!{inner}"


def _collect_forbidden(node: PatternNode) -> List[ActivityNode]:
    """Recursively collect all ActivityNodes inside a negated sub-pattern."""
    if isinstance(node, ActivityNode):
        return [node]
    if isinstance(node, OrNode):
        result: List[ActivityNode] = []
        for branch in node.branches:
            result.extend(_collect_forbidden(branch))
        return result
    if isinstance(node, SeqNode):
        result = []
        for elem in node.elements:
            result.extend(_collect_forbidden(elem.atom))
        return result
    return []


PatternNode = Union[ActivityNode, SeqNode, OrNode, NegatedNode]


# ═══════════════════════════════════════════════════════════════════════════
# 3.  Lexer
# ═══════════════════════════════════════════════════════════════════════════

class TT(Enum):
    """Token types."""
    OR       = "OR"
    NOT      = "NOT"      # Negation prefix, ! or ^.
    LABEL    = "LABEL"
    LPAREN   = "LPAREN"
    RPAREN   = "RPAREN"
    LBRACK   = "LBRACK"
    RBRACK   = "RBRACK"
    STAR     = "STAR"
    PLUS     = "PLUS"
    MINUS    = "MINUS"
    OPT      = "OPT"
    EQ       = "EQ"
    NEQ      = "NEQ"      # Attribute inequality, !=.
    LE       = "LE"       # <=
    GE       = "GE"       # >=
    LT       = "LT"       # <
    GT       = "GT"       # >
    COMMA    = "COMMA"
    STRING   = "STRING"
    VAR      = "VAR"
    NUMBER   = "NUMBER"
    EOF      = "EOF"


_RAW_PATTERNS: List[Tuple[TT, str]] = [
    (TT.OR,     r'\|\|'),
    (TT.NEQ,    r'!='),          # Precedes NOT so that '!=' is matched before a lone '!'.
    (TT.LE,     r'<='),          # Two-character comparisons precede '<' and '>'.
    (TT.GE,     r'>='),
    (TT.LT,     r'<'),
    (TT.GT,     r'>'),
    (TT.NOT,    r'[!^]'),
    (TT.STRING, r'"(?:[^"\\]|\\.)*"'),
    (TT.VAR,    r'\$\d+'),
    (TT.LABEL,  r'[A-Za-z_][A-Za-z0-9_:\\]*'),
    (TT.NUMBER, r'\d+'),
    (TT.LPAREN, r'\('),
    (TT.RPAREN, r'\)'),
    (TT.LBRACK, r'\['),
    (TT.RBRACK, r'\]'),
    (TT.STAR,   r'\*'),
    (TT.PLUS,   r'\+'),
    (TT.MINUS,  r'-'),
    (TT.OPT,    r'\?'),
    (TT.EQ,     r'='),
    (TT.COMMA,  r','),
]

_MASTER_RE = re.compile(
    "|".join(
        f"(?P<G{i}>{pat})" for i, (_, pat) in enumerate(_RAW_PATTERNS)
    )
)

_UNESCAPE_RE = re.compile(r'\\(.)')


@dataclass(frozen=True)
class Token:
    """A lexical token with its type, matched text and offset in the pattern."""
    type: TT
    value: str
    pos: int

    def __repr__(self) -> str:
        return f"Token({self.type.value}, {self.value!r}, @{self.pos})"


def tokenize(text: str) -> List[Token]:
    """Convert a SeQL pattern string into a flat list of tokens.

    Whitespace is skipped, and the list is terminated by an ``EOF`` token.

    Args:
        text: Pattern string to tokenise.

    Returns:
        The list of ``Token`` objects in input order.

    Raises:
        SyntaxError: If a character does not match any token pattern.
    """
    tokens: List[Token] = []
    pos = 0
    while pos < len(text):
        if text[pos].isspace():
            pos += 1
            continue
        m = _MASTER_RE.match(text, pos)
        if not m:
            raise SyntaxError(
                f"Unexpected character {text[pos]!r} at position {pos}"
            )
        idx = int(m.lastgroup[1:])   # Group name "G3" maps to index 3.
        tok_type = _RAW_PATTERNS[idx][0]
        tokens.append(Token(tok_type, m.group(), pos))
        pos = m.end()
    tokens.append(Token(TT.EOF, "", pos))
    return tokens


def split_pattern_to_list(pattern: str) -> list:
    """Return every activity occurrence of a pattern, positive and negated, as dictionaries.

    The function only inspects the pattern: it does not resolve OR branches
    or extract pairs. Activities appear in the order in which they are
    written, with their effective quantifier and attribute annotations.

    Args:
        pattern: SeQL pattern string, e.g.
            ``'ACT_A[x="1", y=$1]* ACT_B[y="5"] ACT_C[y=$1+2]'``. Bare
            numeric literals (``x=1``) are not supported by the parser; they
            must be quoted (``x="1"``) or replaced by a variable (``x=$1``).

    Returns:
        A list with one dictionary per activity occurrence, in left-to-right
        pattern order, with the keys:

        - ``label`` (str): The activity name, e.g. ``"ACT_A"``.
        - ``quantifier`` (str or None): ``"*"``, ``"+"``, ``"?"``, or
          ``None`` for exactly once.
        - ``negated`` (bool): True if the activity is preceded by ``!`` or
          ``^``.
        - ``attributes`` (list[dict]): One dictionary per attribute
          constraint, with the keys ``name`` (attribute name), ``op``
          (``"="``, ``"!="``, ``"<"``, ``"<="``, ``">"`` or ``">="``),
          ``kind`` (``"literal"`` or ``"variable"``) and ``value`` (the
          literal value without quotes, or the variable reference as a
          string, e.g. ``"$1"``, ``"$2+5"``, ``"$3-10"``).

    Raises:
        SyntaxError: If the pattern cannot be parsed.

    Example:
        >>> split_pattern_to_list('ACT_A[x="1", y=$1]* ACT_B[y="5"] ACT_C[y=$1+2]')
        [
          {'label': 'ACT_A', 'quantifier': '*', 'negated': False,
           'attributes': [
             {'name': 'x', 'op': '=', 'kind': 'literal',  'value': '1'},
             {'name': 'y', 'op': '=', 'kind': 'variable', 'value': '$1'},
           ]},
          {'label': 'ACT_B', 'quantifier': None, 'negated': False,
           'attributes': [
             {'name': 'y', 'op': '=', 'kind': 'literal', 'value': '5'},
           ]},
          {'label': 'ACT_C', 'quantifier': None, 'negated': False,
           'attributes': [
             {'name': 'y', 'op': '=', 'kind': 'variable', 'value': '$1+2'},
           ]},
        ]
    """
    ast = parse_pattern(pattern)
    results = []
    _collect_activities(ast, negated=False, quantifier=Quantifier.ONE, out=results)
    return results


def _collect_activities(
    node,
    negated: bool,
    quantifier: "Quantifier",
    out: list,
) -> None:
    """Walk the AST recursively and append one dictionary per activity to ``out``."""

    if isinstance(node, ActivityNode):
        q_map = {
            Quantifier.ONE:  None,
            Quantifier.STAR: "*",
            Quantifier.PLUS: "+",
            Quantifier.OPT:  "?",
        }
        attrs = []
        for c in node.constraints:
            if isinstance(c.value, StringLiteral):
                attrs.append({
                    "name":  c.name,
                    "op":    c.op,                   # One of COMPARISON_OPS.
                    "kind":  "literal",
                    "value": c.value.value,          # Quotes are stripped by the parser.
                })
            elif isinstance(c.value, VarExpr):
                raw = f"${c.value.var_id}"
                if c.value.op is not None:
                    raw += f"{c.value.op}{c.value.offset}"
                attrs.append({
                    "name":  c.name,
                    "op":    c.op,                   # One of COMPARISON_OPS.
                    "kind":  "variable",
                    "value": raw,
                })

        out.append({
            "label":      node.label,
            "quantifier": q_map[quantifier],
            "negated":    negated,
            "attributes": attrs,
        })
        return

    if isinstance(node, NegatedNode):
        # Every activity inside is negated. The quantifier has already been
        # propagated by the enclosing ElementNode and is passed on unchanged.
        _collect_activities(node.inner, negated=True, quantifier=quantifier, out=out)
        return

    if isinstance(node, SeqNode):
        for elem in node.elements:
            # Combine the quantifier of the element with the inherited one.
            eff_q = _combine_quantifiers(quantifier, elem.quantifier)
            _collect_activities(elem.atom, negated=negated, quantifier=eff_q, out=out)
        return

    if isinstance(node, OrNode):
        for branch in node.branches:
            _collect_activities(branch, negated=negated, quantifier=quantifier, out=out)
        return


# ═══════════════════════════════════════════════════════════════════════════
# 4.  Parser (recursive descent)
# ═══════════════════════════════════════════════════════════════════════════

class Parser:
    """Recursive-descent parser for the SeQL grammar.

    Operator precedence, from highest to lowest:

    1. Quantifier  (``*``, ``+``, ``?``)
    2. Sequence    (concatenation)
    3. Alternation (``||``)
    """

    def __init__(self, tokens: List[Token]) -> None:
        self._tokens = tokens
        self._pos = 0

    # ── Internal helpers ─────────────────────────────────────────────────

    def _peek(self) -> Token:
        """Return the current token without consuming it."""
        return self._tokens[self._pos]

    def _consume(self, expected: Optional[TT] = None) -> Token:
        """Consume and return the current token, checking its type if ``expected`` is given."""
        tok = self._tokens[self._pos]
        if expected is not None and tok.type != expected:
            raise SyntaxError(
                f"Expected {expected.value!r}, got {tok.type.value!r} "
                f"({tok.value!r}) at position {tok.pos}"
            )
        self._pos += 1
        return tok

    def _at(self, *types: TT) -> bool:
        """Return True if the current token has one of the given types."""
        return self._peek().type in types

    # ── Grammar rules ─────────────────────────────────────────────────────

    def parse(self) -> PatternNode:
        """Parse the complete pattern and return the root AST node."""
        node = self._or_expr()
        self._consume(TT.EOF)
        return node

    # or_expr ::= seq_expr ('||' seq_expr)*
    def _or_expr(self) -> PatternNode:
        branches = [self._seq_expr()]
        while self._at(TT.OR):
            self._consume(TT.OR)
            branches.append(self._seq_expr())
        return branches[0] if len(branches) == 1 else OrNode(branches)

    # seq_expr ::= element+
    def _seq_expr(self) -> SeqNode:
        elements: List[ElementNode] = []
        while not self._at(TT.RPAREN, TT.OR, TT.EOF):
            elements.append(self._element())
        if not elements:
            raise SyntaxError(
                f"Empty sequence at position {self._peek().pos}"
            )
        return SeqNode(elements)

    # element  ::= neg_atom quantifier?
    # neg_atom ::= ('!' | '^') atom | atom
    def _element(self) -> ElementNode:
        negated = False
        if self._at(TT.NOT):
            self._consume(TT.NOT)
            negated = True
        atom = self._atom()
        if negated:
            atom = NegatedNode(inner=atom)
        quant = Quantifier.ONE
        if   self._at(TT.STAR):  self._consume(); quant = Quantifier.STAR
        elif self._at(TT.PLUS):  self._consume(); quant = Quantifier.PLUS
        elif self._at(TT.OPT):   self._consume(); quant = Quantifier.OPT
        return ElementNode(atom=atom, quantifier=quant)

    # atom ::= activity | '(' or_expr ')'
    def _atom(self) -> PatternNode:
        if self._at(TT.LPAREN):
            self._consume(TT.LPAREN)
            inner = self._or_expr()
            self._consume(TT.RPAREN)
            return inner
        return self._activity()

    # activity ::= (LABEL | STRING) ('[' attr_list ']')?
    def _activity(self) -> ActivityNode:
        if self._at(TT.STRING):          # Quoted label.
            tok = self._consume(TT.STRING)
            label = _UNESCAPE_RE.sub(r'\1', tok.value[1:-1])  # Strip the quotes and unescape.
        else:
            label = self._consume(TT.LABEL).value
        constraints: List[AttrConstraint] = []
        if self._at(TT.LBRACK):
            self._consume(TT.LBRACK)
            constraints = self._attr_list()
            self._consume(TT.RBRACK)
        return ActivityNode(label=label, constraints=tuple(constraints))

    # attr_list ::= attr (',' attr)*
    # attr      ::= LABEL cmp_op attr_value
    # cmp_op    ::= '=' | '!=' | '<' | '<=' | '>' | '>='
    _CMP_TOKENS = (TT.EQ, TT.NEQ, TT.LT, TT.LE, TT.GT, TT.GE)

    def _attr_list(self) -> List[AttrConstraint]:
        attrs: List[AttrConstraint] = []
        while True:
            name = self._consume(TT.LABEL).value
            if not self._at(*self._CMP_TOKENS):
                tok = self._peek()
                raise SyntaxError(
                    f"Expected comparison operator "
                    f"({' '.join(COMPARISON_OPS)}), got {tok.type.value!r} "
                    f"({tok.value!r}) at position {tok.pos}"
                )
            op = self._consume().value
            value = self._attr_value()
            attrs.append(AttrConstraint(name=name, value=value, op=op))
            if not self._at(TT.COMMA):
                break
            self._consume(TT.COMMA)
        return attrs

    # attr_value ::= STRING | var_expr
    # var_expr   ::= '$' NUMBER (('+' | '-') NUMBER)?
    def _attr_value(self) -> AttrValue:
        if self._at(TT.STRING):
            tok = self._consume(TT.STRING)
            return StringLiteral(tok.value[1:-1])   # Strip the surrounding quotes.
        if self._at(TT.VAR):
            tok = self._consume(TT.VAR)
            var_id = int(tok.value[1:])
            op: Optional[str] = None
            offset: Optional[int] = None
            # Inside [...], a '+' or '-' after $N is an arithmetic offset, not a quantifier.
            if self._at(TT.PLUS, TT.MINUS):
                op = self._consume().value
                offset = int(self._consume(TT.NUMBER).value)
            return VarExpr(var_id=var_id, op=op, offset=offset)
        raise SyntaxError(
            f"Expected attribute value (string or $var) at position "
            f"{self._peek().pos}"
        )


# ═══════════════════════════════════════════════════════════════════════════
# 5.  Linearisation (OR resolution by Cartesian product)
# ═══════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class BoundActivity:
    """An activity in a fully linearised branch.

    The activity carries its effective quantifier, combined with those of all
    enclosing groups, and a flag that marks it as a negated (forbidden)
    activity.
    """
    activity: ActivityNode
    quantifier: Quantifier
    negated: bool = False          # True for a forbidden-between marker.

    def __repr__(self) -> str:
        prefix = "!" if self.negated else ""
        return f"{prefix}{self.activity}{self.quantifier}"


def _combine_quantifiers(inner: Quantifier, outer: Quantifier) -> Quantifier:
    """Combine the quantifier of an activity with the one inherited from its enclosing element.

    The more permissive quantifier, i.e. the one that admits more
    occurrences, takes precedence::

        STAR > PLUS > OPT > ONE
    """
    order = {
        Quantifier.ONE:  0,
        Quantifier.OPT:  1,
        Quantifier.PLUS: 2,
        Quantifier.STAR: 3,
    }
    return outer if order[outer] > order[inner] else inner


def _linearise(node: PatternNode) -> List[List[BoundActivity]]:
    """Expand the AST into a list of linear sequences, one per OR-branch.

    - ``OrNode``: the union of the sequences of its branches.
    - ``SeqNode``: the Cartesian product of the sequences of its elements.
    - ``ActivityNode``: a single one-element sequence.
    - ``NegatedNode``: a single sequence of activities marked as forbidden;
      an OR inside a negation is unioned, not expanded into branches.

    Args:
        node: Root of the (sub-)AST to expand.

    Returns:
        A list in which each inner list is one fully resolved linear sequence.

    Raises:
        TypeError: If the AST contains an unknown node type.
    """
    if isinstance(node, ActivityNode):
        return [[BoundActivity(node, Quantifier.ONE, negated=False)]]

    if isinstance(node, NegatedNode):
        # Collect all forbidden activities without branching on OR.
        forbidden = node.forbidden_activities()
        return [[BoundActivity(a, Quantifier.ONE, negated=True) for a in forbidden]]

    if isinstance(node, OrNode):
        result: List[List[BoundActivity]] = []
        for branch in node.branches:
            result.extend(_linearise(branch))
        return result

    if isinstance(node, SeqNode):
        sequences: List[List[BoundActivity]] = [[]]
        for elem in node.elements:
            elem_alts = _linearise_element(elem)
            sequences = [
                prefix + suffix
                for prefix in sequences
                for suffix in elem_alts
            ]
        return sequences

    raise TypeError(f"Unknown AST node type: {type(node).__name__}")


def _linearise_element(elem: ElementNode) -> List[List[BoundActivity]]:
    """Linearise an element and propagate its quantifier to every contained activity.

    Negated activities keep their ``negated=True`` flag and also receive the
    quantifier, which the CEP engine may ignore.
    """
    atom_alts = _linearise(elem.atom)
    return [
        [
            BoundActivity(
                activity=ba.activity,
                quantifier=_combine_quantifiers(ba.quantifier, elem.quantifier),
                negated=ba.negated,
            )
            for ba in alt
        ]
        for alt in atom_alts
    ]


# ═══════════════════════════════════════════════════════════════════════════
# 6.  Pair extraction
# ═══════════════════════════════════════════════════════════════════════════

@dataclass
class RespondedPair:
    """A responded-existence pair ``(source -> target)`` derived from a pattern.

    Equality and hashing consider only ``source`` and ``target`` (including
    their attribute constraints); quantifiers, forbidden activities and
    ``branch_id`` are ignored.

    Attributes:
        source: The preceding activity, with its attribute constraints.
        target: The following activity, with its attribute constraints.
        source_quantifier: Effective repetition quantifier of the source in
            its branch.
        target_quantifier: Effective repetition quantifier of the target in
            its branch.
        forbidden_between: Activities that must not appear between the
            selected ``source`` and ``target`` events of a matching trace.
            It is populated by the ``!x`` or ``^x`` elements that lie between
            source and target in the pattern, and only when source and
            target are adjacent positive activities; otherwise it is empty.
            The negations of the pattern are enforced by the CEP engine.
        branch_id: Zero-based index of the OR-branch from which the pair
            originates. Pairs of different branches may share the same
            labels but carry different attribute or negation constraints.

    Example of use with an ``ActivityPairsIndex``::

        candidates = index.get(pair.key, [])
        # candidates: [(trace_id, pos_a, pos_b, attrs_a, attrs_b), ...]
        # The pair and its candidates are passed to the CEP engine, which validates:
        #   - the attribute constraints (source.constraints, target.constraints);
        #   - forbidden_between: no activity in this set may appear at
        #     any position k with pos_a < k < pos_b in the trace.
    """
    source: ActivityNode
    target: ActivityNode
    source_quantifier: Quantifier
    target_quantifier: Quantifier
    forbidden_between: Tuple[ActivityNode, ...]
    branch_id: int

    # ── Convenience accessors ────────────────────────────────────────────

    @property
    def key(self) -> Tuple[str, str]:
        """Return the ``(source, target)`` label key used for index lookups."""
        return (self.source.label, self.target.label)

    def short(self) -> str:
        """Return a compact representation made of the two labels (``ab``, ``ac``, ...)."""
        return f"{self.source.label}{self.target.label}"

    def forbidden_labels(self) -> Tuple[str, ...]:
        """Return the labels of the forbidden-between activities."""
        return tuple(a.label for a in self.forbidden_between)

    def __str__(self) -> str:
        sq = "" if self.source_quantifier == Quantifier.ONE else str(self.source_quantifier)
        tq = "" if self.target_quantifier == Quantifier.ONE else str(self.target_quantifier)
        fb = ""
        if self.forbidden_between:
            labels = ", ".join(a.label for a in self.forbidden_between)
            fb = f"  forbidden={{{labels}}}"
        return (
            f"({self.source}{sq} -> {self.target}{tq})"
            f"  [branch={self.branch_id}]{fb}"
        )

    def __repr__(self) -> str:
        return (
            f"RespondedPair(source={self.source!r}, target={self.target!r}, "
            f"src_q={self.source_quantifier.value}, "
            f"tgt_q={self.target_quantifier.value}, "
            f"forbidden={self.forbidden_labels()}, "
            f"branch={self.branch_id})"
        )

    def __eq__(self, other):
        """Return True if ``other`` is a RespondedPair with the same source and target."""
        return (
            isinstance(other, RespondedPair)
            and self.source == other.source
            and self.target == other.target
        )

    def __hash__(self):
        """Return a hash consistent with ``__eq__``, based on source and target only."""
        return hash((self.source, self.target))

def _pairs_from_sequence(
    seq: List[BoundActivity],
    branch_id: int,
) -> List[RespondedPair]:
    """Generate all ordered responded pairs of distinct positions from one linear sequence.

    Only positive (non-negated) activities can be pair endpoints. For a pair
    of adjacent positive positions ``i < j`` (no positive activity between
    them), every negated ``BoundActivity`` strictly between ``i`` and ``j``
    is added to the ``forbidden_between`` set of the pair; non-adjacent pairs
    receive an empty set.

    Args:
        seq: One linearised branch.
        branch_id: Index of the branch, stored in each pair.

    Returns:
        The pairs in left-to-right positional order.
    """
    pairs: List[RespondedPair] = []
    pos_indices = [k for k, ba in enumerate(seq) if not ba.negated]
    n = len(pos_indices)
    for ii in range(n):
        if seq[pos_indices[ii]].quantifier in (Quantifier.STAR, Quantifier.PLUS) and False:
            dup_pair = seq[pos_indices[ii]]
            pairs.append(
                RespondedPair(
                    source=dup_pair.activity,
                    target=dup_pair.activity,
                    source_quantifier=dup_pair.quantifier,
                    target_quantifier=dup_pair.quantifier,
                    forbidden_between=(),
                    branch_id=branch_id,
                )
            )
        for jj in range(ii + 1, n):
            i, j = pos_indices[ii], pos_indices[jj]
            # A negation constrains only the gap between its two neighbouring
            # positive activities, so only adjacent positive endpoints carry
            # it. For non-adjacent endpoints (e.g. (a,d) in 'a !x c d'), the
            # negation applies to a sub-gap whose bounds are unknown to the
            # pair, and attaching it would reject valid matches.
            forbidden: Tuple[ActivityNode, ...] = tuple(
                seq[k].activity
                for k in range(i + 1, j)
                if seq[k].negated
            ) if jj == ii + 1 else ()
            pairs.append(
                RespondedPair(
                    source=seq[i].activity,
                    target=seq[j].activity,
                    source_quantifier=seq[i].quantifier,
                    target_quantifier=seq[j].quantifier,
                    forbidden_between=forbidden,
                    branch_id=branch_id,
                )
            )
    return pairs


# ═══════════════════════════════════════════════════════════════════════════
# 7.  Public API
# ═══════════════════════════════════════════════════════════════════════════

_COMPACT_RE = re.compile(
    r"""
    (?P<word>[A-Za-z_][A-Za-z0-9_]*)  # existing label (greedy)
    |(?P<sym>[^A-Za-z0-9_])            # any non-label character
    """,
    re.VERBOSE,
)


def expand_compact(pattern: str) -> str:
    """Expand a compact single-character pattern into a space-separated one.

    In compact notation, each alphabetic character is a separate activity, so
    ``"ab*(c||d)"`` is equivalent to ``"a b*(c||d)"``. The notation is
    intended for short examples and tests and must not be used when activity
    labels have more than one character (e.g. ``"Submit_Application"``).

    The expansion operates on the token stream: every LABEL token outside an
    attribute block ``[...]`` is split into single characters separated by
    spaces, and all other tokens, including the contents of attribute blocks,
    are emitted unchanged. Whitespace between tokens is not preserved, except
    where it separates two labels.

    Args:
        pattern: Pattern in compact notation.

    Returns:
        The equivalent pattern with one activity per label.

    Example:
        >>> expand_compact("ab*(c||d)")
        'a b*(c||d)'
        >>> expand_compact("ab[res=$1]c")
        'a b[res=$1]c'
    """
    tokens = tokenize(pattern)
    parts: List[str] = []
    prev_was_label = False
    bracket_depth = 0
    for tok in tokens:
        if tok.type == TT.EOF:
            break
        if tok.type == TT.LBRACK:
            bracket_depth += 1
        elif tok.type == TT.RBRACK:
            bracket_depth = max(bracket_depth - 1, 0)
        if bracket_depth and tok.type != TT.LBRACK:
            # Attribute names and values inside a block are not activities.
            parts.append((" " if prev_was_label and tok.type == TT.LABEL else "") + tok.value)
            prev_was_label = tok.type == TT.LABEL
            continue
        if tok.type == TT.LABEL:
            if prev_was_label:
                # Separate this label from the preceding one.
                for ch in tok.value:
                    parts.append(" " + ch)
            else:
                # Emit the first character, followed by the others separated by spaces.
                chars = list(tok.value)
                parts.append(chars[0])
                for ch in chars[1:]:
                    parts.append(" " + ch)
            prev_was_label = True
        else:
            parts.append(tok.value)
            prev_was_label = False
    return "".join(parts)


def parse_pattern(pattern: str) -> PatternNode:
    """Parse a SeQL pattern string and return the root AST node.

    Args:
        pattern: SeQL pattern such as ``'a b*(c||d)'``.

    Returns:
        The root of the AST: a ``SeqNode`` or an ``OrNode``.

    Raises:
        SyntaxError: On a tokenisation or grammar error, or when a variable
            is used before it is bound (see ``validate_variables``).
    """
    ast = Parser(tokenize(pattern)).parse()
    validate_variables(ast)
    return ast


def validate_variables(ast: PatternNode) -> None:
    """Check that every variable is bound before it is used.

    In each OR-branch, the positive activities are scanned from left to
    right, and the first constraint that mentions ``$k`` must be a plain
    binding ``attr=$k``. Constraints on negated activities neither bind nor
    use variables and are skipped.

    Args:
        ast: Root of the parsed pattern.

    Raises:
        SyntaxError: If, in some branch, ``$k`` first appears in a
            comparison other than a plain ``=`` binding (e.g. ``attr>$k`` or
            ``attr=$k+5``).
    """
    for seq in _linearise(ast):
        bound: set = set()
        for ba in seq:
            if ba.negated:
                continue
            for c in ba.activity.constraints:
                if not isinstance(c.value, VarExpr):
                    continue
                k = c.value.var_id
                if k in bound:
                    continue
                if not c.is_binding():
                    raise SyntaxError(
                        f"Variable ${k} is used in '{ba.activity.label}[{c}]' "
                        f"before it is bound: its first occurrence in every "
                        f"OR-branch must be a plain binding '{c.name}=${k}'"
                    )
                bound.add(k)


def extract_responded_pairs(pattern: str) -> List[RespondedPair]:
    """Parse a pattern and return all of its responded pairs.

    OR-alternatives produce separate branches, and the pairs of all branches
    are concatenated in branch order. The same label pair may appear in
    several branches with different attribute constraints; this is
    intentional, and the pairs must not be deduplicated at this stage.

    Since SeQL supports multi-character labels (e.g. ``Submit_Application``),
    consecutive letters form a single label. Separate activities must be
    delimited by whitespace or by their ``[...]`` attribute blocks:

    ==========================  ============================
    Intent                      Pattern syntax
    ==========================  ============================
    one activity ``ab``         ``ab*(c||d)``
    two activities a and b      ``a b*(c||d)``
    ==========================  ============================

    ``expand_compact`` converts single-character shorthand into this form.

    Args:
        pattern: SeQL pattern, for example::

            'a b*(c||d)'
            'a[resource="nick"] b*c'
            'a[resource=$1] b[resource=$1]*c'
            'a[amount=$1] b[amount=$1+5]*(c||d)'

    Returns:
        The pairs, ordered by branch and, within a branch, by position from
        left to right.

    Raises:
        SyntaxError: If the pattern cannot be parsed.

    Examples:
        >>> pairs = extract_responded_pairs("a b*(c||d)")
        >>> [p.short() for p in pairs]
        ['ab', 'ac', 'bc', 'ab', 'ad', 'bd']

        >>> # Compact single-character shorthand, expanded first:
        >>> pairs = extract_responded_pairs(expand_compact("ab*(c||d)"))
        >>> [p.short() for p in pairs]
        ['ab', 'ac', 'bc', 'ab', 'ad', 'bd']
    """
    ast = parse_pattern(pattern)
    sequences = _linearise(ast)
    result: List[RespondedPair] = []
    for branch_id, seq in enumerate(sequences):
        result.extend(_pairs_from_sequence(seq, branch_id))
    return result

#: Label placeholder in retrieval pairs that stands for any activity.
WILDCARD = "*"


def extract_info_pairs(pattern):
    """Return the auxiliary retrieval pairs of a pattern.

    These pairs fetch the events that the CEP engine needs but that the
    responded pairs do not cover:

    - A self-pair ``(X, X)`` for every activity with attribute constraints,
      a negation or a repeating quantifier (``+`` or ``*``).
    - For every negated activity ``X``: ``(P, X)`` and ``(P, P)`` for every
      positive activity ``P`` that can directly precede it in a match (the
      nearest preceding one and, if that one may be absent, the further
      preceding ones up to and including the first that cannot be absent);
      and ``(X, N)`` for every ``N`` that can directly follow it, when some
      match has no positive activity before it. ``(P, X)`` and ``(X, N)``
      fetch the occurrences of ``X`` inside the gap; ``(P, P)`` fetches the
      last ``P`` before an ``X``-free stretch, which the responded pairs,
      keeping only the first ``P``, can miss.
    - The wildcard pairs ``(*, X)`` and ``(X, *)`` for every positive
      activity ``X`` that can be the only positive activity of a match, i.e.
      when every other positive activity of its branch may be absent (``*``
      or ``?``). ``X`` then belongs to no responded pair of that match, so
      its occurrences can only be fetched through pairs with an arbitrary
      other activity. ``WILDCARD`` (``"*"``) stands for any activity label.

    Args:
        pattern: SeQL pattern string.

    Returns:
        A set of ``(source, target, branch_id)`` tuples.
    """
    ast = parse_pattern(pattern)
    sequences = _linearise(ast)
    attribute_pairs = set()
    for branch_id, seq in enumerate(sequences):
        positive_idx = [k for k, ba in enumerate(seq) if not ba.negated]
        for k in positive_idx:
            others = [seq[j] for j in positive_idx if j != k]
            if all(o.quantifier.can_skip() for o in others):
                label = seq[k].activity.label
                attribute_pairs.add((WILDCARD, label, branch_id))
                attribute_pairs.add((label, WILDCARD, branch_id))

        for idx, boundActivity in enumerate(seq):
            if boundActivity.activity.constraints or boundActivity.negated or boundActivity.quantifier in (Quantifier.PLUS, Quantifier.STAR):
                attribute_pairs.add((boundActivity.activity.label, boundActivity.activity.label, branch_id))
            if boundActivity.negated:
                forbidden = boundActivity.activity.label
                left, left_bounded = _gap_neighbours(seq, range(idx - 1, -1, -1))
                right, _ = _gap_neighbours(seq, range(idx + 1, len(seq)))
                for p in left:
                    # (P, X) fetches the first X after every P; (P, P) fetches
                    # every P, including the last one before an X-free stretch.
                    attribute_pairs.add((p, forbidden, branch_id))
                    attribute_pairs.add((p, p, branch_id))
                if not left_bounded:
                    # In some match no positive activity precedes the gap, so the
                    # forbidden activity is anchored to the activities that can
                    # follow it instead.
                    for n in right:
                        attribute_pairs.add((forbidden, n, branch_id))

    return attribute_pairs


def _gap_neighbours(seq, scan):
    """Return the positive activities that can be immediately adjacent to a negation gap.

    The indices in ``scan`` are visited in order, moving away from the gap,
    and every positive activity is collected up to and including the first
    one that cannot be absent.

    Returns:
        A tuple ``(labels, bounded)``, where ``bounded`` is True if a
        required activity was reached, i.e. every match has a positive
        activity on this side of the gap.
    """
    labels = []
    for k in scan:
        if seq[k].negated:
            continue
        labels.append(seq[k].activity.label)
        if not seq[k].quantifier.can_skip():
            return labels, True
    return labels, False



def extract_siesta_pairs(pattern: str) -> List[List[BoundActivity]]:
    """Parse a pattern and return its linearised OR-branches.

    Despite its name, the function returns sequences of ``BoundActivity``
    objects, one per OR-branch, rather than pairs; the length of the result
    is the number of branches.

    Args:
        pattern: SeQL pattern string.

    Returns:
        One list of ``BoundActivity`` objects per OR-branch.
    """
    ast = parse_pattern(pattern)
    sequences = _linearise(ast)

    return sequences


# ═══════════════════════════════════════════════════════════════════════════
# 8.  ActivityPairsIndex lookup helper
# ═══════════════════════════════════════════════════════════════════════════

TraceId  = str
Position = int
Attrs    = Dict[str, object]

# A single index row for a given (label_a, label_b) key.
IndexRow = Tuple[TraceId, Position, Position, Attrs, Attrs]

# In-memory representation of the complete pairs index.
ActivityPairsIndex = Dict[Tuple[str, str], List[IndexRow]]


@dataclass
class QueryResult:
    """The result of looking up one ``RespondedPair`` in the index.

    ``candidates`` holds all raw index rows of the label pair; attribute
    constraints are checked by the CEP engine.
    """
    pair: RespondedPair
    candidates: List[IndexRow]

    def __repr__(self) -> str:
        return (
            f"QueryResult(pair={self.pair.short()!r}, "
            f"branch={self.pair.branch_id}, "
            f"candidates={len(self.candidates)})"
        )


def query_index(
    pairs: List[RespondedPair],
    index: ActivityPairsIndex,
) -> List[QueryResult]:
    """Look up the index rows of every responded pair by its labels.

    Attribute constraints are not evaluated; the raw ``IndexRow`` candidates
    are returned unchanged for validation by the CEP engine.

    Args:
        pairs: Output of ``extract_responded_pairs``.
        index: Mapping from ``(label_a, label_b)`` to
            ``[(trace_id, pos_a, pos_b, attrs_a, attrs_b), ...]``.

    Returns:
        One ``QueryResult`` per pair, in the same order, with its candidate
        index rows.
    """
    return [
        QueryResult(pair=pair, candidates=index.get(pair.key, []))
        for pair in pairs
    ]



# # ═══════════════════════════════════════════════════════════════════════════
# # 9.  CLI demo
# # ═══════════════════════════════════════════════════════════════════════════

# def _demo() -> None:
#     separator = "─" * 64

#     examples = [
#         # (pattern, description, use_compact)
#         # (
#         #     'abcd[amount=$\"15\"]',
#         #     'example',
#         #     True
#         # ),
#         (
#             'a[amount=$1]b[amount=$1+5]*(c||d)',
#             "Variable with arithmetic offset + OR",
#             False,
#         ),
#         # ── negation examples ─────────────────────────────────────────
#         (
#             'a !b c',
#             "Negation: a -> c with b forbidden between",
#             False,
#         ),
#     ]

#     for raw_pattern, desc, use_compact in examples:
#         expanded = expand_compact(raw_pattern) if use_compact else raw_pattern
#         print(f"\n{separator}")
#         print(f"  Pattern : {raw_pattern}")
#         if use_compact:
#             print(f"  Expanded: {expanded}")
#         print(f"  Desc    : {desc}")
#         print(separator)

#         try:
#             pairs = extract_responded_pairs(expanded)
#         except SyntaxError as exc:
#             print(f"  ERROR: {exc}")
#             continue

#         branch_ids = sorted({p.branch_id for p in pairs})
#         print(f"  Branches: {len(branch_ids)}")

#         for bid in branch_ids:
#             branch_pairs = [p for p in pairs if p.branch_id == bid]
#             shorts = ", ".join(p.short() for p in branch_pairs)
#             print(f"\n  Branch {bid}: {shorts}")
#             for p in branch_pairs:
#                 fb = (
#                     f"  !! forbidden={{{', '.join(p.forbidden_labels())}}}"
#                     if p.forbidden_between else ""
#                 )
#                 src_c = (
#                     f"  src_attrs={list(p.source.constraints)}"
#                     if p.source.constraints else ""
#                 )
#                 tgt_c = (
#                     f"  tgt_attrs={list(p.target.constraints)}"
#                     if p.target.constraints else ""
#                 )
#                 print(
#                     f"    ({p.source.label}{p.source_quantifier}"
#                     f" -> {p.target.label}{p.target_quantifier})"
#                     f"{fb}{src_c}{tgt_c}"
#                 )

#     # ── ActivityPairsIndex query demo ─────────────────────────────────────
#     print(f"\n{separator}")
#     print("  ActivityPairsIndex query demo  ->  pattern: a !b (c||d)")
#     print(separator)

#     sample_index: ActivityPairsIndex = {
#         ("a", "c"): [
#             ("trace1", 0, 3, {}, {}),
#             ("trace2", 0, 2, {}, {}),
#         ],
#         ("a", "d"): [
#             ("trace3", 0, 4, {}, {}),
#         ],
#     }

#     pairs = extract_responded_pairs("a !b (c||d)")
#     results = query_index(pairs, sample_index)

#     for qr in results:
#         fb_note = (
#             f"  [forbidden between: {', '.join(qr.pair.forbidden_labels())}]"
#             if qr.pair.forbidden_between else ""
#         )
#         print(
#             f"  {qr.pair.short()!r:5s}  branch={qr.pair.branch_id}"
#             f"  -> {len(qr.candidates)} candidate(s){fb_note}"
#         )
#         for row in qr.candidates:
#             trace_id, pos_a, pos_b, attrs_a, attrs_b = row
#             print(
#                 f"         trace={trace_id!r}  pos=({pos_a},{pos_b})"
#                 f"  [CEP must verify 'b' absent in ({pos_a},{pos_b})]"
#             )


# if __name__ == "__main__":
#     _demo()