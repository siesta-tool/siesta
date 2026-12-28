"""Declare constraints checked on generated traces.

The templates and their names are those of the mining module. Unary templates take an activity
``a`` and a number ``n``; binary templates take ``a`` (source) and ``b`` (target).
"""
from typing import Callable, Iterable


def _response(t, a, b):
    last_a = max((i for i, x in enumerate(t) if x == a), default=-1)
    return last_a < 0 or b in t[last_a + 1:]


def _precedence(t, a, b):
    if b not in t:
        return True
    return a in t[:t.index(b)]


def _alternate_response(t, a, b):
    pending = False
    for x in t:
        if x == a:
            if pending:
                return False
            pending = True
        elif x == b:
            pending = False
    return not pending


def _alternate_precedence(t, a, b):
    allowed = False
    for x in t:
        if x == b:
            if not allowed:
                return False
            allowed = False
        if x == a:
            allowed = True
    return True


def _chain_response(t, a, b):
    return all(i + 1 < len(t) and t[i + 1] == b for i, x in enumerate(t) if x == a)


def _chain_precedence(t, a, b):
    return all(i > 0 and t[i - 1] == a for i, x in enumerate(t) if x == b)


def _not_succession(t, a, b):
    return a not in t or b not in t[t.index(a) + 1:]


def _not_chain_succession(t, a, b):
    return not any(x == a and y == b for x, y in zip(t, t[1:]))


_UNARY = {
    "init": lambda t, a, n: bool(t) and t[0] == a,
    "end": lambda t, a, n: bool(t) and t[-1] == a,
    "existence": lambda t, a, n: t.count(a) >= n,
    "absence": lambda t, a, n: t.count(a) < n,
    "exactly": lambda t, a, n: t.count(a) == n,
}

_BINARY = {
    "responded_existence": lambda t, a, b: a not in t or b in t,
    "response": _response,
    "precedence": _precedence,
    "succession": lambda t, a, b: _response(t, a, b) and _precedence(t, a, b),
    "alternate_response": _alternate_response,
    "alternate_precedence": _alternate_precedence,
    "chain_response": _chain_response,
    "chain_precedence": _chain_precedence,
    "chain_succession": lambda t, a, b: _chain_response(t, a, b) and _chain_precedence(t, a, b),
    "coexistence": lambda t, a, b: (a in t) == (b in t),
    "not_coexistence": lambda t, a, b: not (a in t and b in t),
    "choice": lambda t, a, b: a in t or b in t,
    "exclusive_choice": lambda t, a, b: (a in t) != (b in t),
    "not_succession": _not_succession,
    "not_chain_succession": _not_chain_succession,
}


def checker(constraints: Iterable) -> Callable[[tuple], bool]:
    """Return a function that tells whether a trace satisfies all constraints.

    Args:
        constraints: ``DeclareConstraint`` objects (or objects with ``template``, ``source``,
            ``target`` and ``n``).
    """
    checks = []
    for c in constraints:
        if c.template in _UNARY:
            checks.append((_UNARY[c.template], c.source, c.n))
        else:
            checks.append((_BINARY[c.template], c.source, c.target))
    if not checks:
        return lambda trace: True
    return lambda trace: all(check(trace, x, y) for check, x, y in checks)


def activities_of(constraints: Iterable) -> set[str]:
    """Return the activities named by constraints."""
    return {a for c in constraints for a in (c.source, c.target) if a is not None}
