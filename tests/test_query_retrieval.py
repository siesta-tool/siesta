"""
End-to-end retrieval tests for detection queries: does matching over the
events fetched from the pair index give the same answer as matching over
the whole trace?

The pair rows come from the real indexer (``_calculate_pairs_stnm``, skip
till next match, unbounded lookback).  Retrieval, pruning and trace
reconstruction follow ``processors/detection_query.py``, whose Spark column
expressions are modelled here in plain Python:

- a row is fetched when ``(source, target)`` is a responded or auxiliary
  pair, ``(*, target)`` or ``(source, *)`` included;
- when every OR-branch has required (non-``*``) pairs, a trace survives only
  if it has all required pairs of some branch;
- the fetched events, ordered by position, are handed to the CEP adapter.

Negation is where this can go wrong: a forbidden activity is in no responded
pair, so only the auxiliary pairs bring its occurrences (and the occurrences
of the activities around its gap) into the reconstructed trace.
"""
import random

import pytest

pytest.importorskip("pyspark")  # computations.py imports pyspark at module level

from siesta.modules.index.computations import _calculate_pairs_stnm
from siesta.modules.query.CEP_adapter import find_occurrences_dsl
from siesta.modules.query.parse_seql import (
    Quantifier,
    WILDCARD,
    extract_info_pairs,
    extract_responded_pairs,
    extract_siesta_pairs,
)


# -- helpers ----------------------------------------------------------

def index_rows(trace):
    """Pair rows of one trace: (source, target, trace_id, ts_a, ts_b,
    pos_a, pos_b, attrs_a, attrs_b).  Positions double as timestamps."""
    events = [(name, i, i, {}) for i, name in enumerate(trace)]
    rows, _ = _calculate_pairs_stnm(("t", events), None, (10**9, "index"))
    return rows


def fetched_pairs(pattern):
    responded = extract_responded_pairs(pattern)
    keys = {(rp.source.label, rp.target.label) for rp in responded}
    keys |= {(s, t) for s, t, _ in extract_info_pairs(pattern)}
    return keys


def required_pairs(pattern):
    required = {}
    for rp in extract_responded_pairs(pattern):
        if Quantifier.STAR in (rp.source_quantifier, rp.target_quantifier):
            continue
        required.setdefault(rp.branch_id, set()).add((rp.source.label, rp.target.label))
    n_branches = len(extract_siesta_pairs(pattern))
    can_prune = all(required.get(b) for b in range(n_branches))
    return required if can_prune else None


def detect(pattern, trace):
    """Match positions found through the index, or None."""
    keys = fetched_pairs(pattern)

    def wanted(source, target):
        return ((source, target) in keys or (source, WILDCARD) in keys
                or (WILDCARD, target) in keys)

    rows = [r for r in index_rows(trace) if wanted(r[0], r[1])]
    required = required_pairs(pattern)
    if required is not None:
        present = {(r[0], r[1]) for r in rows}
        if not any(req <= present for req in required.values()):
            return None
    events = {}
    for source, target, _, _, _, pos_a, pos_b, _, _ in rows:
        events.setdefault(pos_a, {"name": source, "position": pos_a, "timestamp": pos_a})
        events.setdefault(pos_b, {"name": target, "position": pos_b, "timestamp": pos_b})
    if not events:
        return None
    ordered = [events[p] for p in sorted(events)]
    match = find_occurrences_dsl([e["name"] for e in ordered], pattern, events=ordered)
    return [ordered[i]["position"] for i in match] or None


def full_trace(pattern, trace):
    """Match positions over the whole trace, or None."""
    events = [{"name": name} for name in trace]
    return find_occurrences_dsl(list(trace), pattern, events=events) or None


# -- regression cases -------------------------------------------------

class TestNegationRetrieval:
    """Each case failed before the negation gap's neighbours were anchored."""

    @pytest.mark.parametrize("pattern, trace", [
        # The nearest positive before X is optional: in the match without it,
        # X's real neighbour must anchor it, or X is never fetched.
        ("A B* !X C", "CAXCA"),
        ("A B* !X C", "AXC"),
        # Leading gap whose first successor is optional.
        ("!X A* C D", "XCD"),
        ("!X A* C D", "XYCCD"),
    ])
    def test_forbidden_activity_is_fetched(self, pattern, trace):
        assert full_trace(pattern, trace) is None
        assert detect(pattern, trace) is None

    @pytest.mark.parametrize("pattern, trace", [
        # The only match uses the last A before an X-free stretch; the (A, C)
        # row pairs the first A only.
        ("A !X C", "AYXDAC"),
        ("A !X C D", "AXAXACDY"),
        ("A !X B+ C", "AAXADBC"),
        ("A !X (B||C) D", "DAXABD"),
        ("A !(X||Y) C", "YAXAAAC"),
        ("(A||B) !X C", "BDDDXBYC"),
        # Trailing gap: the last B, with no X after it.
        ("A B !X", "YABYXB"),
    ])
    def test_last_occurrence_before_gap_is_fetched(self, pattern, trace):
        expected = full_trace(pattern, trace)
        assert expected is not None
        assert detect(pattern, trace) == expected


# -- property test ----------------------------------------------------

PATTERNS = [
    "A B C", "A+ B", "A B+ C",
    "A !X C", "A !X C D", "A !X B", "A !X B+ C", "!A B+",
    "A B !X", "A B* !X", "A* !X C", "A B* !X C", "!X A* C D", "!X A B*",
    "A B* !X C*", "A* B* !X C", "!X A* B* C",
    "A !X B !Y C", "A !X B* !Y C",
    "A !(X||Y) C", "(A||B) !X C", "A !X (B||C) D",
    "A !X (B C||D) A", "(A||B C) !X D",
]


@pytest.mark.parametrize("pattern", PATTERNS)
def test_index_retrieval_agrees_with_full_trace(pattern):
    """Whether a trace matches must not depend on reading it through the
    index (random traces over a small alphabet, so activities repeat)."""
    rng = random.Random(pattern)
    for _ in range(300):
        trace = "".join(rng.choice("ABCDXY") for _ in range(rng.randint(2, 8)))
        expected, got = full_trace(pattern, trace), detect(pattern, trace)
        assert (expected is None) == (got is None), (pattern, trace, expected, got)
