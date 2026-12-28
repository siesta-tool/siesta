"""
End-to-end retrieval tests for detection queries. They verify that matching over
the events retrieved from the pair index yields the same result as matching over
the whole trace.

The pair rows are produced by the indexer itself (``_calculate_pairs_stnm``, with
skip-till-next-match semantics and an unbounded lookback). Retrieval, pruning and
trace reconstruction follow ``processors/detection_query.py``; its Spark column
expressions are reproduced here in plain Python:

- a row is fetched when ``(source, target)`` is a responded or auxiliary pair,
  including the wildcard forms ``(*, target)`` and ``(source, *)``;
- when every OR-branch has required (non-``*``) pairs, a trace is retained only
  if it contains all required pairs of at least one branch;
- the fetched events, ordered by position, are passed to the CEP adapter.

Negation is the case most prone to retrieval errors: a forbidden activity belongs
to no responded pair, so only the auxiliary pairs bring its occurrences, and those
of the activities surrounding its gap, into the reconstructed trace.

Requires pyspark to be importable, but neither a Spark session nor MinIO.
"""
import random

import pytest

pytest.importorskip("pyspark")  # The computations module imports pyspark at import time.

from siesta.modules.indexing.computations import _calculate_pairs_stnm
from siesta.modules.querying.CEP_adapter import find_occurrences_dsl
from siesta.modules.querying.parse_seql import (
    Quantifier,
    WILDCARD,
    extract_info_pairs,
    extract_responded_pairs,
    extract_siesta_pairs,
)


# -- Helpers ----------------------------------------------------------

def index_rows(trace):
    """Return the pair rows of one trace as produced by the indexer.

    Each row has the form (source, target, trace_id, ts_a, ts_b, pos_a, pos_b,
    attrs_a, attrs_b). Event positions are also used as timestamps.
    """
    events = [(name, i, i, {}) for i, name in enumerate(trace)]
    rows, _ = _calculate_pairs_stnm(("t", events), None, (10**9, "index"))
    return rows


def fetched_pairs(pattern):
    """Return the (source, target) keys of the responded and auxiliary pairs of a pattern."""
    responded = extract_responded_pairs(pattern)
    keys = {(rp.source.label, rp.target.label) for rp in responded}
    keys |= {(s, t) for s, t, _ in extract_info_pairs(pattern)}
    return keys


def required_pairs(pattern):
    """Return the required pairs of each OR-branch, or None if traces cannot be pruned.

    Pairs with a starred endpoint are optional and therefore not required. Pruning
    is possible only when every branch has at least one required pair.
    """
    required = {}
    for rp in extract_responded_pairs(pattern):
        if Quantifier.STAR in (rp.source_quantifier, rp.target_quantifier):
            continue
        required.setdefault(rp.branch_id, set()).add((rp.source.label, rp.target.label))
    n_branches = len(extract_siesta_pairs(pattern))
    can_prune = all(required.get(b) for b in range(n_branches))
    return required if can_prune else None


def detect(pattern, trace):
    """Return the match positions found over the events retrieved from the index, or None."""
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
    """Return the match positions found over the whole trace, or None."""
    events = [{"name": name} for name in trace]
    return find_occurrences_dsl(list(trace), pattern, events=events) or None


# -- Regression cases -------------------------------------------------

class TestNegationRetrieval:
    """Regression cases that failed before the neighbours of a negation gap were anchored."""

    @pytest.mark.parametrize("pattern, trace", [
        # The nearest positive activity before X is optional. In a match that
        # omits it, X must be anchored by its actual neighbour; otherwise X is
        # never fetched.
        ("A B* !X C", "CAXCA"),
        ("A B* !X C", "AXC"),
        # A leading negation gap whose first successor is optional.
        ("!X A* C D", "XCD"),
        ("!X A* C D", "XYCCD"),
    ])
    def test_forbidden_activity_is_fetched(self, pattern, trace):
        """The forbidden activity is retrieved, so the index-based match also rejects the trace."""
        assert full_trace(pattern, trace) is None
        assert detect(pattern, trace) is None

    @pytest.mark.parametrize("pattern, trace", [
        # The only match uses the last A before a stretch without X, whereas the
        # (A, C) row pairs only the first A.
        ("A !X C", "AYXDAC"),
        ("A !X C D", "AXAXACDY"),
        ("A !X B+ C", "AAXADBC"),
        ("A !X (B||C) D", "DAXABD"),
        ("A !(X||Y) C", "YAXAAAC"),
        ("(A||B) !X C", "BDDDXBYC"),
        # A trailing negation gap: the match uses the last B, which no X follows.
        ("A B !X", "YABYXB"),
    ])
    def test_last_occurrence_before_gap_is_fetched(self, pattern, trace):
        """The last occurrence before the negation gap is retrieved, so both matches coincide."""
        expected = full_trace(pattern, trace)
        assert expected is not None
        assert detect(pattern, trace) == expected


# -- Property-based test ----------------------------------------------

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
    """Whether a trace matches does not depend on whether it is read through the index.

    The random traces are drawn from a small alphabet so that activities repeat.
    """
    rng = random.Random(pattern)
    for _ in range(300):
        trace = "".join(rng.choice("ABCDXY") for _ in range(rng.randint(2, 8)))
        expected, got = full_trace(pattern, trace), detect(pattern, trace)
        assert (expected is None) == (got is None), (pattern, trace, expected, got)
