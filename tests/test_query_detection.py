"""
Integration tests for ``process_detection_query``.

Requires MinIO at localhost:9000. The ``query_preprocessed`` fixture
(defined in conftest.py) indexes datasets/test.csv once per session
before these tests run.

Dataset (test.csv)
------------------
  trace_1 : A(resource=r1,role=clerk)    -> B(resource=r2,role=analyst)
                                         -> C(resource=r3,role=system)
  trace_2 : A(resource=r1,role=clerk)    -> C(resource=r3,role=system)
  trace_3 : B(resource=r2,role=analyst)  -> C(resource=r3,role=system)
                                         -> D(resource=r4,role=manager)
  trace_4 : A(resource=r1,role=clerk)    -> D(resource=r4,role=manager)

Helpers
-------
  _query(pattern, metadata, support_threshold=0.0) -> dict
      Run process_detection_query and return its response.

  _total(response) -> int
      Return the number of detected traces.

  _trace_ids(response) -> set[str]
      Return the identifiers of the detected traces.
"""
import socket
import pytest

from siesta.modules.querying.processors.detection_query import process_detection_query


# ── Helpers ──────────────────────────────────────────────────────────

def _query(pattern: str, metadata, support_threshold: float = 0.0) -> dict:
    """Run a detection query, assert that it succeeds, and return its response."""
    config = {"query": {"pattern": pattern}, "support_threshold": support_threshold}
    response = process_detection_query(config, metadata)
    assert response["code"] == 200
    return response


def _total(response: dict) -> int:
    """Return the number of detected traces."""
    return response["total"]


def _trace_ids(response: dict) -> set:
    """Return the identifiers of the detected traces."""
    return {d["trace_id"] for d in response["detected"]}


# ── Skip condition ───────────────────────────────────────────────────

def _minio_reachable(host="localhost", port=9000, timeout=2):
    """Return whether a TCP connection to MinIO can be established."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ConnectionRefusedError):
        return False


pytestmark = pytest.mark.skipif(
    not _minio_reachable(),
    reason="MinIO is not running at localhost:9000",
)


# ══════════════════════════════════════════════════════════════════════
# Simple sequence patterns
# ══════════════════════════════════════════════════════════════════════

class TestSimpleSequences:

    def test_ab_matches_only_trace1(self, query_preprocessed):
        """A B: only trace_1 contains A followed by B."""
        md = query_preprocessed["metadata"]
        result = _query("A B", md)
        assert _total(result) == 1
        assert "trace_1" in _trace_ids(result)

    def test_ac_matches_trace1_and_trace2(self, query_preprocessed):
        """A C: trace_1 (A->B->C) and trace_2 (A->C) both contain A before C."""
        md = query_preprocessed["metadata"]
        result = _query("A C", md)
        assert _total(result) == 2
        assert {"trace_1", "trace_2"} == _trace_ids(result)

    def test_ad_matches_only_trace4(self, query_preprocessed):
        """A D: only trace_4 contains both A and D, with A before D."""
        md = query_preprocessed["metadata"]
        result = _query("A D", md)
        assert _total(result) == 1
        assert "trace_4" in _trace_ids(result)

    def test_bd_matches_only_trace3(self, query_preprocessed):
        """B D: only trace_3 contains B before D."""
        md = query_preprocessed["metadata"]
        result = _query("B D", md)
        assert _total(result) == 1
        assert "trace_3" in _trace_ids(result)

    def test_xe_no_match(self, query_preprocessed):
        """X E: neither X nor E occurs in the log, so no trace matches."""
        md = query_preprocessed["metadata"]
        result = _query("X E", md)
        assert _total(result) == 0


# ══════════════════════════════════════════════════════════════════════
# OR branches
# ══════════════════════════════════════════════════════════════════════

class TestOrBranches:

    def test_or_ab_c_three_matches(self, query_preprocessed):
        """(A||B) C: trace_1 and trace_2 match through A->C, trace_3 through B->C."""
        md = query_preprocessed["metadata"]
        result = _query("(A||B) C", md)
        assert _total(result) == 3
        assert {"trace_1", "trace_2", "trace_3"} == _trace_ids(result)

    def test_or_ac_d_two_matches(self, query_preprocessed):
        """(A||C) D: trace_3 matches through C->D and trace_4 through A->D."""
        md = query_preprocessed["metadata"]
        result = _query("(A||C) D", md)
        assert _total(result) == 2
        assert {"trace_3", "trace_4"} == _trace_ids(result)

    def test_or_no_match(self, query_preprocessed):
        """(X||Y) C: neither X nor Y occurs in the log, so no trace matches."""
        md = query_preprocessed["metadata"]
        result = _query("(X||Y) C", md)
        assert _total(result) == 0


# ══════════════════════════════════════════════════════════════════════
# Kleene plus (one or more occurrences)
# ══════════════════════════════════════════════════════════════════════

class TestKleenePlus:

    def test_plus_bc_matches_trace1_and_trace3(self, query_preprocessed):
        """B+ C: a single B before C suffices, so trace_1 (B at position 1, C at
        position 2) and trace_3 (B at position 0, C at position 1) match."""
        md = query_preprocessed["metadata"]
        result = _query("B+ C", md)
        assert _total(result) == 2
        assert {"trace_1", "trace_3"} == _trace_ids(result)

    def test_plus_requires_at_least_one(self, query_preprocessed):
        """A+ C: at least one A must precede C.

        trace_1 and trace_2 contain A before C; trace_3 and trace_4 do not.
        The expected result equals that of the plain pattern 'A C'."""
        md = query_preprocessed["metadata"]
        result = _query("A+ C", md)
        assert _total(result) == 2
        assert {"trace_1", "trace_2"} == _trace_ids(result)


# ══════════════════════════════════════════════════════════════════════
# Kleene star (zero or more occurrences)
# ══════════════════════════════════════════════════════════════════════

class TestKleeneStar:

    def test_star_ab_matches_trace1(self, query_preprocessed):
        """A* B: the pairs index contains (A, B) only for trace_1, and the branch
        without A requires a (B, B) pair, which no other trace contains.
        The expected result is therefore trace_1 alone, matched through the A+ branch."""
        md = query_preprocessed["metadata"]
        result = _query("A* B", md)
        assert _total(result) >= 1
        assert "trace_1" in _trace_ids(result)

    def test_star_ac_contains_trace1_and_trace2(self, query_preprocessed):
        """A* C: the A+ branch retrieves the traces that have an (A, C) pair.

        trace_1 and trace_2 qualify; trace_3 contains C but no pair involving A."""
        md = query_preprocessed["metadata"]
        result = _query("A* C", md)
        assert _total(result) >= 2
        ids = _trace_ids(result)
        assert "trace_1" in ids
        assert "trace_2" in ids


# ══════════════════════════════════════════════════════════════════════
# Attribute constraints with string literals
# ══════════════════════════════════════════════════════════════════════

class TestAttributeLiteral:

    def test_attr_ab_resource_r1_matches_trace1(self, query_preprocessed):
        """A[resource="r1"] B: the A event of trace_1 has resource r1."""
        md = query_preprocessed["metadata"]
        result = _query('A[resource="r1"] B', md)
        assert _total(result) == 1
        assert "trace_1" in _trace_ids(result)

    def test_attr_ac_resource_r1_matches_trace1_and_trace2(self, query_preprocessed):
        """A[resource="r1"] C: trace_1 and trace_2 both contain A with resource r1 before C."""
        md = query_preprocessed["metadata"]
        result = _query('A[resource="r1"] C', md)
        assert _total(result) == 2
        assert {"trace_1", "trace_2"} == _trace_ids(result)

    def test_attr_ac_resource_r2_no_match(self, query_preprocessed):
        """A[resource="r2"] C: no A event has resource r2, since every A event has r1."""
        md = query_preprocessed["metadata"]
        result = _query('A[resource="r2"] C', md)
        assert _total(result) == 0

    def test_attr_ab_role_clerk_matches_trace1(self, query_preprocessed):
        """A[role="clerk"] B: A has the role clerk, so trace_1 matches."""
        md = query_preprocessed["metadata"]
        result = _query('A[role="clerk"] B', md)
        assert _total(result) == 1
        assert "trace_1" in _trace_ids(result)

    def test_attr_wrong_role_no_match(self, query_preprocessed):
        """A[role="manager"] B: no A event has the role manager."""
        md = query_preprocessed["metadata"]
        result = _query('A[role="manager"] B', md)
        assert _total(result) == 0


# ══════════════════════════════════════════════════════════════════════
# Attribute constraints within OR branches
# ══════════════════════════════════════════════════════════════════════

class TestAttributeInOrBranch:

    def test_or_with_attrs_three_traces(self, query_preprocessed):
        """(A[resource="r1"]||B[resource="r2"]) C: the union of both branches matches.

        Branch 0 (A with r1 before C) matches trace_1 and trace_2.
        Branch 1 (B with r2 before C) matches trace_1 and trace_3.
        The union is trace_1, trace_2 and trace_3."""
        md = query_preprocessed["metadata"]
        result = _query('(A[resource="r1"]||B[resource="r2"]) C', md)
        assert _total(result) == 3
        assert {"trace_1", "trace_2", "trace_3"} == _trace_ids(result)

    def test_or_with_matching_and_failing_attrs(self, query_preprocessed):
        """(A[resource="r2"]||B[resource="r2"]) C: only the B branch can match.

        A never has resource r2, whereas B does, so only trace_1 and trace_3
        match, both through B->C."""
        md = query_preprocessed["metadata"]
        result = _query('(A[resource="r2"]||B[resource="r2"]) C', md)
        assert _total(result) == 2
        assert {"trace_1", "trace_3"} == _trace_ids(result)

    def test_or_all_attr_fail_no_match(self, query_preprocessed):
        """(A[resource="r9"]||B[resource="r9"]) C: no event has resource r9."""
        md = query_preprocessed["metadata"]
        result = _query('(A[resource="r9"]||B[resource="r9"]) C', md)
        assert _total(result) == 0


# ══════════════════════════════════════════════════════════════════════
# Support: fraction of the four traces that match
# ══════════════════════════════════════════════════════════════════════

class TestSupport:

    @pytest.mark.parametrize("pattern,expected", [
        ("A B", 0.25),
        ("A C", 0.5),
        ("A B C", 0.25),        # Three matched events within one trace count as one trace.
        ("(A||B) C", 0.75),
        ("X E", 0.0),
    ])
    def test_support_is_fraction_of_traces(self, query_preprocessed, pattern, expected):
        """The support is the fraction of all traces that match, reported identically for each detected trace."""
        response = _query(pattern, query_preprocessed["metadata"])
        assert response["support"] == pytest.approx(expected)
        assert all(d["support"] == response["support"] for d in response["detected"])

    @pytest.mark.parametrize("threshold,total", [(0.4, 2), (0.5, 2), (0.6, 0)])
    def test_threshold_applies_to_pattern_support(self, query_preprocessed, threshold, total):
        """A C has support 0.5, so it is returned for every threshold up to and including 0.5."""
        response = _query("A C", query_preprocessed["metadata"], support_threshold=threshold)
        assert _total(response) == total
        assert response["support"] == pytest.approx(0.5)
