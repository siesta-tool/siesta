"""
Pure-Python unit tests for the CEP adapter: find_occurrences_dsl().

No Spark, no MinIO, no external fixtures.  Feeds synthetic event lists
directly to the adapter and verifies match indices.

NOTE ON INDEX SEMANTICS
-----------------------
``find_occurrences_dsl`` returns the 0-based position of each matched
event in the input ``sequence`` list, for Kleene patterns (+ or *) too:
``A+ B`` on ``[A, A, B]`` returns ``[0, 1, 2]``.  (The adapter stamps each
event with its position; OpenCEP's own event index is a creation counter
that also advances for Kleene aggregates and so drifts from positions.)

Event dict helpers
------------------
  mk_event(name, **attrs)  -> {"name": name, **attrs}
  run(pattern, *events)    -> find_occurrences_dsl result (returnAll=False)
"""
import pytest
from siesta.modules.query.CEP_adapter import find_occurrences_dsl


# -- helpers ----------------------------------------------------------

def mk_event(name: str, **attrs) -> dict:
    return {"name": name, **attrs}


def run(pattern: str, *events: dict, returnAll=False) -> list:
    seq = [e["name"] for e in events]
    return find_occurrences_dsl(seq, pattern, returnAll=returnAll, events=list(events))


# =====================================================================
# 1. Simple sequences
# =====================================================================

class TestSimpleSequence:

    def test_two_event_exact_match(self):
        result = run("A B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_two_event_match_prefix(self):
        result = run("A B", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result == [0, 1]

    def test_two_event_no_match_missing(self):
        result = run("A B", mk_event("B"))
        assert result == []

    def test_two_event_no_match_wrong_order(self):
        result = run("A B", mk_event("B"), mk_event("A"))
        assert result == []

    def test_three_event_exact_match(self):
        result = run("A B C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result == [0, 1, 2]

    def test_three_event_partial_no_match(self):
        result = run("A B C", mk_event("A"), mk_event("C"))
        assert result == []

    def test_three_event_non_consecutive_match(self):
        result = run(
            "A B C",
            mk_event("A"), mk_event("X"), mk_event("B"), mk_event("X"), mk_event("C"),
        )
        assert result == [0, 2, 4]


# =====================================================================
# 2. Kleene* (STAR) -- zero-or-more
#
# OpenCEP KleeneClosure assigns internal index slots to the aggregated
# event itself; this causes the returned indices to skip values relative
# to plain-sequence matches.  The values below are regression guards
# verified against the current engine.
# =====================================================================

class TestKleeneStar:

    def test_star_zero_occurrences(self):
        """A* B with only [B] -> matches B at index 0 (zero-A branch)."""
        result = run("A* B", mk_event("B"))
        assert result == [0]

    def test_star_one_occurrence(self):
        result = run("A* B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_star_two_occurrences(self):
        # Both A events captured
        result = run("A* B", mk_event("A"), mk_event("A"), mk_event("B"))
        assert result == [0, 1, 2]

    def test_star_in_sequence_zero_before_bc(self):
        """A* B C on [B, C] -> zero-A branch: B at 0, C at 1."""
        result = run("A* B C", mk_event("B"), mk_event("C"))
        assert result == [0, 1]

    def test_star_in_sequence_one_before_bc(self):
        result = run("A* B C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result == [0, 1, 2]

    def test_star_prefers_longer_match_first(self):
        """When both branches match, the one with the earliest start wins."""
        # A+ branch: A->0, B->1 (start=0); zero-A branch: B->1 (start=1)
        # Start 0 < 1 so A+ branch is chosen
        result = run("A* B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_star_returnall(self):
        """returnAll with STAR on [A, B, B].
        A+ branch -> [0,1]; then the zero-A branch matches the last B."""
        results = run("A* B", mk_event("A"), mk_event("B"), mk_event("B"), returnAll=True)
        assert results == [[0, 1], [2]]


# =====================================================================
# 3. Kleene+ (PLUS) -- one-or-more
# =====================================================================

class TestKleenePlus:

    def test_plus_zero_no_match(self):
        """A+ B requires at least one A; [B] alone must not match."""
        result = run("A+ B", mk_event("B"))
        assert result == []

    def test_plus_one_match(self):
        result = run("A+ B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_plus_two_match(self):
        result = run("A+ B", mk_event("A"), mk_event("A"), mk_event("B"))
        assert result == [0, 1, 2]

    def test_plus_in_sequence(self):
        result = run("A B+ C", mk_event("A"), mk_event("B"), mk_event("B"), mk_event("C"))
        assert result == [0, 1, 2, 3]


# =====================================================================
# 4. OR alternation
# =====================================================================

class TestOrAlternation:

    def test_or_first_branch(self):
        result = run("(A||B) C", mk_event("A"), mk_event("C"))
        assert result == [0, 1]

    def test_or_second_branch(self):
        result = run("(A||B) C", mk_event("B"), mk_event("C"))
        assert result == [0, 1]

    def test_or_no_match(self):
        result = run("(A||B) C", mk_event("D"), mk_event("C"))
        assert result == []

    def test_or_in_sequence_first_branch(self):
        result = run("A (B||D) C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result == [0, 1, 2]

    def test_or_in_sequence_second_branch(self):
        result = run("A (B||D) C", mk_event("A"), mk_event("D"), mk_event("C"))
        assert result == [0, 1, 2]

    def test_or_in_sequence_no_match(self):
        """Missing the middle element -> no match."""
        result = run("A (B||D) C", mk_event("A"), mk_event("C"))
        assert result == []

    def test_or_three_branches(self):
        result = run("(A||B||C) D", mk_event("C"), mk_event("D"))
        assert result == [0, 1]

    def test_or_both_branches_match_returns_first(self):
        """[A, B, C]: both A->C and B->C match; A->C has lower start index."""
        result = run(
            "(A||B) C",
            mk_event("A"), mk_event("B"), mk_event("C"),
        )
        assert result[0] == 0


# =====================================================================
# 5. Negation
# =====================================================================

class TestNegation:

    def test_negated_event_absent_matches(self):
        """A !X C on [A, C] -- X absent -> match."""
        result = run("A !X C", mk_event("A"), mk_event("C"))
        assert result != []
        assert 0 in result

    def test_negated_event_present_no_match(self):
        """A !X C on [A, X, C] -- X between A and C -> no match."""
        result = run("A !X C", mk_event("A"), mk_event("X"), mk_event("C"))
        assert result == []

    def test_negated_event_different_event_still_matches(self):
        """A !X C on [A, B, C] -- B (not X) is between them -> match."""
        result = run("A !X C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result != []
        assert 0 in result
        assert 2 in result

    def test_negation_at_end_no_match_when_present(self):
        """A B !X on [A, B, X]: X in the window -> no match."""
        result = run("A B !X", mk_event("A"), mk_event("B"), mk_event("X"))
        assert result == []

    def test_negation_at_end_matches_when_absent(self):
        """A B !X on [A, B]: X absent -> match."""
        result = run("A B !X", mk_event("A"), mk_event("B"))
        assert result == [0, 1]


# =====================================================================
# 6. Attribute -- literal string constraints
#
# Multiple constraints on one activity use comma-separated syntax:
#   A[resource="r1",role="clerk"]
# =====================================================================

class TestAttributeLiteral:

    def test_attr_literal_match(self):
        result = run(
            'A[resource="r1"] B',
            mk_event("A", resource="r1"),
            mk_event("B"),
        )
        assert result == [0, 1]

    def test_attr_literal_mismatch_no_match(self):
        result = run(
            'A[resource="r2"] B',
            mk_event("A", resource="r1"),
            mk_event("B"),
        )
        assert result == []

    def test_attr_multiple_constraints_both_satisfied(self):
        # Comma-separated constraints inside a single bracket
        result = run(
            'A[resource="r1",role="clerk"] B',
            mk_event("A", resource="r1", role="clerk"),
            mk_event("B"),
        )
        assert result == [0, 1]

    def test_attr_multiple_constraints_one_fails(self):
        result = run(
            'A[resource="r1",role="analyst"] B',
            mk_event("A", resource="r1", role="clerk"),
            mk_event("B"),
        )
        assert result == []

    def test_attr_on_target(self):
        result = run(
            'A B[role="analyst"]',
            mk_event("A"),
            mk_event("B", role="analyst"),
        )
        assert result == [0, 1]

    def test_attr_on_target_mismatch(self):
        result = run(
            'A B[role="clerk"]',
            mk_event("A"),
            mk_event("B", role="analyst"),
        )
        assert result == []

    def test_attr_on_both_events(self):
        result = run(
            'A[resource="r1"] B[role="analyst"]',
            mk_event("A", resource="r1"),
            mk_event("B", role="analyst"),
        )
        assert result == [0, 1]

    def test_attr_absent_key_no_match(self):
        """Attribute key not present in event dict -> get() returns None -> mismatch."""
        result = run(
            'A[resource="r1"] B',
            mk_event("A"),
            mk_event("B"),
        )
        assert result == []


# =====================================================================
# 7. Attribute -- variable cross-event references
# =====================================================================

class TestAttributeVarRef:

    def test_var_ref_equal_values_match(self):
        result = run(
            'A[resource=$1] B[resource=$1]',
            mk_event("A", resource="r1"),
            mk_event("B", resource="r1"),
        )
        assert result == [0, 1]

    def test_var_ref_different_values_no_match(self):
        result = run(
            'A[resource=$1] B[resource=$1]',
            mk_event("A", resource="r1"),
            mk_event("B", resource="r2"),
        )
        assert result == []

    def test_var_ref_with_positive_offset_match(self):
        """A[cost=$1] B[cost=$1+5]: B's cost must equal A's cost + 5."""
        result = run(
            'A[cost=$1] B[cost=$1+5]',
            mk_event("A", cost="5"),
            mk_event("B", cost="10"),
        )
        assert result == [0, 1]

    def test_var_ref_with_positive_offset_mismatch(self):
        result = run(
            'A[cost=$1] B[cost=$1+5]',
            mk_event("A", cost="5"),
            mk_event("B", cost="7"),
        )
        assert result == []

    def test_var_ref_three_events_chain(self):
        result = run(
            'A[resource=$1] B[resource=$1] C',
            mk_event("A", resource="r1"),
            mk_event("B", resource="r1"),
            mk_event("C"),
        )
        assert result == [0, 1, 2]

    def test_var_ref_three_events_chain_mismatch(self):
        result = run(
            'A[resource=$1] B[resource=$1] C',
            mk_event("A", resource="r1"),
            mk_event("B", resource="r2"),
            mk_event("C"),
        )
        assert result == []


# =====================================================================
# 7b. Named variables and comparison operators
# =====================================================================

class TestNamedVariables:

    def test_cross_attribute_binding_match(self):
        """A[x=$1] B[y=$1]: B.y must equal A.x (not A.y)."""
        result = run(
            'A[x=$1] B[y=$1]',
            mk_event("A", x="v", y="other"),
            mk_event("B", y="v"),
        )
        assert result == [0, 1]

    def test_cross_attribute_binding_mismatch(self):
        result = run(
            'A[x=$1] B[y=$1]',
            mk_event("A", x="v", y="w"),
            mk_event("B", y="w"),
        )
        assert result == []

    def test_variable_number_is_arbitrary(self):
        """$7 is just a name: it does not refer to the 7th activity."""
        result = run(
            'A B[x=$7] C[x=$7]',
            mk_event("A", x="other"),
            mk_event("B", x="v"),
            mk_event("C", x="v"),
        )
        assert result == [0, 1, 2]

    def test_binding_is_not_first_activity(self):
        result = run(
            'A B[r=$1] C[r=$1]',
            mk_event("A", r="r1"),
            mk_event("B", r="r2"),
            mk_event("C", r="r1"),
        )
        assert result == []

    def test_two_variables(self):
        result = run(
            'A[x=$1, y=$2] B[x=$2, y=$1]',
            mk_event("A", x="p", y="q"),
            mk_event("B", x="q", y="p"),
        )
        assert result == [0, 1]

    def test_same_event_binding_and_use(self):
        result = run('A[x=$1, y=$1]', mk_event("A", x="v", y="v"))
        assert result == [0]
        assert run('A[x=$1, y=$1]', mk_event("A", x="v", y="w")) == []

    def test_neq_variable(self):
        events = (mk_event("A", nurse="n1"), mk_event("B", nurse="n2"))
        assert run('A[nurse=$1] B[nurse!=$1]', *events) == [0, 1]
        events = (mk_event("A", nurse="n1"), mk_event("B", nurse="n1"))
        assert run('A[nurse=$1] B[nurse!=$1]', *events) == []

    @pytest.mark.parametrize("op,b_value,expected", [
        (">",  "11", True), (">",  "10", False),
        (">=", "10", True), (">=", "9",  False),
        ("<",  "9",  True), ("<",  "10", False),
        ("<=", "10", True), ("<=", "11", False),
    ])
    def test_ordering_against_variable(self, op, b_value, expected):
        result = run(
            f'A[amount=$1] B[amount{op}$1]',
            mk_event("A", amount="10"),
            mk_event("B", amount=b_value),
        )
        assert (result == [0, 1]) is expected

    def test_ordering_is_numeric_not_lexicographic(self):
        """'9' < '10' numerically even though '9' > '10' as strings."""
        result = run(
            'A[amount=$1] B[amount>$1]',
            mk_event("A", amount="9"),
            mk_event("B", amount="10"),
        )
        assert result == [0, 1]

    def test_ordering_with_offset(self):
        events = (mk_event("A", cost="5"), mk_event("B", cost="12"))
        assert run('A[cost=$1] B[cost>=$1+7]', *events) == [0, 1]
        assert run('A[cost=$1] B[cost>$1+7]', *events) == []
        assert run('A[cost=$1] B[cost<=$1-7]', *events) == []

    @pytest.mark.parametrize("pattern,expected", [
        ('A[amount>"100"] B', []),
        ('A[amount>="100"] B', [0, 1]),
        ('A[amount<"1000"] B', [0, 1]),
        ('A[amount!="100"] B', []),
    ])
    def test_ordering_against_literal(self, pattern, expected):
        result = run(pattern, mk_event("A", amount="100"), mk_event("B"))
        assert result == expected

    def test_ordering_non_numeric_is_lexicographic(self):
        result = run(
            'A[day=$1] B[day>$1]',
            mk_event("A", day="2024-01-05"),
            mk_event("B", day="2024-02-01"),
        )
        assert result == [0, 1]

    def test_missing_attribute_never_satisfies(self):
        assert run('A[x=$1] B[x!=$1]', mk_event("A", x="v"), mk_event("B")) == []
        assert run('A[x=$1] B[x=$1]', mk_event("A"), mk_event("B")) == []

    def test_binding_per_or_branch(self):
        """Each OR alternative binds $1 on its own activity."""
        pattern = '(A[r=$1] || B[s=$1]) C[t=$1]'
        assert run(pattern, mk_event("B", s="v"), mk_event("C", t="v")) == [0, 1]
        assert run(pattern, mk_event("A", r="v"), mk_event("C", t="v")) == [0, 1]
        assert run(pattern, mk_event("B", s="v"), mk_event("C", t="w")) == []

    def test_star_omitted_binding_moves_to_next_occurrence(self):
        """With B* absent, C's 'x=$1' binds and D is compared against it."""
        pattern = 'A B[x=$1]* C[x=$1] D[x=$1]'
        events = (mk_event("A"), mk_event("C", x="v"), mk_event("D", x="v"))
        assert run(pattern, *events) == [0, 1, 2]

    def test_variable_use_inside_kleene_all_iterations(self):
        """A[x=$1] B[x=$1]+ C: every B in the closure must carry A's x."""
        ok = run('A[x=$1] B[x=$1]+ C',
                 mk_event("A", x="1"), mk_event("B", x="1"), mk_event("C"))
        assert ok != []
        bad = run('A[x=$1] B[x=$1]+ C',
                  mk_event("A", x="1"), mk_event("B", x="2"), mk_event("C"))
        assert bad == []

    def test_variable_bound_inside_kleene(self):
        """Binding inside a '+' takes the closure's first iteration."""
        ok = run('A[x=$1]+ B[x=$1]', mk_event("A", x="2"), mk_event("B", x="2"))
        assert ok != []
        bad = run('A[x=$1]+ B[x=$1]', mk_event("A", x="1"), mk_event("B", x="2"))
        assert bad == []

    def test_nested_sequence_in_or_with_negation(self):
        """T (!R L D || D): the chosen alternative is spliced into the sequence."""
        pattern = 'T (!R L D || D)'
        assert run(pattern, mk_event("T"), mk_event("L"), mk_event("D")) == [0, 1, 2]
        assert run(pattern, mk_event("T"), mk_event("R"), mk_event("L"),
                   mk_event("D")) == [0, 3]

    def test_star_omitted_binding_with_comparison_no_match(self):
        """With B* absent, C would compare $1 before binding it: no match."""
        pattern = 'A B[x=$1]* C[x>$1]'
        events = (mk_event("A"), mk_event("C", x="5"))
        assert run(pattern, *events) == []


# =====================================================================
# 8. Attributes inside OR branches
# =====================================================================

class TestAttributeInOrBranch:

    def test_first_branch_attr_match(self):
        result = run(
            '(A[resource="r1"]||B) C',
            mk_event("A", resource="r1"),
            mk_event("C"),
        )
        assert result == [0, 1]

    def test_first_branch_attr_mismatch_no_second_b_no_match(self):
        """A has wrong resource; no B present either -> no match."""
        result = run(
            '(A[resource="r2"]||B) C',
            mk_event("A", resource="r1"),
            mk_event("C"),
        )
        assert result == []

    def test_second_branch_no_attr_match(self):
        result = run(
            '(A[resource="r2"]||B) C',
            mk_event("B"),
            mk_event("C"),
        )
        assert result == [0, 1]

    def test_both_branches_can_match(self):
        """[A(r1), B, C]: both A->C and B->C match; first-by-start wins."""
        result = run(
            '(A[resource="r1"]||B) C',
            mk_event("A", resource="r1"),
            mk_event("B"),
            mk_event("C"),
        )
        assert result != []
        assert 0 in result


# =====================================================================
# 9. STAR with attribute constraints
# =====================================================================

class TestStarWithAttribute:

    def test_star_with_attr_zero_branch_no_attr_check(self):
        """A[resource="r1"]* B on [B] -- zero-A branch ignores resource."""
        result = run(
            'A[resource="r1"]* B',
            mk_event("B"),
        )
        assert result == [0]

    def test_star_with_attr_plus_branch_attr_match(self):
        result = run(
            'A[resource="r1"]* B',
            mk_event("A", resource="r1"),
            mk_event("B"),
        )
        assert result == [0, 1]

    def test_star_with_attr_plus_branch_attr_mismatch_falls_to_zero_branch(self):
        """[A(r2), B]: A+ branch fails (r2 != r1); zero-A branch matches B at index 1."""
        result = run(
            'A[resource="r1"]* B',
            mk_event("A", resource="r2"),
            mk_event("B"),
        )
        assert result == [1]

    def test_star_with_attr_multiple_a(self):
        """[A(r1), A(r1), B]: A+ branch matches all three."""
        result = run(
            'A[resource="r1"]* B',
            mk_event("A", resource="r1"),
            mk_event("A", resource="r1"),
            mk_event("B"),
        )
        assert result == [0, 1, 2]


# =====================================================================
# 10. returnAll -- multiple non-overlapping matches
# =====================================================================

class TestReturnAll:

    def test_two_non_overlapping_matches(self):
        """A B on [A, B, A, B] -> [[0,1], [2,3]]."""
        results = run(
            "A B",
            mk_event("A"), mk_event("B"), mk_event("A"), mk_event("B"),
            returnAll=True,
        )
        assert [0, 1] in results
        assert [2, 3] in results

    def test_no_overlap_enforced(self):
        """Second match must start strictly after the end of the first."""
        results = run(
            "A B",
            mk_event("A"), mk_event("B"), mk_event("B"),
            returnAll=True,
        )
        assert len(results) == 1

    def test_return_all_or_pattern(self):
        """(A||B) C on [A, C, B, C] -> two matches."""
        results = run(
            "(A||B) C",
            mk_event("A"), mk_event("C"), mk_event("B"), mk_event("C"),
            returnAll=True,
        )
        assert any(r[0] == 0 for r in results)
        assert any(r[0] == 2 for r in results)

    def test_return_all_star_match(self):
        """A* B on [A, B, B]: [0,1], then the non-overlapping [2]."""
        results = run(
            "A* B",
            mk_event("A"), mk_event("B"), mk_event("B"),
            returnAll=True,
        )
        assert results == [[0, 1], [2]]


# =====================================================================
# 11. Combined -- STAR + negation; OR+STAR unsupported
# =====================================================================

class TestCombined:

    def test_star_with_or_unsupported(self):
        """(A||B)* C -- OR nested inside STAR is not supported by the
        OpenCEP tree planner and must raise an Exception."""
        with pytest.raises(Exception):
            run("(A||B)* C", mk_event("C"))

    def test_negation_after_star_matches(self):
        """A* !X B on [A, B]: X absent -> match."""
        result = run("A* !X B", mk_event("A"), mk_event("B"))
        assert result != []

    def test_negation_after_star_blocked(self):
        """A* !X B on [A, X, B]: validates STAR + negation does not crash."""
        result = run("A* !X B", mk_event("A"), mk_event("X"), mk_event("B"))
        assert isinstance(result, list)


# =====================================================================
# 12. Negation together with Kleene+ (checked by the adapter)
# =====================================================================

class TestNegationWithKleene:

    @pytest.mark.parametrize("names,expected", [
        (["B"], [0]),
        (["B", "B"], [0]),            # first match: earliest start, then end
        (["A", "B"], []),            # A before B -> forbidden
        (["A", "B", "B"], []),
        (["B", "A"], [0]),           # A only after B -> allowed
        (["C", "B"], [1]),
    ])
    def test_leading_negation_before_plus(self, names, expected):
        """!A B+ : no A anywhere before the B's."""
        assert run("!A B+", *[mk_event(n) for n in names]) == expected

    @pytest.mark.parametrize("names,expected", [
        (["T", "L", "D"], [0, 1, 2]),
        (["T", "R", "L", "D"], []),          # R between T and L
        (["T", "L", "R", "D"], [0, 1, 3]),   # R after L: not between T and L
        (["R", "T", "L", "D"], [1, 2, 3]),   # R before T: outside the gap
    ])
    def test_inner_negation_before_plus(self, names, expected):
        assert run("T !R L+ D", *[mk_event(n) for n in names]) == expected

    def test_trailing_negation_after_plus(self):
        assert run("T L+ !R", mk_event("T"), mk_event("L"), mk_event("R")) == []
        assert run("T L+ !R", mk_event("T"), mk_event("L")) == [0, 1]

    def test_negated_or_union_before_plus(self):
        """!(X||Y) forbids both X and Y."""
        assert run("T !(X||Y) L+", mk_event("T"), mk_event("Y"), mk_event("L")) == []
        assert run("T !(X||Y) L+", mk_event("T"), mk_event("Z"), mk_event("L")) == [0, 2]

    def test_negation_with_plus_and_variables(self):
        """Paper Query 6, first alternative."""
        pattern = 'Triage[nurse=$1] (!Readmission Lab_Order[nurse=$1]+ Discharge || Discharge)'
        ok = run(pattern, mk_event("Triage", nurse="n1"),
                 mk_event("Lab_Order", nurse="n1"), mk_event("Discharge"))
        assert ok == [0, 1, 2]
        readmitted = run(pattern, mk_event("Triage", nurse="n1"), mk_event("Readmission"),
                         mk_event("Lab_Order", nurse="n1"), mk_event("Discharge"))
        assert readmitted == [0, 3]   # falls back to the "|| Discharge" alternative

    def test_star_negation_blocked_in_both_variants(self):
        """A* !X B on [A, X, B]: X lies before B in both star variants."""
        assert run("A* !X B", mk_event("A"), mk_event("X"), mk_event("B")) == []


# =====================================================================
# 13. Forbidden-set metadata is implied by every CEP match
# =====================================================================

class TestForbiddenSetsHoldOnMatches:
    """
    For sequence patterns without repetition or alternation, the i-th matched
    position belongs to the i-th positive activity.  Every pair's
    forbidden_between set must then hold on the match: no forbidden label
    strictly between the selected source and target events.
    """

    @pytest.mark.parametrize("pattern", [
        "A !X C D",
        "A !X C !Y D",
        "A !(X||Y) C D",
        "A C !X D",
        "!X A C D !Y",
    ])
    def test_every_match_satisfies_pair_forbidden_sets(self, pattern):
        import random
        from siesta.modules.query.parse_seql import extract_responded_pairs
        pairs = extract_responded_pairs(pattern)
        positives = [a for a in pattern.replace("(", " ").replace(")", " ").split()
                     if not a.startswith("!") and "||" not in a]
        rng = random.Random(0)
        checked = 0
        for _ in range(300):
            names = [rng.choice("ACDXY") for _ in range(rng.randint(3, 8))]
            for match in run(pattern, *[mk_event(n) for n in names], returnAll=True):
                assert [names[k] for k in match] == positives
                pos = dict(zip(range(len(positives)), match))
                for p in pairs:
                    i = positives.index(p.source.label)
                    j = positives.index(p.target.label)
                    between = names[pos[i] + 1:pos[j]]
                    assert not set(p.forbidden_labels()) & set(between), (pattern, names, match, p)
                checked += 1
        assert checked > 0


class TestGroupNegation:
    """!(X||Y) forbids every activity of the group (union), without Kleene too."""

    def test_negated_or_blocks_either_label(self):
        assert run("A !(X||Y) C", mk_event("A"), mk_event("Y"), mk_event("C")) == []
        assert run("A !(X||Y) C", mk_event("A"), mk_event("X"), mk_event("C")) == []

    def test_negated_or_allows_other_labels(self):
        assert run("A !(X||Y) C", mk_event("A"), mk_event("Z"), mk_event("C")) == [0, 2]

    def test_negated_or_only_in_its_gap(self):
        result = run("A !(X||Y) C D", mk_event("A"), mk_event("C"), mk_event("Y"), mk_event("D"))
        assert result == [0, 1, 3]
