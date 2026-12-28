"""Unit tests for the CEP adapter function find_occurrences_dsl().

The tests run in pure Python and require neither Spark nor MinIO. Synthetic event lists are
passed directly to the adapter, and the returned match indices are verified.

Index semantics:
    ``find_occurrences_dsl`` returns the 0-based position of each matched event in the input
    ``sequence`` list, including for Kleene patterns (+ or *): ``A+ B`` on ``[A, A, B]``
    returns ``[0, 1, 2]``. The adapter stamps each event with its position, because the
    event index of OpenCEP is a creation counter that also advances for Kleene aggregates
    and therefore diverges from the positions.

Helpers:
    mk_event(name, **attrs): Returns the event dictionary {"name": name, **attrs}.
    run(pattern, *events): Returns the result of find_occurrences_dsl (returnAll=False).
"""
import pytest
from siesta.modules.querying.CEP_adapter import find_occurrences_dsl


# -- Helpers ----------------------------------------------------------

def mk_event(name: str, **attrs) -> dict:
    """Return an event dictionary with the given activity name and attributes."""
    return {"name": name, **attrs}


def run(pattern: str, *events: dict, returnAll=False) -> list:
    """Match the pattern against the events and return the matched positions."""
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

    def test_equal_timestamps_keep_position_order(self):
        """Logs with dates only give many events the same timestamp; the
        order of a sequence must still follow positions."""
        same_day = 1115766000.0
        assert run("A B", mk_event("B", ts=same_day), mk_event("A", ts=same_day)) == []
        assert run("A B", mk_event("A", ts=same_day), mk_event("B", ts=same_day)) == [0, 1]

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
# 2. Kleene* (STAR): zero or more occurrences
#
# The expected values are regression guards verified against the current
# engine. Returned indices are input positions (see the module docstring).
# =====================================================================

class TestKleeneStar:

    def test_star_zero_occurrences(self):
        """A* B on [B] matches B at index 0 through the zero-A branch."""
        result = run("A* B", mk_event("B"))
        assert result == [0]

    def test_star_one_occurrence(self):
        result = run("A* B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_star_two_occurrences(self):
        # Both A events are captured by the closure.
        result = run("A* B", mk_event("A"), mk_event("A"), mk_event("B"))
        assert result == [0, 1, 2]

    def test_star_in_sequence_zero_before_bc(self):
        """A* B C on [B, C] matches B at 0 and C at 1 through the zero-A branch."""
        result = run("A* B C", mk_event("B"), mk_event("C"))
        assert result == [0, 1]

    def test_star_in_sequence_one_before_bc(self):
        result = run("A* B C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result == [0, 1, 2]

    def test_star_prefers_longer_match_first(self):
        """When both branches match, the match with the earliest start is returned."""
        # The A+ branch matches A at 0 and B at 1 (start 0); the zero-A branch matches B at 1
        # (start 1). The A+ branch therefore takes precedence.
        result = run("A* B", mk_event("A"), mk_event("B"))
        assert result == [0, 1]

    def test_star_returnall(self):
        """With returnAll, A* B on [A, B, B] yields [0, 1], then [2] via the zero-A branch."""
        results = run("A* B", mk_event("A"), mk_event("B"), mk_event("B"), returnAll=True)
        assert results == [[0, 1], [2]]


# =====================================================================
# 3. Kleene+ (PLUS): one or more occurrences
# =====================================================================

class TestKleenePlus:

    def test_plus_zero_no_match(self):
        """A+ B requires at least one A, so [B] does not match."""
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
        """Without the middle event the pattern does not match."""
        result = run("A (B||D) C", mk_event("A"), mk_event("C"))
        assert result == []

    def test_or_three_branches(self):
        result = run("(A||B||C) D", mk_event("C"), mk_event("D"))
        assert result == [0, 1]

    def test_or_both_branches_match_returns_first(self):
        """On [A, B, C] both A C and B C match; A C is returned because it starts first."""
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
        """A !X C matches [A, C], since X is absent."""
        result = run("A !X C", mk_event("A"), mk_event("C"))
        assert result != []
        assert 0 in result

    def test_negated_event_present_no_match(self):
        """A !X C does not match [A, X, C], since X occurs between A and C."""
        result = run("A !X C", mk_event("A"), mk_event("X"), mk_event("C"))
        assert result == []

    def test_negated_event_different_event_still_matches(self):
        """A !X C matches [A, B, C], since the event between A and C is not X."""
        result = run("A !X C", mk_event("A"), mk_event("B"), mk_event("C"))
        assert result != []
        assert 0 in result
        assert 2 in result

    def test_negation_at_end_no_match_when_present(self):
        """A B !X does not match [A, B, X], since X occurs after B."""
        result = run("A B !X", mk_event("A"), mk_event("B"), mk_event("X"))
        assert result == []

    def test_negation_at_end_matches_when_absent(self):
        """A B !X matches [A, B], since X is absent."""
        result = run("A B !X", mk_event("A"), mk_event("B"))
        assert result == [0, 1]


# =====================================================================
# 6. Attributes: literal string constraints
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
        # Several constraints are given comma-separated within a single bracket.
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
        """An attribute missing from the event is None and does not satisfy the constraint."""
        result = run(
            'A[resource="r1"] B',
            mk_event("A"),
            mk_event("B"),
        )
        assert result == []


# =====================================================================
# 7. Attributes: variable references across events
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
        """In A[cost=$1] B[cost=$1+5], the cost of B must equal the cost of A plus 5."""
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
        """In A[x=$1] B[y=$1], B.y must equal A.x rather than A.y."""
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
        """A variable number is only a name; $7 does not refer to the seventh activity."""
        result = run(
            'A B[x=$7] C[x=$7]',
            mk_event("A", x="other"),
            mk_event("B", x="v"),
            mk_event("C", x="v"),
        )
        assert result == [0, 1, 2]

    def test_binding_is_not_first_activity(self):
        """A variable is bound by the activity that declares it, not by the first activity."""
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
        """Non-numeric values are compared lexicographically."""
        result = run(
            'A[day=$1] B[day>$1]',
            mk_event("A", day="2024-01-05"),
            mk_event("B", day="2024-02-01"),
        )
        assert result == [0, 1]

    def test_missing_attribute_never_satisfies(self):
        """A missing attribute satisfies neither an equality nor an inequality constraint."""
        assert run('A[x=$1] B[x!=$1]', mk_event("A", x="v"), mk_event("B")) == []
        assert run('A[x=$1] B[x=$1]', mk_event("A"), mk_event("B")) == []

    def test_binding_per_or_branch(self):
        """Each OR alternative binds $1 to an attribute of its own activity."""
        pattern = '(A[r=$1] || B[s=$1]) C[t=$1]'
        assert run(pattern, mk_event("B", s="v"), mk_event("C", t="v")) == [0, 1]
        assert run(pattern, mk_event("A", r="v"), mk_event("C", t="v")) == [0, 1]
        assert run(pattern, mk_event("B", s="v"), mk_event("C", t="w")) == []

    def test_star_omitted_binding_moves_to_next_occurrence(self):
        """If B* matches no event, $1 is bound by C and D is compared against it."""
        pattern = 'A B[x=$1]* C[x=$1] D[x=$1]'
        events = (mk_event("A"), mk_event("C", x="v"), mk_event("D", x="v"))
        assert run(pattern, *events) == [0, 1, 2]

    def test_variable_use_inside_kleene_all_iterations(self):
        """In A[x=$1] B[x=$1]+ C, every B in the closure must carry the x value of A."""
        ok = run('A[x=$1] B[x=$1]+ C',
                 mk_event("A", x="1"), mk_event("B", x="1"), mk_event("C"))
        assert ok != []
        bad = run('A[x=$1] B[x=$1]+ C',
                  mk_event("A", x="1"), mk_event("B", x="2"), mk_event("C"))
        assert bad == []

    def test_variable_bound_inside_kleene(self):
        """A variable bound inside a Kleene+ takes its value from the first iteration."""
        ok = run('A[x=$1]+ B[x=$1]', mk_event("A", x="2"), mk_event("B", x="2"))
        assert ok != []
        bad = run('A[x=$1]+ B[x=$1]', mk_event("A", x="1"), mk_event("B", x="2"))
        assert bad == []

    def test_nested_sequence_in_or_with_negation(self):
        """In T (!R L D || D), the matching alternative is spliced into the enclosing sequence."""
        pattern = 'T (!R L D || D)'
        assert run(pattern, mk_event("T"), mk_event("L"), mk_event("D")) == [0, 1, 2]
        assert run(pattern, mk_event("T"), mk_event("R"), mk_event("L"),
                   mk_event("D")) == [0, 3]

    def test_star_omitted_binding_with_comparison_no_match(self):
        """If B* matches no event, C compares $1 before it is bound, so no match is found."""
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
        """Neither alternative matches: A has a different resource and no B is present."""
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
        """On [A(r1), B, C] both alternatives match; the match that starts first is returned."""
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
        """A[resource="r1"]* B matches [B] via the zero-A branch, which checks no resource."""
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
        """On [A(r2), B] the A+ branch fails, and the zero-A branch matches B at index 1."""
        result = run(
            'A[resource="r1"]* B',
            mk_event("A", resource="r2"),
            mk_event("B"),
        )
        assert result == [1]

    def test_star_with_attr_multiple_a(self):
        """On [A(r1), A(r1), B] the A+ branch matches all three events."""
        result = run(
            'A[resource="r1"]* B',
            mk_event("A", resource="r1"),
            mk_event("A", resource="r1"),
            mk_event("B"),
        )
        assert result == [0, 1, 2]


# =====================================================================
# 10. returnAll: multiple non-overlapping matches
# =====================================================================

class TestReturnAll:

    def test_two_non_overlapping_matches(self):
        """A B on [A, B, A, B] yields the matches [0, 1] and [2, 3]."""
        results = run(
            "A B",
            mk_event("A"), mk_event("B"), mk_event("A"), mk_event("B"),
            returnAll=True,
        )
        assert [0, 1] in results
        assert [2, 3] in results

    def test_no_overlap_enforced(self):
        """A further match must start strictly after the end of the previous one."""
        results = run(
            "A B",
            mk_event("A"), mk_event("B"), mk_event("B"),
            returnAll=True,
        )
        assert len(results) == 1

    def test_return_all_or_pattern(self):
        """(A||B) C on [A, C, B, C] yields two matches."""
        results = run(
            "(A||B) C",
            mk_event("A"), mk_event("C"), mk_event("B"), mk_event("C"),
            returnAll=True,
        )
        assert any(r[0] == 0 for r in results)
        assert any(r[0] == 2 for r in results)

    def test_return_all_star_match(self):
        """A* B on [A, B, B] yields [0, 1] and then the non-overlapping match [2]."""
        results = run(
            "A* B",
            mk_event("A"), mk_event("B"), mk_event("B"),
            returnAll=True,
        )
        assert results == [[0, 1], [2]]


# =====================================================================
# 11. Combinations: STAR with negation; OR within STAR (unsupported)
# =====================================================================

class TestCombined:

    def test_star_with_or_unsupported(self):
        """An OR nested inside STAR, as in (A||B)* C, raises an exception.

        The OpenCEP tree planner does not support this construct.
        """
        with pytest.raises(Exception):
            run("(A||B)* C", mk_event("C"))

    def test_negation_after_star_matches(self):
        """A* !X B matches [A, B], since X is absent."""
        result = run("A* !X B", mk_event("A"), mk_event("B"))
        assert result != []

    def test_negation_after_star_blocked(self):
        """A* !X B on [A, X, B] returns a list, i.e. combining STAR and negation does not fail."""
        result = run("A* !X B", mk_event("A"), mk_event("X"), mk_event("B"))
        assert isinstance(result, list)


# =====================================================================
# 12. Negation combined with Kleene+ (enforced by the adapter)
# =====================================================================

class TestNegationWithKleene:

    @pytest.mark.parametrize("names,expected", [
        (["B"], [0]),
        (["B", "B"], [0]),            # The first match is chosen by earliest start, then end.
        (["A", "B"], []),            # A precedes B, which is forbidden.
        (["A", "B", "B"], []),
        (["B", "A"], [0]),           # A occurs only after B, which is allowed.
        (["C", "B"], [1]),
    ])
    def test_leading_negation_before_plus(self, names, expected):
        """In !A B+, no A may occur anywhere before the B events."""
        assert run("!A B+", *[mk_event(n) for n in names]) == expected

    @pytest.mark.parametrize("names,expected", [
        (["T", "L", "D"], [0, 1, 2]),
        (["T", "R", "L", "D"], []),          # R occurs between T and L.
        (["T", "L", "R", "D"], [0, 1, 3]),   # R occurs after L, outside the negated gap.
        (["R", "T", "L", "D"], [1, 2, 3]),   # R occurs before T, outside the negated gap.
    ])
    def test_inner_negation_before_plus(self, names, expected):
        assert run("T !R L+ D", *[mk_event(n) for n in names]) == expected

    def test_trailing_negation_after_plus(self):
        assert run("T L+ !R", mk_event("T"), mk_event("L"), mk_event("R")) == []
        assert run("T L+ !R", mk_event("T"), mk_event("L")) == [0, 1]

    def test_negated_or_union_before_plus(self):
        """The negation !(X||Y) forbids both X and Y."""
        assert run("T !(X||Y) L+", mk_event("T"), mk_event("Y"), mk_event("L")) == []
        assert run("T !(X||Y) L+", mk_event("T"), mk_event("Z"), mk_event("L")) == [0, 2]

    def test_negation_with_plus_and_variables(self):
        """Query 6 of the paper, first alternative."""
        pattern = 'Triage[nurse=$1] (!Readmission Lab_Order[nurse=$1]+ Discharge || Discharge)'
        ok = run(pattern, mk_event("Triage", nurse="n1"),
                 mk_event("Lab_Order", nurse="n1"), mk_event("Discharge"))
        assert ok == [0, 1, 2]
        readmitted = run(pattern, mk_event("Triage", nurse="n1"), mk_event("Readmission"),
                         mk_event("Lab_Order", nurse="n1"), mk_event("Discharge"))
        assert readmitted == [0, 3]   # The "|| Discharge" alternative matches instead.

    def test_star_negation_blocked_in_both_variants(self):
        """A* !X B does not match [A, X, B], since X precedes B in both STAR variants."""
        assert run("A* !X B", mk_event("A"), mk_event("X"), mk_event("B")) == []


# =====================================================================
# 13. Consistency of forbidden sets with CEP matches
# =====================================================================

class TestForbiddenSetsHoldOnMatches:
    """The forbidden sets of the extracted pairs hold on every CEP match.

    For sequence patterns without repetition or alternation, the i-th matched position belongs
    to the i-th positive activity. The forbidden_between set of every pair must then hold on the
    match: no forbidden label occurs strictly between the selected source and target events.
    """

    @pytest.mark.parametrize("pattern", [
        "A !X C D",
        "A !X C !Y D",
        "A !(X||Y) C D",
        "A C !X D",
        "!X A C D !Y",
    ])
    def test_every_match_satisfies_pair_forbidden_sets(self, pattern):
        """Every match on random traces satisfies the forbidden sets of all pairs."""
        import random
        from siesta.modules.querying.parse_seql import extract_responded_pairs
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
    """A negated group !(X||Y) forbids every activity of the group, also without Kleene."""

    def test_negated_or_blocks_either_label(self):
        assert run("A !(X||Y) C", mk_event("A"), mk_event("Y"), mk_event("C")) == []
        assert run("A !(X||Y) C", mk_event("A"), mk_event("X"), mk_event("C")) == []

    def test_negated_or_allows_other_labels(self):
        assert run("A !(X||Y) C", mk_event("A"), mk_event("Z"), mk_event("C")) == [0, 2]

    def test_negated_or_only_in_its_gap(self):
        result = run("A !(X||Y) C D", mk_event("A"), mk_event("C"), mk_event("Y"), mk_event("D"))
        assert result == [0, 1, 3]


class TestConstraints:
    """Time and gap constraints passed to find_occurrences_dsl."""

    def test_time_constraint_reads_the_timestamp_key(self):
        """Events built from the index carry Unix seconds under "timestamp"."""
        from siesta.modules.querying.CEP_adapter import TimeConstraint
        events = [mk_event("A", timestamp=0), mk_event("B", timestamp=50), mk_event("B", timestamp=500)]
        seq = [e["name"] for e in events]
        within = [TimeConstraint(start_index=0, end_index=1, max_delta=100)]
        beyond = [TimeConstraint(start_index=0, end_index=1, min_delta=100)]
        assert find_occurrences_dsl(seq, "A B", constraints=within, events=events) == [0, 1]
        assert find_occurrences_dsl(seq, "A B", constraints=beyond, events=events) == [0, 2]

    def test_unsupported_gap_constraint_is_rejected(self):
        """A gap constraint that cannot become an OpenCEP condition raises a clear error."""
        from types import SimpleNamespace
        gap = SimpleNamespace(start_index=0, end_index=1, min_gap=0, max_gap=None,
                              start_anchor="last", end_anchor="first")
        with pytest.raises(NotImplementedError):
            find_occurrences_dsl(["A", "B"], "A B", constraints=[gap], events=[mk_event("A"), mk_event("B")])
