"""
Pure-Python unit tests for parse_seql pair-extraction helpers.

No Spark, no MinIO, no external fixtures - just import and call.

Tested functions
----------------
- extract_responded_pairs(pattern) -> List[RespondedPair]
- extract_info_pairs(pattern)      -> set of (source_label, target_label, branch_id)
"""
import pytest
from siesta.modules.query.parse_seql import (
    Quantifier,
    extract_responded_pairs,
    extract_info_pairs,
    parse_pattern,
    split_pattern_to_list,
)


# ══════════════════════════════════════════════════════════════════════
# Grammar: comparison operators and variable binding
# ══════════════════════════════════════════════════════════════════════

class TestComparisonOperators:

    @pytest.mark.parametrize("op", ["=", "!=", "<", "<=", ">", ">="])
    def test_operator_parsed(self, op):
        attrs = split_pattern_to_list(f'A[x{op}"1"] B')[0]["attributes"]
        assert attrs == [{"name": "x", "op": op, "kind": "literal", "value": "1"}]

    def test_operator_with_variable_and_offset(self):
        attrs = split_pattern_to_list('A[x=$1] B[y>=$1+5]')[1]["attributes"]
        assert attrs == [{"name": "y", "op": ">=", "kind": "variable", "value": "$1+5"}]

    def test_missing_operator_raises(self):
        with pytest.raises(SyntaxError):
            parse_pattern('A[x "1"] B')


class TestVariableBinding:

    @pytest.mark.parametrize("pattern", [
        'A[x=$1] B[y=$1]',
        'A[x=$1] B[y>$1] C[z!=$1+3]',
        'A[x=$1, y<$1]',
        '(A[x=$1] || B[y=$1]) C[z>$1]',
        'A !X[x>$1] B',              # negated activities neither bind nor use
    ])
    def test_valid_bindings(self, pattern):
        parse_pattern(pattern)

    @pytest.mark.parametrize("pattern", [
        'A[x>$1] B[y=$1]',           # first occurrence is a comparison
        'A[x!=$1] B[y=$1]',
        'A[x=$1+5] B[y=$1]',         # first occurrence carries an offset
        '(A[x=$1] || B) C[z>$1]',    # unbound in the second alternative
        'A !X[x=$1] B[y>$1]',        # negated activities do not bind
    ])
    def test_use_before_binding_raises(self, pattern):
        with pytest.raises(SyntaxError):
            parse_pattern(pattern)


# ══════════════════════════════════════════════════════════════════════
# extract_responded_pairs
# ══════════════════════════════════════════════════════════════════════

class TestExtractRespondedPairs:

    # ── simple sequences ──────────────────────────────────────────────

    def test_two_event_sequence(self):
        pairs = extract_responded_pairs("A B")
        assert len(pairs) == 1
        p = pairs[0]
        assert p.source.label == "A"
        assert p.target.label == "B"
        assert p.source_quantifier == Quantifier.ONE
        assert p.target_quantifier == Quantifier.ONE
        assert p.forbidden_between == ()
        assert p.branch_id == 0

    def test_three_event_sequence_gives_all_forward_pairs(self):
        pairs = extract_responded_pairs("A B C")
        # Expects (A,B), (A,C), (B,C) - all in branch 0
        assert len(pairs) == 3
        keys = [(p.source.label, p.target.label) for p in pairs]
        assert ("A", "B") in keys
        assert ("A", "C") in keys
        assert ("B", "C") in keys
        assert all(p.branch_id == 0 for p in pairs)

    def test_no_backward_pairs(self):
        """Pairs must be forward-only (source comes before target)."""
        pairs = extract_responded_pairs("A B C")
        keys = [(p.source.label, p.target.label) for p in pairs]
        assert ("B", "A") not in keys
        assert ("C", "A") not in keys
        assert ("C", "B") not in keys

    # ── OR branches ───────────────────────────────────────────────────

    def test_or_produces_two_branches(self):
        pairs = extract_responded_pairs("(A||B) C")
        branch_ids = {p.branch_id for p in pairs}
        assert branch_ids == {0, 1}

    def test_or_branch_zero_has_correct_pair(self):
        pairs = extract_responded_pairs("(A||B) C")
        b0 = [p for p in pairs if p.branch_id == 0]
        assert len(b0) == 1
        assert b0[0].source.label == "A"
        assert b0[0].target.label == "C"

    def test_or_branch_one_has_correct_pair(self):
        pairs = extract_responded_pairs("(A||B) C")
        b1 = [p for p in pairs if p.branch_id == 1]
        assert len(b1) == 1
        assert b1[0].source.label == "B"
        assert b1[0].target.label == "C"

    def test_or_in_sequence_each_branch_has_three_pairs(self):
        # A (B||C) D -> branch 0: ABD -> (A,B),(A,D),(B,D)
        #              branch 1: ACD -> (A,C),(A,D),(C,D)
        pairs = extract_responded_pairs("A (B||C) D")
        b0 = [(p.source.label, p.target.label) for p in pairs if p.branch_id == 0]
        b1 = [(p.source.label, p.target.label) for p in pairs if p.branch_id == 1]
        assert set(b0) == {("A", "B"), ("A", "D"), ("B", "D")}
        assert set(b1) == {("A", "C"), ("A", "D"), ("C", "D")}

    # ── quantifiers ───────────────────────────────────────────────────

    def test_star_source_quantifier(self):
        pairs = extract_responded_pairs("A* B")
        assert len(pairs) == 1
        assert pairs[0].source.label == "A"
        assert pairs[0].target.label == "B"
        assert pairs[0].source_quantifier == Quantifier.STAR

    def test_plus_source_quantifier(self):
        pairs = extract_responded_pairs("A+ B")
        assert len(pairs) == 1
        assert pairs[0].source_quantifier == Quantifier.PLUS

    def test_plus_target_quantifier(self):
        pairs = extract_responded_pairs("A B+")
        assert len(pairs) == 1
        assert pairs[0].target_quantifier == Quantifier.PLUS

    def test_star_and_plus_together(self):
        # A* B+ C -> pairs: (A*,B+,?), (A*,C), (B+,C)
        pairs = extract_responded_pairs("A* B+ C")
        keys = [(p.source.label, p.target.label) for p in pairs]
        assert ("A", "B") in keys
        assert ("A", "C") in keys
        assert ("B", "C") in keys
        ab = next(p for p in pairs if p.source.label == "A" and p.target.label == "B")
        assert ab.source_quantifier == Quantifier.STAR
        assert ab.target_quantifier == Quantifier.PLUS

    # ── negation ──────────────────────────────────────────────────────

    def test_negation_pair_endpoints(self):
        """Negated activity is not a pair endpoint; only A and C are."""
        pairs = extract_responded_pairs("A !B C")
        assert len(pairs) == 1
        p = pairs[0]
        assert p.source.label == "A"
        assert p.target.label == "C"

    def test_negation_forbidden_between_populated(self):
        pairs = extract_responded_pairs("A !B C")
        p = pairs[0]
        assert len(p.forbidden_between) == 1
        assert p.forbidden_between[0].label == "B"

    def test_negation_outside_pair_no_forbidden(self):
        """Negated activity after all positive activities is not forbidden-between."""
        pairs = extract_responded_pairs("A B !C")
        ab = next(p for p in pairs if p.source.label == "A" and p.target.label == "B")
        assert ab.forbidden_between == ()

    def test_negation_only_on_adjacent_pair(self):
        """A !X C D: X constrains the A-C gap only; X between C and D is allowed."""
        fb = {p.short(): p.forbidden_labels() for p in extract_responded_pairs("A !X C D")}
        assert fb == {"AC": ("X",), "AD": (), "CD": ()}

    def test_negation_not_attached_across_optional_activity(self):
        """A !X B* C: (A,C) is not adjacent, so it carries no forbidden set."""
        fb = {p.short(): p.forbidden_labels() for p in extract_responded_pairs("A !X B* C")}
        assert fb == {"AB": ("X",), "AC": (), "BC": ()}

    def test_multiple_negated_forbidden(self):
        pairs = extract_responded_pairs("A !B !C D")
        ad = next(p for p in pairs if p.source.label == "A" and p.target.label == "D")
        forbidden_labels = {a.label for a in ad.forbidden_between}
        assert forbidden_labels == {"B", "C"}

    # ── attributes ────────────────────────────────────────────────────

    def test_attribute_constraint_preserved_in_source(self):
        pairs = extract_responded_pairs('A[resource="r1"] B')
        assert len(pairs) == 1
        assert len(pairs[0].source.constraints) == 1
        assert pairs[0].source.constraints[0].name == "resource"

    def test_attribute_constraint_not_affects_pair_count(self):
        p_plain = extract_responded_pairs("A B")
        p_attr = extract_responded_pairs('A[resource="r1"] B')
        assert len(p_plain) == len(p_attr)


# ══════════════════════════════════════════════════════════════════════
# extract_info_pairs
# ══════════════════════════════════════════════════════════════════════

class TestExtractInfoPairs:

    # ── no info pairs ─────────────────────────────────────────────────

    def test_plain_sequence_empty(self):
        info = extract_info_pairs("A B")
        assert info == set()

    def test_plain_three_sequence_empty(self):
        info = extract_info_pairs("A B C")
        assert info == set()

    # ── attribute constraints generate self-pairs ──────────────────────

    def test_literal_attr_generates_self_pair(self):
        info = extract_info_pairs('A[resource="r1"] B')
        assert ("A", "A", 0) in info

    def test_literal_attr_only_constrained_activity(self):
        info = extract_info_pairs('A[resource="r1"] B')
        # B has no constraints -> no (B,B) pair
        assert ("B", "B", 0) not in info

    def test_two_constrained_activities(self):
        info = extract_info_pairs('A[resource="r1"] B[role="analyst"]')
        assert ("A", "A", 0) in info
        assert ("B", "B", 0) in info

    # ── quantifiers generate self-pairs ───────────────────────────────

    def test_star_generates_self_pair(self):
        info = extract_info_pairs("A* B")
        assert ("A", "A", 0) in info

    def test_plus_generates_self_pair(self):
        info = extract_info_pairs("A+ B")
        assert ("A", "A", 0) in info

    def test_one_quantifier_no_self_pair(self):
        """ONE activities without constraints must not produce self-pairs."""
        info = extract_info_pairs("A B")
        assert len([x for x in info if x[0] == "A"]) == 0

    # ── negation generates self-pairs ─────────────────────────────────

    def test_negated_activity_generates_self_pair(self):
        info = extract_info_pairs("A !B C")
        assert ("B", "B", 0) in info

    def test_negated_activity_self_pair_only_before_gap(self):
        info = extract_info_pairs("A !B C")
        # A precedes the gap: (A, A) fetches the last A before a B-free
        # stretch.  C follows it and needs no self-pair.
        assert ("A", "A", 0) in info
        assert ("C", "C", 0) not in info

    # ── anchors of a negation gap ─────────────────────────────────────

    def test_gap_anchored_to_required_predecessor(self):
        info = extract_info_pairs("A !X C")
        assert {("A", "X", 0), ("A", "A", 0), ("X", "X", 0)} <= info
        assert ("X", "C", 0) not in info      # A precedes the gap in every match

    def test_gap_anchor_walks_past_optional_predecessor(self):
        """A B* !X C : without B, A is the activity right before the gap."""
        info = extract_info_pairs("A B* !X C")
        assert {("B", "X", 0), ("A", "X", 0), ("B", "B", 0), ("A", "A", 0)} <= info
        assert ("X", "C", 0) not in info

    def test_gap_anchor_stops_at_first_required_predecessor(self):
        info = extract_info_pairs("A B !X C")
        assert {("B", "X", 0), ("B", "B", 0)} <= info
        assert ("A", "X", 0) not in info
        assert ("A", "A", 0) not in info

    def test_leading_gap_anchored_to_successors(self):
        """!X A* C D : the first activity after X is A, or C without A."""
        info = extract_info_pairs("!X A* C D")
        assert {("X", "A", 0), ("X", "C", 0)} <= info
        assert ("X", "D", 0) not in info

    def test_optional_predecessors_also_anchor_successor(self):
        """A* !X C : without A the gap is leading, so C anchors X too."""
        info = extract_info_pairs("A* !X C")
        assert {("A", "X", 0), ("X", "C", 0)} <= info

    def test_trailing_gap_anchored_to_predecessor(self):
        info = extract_info_pairs("A B !X")
        assert {("B", "X", 0), ("B", "B", 0)} <= info
        assert ("A", "X", 0) not in info

    def test_each_gap_anchored_separately(self):
        info = extract_info_pairs("A !X B !Y C")
        assert {("A", "X", 0), ("B", "Y", 0), ("A", "A", 0), ("B", "B", 0)} <= info
        assert ("A", "Y", 0) not in info

    # ── OR branches give branch-scoped self-pairs ─────────────────────

    def test_or_attr_branch_zero_self_pair(self):
        info = extract_info_pairs('(A[resource="r1"]||B) C')
        assert ("A", "A", 0) in info

    def test_or_no_attr_branch_one_no_self_pair(self):
        info = extract_info_pairs('(A[resource="r1"]||B) C')
        assert ("B", "B", 1) not in info

    # ── combined ──────────────────────────────────────────────────────

    def test_attr_and_negation_combined(self):
        info = extract_info_pairs('A[resource="r1"] !B C')
        assert ("A", "A", 0) in info
        assert ("B", "B", 0) in info

    # ── wildcard pairs for activities that can match alone ───────────

    def test_leading_negation_lone_plus(self):
        """!A B+ : B is the only positive -> (*,B) and (B,*)."""
        info = extract_info_pairs("!A B+")
        assert ("*", "B", 0) in info
        assert ("B", "*", 0) in info
        assert ("A", "B", 0) in info          # anchors the negated A
        assert extract_responded_pairs("!A B+") == []

    def test_single_activity_pattern(self):
        assert extract_info_pairs("A") == {("*", "A", 0), ("A", "*", 0)}

    def test_wildcard_when_partner_is_optional(self):
        """A B* : the B-less variant leaves A alone."""
        info = extract_info_pairs("A B*")
        assert ("*", "A", 0) in info and ("A", "*", 0) in info
        assert ("*", "B", 0) not in info      # A is required

    def test_no_wildcard_with_required_partner(self):
        info = extract_info_pairs("A !X B+")
        assert not any("*" in (s, t) for s, t, _ in info)

    def test_wildcard_scoped_to_branch(self):
        info = extract_info_pairs("A B || C")
        assert ("*", "C", 1) in info and ("C", "*", 1) in info
        assert not any("*" in (s, t) for s, t, b in info if b == 0)

    def test_info_pairs_are_triples(self):
        assert all(len(p) == 3 for p in extract_info_pairs("A !B C || !D E"))

    def test_plus_and_attr_same_activity(self):
        info = extract_info_pairs('A[resource="r1"]+ B')
        # A is PLUS with a constraint -> still just one (A,A,0) self-pair
        assert ("A", "A", 0) in info
