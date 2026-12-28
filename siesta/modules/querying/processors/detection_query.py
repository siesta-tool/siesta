"""Detection query processor.

Find the traces of a log that match a SeQL pattern. Candidate traces are first
selected from the pairs index using the activity pairs that the pattern
requires; each candidate trace is then reconstructed from its indexed pairs and
validated against the full pattern with the CEP engine.
"""
import time
from siesta.core.timing import timed
from siesta.core.sparkManager import get_spark_session
from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from typing import Dict, Any
from pyspark.sql import functions as F
from pyspark.sql.functions import col
from siesta.modules.querying.parse_seql import Quantifier as SeqlQuantifier, RespondedPair, WILDCARD, extract_info_pairs, extract_siesta_pairs, parse_pattern, extract_responded_pairs
from siesta.modules.querying.CEP_adapter import find_occurrences_dsl
import json
import logging
from functools import reduce
logger = logging.getLogger(__name__)

pattern = ""


def detect(pattern: str, config: Dict[str, Any], metadata: MetaData):
    """Return the traces that match a pattern, with the positions of the matched events.

    Args:
        pattern: SeQL pattern to detect.
        config: Query configuration (currently unused).
        metadata: Metadata of the log, used to locate the pairs index.

    Returns:
        A list of ``(trace_id, positions)`` tuples, one per matching trace,
        where ``positions`` holds the trace positions of the events of the
        first match found by the CEP engine. Traces without any match are
        excluded.
    """
    storage = get_storage_manager()

    # Pair-based pruning (lf optimizer).
    # The full list is kept because RespondedPair equality ignores branch_id;
    # a set would retain a pair that occurs in several OR-branches for only
    # one of them.
    pair_branches = extract_responded_pairs(pattern)
    n_branches = len(extract_siesta_pairs(pattern))

    branch_required: dict[int, set[tuple[str, str]]] = {}
    for rp in pair_branches:
        if rp.source_quantifier == SeqlQuantifier.STAR or rp.target_quantifier == SeqlQuantifier.STAR:
            continue  # Pairs involving a STAR quantifier are optional and cannot be used for pruning.
        branch_required.setdefault(rp.branch_id, set()).add(
            (rp.source.label, rp.target.label)
        )

    # All responded pairs, including optional ones, are needed to fetch the trace data.
    all_responded = set(
        (rp.source.label, rp.target.label, rp.branch_id) for rp in pair_branches
    )
    
    info_pairs = extract_info_pairs(pattern)
    all_pairs = list(info_pairs.union(all_responded))
    all_pairs_2d = {(p[0], p[1]) for p in all_pairs}
    all_pred = build_exact_pair_predicate(all_pairs_2d)


    index_table = storage.read_pairs_index(metadata)

    tagged_df = index_table.where(all_pred)

    # Per-branch pruning. A branch without required pairs (a single positive
    # activity, or only optional ones) admits any trace with retrieved data,
    # so pruning is applied only when every branch has required pairs. A trace
    # is kept for a branch if it contains every required pair of that branch.
    branch_pruned_dfs = []
    can_prune = all(branch_required.get(bid) for bid in range(n_branches))
    for bid, required_2d in (branch_required.items() if can_prune else []):
        branch_pred = build_exact_pair_predicate(required_2d)
        branch_pruned = (
            tagged_df
            .where(branch_pred)
            .dropDuplicates(["trace_id", "source", "target"])
            .groupBy("trace_id")
            .agg(F.count("*").alias("pair_count"))
            .filter(F.col("pair_count") == len(required_2d))
            .select("trace_id")
        )
        branch_pruned_dfs.append(branch_pruned)

    if not branch_pruned_dfs:
        # Some branch has no required pairs, so every trace with retrieved data qualifies.
        pruned_trace_ids = tagged_df.select("trace_id").distinct()
    elif len(branch_pruned_dfs) == 1:
        pruned_trace_ids = branch_pruned_dfs[0].distinct()
    else:
        pruned_trace_ids = reduce(lambda a, b: a.union(b), branch_pruned_dfs).distinct()

    pair_positions_df = (
        tagged_df
        .join(pruned_trace_ids, on="trace_id", how="inner")
        .repartition("trace_id")
    )

    matches_df = pair_positions_df.rdd.map(lambda r: (
            r.trace_id,
            {
                "source": r.source,
                "target": r.target,
                "source_position":    r.source_position,
                "target_position":    r.target_position,
                "source_timestamp":   r.source_timestamp,
                "target_timestamp":   r.target_timestamp,
                "source_attributes":  r.source_attributes,
                "target_attributes":  r.target_attributes,
            }
        ))

    def validate_trace(trace_id_rows):
        """Rebuild a trace from its indexed pairs and return the positions matched by the pattern."""
        trace_id, rows = trace_id_rows
        rows = list(rows)

        # Reconstruct the event list, deduplicated by position, as in mine_trace.
        seen_positions = {}
        for r in rows:
            for side in [("source", "source_position", "source_timestamp", "source_attributes"),
                         ("target", "target_position", "target_timestamp", "target_attributes")]:
                name_k, pos_k, ts_k, attr_k = side
                pos = r[pos_k]
                if pos not in seen_positions:
                    seen_positions[pos] = {
                        "name":       r[name_k],
                        "position":   pos,
                        "timestamp":  r[ts_k],
                    }
                    attrs: dict = r[attr_k]
                    if attrs:
                        for key, value in attrs.items():
                            seen_positions[pos][key] = value


        events = sorted(seen_positions.values(), key=lambda e: int(e["position"]))

        positions = find_occurrences_dsl(
            [e["name"] for e in events], pattern, events=events
        )

        real_positions = [int(events[i]["position"]) for i in positions]
        return (trace_id, real_positions)
    
    return matches_df.groupByKey().map(validate_trace).filter(lambda result: len(result[1]) > 0).collect()


def build_exact_pair_predicate(pairs_2d: set[tuple[str, str]]):
    """Build a Spark filter predicate that matches exactly the given (source, target) pairs.

    The predicate is applied to DataFrames with the columns ``source`` and
    ``target`` (e.g. the pairs index or the Count table). It avoids the
    cross-product false positives of
    ``col("source").isin(sources) & col("target").isin(targets)``, which would
    admit (A, D) even if only (A, C) and (B, D) are valid.

    The allowed targets are grouped per source and one clause is emitted per
    source, e.g. ``(source == A AND target IN {C}) OR (source == B AND target
    IN {D})``. This is equivalent to an exact-pair membership check without a
    join.

    The WILDCARD (``*``) on either side matches any label: ``(*, B)`` becomes
    ``target == B`` and ``(B, *)`` becomes ``source == B``; ``(*, *)`` matches
    every row.

    Args:
        pairs_2d: Set of ``(source, target)`` activity labels.

    Returns:
        A boolean Column expression. If ``pairs_2d`` is empty, the predicate
        matches no row.
    """
    # Group the allowed targets by source activity,
    # e.g. {(A,C),(A,D),(B,E)} -> {A: {C,D}, B: {E}}.
    by_source: dict[str, set[str]] = {}
    any_target: set[str] = set()   # (s, *)
    any_source: set[str] = set()   # (*, t)
    for s, t in pairs_2d:
        if s == WILDCARD and t == WILDCARD:
            return F.lit(True)
        if t == WILDCARD:
            any_target.add(s)
        elif s == WILDCARD:
            any_source.add(t)
        else:
            by_source.setdefault(s, set()).add(t)

    # One conjunctive clause per source; sources already covered by a (s, *)
    # pair are omitted because the wildcard clause subsumes them.
    clauses = [
        (F.col("source") == s) & F.col("target").isin(list(targets))
        for s, targets in by_source.items()
        if s not in any_target
    ]
    if any_target:
        clauses.append(F.col("source").isin(sorted(any_target)))
    if any_source:
        clauses.append(F.col("target").isin(sorted(any_source)))
    # An empty pair set matches no row.
    if not clauses:
        return F.lit(False)
    # A row matches if it satisfies any of the clauses.
    return reduce(lambda a, b: a | b, clauses)


def process_detection_query(config: Dict[str, Any], metadata: MetaData):
    """Run a detection query and return the matching traces.

    Args:
        config: Query configuration; the pattern is read from
            ``config["query"]["pattern"]`` and the minimum support from
            ``config["support_threshold"]`` (default 0.0).
        metadata: Metadata of the log, including its trace count.

    Returns:
        A dictionary with the status ``code``, the number of detected traces
        (``total``), the pattern ``support``, the list of ``detected`` traces
        (each with ``trace_id``, ``support`` and ``positions``) and the
        execution ``time`` in seconds. If the support is below the threshold,
        the list of detected traces is empty.
    """
    new_pattern = config.get("query", {}).get("pattern", "")
    support_threshold = config.get("support_threshold", 0.0)

    start = time.time()
    result = detect(new_pattern, config, metadata)
    end = time.time()

    # Support is a property of the pattern: the fraction of the log's traces that match it.
    support = len(result) / metadata.trace_count if metadata.trace_count else 0.0
    if support < support_threshold:
        result = []

    detected = [{"trace_id": trace_id, "support": support, "positions": positions} for trace_id, positions in result]
    logger.info(f"Parsing query took: {end - start}")
    return {"code": 200, "total": len(detected), "support": support, "detected": detected, "time": end - start}
