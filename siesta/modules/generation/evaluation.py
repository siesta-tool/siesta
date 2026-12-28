"""Comparison of a generated log with the profile of its reference.

The measures follow common practice in the evaluation of generated event logs (control flow,
time and novelty):

- ``activity_jsd``: Jensen-Shannon divergence of the activity frequencies (0 = identical, 1 = disjoint);
- ``directly_follows_jsd``: the same for the frequencies of directly-follows pairs (2-grams);
- ``trace_length_ks``: Kolmogorov-Smirnov statistic of the trace lengths;
- ``duration_ks``: Kolmogorov-Smirnov statistic of the times between consecutive events;
- ``variant_novelty``: share of the new traces whose variant does not occur in the reference;
- ``variant_coverage``: share of the reference variants that occur among the new traces.
"""
from collections import Counter

import numpy as np
import pandas as pd

from siesta.modules.generation.distributions import js_divergence, ks_statistic
from siesta.modules.generation.profile import LogProfile


def evaluate(traces: list[tuple], events: pd.DataFrame, profile: LogProfile, rng: np.random.Generator) -> dict:
    """Compare new traces (and their events) with the reference profile."""
    if not traces:
        return {}
    activities = Counter(a for t in traces for a in t)
    pairs = Counter(p for t in traces for p in zip(t, t[1:]))
    lengths = np.array([len(t) for t in traces])
    reference_lengths = np.repeat(np.array(list(profile.length_counts), dtype=float),
                                  np.array(list(profile.length_counts.values())))
    if len(reference_lengths) > 100_000:
        reference_lengths = rng.choice(reference_lengths, 100_000, replace=False)

    variants = Counter(traces)
    known = profile.variants
    novel_traces = sum(c for v, c in variants.items() if v not in known)
    result = {
        "activity_jsd": js_divergence(profile.activity_counts, activities),
        "directly_follows_jsd": js_divergence(profile.dfg, pairs),
        "trace_length_ks": ks_statistic(reference_lengths, lengths),
        "variant_novelty": round(novel_traces / len(traces), 6),
        "variant_coverage": round(sum(1 for v in known if v in variants) / max(len(known), 1), 6),
        "variants_compared": len(known),
        "reference_variants": profile.num_variants,
    }
    if not profile.variants_complete:
        result["note"] = (f"Novelty and coverage are measured against the {len(known)} most frequent of the "
                          f"{profile.num_variants} reference variants.")
    if profile.duration_overall is not None:
        inner = events["position"].to_numpy() > 0
        gaps = np.diff(events["timestamp"].to_numpy(), prepend=0)[inner]
        if len(gaps):
            result["duration_ks"] = ks_statistic(profile.duration_overall.sample(min(len(gaps), 100_000), rng),
                                                 gaps[:100_000])
    return result
