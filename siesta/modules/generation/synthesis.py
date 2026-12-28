"""Synthesis of a log: traces from a control-flow engine, then timestamps and attributes.

Traces are drawn by rejection: a trace is kept only if it satisfies the length bounds and the
Declare constraints. With ``num_variants``, a pool of exactly that many distinct traces is
collected first, and the traces are then distributed over the pool. Timestamps and attributes
are drawn with vectorised numpy operations over all events at once.
"""
import logging
import random
from collections import Counter
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from siesta.core.taskManager import check_cancelled
from siesta.modules.generation.config import AttributeSpec, GenerationConfig
from siesta.modules.generation.distributions import Categorical, Empirical, Parametric, zipf_weights
from siesta.modules.generation.profile import AttributeModel, LogProfile

logger = logging.getLogger(__name__)

RESERVED_COLUMNS = ("trace_id", "position", "activity", "timestamp")
_CHECK_EVERY = 10_000  # Draws between cancellation checks.


class Unsatisfiable(ValueError):
    """The requested traces could not be drawn within the attempt budget."""


# ----------------------------------------------------------------------
# Control flow
# ----------------------------------------------------------------------

def draw_traces(engine, cfg: GenerationConfig, count: int, accept, r: random.Random, warnings: list) -> list[tuple]:
    """Draw ``count`` accepted traces, in random order.

    Args:
        engine: An engine with ``sample(r)``, which returns a trace or None.
        cfg: The run configuration (``num_variants``, ``variant_distribution``, ``max_attempts``).
        count: The number of traces.
        accept: A function telling whether a trace may be kept.
        r: The random generator.
        warnings: Receives a message if fewer variants than requested could be found.

    Raises:
        Unsatisfiable: If the budget of attempts is exhausted.
    """
    if count == 0:
        return []
    if cfg.num_variants is None:
        traces, attempts, budget = [], 0, cfg.max_attempts * count
        while len(traces) < count:
            attempts += 1
            if attempts > budget:
                raise Unsatisfiable(_budget_message(len(traces), count, attempts - 1, "traces"))
            if attempts % _CHECK_EVERY == 0:
                check_cancelled()
            trace = engine.sample(r)
            if trace is not None and accept(trace):
                traces.append(trace)
        return traces

    variants = cfg.num_variants
    if variants > count:
        raise ValueError(f"num_variants ({variants}) is greater than the number of new traces ({count}).")
    # Collect the pool. Every draw also counts towards the frequency of the variant it yields.
    frequency, attempts, budget = Counter(), 0, cfg.max_attempts * variants
    while len(frequency) < variants and attempts < budget:
        attempts += 1
        if attempts % _CHECK_EVERY == 0:
            check_cancelled()
        trace = engine.sample(r)
        if trace is not None and accept(trace):
            frequency[trace] += 1
    if not frequency:
        raise Unsatisfiable(_budget_message(0, variants, attempts, "distinct traces"))
    if len(frequency) < variants:
        warnings.append(f"Only {len(frequency)} of the {variants} requested variants could be drawn in {attempts} "
                        f"attempts: the model or the constraints allow fewer distinct traces.")
    # Refine the frequencies of the pool with further draws, as many as there are traces.
    if cfg.variant_distribution == "model":
        for i in range(min(count, budget)):
            if i % _CHECK_EVERY == 0:
                check_cancelled()
            trace = engine.sample(r)
            if trace in frequency:
                frequency[trace] += 1

    pool = [t for t, _ in frequency.most_common()]
    if cfg.variant_distribution == "uniform":
        weights = np.full(len(pool), 1.0 / len(pool))
    elif cfg.variant_distribution == "zipf":
        weights = zipf_weights(len(pool), cfg.variant_skew)
    else:
        weights = np.array([frequency[t] for t in pool], dtype=float)
        weights /= weights.sum()
    # Each variant occurs at least once; the remaining traces follow the weights.
    np_rng = np.random.default_rng(r.getrandbits(64))
    counts = 1 + np_rng.multinomial(count - len(pool), weights)
    traces = [t for t, c in zip(pool, counts) for _ in range(c)]
    r.shuffle(traces)
    return traces


def _budget_message(got: int, wanted: int, attempts: int, what: str) -> str:
    return (f"Only {got} of {wanted} {what} satisfied the trace lengths and constraints after {attempts} draws. "
            f"Relax the constraints or lengths, or raise max_attempts.")


def acceptor(cfg: GenerationConfig, satisfies):
    """Return the function that tells whether a drawn trace is kept."""
    low, high = cfg.min_trace_length or 1, cfg.max_trace_length

    def accept(trace: tuple) -> bool:
        return len(trace) >= low and (high is None or len(trace) <= high) and satisfies(trace)
    return accept


# ----------------------------------------------------------------------
# Events
# ----------------------------------------------------------------------

def build_events(traces: list[tuple], cfg: GenerationConfig, profile: LogProfile | None, attributes: dict,
                 rng: np.random.Generator, warnings: list) -> pd.DataFrame:
    """Turn traces into events with timestamps and attributes.

    Args:
        traces: The activity sequences.
        cfg: The run configuration.
        profile: The profile of the reference, if any.
        attributes: The attribute models, by name.
        rng: The random generator.
        warnings: Receives messages about adjusted settings.

    Returns:
        One row per event: trace_id, position, activity, timestamp (Unix seconds) and one column
        per attribute.
    """
    lengths = np.array([len(t) for t in traces], dtype=np.int64)
    n_events = int(lengths.sum())
    width = len(str(len(traces)))
    trace_ids = np.array([f"{cfg.trace_id_prefix}{i + 1:0{width}d}" for i in range(len(traces))], dtype=object)
    trace_index = np.repeat(np.arange(len(traces)), lengths)
    first = np.concatenate([[0], np.cumsum(lengths)[:-1]]) if len(traces) else np.array([], dtype=np.int64)
    position = np.arange(n_events) - np.repeat(first, lengths)
    activity = np.empty(n_events, dtype=object)
    activity[:] = [a for t in traces for a in t]
    previous = np.empty(n_events, dtype=object)
    previous[1:] = activity[:-1]
    previous[position == 0] = None
    check_cancelled()

    starts = _trace_starts(len(traces), cfg, profile, rng)
    gaps = _gaps(activity, previous, position, trace_index, lengths, cfg, profile, rng)
    offsets = np.cumsum(gaps)
    offsets -= np.repeat(offsets[first] - gaps[first], lengths) if n_events else 0
    timestamps = np.repeat(starts, lengths) + np.round(offsets).astype(np.int64)

    columns = {
        "trace_id": trace_ids[trace_index],
        "position": position,
        "activity": activity,
        "timestamp": timestamps,
    }
    for name, model in attributes.items():
        check_cancelled()
        columns[name] = _attribute_values(model, activity, trace_index, len(traces), lengths, rng)
    return pd.DataFrame(columns)


def _resolve_start(cfg: GenerationConfig, profile: LogProfile | None) -> int:
    if cfg.timestamps.start_time:
        return parse_time(cfg.timestamps.start_time)
    if profile is not None and profile.first_timestamp is not None:
        return int(profile.first_timestamp)
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(today.timestamp())


def parse_time(text: str) -> int:
    """Parse an ISO 8601 time to Unix seconds; a time without offset is UTC."""
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(f"Invalid ISO 8601 time '{text}'.") from e
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(moment.timestamp())


def _trace_starts(n: int, cfg: GenerationConfig, profile: LogProfile | None, rng: np.random.Generator) -> np.ndarray:
    ts = cfg.timestamps
    start = _resolve_start(cfg, profile)
    end = parse_time(ts.end_time) if ts.end_time else None
    if end is not None and end < start:
        raise ValueError("timestamps.end_time is before the start time.")
    if n == 0:
        return np.array([], dtype=np.int64)
    arrival = ts.arrival if ts.arrival != "auto" else ("empirical" if profile is not None else "poisson")
    if arrival == "empirical" and (profile is None or profile.interarrival is None):
        arrival = "poisson"
    if arrival == "uniform":
        gaps = np.full(n - 1, ts.mean_interarrival)
    elif arrival == "empirical":
        gaps = profile.interarrival.sample(n - 1, rng)
    else:
        gaps = rng.exponential(ts.mean_interarrival, n - 1)
    offsets = np.concatenate([[0.0], np.cumsum(np.maximum(gaps, 0))])
    if end is not None:
        offsets = offsets / offsets[-1] * (end - start) if offsets[-1] > 0 else np.linspace(0, end - start, n)
    return start + np.round(offsets).astype(np.int64)


def _gaps(activity, previous, position, trace_index, lengths, cfg: GenerationConfig, profile: LogProfile | None,
          rng: np.random.Generator) -> np.ndarray:
    """Return the seconds between each event and the previous one of its trace (0 for the first)."""
    ts = cfg.timestamps
    mode = ts.mode if ts.mode != "auto" else ("empirical" if profile is not None else "range")
    n = len(activity)
    gaps = np.zeros(n)
    inner = position > 0
    if mode == "fixed":
        gaps[inner] = ts.step
        return gaps

    if profile is not None and profile.duration_overall is not None:
        base = profile.duration_overall
        if mode == "range":
            transform = lambda d: d.rescaled(ts.min_duration, ts.max_duration, log=True)
        else:
            transform = lambda d: d
        overall = transform(base)
        learnt = {pair: transform(d) for pair, d in profile.durations.items()}
        for pair, idx in _groups(previous, activity, inner):
            dist = learnt.get(pair, overall)
            gaps[idx] = dist.sample(len(idx), rng)
        if mode == "range":
            # The pairs are rescaled with the overall bounds; clip what falls outside.
            gaps[inner] = np.clip(gaps[inner], ts.min_duration, ts.max_duration)
    else:
        # Without learnt durations, each pair of activities gets a typical duration, log-uniform in
        # the range, around which its durations vary.
        low, high = max(ts.min_duration, 1e-3), max(ts.max_duration, 1e-3)
        for pair, idx in _groups(previous, activity, inner):
            if high <= low:
                gaps[idx] = ts.min_duration
                continue
            typical = np.exp(rng.uniform(np.log(low), np.log(high)))
            gaps[idx] = np.clip(rng.lognormal(np.log(typical), 0.5, len(idx)), ts.min_duration, ts.max_duration)
    gaps[~inner] = 0
    gaps = np.maximum(gaps, 0)

    if mode == "normalized":
        totals = np.bincount(trace_index, weights=gaps, minlength=len(lengths))
        steps = np.maximum(lengths - 1, 1)
        per_event_total = totals[trace_index]
        even = np.where(inner, ts.trace_duration / steps[trace_index], 0)
        gaps = np.where(per_event_total > 0, gaps / np.where(per_event_total > 0, per_event_total, 1) * ts.trace_duration, even)
    return gaps


def _groups(previous, activity, mask):
    """Yield ((previous, activity), indices) for the events selected by ``mask``."""
    idx = np.flatnonzero(mask)
    if not len(idx):
        return
    keys = pd.MultiIndex.from_arrays([previous[idx], activity[idx]])
    codes, uniques = pd.factorize(keys)
    order = np.argsort(codes, kind="stable")
    bounds = np.flatnonzero(np.diff(codes[order])) + 1
    for group, positions in zip(uniques, np.split(order, bounds)):
        yield tuple(group), idx[positions]


def _attribute_values(model: AttributeModel, activity, trace_index, n_traces, lengths, rng) -> np.ndarray:
    if model.level == "trace":
        values = _draw(model, model.overall, n_traces, rng)
        present = rng.random(n_traces) < model.presence_of("*")
        values[~present] = None
        return values[trace_index]
    out = np.full(len(activity), None, dtype=object)
    codes, uniques = pd.factorize(activity)
    for code, act in enumerate(uniques):
        idx = np.flatnonzero(codes == code)
        present = idx[rng.random(len(idx)) < model.presence_of(act)]
        if len(present):
            out[present] = _draw(model, model.distribution(act), len(present), rng)
    return out


def _draw(model: AttributeModel, dist, n: int, rng) -> np.ndarray:
    values = dist.sample(n, rng)
    if model.kind == "numeric":
        values = np.round(values.astype(float), model.decimals)
        out = np.empty(n, dtype=object)
        out[:] = values.astype(np.int64) if model.decimals == 0 else values
        return out
    return values


# ----------------------------------------------------------------------
# Attribute models
# ----------------------------------------------------------------------

def attribute_models(cfg: GenerationConfig, profile: LogProfile | None, activities: list[str],
                     rng: np.random.Generator, warnings: list) -> dict:
    """Return the models of the attributes to generate, by name.

    With a reference, its learnt attributes (those in ``keep_attributes``, if given) are
    overridden by the attribute specifications of the same name; other specifications add
    attributes. Without a reference, the specifications define all attributes.
    """
    models = {}
    if profile is not None:
        keep = set(cfg.keep_attributes) if cfg.keep_attributes is not None else None
        for name, model in profile.attributes.items():
            if keep is None or name in keep:
                models[name] = model
        if keep is not None and (missing := keep - set(profile.attributes)):
            warnings.append(f"keep_attributes names attributes the reference does not have: {', '.join(sorted(missing))}.")
    for spec in cfg.attributes:
        learnt = models.get(spec.name)
        models[spec.name] = override(learnt, spec, activities, rng) if learnt is not None else from_spec(spec, activities, rng)

    renamed = {}
    for name, model in models.items():
        if name in RESERVED_COLUMNS:
            warnings.append(f"Attribute '{name}' is written as '{name}_attr', since '{name}' is a column of the log.")
            name = f"{name}_attr"
        renamed[name] = model
    return renamed


def from_spec(spec: AttributeSpec, activities: list[str], rng: np.random.Generator) -> AttributeModel:
    """Build the model of an attribute from its specification."""
    presence = 1.0 - spec.null_ratio
    if spec.type == "numeric":
        overall = Parametric(spec.distribution if spec.distribution in ("normal", "lognormal") else "uniform",
                             spec.min, spec.max, spec.mean, spec.std)
        by_activity = {}
    else:
        values = list(spec.values) if spec.values else [f"{spec.name}_{i + 1}" for i in range(spec.cardinality or 5)]
        if spec.cardinality and spec.values:
            values = values[:spec.cardinality] + [f"{spec.name}_{i + 1}" for i in range(len(values), spec.cardinality)]
        if spec.weights is not None and len(values) == len(spec.weights):
            weights = spec.weights
        elif spec.distribution == "zipf":
            weights = zipf_weights(len(values), spec.skew)
        else:
            weights = None
        overall = Categorical(values, weights)
        by_activity = _per_activity_subsets(overall, spec, activities, rng)
    model = AttributeModel(spec.name, spec.level, spec.type, overall, by_activity, decimals=spec.decimals)
    _set_presence(model, spec, activities, presence)
    return model


def override(model: AttributeModel, spec: AttributeSpec, activities: list[str], rng: np.random.Generator) -> AttributeModel:
    """Apply the settings given explicitly in ``spec`` to a learnt attribute."""
    given = spec.model_fields_set
    if "type" in given and spec.type != model.kind or "values" in given and spec.values:
        return from_spec(spec, activities, rng)
    model = AttributeModel(model.name, model.level, model.kind, model.overall, dict(model.by_activity),
                           dict(model.presence), model.default_presence, model.decimals)
    if "level" in given and spec.level != model.level:
        model.level, model.by_activity = spec.level, {}
        p = 1.0 - spec.null_ratio
        model.presence, model.default_presence = ({"*": p}, p)
    if model.kind == "categorical":
        if "cardinality" in given and spec.cardinality:
            overall = model.overall
            if spec.cardinality < len(overall.values):
                overall = overall.top(spec.cardinality)
                allowed = set(overall.values)
                model.by_activity = {a: d for a, d in ((a, d.restricted(allowed)) for a, d in model.by_activity.items()) if d}
            elif spec.cardinality > len(overall.values):
                new = [f"{model.name}_{i + 1}" for i in range(len(overall.values), spec.cardinality)]
                overall = overall.extended(new)
                model.by_activity = {a: d.extended(new) for a, d in model.by_activity.items()}
            model.overall = overall
        if "distribution" in given and spec.distribution == "zipf":
            model.overall = Categorical(model.overall.values, zipf_weights(len(model.overall.values), spec.skew))
            model.by_activity = {}
        if "per_activity_cardinality" in given:
            model.by_activity = _per_activity_subsets(model.overall, spec, activities, rng)
    else:
        if "min" in given or "max" in given:
            low = spec.min if spec.min is not None else model.overall.low
            high = spec.max if spec.max is not None else model.overall.high
            model.overall = _rescale(model.overall, low, high)
            model.by_activity = {a: _rescale(d, low, high) for a, d in model.by_activity.items()}
        if "decimals" in given:
            model.decimals = spec.decimals
    if "null_ratio" in given or "activities" in given:
        _set_presence(model, spec, activities, 1.0 - spec.null_ratio,
                      learnt=None if "null_ratio" in given else model)
    return model


def _rescale(dist, low: float, high: float):
    if isinstance(dist, Empirical):
        return dist.rescaled(low, high)
    return Parametric(dist.kind, low, high, None, None)


def _per_activity_subsets(overall: Categorical, spec: AttributeSpec, activities: list[str], rng) -> dict:
    k = spec.per_activity_cardinality
    if not k or spec.level == "trace" or k >= len(overall.values):
        return {}
    subsets = {}
    for act in activities:
        chosen = rng.choice(len(overall.values), size=k, replace=False, p=overall.weights)
        subsets[act] = Categorical([overall.values[i] for i in chosen], overall.weights[chosen])
    return subsets


def _set_presence(model: AttributeModel, spec: AttributeSpec, activities: list[str], presence: float,
                  learnt: AttributeModel | None = None) -> None:
    if model.level == "trace":
        model.presence, model.default_presence = {"*": presence}, presence
        return
    allowed = set(spec.activities) if spec.activities else None
    model.presence = {
        a: (learnt.presence_of(a) if learnt is not None else presence) if allowed is None or a in allowed else 0.0
        for a in activities
    }
    model.default_presence = 0.0 if allowed is not None else (learnt.default_presence if learnt is not None else presence)


def to_iso(seconds: pd.Series) -> pd.Series:
    """Format Unix seconds as ISO 8601 UTC times, e.g. 2025-01-01T09:00:00Z."""
    return pd.to_datetime(seconds, unit="s", utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
