"""Sampling distributions of the generation module.

``Empirical`` approximates a learnt numeric distribution by its quantiles and samples it by
inverse transform. ``Parametric`` covers the distributions of a specification, and
``Categorical`` a finite set of weighted values. All sample with a ``numpy.random.Generator``.
"""
from dataclasses import dataclass, field

import numpy as np

# Quantile levels at which learnt numeric distributions are kept.
QUANTILE_PROBS = [round(p, 4) for p in np.linspace(0.0, 1.0, 51)]


@dataclass
class Empirical:
    """A numeric distribution given by its quantiles at ``QUANTILE_PROBS`` (or evenly spaced levels)."""
    quantiles: np.ndarray

    def __post_init__(self):
        self.quantiles = np.sort(np.asarray(self.quantiles, dtype=float))

    @property
    def low(self) -> float:
        return float(self.quantiles[0])

    @property
    def high(self) -> float:
        return float(self.quantiles[-1])

    def sample(self, n: int, rng: np.random.Generator) -> np.ndarray:
        """Draw ``n`` values by linear interpolation of the inverse distribution function."""
        levels = np.linspace(0.0, 1.0, len(self.quantiles))
        return np.interp(rng.random(n), levels, self.quantiles)

    def rescaled(self, low: float, high: float, log: bool = False) -> "Empirical":
        """Return the distribution mapped linearly (or on a log1p scale) onto [low, high]."""
        q = np.log1p(np.maximum(self.quantiles, 0)) if log else self.quantiles
        lo, hi = (np.log1p(low), np.log1p(high)) if log else (low, high)
        span = q[-1] - q[0]
        mapped = np.full_like(q, (lo + hi) / 2) if span <= 0 else lo + (q - q[0]) / span * (hi - lo)
        return Empirical(np.expm1(mapped) if log else mapped)

    @classmethod
    def from_values(cls, values) -> "Empirical":
        return cls(np.quantile(np.asarray(values, dtype=float), np.linspace(0.0, 1.0, len(QUANTILE_PROBS))))


@dataclass
class Parametric:
    """A uniform, normal or lognormal distribution, clipped to [low, high] when bounds are given."""
    kind: str
    low: float | None = None
    high: float | None = None
    mean: float | None = None
    std: float | None = None

    def sample(self, n: int, rng: np.random.Generator) -> np.ndarray:
        low = 0.0 if self.low is None else self.low
        high = (low + 100.0) if self.high is None else self.high
        mean = (low + high) / 2 if self.mean is None else self.mean
        std = self.std if self.std is not None else ((high - low) / 6 or 1.0)
        if self.kind == "normal":
            values = rng.normal(mean, std, n)
        elif self.kind == "lognormal":
            # Parameters of the underlying normal distribution that give the requested mean and std.
            mean = max(mean, 1e-9)
            sigma2 = np.log1p((std / mean) ** 2)
            values = rng.lognormal(np.log(mean) - sigma2 / 2, np.sqrt(sigma2), n)
        else:
            values = rng.uniform(low, high, n)
        if self.low is not None or self.high is not None:
            values = np.clip(values, self.low if self.low is not None else -np.inf,
                             self.high if self.high is not None else np.inf)
        return values


@dataclass
class Categorical:
    """A finite set of values with relative weights."""
    values: list
    weights: np.ndarray = field(default=None)

    def __post_init__(self):
        weights = np.ones(len(self.values)) if self.weights is None else np.asarray(self.weights, dtype=float)
        total = weights.sum()
        self.weights = weights / total if total > 0 else np.full(len(self.values), 1.0 / max(len(self.values), 1))

    def sample(self, n: int, rng: np.random.Generator) -> np.ndarray:
        if not self.values:
            return np.full(n, None, dtype=object)
        out = np.empty(n, dtype=object)
        out[:] = [self.values[i] for i in rng.choice(len(self.values), size=n, p=self.weights)]
        return out

    def top(self, k: int) -> "Categorical":
        """Keep the ``k`` most frequent values."""
        order = np.argsort(-self.weights, kind="stable")[:k]
        return Categorical([self.values[i] for i in order], self.weights[order])

    def restricted(self, allowed: set) -> "Categorical | None":
        """Keep only the allowed values; None if none is left."""
        keep = [i for i, v in enumerate(self.values) if v in allowed]
        return Categorical([self.values[i] for i in keep], self.weights[keep]) if keep else None

    def extended(self, new_values: list) -> "Categorical":
        """Add values, each with the mean weight of the existing ones."""
        mean = self.weights.mean() if len(self.weights) else 1.0
        return Categorical(self.values + new_values, np.concatenate([self.weights, np.full(len(new_values), mean)]))


def zipf_weights(k: int, skew: float) -> np.ndarray:
    """Return the normalised weights 1 / rank^skew of ranks 1..k."""
    weights = 1.0 / np.arange(1, k + 1) ** skew
    return weights / weights.sum()


def js_divergence(p: dict, q: dict) -> float:
    """Return the Jensen-Shannon divergence (base 2, in [0, 1]) of two frequency dictionaries."""
    keys = sorted(set(p) | set(q), key=str)
    if not keys:
        return 0.0
    a = np.array([p.get(k, 0) for k in keys], dtype=float)
    b = np.array([q.get(k, 0) for k in keys], dtype=float)
    if a.sum() == 0 or b.sum() == 0:
        return 1.0
    a, b = a / a.sum(), b / b.sum()
    m = (a + b) / 2

    def kl(x, y):
        mask = x > 0
        return float(np.sum(x[mask] * np.log2(x[mask] / y[mask])))

    return round(max(0.0, (kl(a, m) + kl(b, m)) / 2), 6)


def ks_statistic(a: np.ndarray, b: np.ndarray) -> float:
    """Return the two-sample Kolmogorov-Smirnov statistic of two samples."""
    a, b = np.sort(np.asarray(a, dtype=float)), np.sort(np.asarray(b, dtype=float))
    if len(a) == 0 or len(b) == 0:
        return 1.0
    grid = np.concatenate([a, b])
    cdf_a = np.searchsorted(a, grid, side="right") / len(a)
    cdf_b = np.searchsorted(b, grid, side="right") / len(b)
    return round(float(np.max(np.abs(cdf_a - cdf_b))), 6)
