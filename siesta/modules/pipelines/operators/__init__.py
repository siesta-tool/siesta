"""
The operator catalog of the pipelines module.

Importing this package registers every operator in ``REGISTRY``.
"""
from siesta.modules.pipelines.operators.base import REGISTRY, NodeContext, Operator, Port  # noqa: F401
from siesta.modules.pipelines.operators import conditions, methods, sinks  # noqa: F401  (registration)

CATEGORIES = ("source", "query", "mining", "analyser", "condition", "sink")


def catalog() -> list[dict]:
    """Describe every operator, ordered by category and id."""
    order = {c: i for i, c in enumerate(CATEGORIES)}
    return [op.describe() for op in sorted(REGISTRY.values(), key=lambda o: (order.get(o.category, 99), o.id))]
