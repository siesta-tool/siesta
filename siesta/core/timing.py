"""Optional timing of function calls, enabled by the ``enable_timing`` configuration key."""
import logging
import time
from typing import Callable, ParamSpec, TypeVar

from siesta.core.config import get_system_config

P = ParamSpec("P")  # The parameter types (positional and keyword) of the timed function.
R = TypeVar("R")  # The return type of the timed function.

logger = logging.getLogger(__name__)


def timed(func: Callable[P, R], prefix: str = "", *args: P.args, **kwargs: P.kwargs) -> R:
    """Call ``func`` with the given arguments and log its duration if timing is enabled.

    Args:
        func: The function to call.
        prefix: Text prepended to the function name in the log message.
        *args: Positional arguments for ``func``.
        **kwargs: Keyword arguments for ``func``.

    Returns:
        The return value of ``func``.
    """
    if not get_system_config().get("enable_timing", False):
        return func(*args, **kwargs)
    start = time.perf_counter()
    result = func(*args, **kwargs)
    logger.info(f"{prefix}{func.__name__} took {time.perf_counter() - start:.6f} seconds")
    return result