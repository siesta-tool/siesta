"""
In-process notifications between components.

A component publishes a notification on a topic; the handlers subscribed to that topic are called
synchronously in the publishing thread. Handlers must therefore return quickly (for example, by
putting the payload on a queue), and their exceptions are logged and never reach the publisher.

Topics:

    log.indexed        Events were added to a log: ``{"storage_namespace", "log_name",
                       "event_count", "batches"}``. Published by batch indexing and by each
                       streaming micro-batch.
    pipeline.finished  A pipeline run terminated: ``{"pipeline_id", "pid", "state", "alerted"}``.

Notifications do not cross process boundaries.
"""
import logging
import threading
from typing import Any, Callable, Dict, List

logger = logging.getLogger(__name__)

Handler = Callable[[Dict[str, Any]], None]

_handlers: Dict[str, List[Handler]] = {}
_lock = threading.Lock()


def subscribe(topic: str, handler: Handler) -> None:
    """Call ``handler`` with the payload of every notification published on ``topic``."""
    with _lock:
        _handlers.setdefault(topic, []).append(handler)


def unsubscribe(topic: str, handler: Handler) -> None:
    """Stop calling ``handler`` for ``topic``; does nothing if it is not subscribed."""
    with _lock:
        if handler in _handlers.get(topic, []):
            _handlers[topic].remove(handler)


def publish(topic: str, payload: Dict[str, Any]) -> None:
    """Notify the handlers subscribed to ``topic``."""
    with _lock:
        handlers = list(_handlers.get(topic, []))
    for handler in handlers:
        try:
            handler(dict(payload))
        except Exception:
            logger.exception(f"Handler of '{topic}' failed.")
