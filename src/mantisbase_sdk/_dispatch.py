"""Routing of realtime events to subscribers, shared by SSE and WebSocket."""

from __future__ import annotations

import inspect
from typing import Any, Callable

Handlers = dict[str, list[Callable[[Any], None]]]

# Replies to WebSocket channel commands carry a topic, but the sender may not subscribe to it.
_COMMAND_REPLIES = {"channel.created", "channel.published", "channel.deleted"}


def _text(rec: dict[str, Any], key: str) -> str:
    value = rec.get(key)
    return value if isinstance(value, str) else ""


def _topics_for(handlers: Handlers, data: Any) -> list[str]:
    rec = data if isinstance(data, dict) else {}
    topic = _text(rec, "topic")
    entity = _text(rec, "entity")
    if (not topic and not entity) or _text(rec, "type") in _COMMAND_REPLIES:
        return list(handlers)
    topics = ["*", topic]
    if entity:
        # The server sends one frame per connection and tags it with the row topic when
        # that is subscribed too, so entity-wide subscribers must match on the entity.
        topics += [entity, f"{entity}:*"]
    return [t for t in dict.fromkeys(topics) if t]


def _same(a: Callable[[Any], None], b: Callable[[Any], None]) -> bool:
    # Each access to a bound method creates a new object.
    return a is b or (inspect.isroutine(a) and inspect.isroutine(b) and a == b)


def dispatch_event(handlers: Handlers, data: Any) -> None:
    """Call each callback that matches ``data`` once.

    Events without a topic concern the whole connection and go to every subscriber.
    """
    called: list[Callable[[Any], None]] = []
    for topic in _topics_for(handlers, data):
        for cb in list(handlers.get(topic) or []):
            if any(_same(cb, other) for other in called):
                continue
            called.append(cb)
            cb(data)
