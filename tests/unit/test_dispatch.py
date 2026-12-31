import unittest

from mantisbase_sdk import AuthStore, MantisBase
from mantisbase_sdk.ws import RealtimeWs

TOPICS = ["*", "posts", "posts:*", "posts:1", "posts:2", "other", "ch:room"]


def _change(topic, row_id="1"):
    return {"action": "update", "entity": "posts", "row_id": row_id, "topic": topic, "data": {"id": row_id}}


class DispatchTests(unittest.TestCase):
    def _transports(self):
        mb = MantisBase("http://127.0.0.1:1", auth_store=AuthStore())
        yield "sse", mb._sse_handlers, lambda event: mb._on_sse(event.get("type", "change"), event)
        rt = RealtimeWs("ws://127.0.0.1:1/api/v1/realtime/ws")
        yield "ws", rt._handlers, rt._on_message

    def _counts(self, event):
        """Return the call count per topic, after checking both transports agree."""
        results = []
        for _name, handlers, deliver in self._transports():
            seen = {topic: [] for topic in TOPICS}
            for topic in TOPICS:
                handlers[topic] = [seen[topic].append]
            deliver(event)
            results.append({topic: len(events) for topic, events in seen.items() if events})
        self.assertEqual(results[0], results[1])
        return results[0]

    def test_entity_change(self):
        self.assertEqual(
            self._counts(_change("posts")),
            {"*": 1, "posts": 1, "posts:*": 1},
        )

    def test_row_change_reaches_entity_subscribers(self):
        self.assertEqual(
            self._counts(_change("posts:2", "2")),
            {"*": 1, "posts": 1, "posts:*": 1, "posts:2": 1},
        )

    def test_channel_events(self):
        for event in (
            {"topic": "ch:room", "data": {"entity": "posts", "topic": "posts"}},
            {"type": "channel.message", "topic": "ch:room", "data": {}},
            {"topic": "ch:room", "reason": "deleted"},
            {"type": "channel.closed", "topic": "ch:room", "reason": "deleted"},
        ):
            with self.subTest(event=event):
                self.assertEqual(self._counts(event), {"*": 1, "ch:room": 1})

    def test_unsubscribed_topic_only_reaches_wildcard(self):
        self.assertEqual(self._counts({"topic": "ch:gone", "data": {}}), {"*": 1})

    def test_connection_events_reach_everyone_once(self):
        for event in (
            {"client_id": "rt_1", "topics": ["posts"]},
            {"type": "subscribed", "topics": ["posts"], "denied": []},
            {"type": "keepalive"},
            {"type": "error", "message": "nope"},
            {"type": "disconnect", "reason": "idle_timeout"},
            {"type": "channel.created", "name": "new", "topic": "ch:new"},
            {"type": "channel.published", "topic": "ch:room", "delivered": 1},
            {"type": "channel.deleted", "name": "room", "topic": "ch:room"},
        ):
            with self.subTest(event=event):
                self.assertEqual(self._counts(event), {topic: 1 for topic in TOPICS})

    def test_shared_callback_called_once(self):
        class Listener:
            def __init__(self):
                self.seen = []

            def on_event(self, event):
                self.seen.append(event)

        for name, handlers, deliver in self._transports():
            with self.subTest(transport=name):
                seen, listener = [], Listener()
                for topic in ("*", "posts", "posts:1"):
                    handlers[topic] = [seen.append, listener.on_event]
                deliver(_change("posts:1"))
                deliver({"type": "disconnect", "reason": "closed"})
                self.assertEqual(len(seen), 2)
                self.assertEqual(len(listener.seen), 2)


if __name__ == "__main__":
    unittest.main()
