# MantisBase Python SDK

Official Python HTTP SDK for [MantisBase](https://github.com/allankoechke/mantisbase).

`pip install mantisbase` is the in-process engine binding. This package is the HTTP client:

```bash
pip install mantisbase-sdk
```

```python
from mantisbase_sdk import MantisBase

mb = MantisBase("http://localhost:7070")
mb.admins.auth_with_password("admin@example.com", "secret")
mb.auth("users").login("user@example.com", "secret")
mb.auth("users").refresh()

page = mb.entity("posts").get_list(limit=20, filter={"status": "published"}, expand="author")
created = mb.entity("posts").create(
    {"title": "Hello"},
    files={"image": ("hello.txt", b"hello", "text/plain")},
)
body = mb.files.get("posts", created["image"])

settings = mb.settings.get()
mb.settings.set_value("orgName", settings.get("orgName") or "Acme")

mb.entity("posts").subscribe("*", lambda e: print(e))
mb.entity("posts").subscribe_ws("*", lambda e: print(e))
mb.realtime.create_channel({"name": "room", "subscribe": "public"})
mb.realtime.subscribe("ch:room", lambda e: print(e))
mb.realtime.publish("room", {"text": "hello"})

# Admin only
channels = mb.realtime.list_channels()
check = mb.schemas.check_rule("@auth.id == @req.body.owner")
keys = mb.auth("users").list_api_keys(user_id="USER_ID")

# Custom JS routes often return raw JSON (no envelope)
print(mb.send("GET", "/api/v1/custom/health", raw=True))
```

HTTP uses the standard library (`urllib.request` and a small RFC 6455 client). There is no async client in this release. Tokens that expire within 30 seconds refresh automatically.

## Uploading files with records

When `create()` or `update()` is given `files`, the record is sent as multipart form data:

- Booleans, dicts, and lists are JSON-encoded, so `True` is sent as `true` and `{"a": True}` as `{"a": true}`.
- `None` is sent as an empty value. The server stores it as null, or as an empty list for a multi-file field. On update this clears the field, so leave a field out to keep its current value.
- Strings are sent unchanged. To store a plain string in a `json` field, pass `json.dumps(value)`. The server trims surrounding whitespace and treats an empty string as null.

## Realtime events

SSE and WebSocket subscriptions deliver each event once per callback.

- A change or channel event goes to subscribers of its topic. A change to a row reaches both `posts` and `posts:<id>` subscribers, and `posts:*` works like `posts`.
- Events about the connection itself go to every subscriber. These include `connected`, `subscribed`, `ping`, `error`, `disconnect`, and replies to WebSocket channel commands.
- `*` receives every event on the connection.

If the same callback is registered on several matching topics, it is still called once per event.

Every event is a dict with a `type` field. SSE and WebSocket use the same names, so one callback can handle both.

| `type` | Transport | Other fields |
| --- | --- | --- |
| `connected` | Both | `client_id`, `topics`. SSE adds `timestamp`, and `denied` when a topic was refused. |
| `subscribed` | WebSocket | `topics`, `denied` |
| `change` | Both | `topic`, `action` (`insert`, `update`, `delete`), `entity`, `row_id`, `timestamp`, `data` (`None` on delete) |
| `channel.message` | Both | `topic`, `timestamp`, `data` |
| `channel.closed` | Both | `topic`, `reason` (`deleted`, `owner_disconnected`) |
| `channel.created` | WebSocket | `name`, `topic`, `publish`, `subscribe` |
| `channel.published` | WebSocket | `topic`, `delivered` |
| `channel.deleted` | WebSocket | `name`, `topic` |
| `ping` | SSE | None. Sent about every 30 seconds. |
| `error` | Both | `message`, for example `token_expired`. SSE also keeps `reason` when the server sends one. |
| `disconnect` | Both | `reason`, plus `code` when the WebSocket server sent one. The client then reconnects. |

`realtime.subscribe_sse()` is lower level and passes the raw SSE event name and payload unchanged.

## Docs

```bash
pip install pdoc
PYTHONPATH=src pdoc -o docs mantisbase_sdk
```

## Tests

```bash
pip install -e . pytest ruff
PYTHONPATH=src python -m unittest discover -s tests/unit -v
MB_INTEGRATION=1 PYTHONPATH=src python -m unittest tests.integration.test_live -v
```

`MB_TEST_VERSION` pins the GitHub Release tag (default `v0.5.0-alpha.2`). `MB_TEST_BIN` can point at a local binary. Unit tests mock HTTP and check the request each public method sends. When you add a method, add a case for it to `CASES` in `tests/unit/test_client.py`. Integration tests download a release unless `MB_TEST_BIN` is set.

## License

MIT
