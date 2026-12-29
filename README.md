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

`MB_TEST_VERSION` pins the GitHub Release tag (default `v0.5.0-alpha.2`). `MB_TEST_BIN` can point at a local binary. Unit tests mock HTTP and cover each public method with a success case and a main HTTP failure. Integration tests download a release unless `MB_TEST_BIN` is set.

## License

MIT
