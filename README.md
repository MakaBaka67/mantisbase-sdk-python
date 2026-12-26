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
page = mb.entity("posts").get_list(limit=20, filter={"status": "published"})
print(page["items"])

# Custom script routes often return raw JSON
print(mb.send("GET", "/api/v1/custom/health", raw=True))
```

HTTP uses the standard library (`urllib.request` / `http.client`). There is no async client in this release.

## Tests

```bash
pip install -e . pytest ruff
pytest tests/unit
pytest tests/integration -m integration
```

`MB_TEST_VERSION` pins the GitHub Release tag (default `v0.4.10`). `MB_TEST_BIN` can point at a local binary.

## License

MIT
