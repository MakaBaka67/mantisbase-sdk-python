# Python SDK

The Python SDK calls a running MantisBase server. It uses only the standard library.

To embed the server inside a Python program, install the `mantisbase` package instead. The `mantisbase-sdk` package is the HTTP client.

The examples use a server at `http://localhost:7070`, an entity named `posts`, and an auth entity named `users`.

## Install

```bash
pip install mantisbase-sdk
```

You need Python 3.10 or later.

## Create a client

```python
from mantisbase_sdk import MantisBase

mb = MantisBase("http://localhost:7070")
```

## Sign in

The client keeps the token and sends it with every request. It refreshes tokens that are about to expire.

```python
mb.auth("users").login("user@example.com", "secret")

# Sign in as an admin to manage schemas and settings.
mb.admins.login("admin@example.com", "secret")
```

To use an API key, save it in the auth store:

```python
mb.auth_store.save("mb_sk_...")
```

To keep the session between runs, pass a `FileAuthStore("session.json")` when you create the client. Call `mb.auth("users").logout()` to end a session.

## Work with records

```python
posts = mb.entity("posts")

post = posts.create({"title": "Hello", "status": "published"})
same = posts.get_one(post["id"])
posts.update(post["id"], {"title": "Hello again"})
posts.delete(post["id"])
```

## List and filter records

```python
page = mb.entity("posts").get_list(
    limit=20,
    filter={"status": "published"},
    sort="-created",
)

for post in page["items"]:
    print(post["title"])

if page["has_more"]:
    next_page = mb.entity("posts").get_list(limit=20, after=page["cursor"])
```

`get_full_list()` follows the cursor and returns every matching record.

## Upload files

```python
post = mb.entity("posts").create(
    {"title": "With a file"},
    files={"attachment": ("hello.txt", b"hello", "text/plain")},
)
name = post["attachment"]

url = mb.files.url("posts", name)
body = mb.files.get("posts", name)
```

## Listen for changes

```python
import time

stop = mb.entity("posts").subscribe("*", lambda event: print(event))

time.sleep(60)

# Later, to stop listening:
stop()
```

Subscriptions run in the background. `subscribe()` uses server-sent events. `subscribe_ws()` takes the same arguments and uses a WebSocket.

## Handle errors

Failed requests raise a `ClientResponseError`.

```python
from mantisbase_sdk import ClientResponseError

try:
    mb.entity("posts").get_one("missing")
except ClientResponseError as err:
    print(err.status, err)
```

## Call custom routes

Pass `raw=True` to read the response body as it is. This suits routes defined in server scripts.

```python
result = mb.send("GET", "/api/v1/custom/health", raw=True)
```
