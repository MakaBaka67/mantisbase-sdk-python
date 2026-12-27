from __future__ import annotations

import json
import uuid
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen

from .auth_store import AuthStore, token_expires_soon
from .errors import ClientResponseError


def _encode_multipart(fields: dict[str, Any], files: dict[str, tuple[str, bytes, str]]) -> tuple[bytes, str]:
    boundary = uuid.uuid4().hex
    chunks: list[bytes] = []
    for name, value in fields.items():
        chunks.append(f"--{boundary}\r\n".encode())
        chunks.append(f'Content-Disposition: form-data; name="{name}"\r\n\r\n'.encode())
        chunks.append(str(value).encode())
        chunks.append(b"\r\n")
    for name, (filename, content, content_type) in files.items():
        chunks.append(f"--{boundary}\r\n".encode())
        chunks.append(
            f'Content-Disposition: form-data; name="{name}"; filename="{filename}"\r\n'.encode()
        )
        chunks.append(f"Content-Type: {content_type}\r\n\r\n".encode())
        chunks.append(content)
        chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


class MantisBase:
    def __init__(self, base_url: str = "http://localhost:7070", auth_store: AuthStore | None = None, timeout: float = 30):
        self.base_url = base_url.rstrip("/")
        self.auth_store = auth_store or AuthStore()
        self.timeout = timeout
        self.refresh_path: str | None = None
        self.admins = AdminService(self)
        self.schemas = SchemaService(self)
        self.files = FileService(self)
        self.sys = SysService(self)
        self.realtime = RealtimeService(self)

    def api_url(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        p = path if path.startswith("/") else f"/{path}"
        if p.startswith("/api/v1"):
            return f"{self.base_url}{p}"
        return f"{self.base_url}/api/v1{p}"

    def health(self) -> dict[str, Any]:
        return self.send("GET", "/health", raw=True)

    def metrics(self) -> str:
        return self.send("GET", "/metrics", raw=True)

    def auth(self, entity: str | None = None) -> "AuthService":
        return AuthService(self, entity)

    def entity(self, name: str) -> "EntityService":
        return EntityService(self, name)

    def send(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: Any = None,
        headers: dict[str, str] | None = None,
        raw: bool = False,
        files: dict[str, tuple[str, bytes, str]] | None = None,
        form: dict[str, Any] | None = None,
        skip_refresh: bool = False,
    ) -> Any:
        if not skip_refresh:
            self._maybe_refresh(path)
        url = self.api_url(path)
        if query:
            q = {k: v for k, v in query.items() if v is not None}
            if q:
                url = f"{url}?{urlencode(q, doseq=True)}"
        hdrs = dict(headers or {})
        if self.auth_store.token and "Authorization" not in hdrs:
            hdrs["Authorization"] = f"Bearer {self.auth_store.token}"
        data = None
        if files or form:
            payload, ctype = _encode_multipart(form or {}, files or {})
            data = payload
            hdrs["Content-Type"] = ctype
        elif body is not None:
            data = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        req = Request(url, data=data, method=method.upper(), headers=hdrs)
        try:
            with urlopen(req, timeout=self.timeout) as resp:
                raw_body = resp.read()
                ctype = resp.headers.get("Content-Type", "")
                status = resp.status
        except HTTPError as err:
            raw_body = err.read()
            parsed = _parse_body(raw_body, err.headers.get("Content-Type", "") if err.headers else "")
            raise ClientResponseError(
                _error_message(parsed, err.code),
                url=url,
                status=err.code,
                response=parsed,
                original_error=err,
            ) from err
        except URLError as err:
            raise ClientResponseError(str(err.reason), url=url, status=0, original_error=err) from err

        parsed = _parse_body(raw_body, ctype)
        if raw:
            return parsed
        if isinstance(parsed, dict) and "data" in parsed and "status" in parsed:
            return parsed["data"]
        return parsed

    def file_url(self, entity: str, filename: str) -> str:
        return self.api_url(f"/files/{entity}/{filename}")

    def remember_auth(self, kind: str, entity: str | None = None) -> None:
        if kind == "admin":
            self.refresh_path = "/sys/admins/refresh"
        elif entity:
            self.refresh_path = f"/auth/{entity}/refresh"
        else:
            self.refresh_path = None

    def _maybe_refresh(self, path: str) -> None:
        if not self.auth_store.token or not self.refresh_path:
            return
        if "/refresh" in path or "/login" in path or "/logout" in path:
            return
        if not token_expires_soon(self.auth_store.token):
            return
        data = self.send("POST", self.refresh_path, skip_refresh=True)
        self.auth_store.save(data["token"], data.get("user") or self.auth_store.record)


def _parse_body(raw_body: bytes, ctype: str) -> Any:
    if not raw_body:
        return None
    text = raw_body.decode("utf-8", errors="replace")
    if "json" in (ctype or "") or text[:1] in "{[":
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    return text


def _error_message(parsed: Any, status: int) -> str:
    if isinstance(parsed, dict) and parsed.get("error"):
        return str(parsed["error"])
    return f"Request failed with status {status}"


class AuthService:
    def __init__(self, client: MantisBase, entity: str | None):
        self.client = client
        self.entity_name = entity

    def _entity(self) -> str:
        if not self.entity_name:
            raise ClientResponseError("auth entity name is required")
        return self.entity_name

    def verify(self):
        return self.client.send("GET", "/auth/verify")

    def methods(self):
        return self.client.send("GET", f"/auth/{self._entity()}/methods")

    def login(self, identity: str, password: str):
        data = self.client.send("POST", f"/auth/{self._entity()}/login", body={"identity": identity, "password": password})
        self.client.auth_store.save(data["token"], data.get("user"))
        self.client.remember_auth("user", self._entity())
        return data

    def auth_with_password(self, identity: str, password: str):
        return self.login(identity, password)

    def request_otp(self, email: str):
        return self.client.send("POST", f"/auth/{self._entity()}/otp/request", body={"email": email})

    def login_with_otp(self, email: str, otp: str):
        data = self.client.send("POST", f"/auth/{self._entity()}/otp/login", body={"email": email, "otp": otp})
        self.client.auth_store.save(data["token"], data.get("user"))
        self.client.remember_auth("user", self._entity())
        return data

    def request_verification(self, email: str):
        return self.client.send("POST", f"/auth/{self._entity()}/verify-email/request", body={"email": email})

    def confirm_verification(self, token: str):
        return self.client.send("POST", f"/auth/{self._entity()}/verify-email", body={"token": token})

    def confirm_verification_from_link(self, token: str):
        return self.client.send(
            "GET", f"/auth/{self._entity()}/verify-email", query={"token": token}, raw=True
        )

    def request_password_reset(self, email: str):
        return self.client.send("POST", f"/auth/{self._entity()}/password-reset/request", body={"email": email})

    def confirm_password_reset(self, token: str, password: str):
        return self.client.send(
            "POST", f"/auth/{self._entity()}/password-reset", body={"token": token, "password": password}
        )

    def password_reset_url(self, token: str) -> str:
        url = self.client.api_url(f"/auth/{self._entity()}/password-reset")
        return f"{url}?{urlencode({'token': token})}"

    def refresh(self):
        data = self.client.send("POST", f"/auth/{self._entity()}/refresh", skip_refresh=True)
        self.client.auth_store.save(data["token"], data.get("user") or self.client.auth_store.record)
        self.client.remember_auth("user", self._entity())
        return data

    def logout(self):
        try:
            return self.client.send("POST", f"/auth/{self._entity()}/logout", skip_refresh=True)
        finally:
            self.client.auth_store.clear()
            self.client.remember_auth("user")

    def list_api_keys(self):
        return self.client.send("GET", f"/auth/{self._entity()}/api-keys")

    def create_api_key(self, body: dict[str, Any]):
        return self.client.send("POST", f"/auth/{self._entity()}/api-keys", body=body)

    def delete_api_key(self, id: str):
        return self.client.send("DELETE", f"/auth/{self._entity()}/api-keys/{id}")

    def oauth_authorize_url(self, provider: str, redirect_uri: str | None = None) -> str:
        url = self.client.api_url(f"/auth/{self._entity()}/oauth/authorize/{provider}")
        if redirect_uri:
            return f"{url}?{urlencode({'redirect_uri': redirect_uri})}"
        return url

    def oauth_providers(self):
        return self.client.send("GET", f"/auth/{self._entity()}/oauth/providers")

    def oauth_accounts(self):
        return self.client.send("GET", f"/auth/{self._entity()}/oauth/accounts")

    def oauth_link(self, provider: str):
        return self.client.send("POST", f"/auth/{self._entity()}/oauth/link/{provider}")

    def oauth_unlink(self, provider: str):
        return self.client.send("DELETE", f"/auth/{self._entity()}/oauth/link/{provider}")


class AdminService:
    def __init__(self, client: MantisBase):
        self.client = client

    def login(self, identity: str, password: str):
        data = self.client.send("POST", "/sys/admins/login", body={"identity": identity, "password": password})
        self.client.auth_store.save(data["token"], data.get("user"))
        self.client.remember_auth("admin")
        return data

    def auth_with_password(self, identity: str, password: str):
        return self.login(identity, password)

    def refresh(self):
        data = self.client.send("POST", "/sys/admins/refresh", skip_refresh=True)
        self.client.auth_store.save(data["token"], data.get("user") or self.client.auth_store.record)
        self.client.remember_auth("admin")
        return data

    def logout(self):
        try:
            return self.client.send("POST", "/sys/admins/logout", skip_refresh=True)
        finally:
            self.client.auth_store.clear()
            self.client.remember_auth("admin")

    def setup(self, body: dict[str, Any]):
        return self.client.send("POST", "/sys/admins/setup", body=body)

    def list(self):
        return self.client.send("GET", "/sys/admins")

    def create(self, body: dict[str, Any]):
        return self.client.send("POST", "/sys/admins", body=body)

    def get(self, id: str):
        return self.client.send("GET", f"/sys/admins/{id}")

    def update(self, id: str, body: dict[str, Any]):
        return self.client.send("PATCH", f"/sys/admins/{id}", body=body)

    def delete(self, id: str):
        return self.client.send("DELETE", f"/sys/admins/{id}")


class EntityService:
    def __init__(self, client: MantisBase, name: str):
        self.client = client
        self.name = name

    def get_list(self, limit: int | None = None, after: str | None = None, filter: Any = None, sort: str | None = None, fields: str | None = None, expand: str | None = None):
        query: dict[str, Any] = {"limit": limit, "after": after, "sort": sort, "fields": fields, "expand": expand}
        if filter is not None:
            query["filter"] = filter if isinstance(filter, str) else json.dumps(filter)
        return self.client.send("GET", f"/entities/{self.name}", query=query)

    def list(self, **kwargs):
        return self.get_list(**kwargs)

    def get_full_list(self, **kwargs):
        items = []
        after = kwargs.get("after")
        while True:
            page = self.get_list(**{**kwargs, "after": after, "limit": kwargs.get("limit") or 100})
            items.extend(page.get("items") or [])
            if not page.get("has_more") or not page.get("cursor"):
                break
            after = page["cursor"]
        return items

    def get_one(self, id: str, fields: str | None = None, expand: str | None = None):
        return self.client.send("GET", f"/entities/{self.name}/{id}", query={"fields": fields, "expand": expand})

    def create(self, body: dict[str, Any], files: dict[str, tuple[str, bytes, str]] | None = None):
        if files:
            return self.client.send("POST", f"/entities/{self.name}", form=body, files=files)
        return self.client.send("POST", f"/entities/{self.name}", body=body)

    def update(self, id: str, body: dict[str, Any], files: dict[str, tuple[str, bytes, str]] | None = None):
        if files:
            return self.client.send("PATCH", f"/entities/{self.name}/{id}", form=body, files=files)
        return self.client.send("PATCH", f"/entities/{self.name}/{id}", body=body)

    def delete(self, id: str):
        return self.client.send("DELETE", f"/entities/{self.name}/{id}")

    def batch_create(self, records: list[dict[str, Any]]):
        return self.client.send("POST", f"/batch/entities/{self.name}", body=records)

    def batch_update(self, records: list[dict[str, Any]]):
        return self.client.send("PATCH", f"/batch/entities/{self.name}", body=records)

    def batch_delete(self, ids: list[Any]):
        return self.client.send("DELETE", f"/batch/entities/{self.name}", body=ids)


class SchemaService:
    def __init__(self, client: MantisBase):
        self.client = client

    def list(self):
        return self.client.send("GET", "/schemas")

    def get(self, name_or_id: str):
        return self.client.send("GET", f"/schemas/{name_or_id}")

    def create(self, body: dict[str, Any]):
        return self.client.send("POST", "/schemas", body=body)

    def update(self, name_or_id: str, body: dict[str, Any]):
        return self.client.send("PATCH", f"/schemas/{name_or_id}", body=body)

    def delete(self, name_or_id: str):
        return self.client.send("DELETE", f"/schemas/{name_or_id}")


class FileService:
    def __init__(self, client: MantisBase):
        self.client = client

    def url(self, entity: str, filename: str) -> str:
        return self.client.file_url(entity, filename)

    def get(self, entity: str, filename: str):
        return self.client.send("GET", f"/files/{entity}/{filename}", raw=True)

    def patch_rules(self, entity: str, filename: str, body: dict[str, Any]):
        return self.client.send("PATCH", f"/files/{entity}/{filename}", body=body)

    def list_custom(self):
        return self.client.send("GET", "/files")

    def upload_custom(self, filename: str, content: bytes, content_type: str = "application/octet-stream"):
        return self.client.send("POST", "/files", files={"file": (filename, content, content_type)})

    def get_custom(self, file: str):
        return self.client.send("GET", f"/files/@scripts/{file}", raw=True)

    def patch_custom(self, file: str, body: dict[str, Any]):
        return self.client.send("PATCH", f"/files/@scripts/{file}", body=body)

    def delete_custom(self, file: str):
        return self.client.send("DELETE", f"/files/@scripts/{file}")


class RealtimeService:
    def __init__(self, client: MantisBase):
        self.client = client

    def subscribe_sse(self, topics: str, on_event: Callable[[str, Any], None], timeout: float = 5) -> None:
        url = self.client.api_url("/realtime")
        if topics:
            url = f"{url}?topics={topics}"
        headers = {}
        if self.client.auth_store.token:
            headers["Authorization"] = f"Bearer {self.client.auth_store.token}"
        req = Request(url, headers=headers)
        with urlopen(req, timeout=timeout) as resp:
            event = "message"
            data_lines: list[str] = []
            while True:
                line = resp.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").rstrip("\r\n")
                if text.startswith("event:"):
                    event = text.split(":", 1)[1].strip()
                elif text.startswith("data:"):
                    data_lines.append(text.split(":", 1)[1].strip())
                elif text == "":
                    payload = "\n".join(data_lines)
                    try:
                        parsed = json.loads(payload) if payload else None
                    except json.JSONDecodeError:
                        parsed = payload
                    on_event(event, parsed)
                    if event == "connected":
                        return
                    event = "message"
                    data_lines = []

    def create_channel(self, body: dict[str, Any]):
        return self.client.send("POST", "/realtime/channels", body=body)

    def publish(self, name: str, data: Any):
        return self.client.send("POST", f"/realtime/channels/{name}", body={"data": data})

    def delete_channel(self, name: str):
        return self.client.send("DELETE", f"/realtime/channels/{name}")


class SysService:
    def __init__(self, client: MantisBase):
        self.client = client

    def backups(self):
        return self.client.send("GET", "/sys/backups")

    def create_backup(self, body: dict[str, Any] | None = None):
        return self.client.send("POST", "/sys/backups", body=body or {})

    def backup(self, id: str):
        return self.client.send("GET", f"/sys/backups/{id}")

    def logs(self, **query):
        return self.client.send("GET", "/sys/logs", query=query)

    def settings(self):
        return self.client.send("GET", "/sys/settings/config")

    def patch_settings(self, body: dict[str, Any]):
        return self.client.send("PATCH", "/sys/settings/config", body=body)

    def smtp_test(self, body: dict[str, Any] | None = None):
        return self.client.send("POST", "/sys/settings/smtp/test", body=body or {})

    def check_update(self):
        return self.client.send("GET", "/sys/update")

    def apply_update(self):
        return self.client.send("POST", "/sys/update")

    def api_keys(self):
        return self.client.send("GET", "/sys/api-keys")

    def create_api_key(self, body: dict[str, Any]):
        return self.client.send("POST", "/sys/api-keys", body=body)

    def delete_api_key(self, id: str):
        return self.client.send("DELETE", f"/sys/api-keys/{id}")

    def oauth_providers(self):
        return self.client.send("GET", "/sys/oauth/providers")

    def create_oauth_provider(self, body: dict[str, Any]):
        return self.client.send("POST", "/sys/oauth/providers", body=body)

    def patch_oauth_provider(self, id: str, body: dict[str, Any]):
        return self.client.send("PATCH", f"/sys/oauth/providers/{id}", body=body)

    def delete_oauth_provider(self, id: str):
        return self.client.send("DELETE", f"/sys/oauth/providers/{id}")

    def enable_entity_oauth(self, body: dict[str, Any]):
        return self.client.send("POST", "/sys/oauth/entity-config", body=body)

    def disable_entity_oauth(self, body: dict[str, Any]):
        return self.client.send("DELETE", "/sys/oauth/entity-config", body=body)
