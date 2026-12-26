from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable


class AuthStore:
    def __init__(self) -> None:
        self.token = ""
        self.record: dict[str, Any] | None = None
        self._listeners: list[Callable[[str, dict[str, Any] | None], None]] = []

    @property
    def is_valid(self) -> bool:
        return bool(self.token)

    def save(self, token: str, record: dict[str, Any] | None = None) -> None:
        self.token = token or ""
        self.record = record
        self._emit()

    def clear(self) -> None:
        self.token = ""
        self.record = None
        self._emit()

    def on_change(self, cb: Callable[[str, dict[str, Any] | None], None]) -> None:
        self._listeners.append(cb)

    def _emit(self) -> None:
        for cb in self._listeners:
            cb(self.token, self.record)


class FileAuthStore(AuthStore):
    def __init__(self, path: str | Path) -> None:
        super().__init__()
        self.path = Path(path)
        self._load()

    def save(self, token: str, record: dict[str, Any] | None = None) -> None:
        super().save(token, record)
        self.path.write_text(json.dumps({"token": self.token, "record": self.record}))

    def clear(self) -> None:
        super().clear()
        if self.path.exists():
            self.path.unlink()

    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text())
            super().save(data.get("token") or "", data.get("record"))
        except (OSError, json.JSONDecodeError):
            pass
