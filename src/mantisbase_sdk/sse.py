from __future__ import annotations

import json
from typing import Any


def parse_sse_chunk(chunk: str) -> tuple[str, Any] | None:
    event = "message"
    data_lines: list[str] = []
    for line in chunk.split("\n"):
        if line.startswith("event:"):
            event = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if not data_lines and event == "message":
        return None
    raw = "\n".join(data_lines)
    data: Any = raw
    if raw:
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = raw
    elif not raw:
        data = None
    return event, data


def take_sse_frames(buffer: str) -> tuple[list[tuple[str, Any]], str]:
    frames: list[tuple[str, Any]] = []
    rest = buffer.replace("\r\n", "\n")
    while True:
        idx = rest.find("\n\n")
        if idx < 0:
            break
        chunk = rest[:idx]
        rest = rest[idx + 2 :]
        frame = parse_sse_chunk(chunk)
        if frame:
            frames.append(frame)
    return frames, rest
