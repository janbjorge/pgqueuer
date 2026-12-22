from __future__ import annotations

import dataclasses
import json
from typing import Literal


@dataclasses.dataclass(frozen=True)
class RenderedPayload:
    kind: Literal["empty", "json", "text", "binary"]
    text: str


def render_payload(payload: bytes | None, preview_bytes: int = 512) -> RenderedPayload:
    """Best-effort human-readable rendering: JSON, then text, then a hex preview."""
    if payload is None or payload == b"":
        return RenderedPayload(kind="empty", text="")
    try:
        decoded = payload.decode("utf-8")
    except UnicodeDecodeError:
        preview = payload[:preview_bytes].hex(" ")
        suffix = f" … ({len(payload)} bytes total)" if len(payload) > preview_bytes else ""
        return RenderedPayload(kind="binary", text=preview + suffix)
    try:
        return RenderedPayload(kind="json", text=json.dumps(json.loads(decoded), indent=2))
    except (ValueError, RecursionError):
        # Also JSON that is valid but too large or too deep for Python to load.
        return RenderedPayload(kind="text", text=decoded)
