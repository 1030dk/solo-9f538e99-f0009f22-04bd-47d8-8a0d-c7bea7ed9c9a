"""Small shared helpers."""

from __future__ import annotations

import secrets
from datetime import datetime, timezone
from pathlib import Path


def now_iso() -> str:
    """UTC timestamp with microsecond precision and timezone marker."""
    return datetime.now(timezone.utc).isoformat()


def new_id(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(6)}"


def short_tail(path: Path, max_chars: int = 600) -> str:
    """Return the tail of a child-process log for error reporting."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    if len(text) <= max_chars:
        return text.strip()
    return "…" + text[-max_chars:].strip()
