"""Runtime configuration resolved from environment variables."""

from __future__ import annotations

import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
WORKERS_DIR = ROOT_DIR / "workers"


def _default_data_dir() -> Path:
    env = os.environ.get("DATA_DIR")
    if env:
        return Path(env)
    return ROOT_DIR / "data"


DATA_DIR: Path = _default_data_dir()
DB_PATH: Path = DATA_DIR / "state.db"

HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))

# How long to wait for child processes during graceful shutdown.
SHUTDOWN_GRACE_SECONDS = float(os.environ.get("SHUTDOWN_GRACE_SECONDS", "5"))

# Upper bounds for request validation (also enforced in pydantic models).
MAX_FRAMES_PER_JOB = 100
MAX_DELAY_SECONDS = 600.0
