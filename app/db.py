"""SQLite persistence for jobs, frames, attempts, published films and events.

The whole application runs a single asyncio event loop and every database
call is a short synchronous statement executed on that loop thread, so one
connection with ``check_same_thread=False`` is sufficient.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, Optional

from .util import new_id, now_iso

# Attempt lifecycle statuses.
ST_PENDING = "pending"
ST_RENDERING = "rendering"
ST_RENDER_FAILED = "render_failed"
ST_VERIFY_QUEUED = "verify_queued"
ST_VERIFYING = "verifying"
ST_VERIFIED = "verified"
ST_VERIFY_FAILED = "verify_failed"
ST_INTERRUPTED = "interrupted"

TERMINAL_FAILED = {ST_RENDER_FAILED, ST_VERIFY_FAILED, ST_INTERRUPTED}
NON_TERMINAL = {ST_PENDING, ST_RENDERING, ST_VERIFY_QUEUED, ST_VERIFYING}
VERIFIED = ST_VERIFIED

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id                   TEXT PRIMARY KEY,
    name                 TEXT,
    frame_count          INTEGER NOT NULL,
    numbers_json         TEXT NOT NULL,
    injection_json       TEXT NOT NULL,
    published_round      INTEGER NOT NULL DEFAULT 0,
    published_signature  TEXT,
    created_at           TEXT NOT NULL,
    updated_at           TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS frames (
    id            TEXT PRIMARY KEY,
    job_id        TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    number        INTEGER NOT NULL,
    active_round  INTEGER NOT NULL DEFAULT 1,
    note          TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    UNIQUE(job_id, number)
);
CREATE TABLE IF NOT EXISTS attempts (
    id                  TEXT PRIMARY KEY,
    job_id              TEXT NOT NULL,
    frame_id            TEXT NOT NULL REFERENCES frames(id) ON DELETE CASCADE,
    number              INTEGER NOT NULL,
    round               INTEGER NOT NULL,
    note                TEXT,
    injection_json      TEXT NOT NULL,
    status              TEXT NOT NULL,
    frame_relpath       TEXT,
    report_relpath      TEXT,
    render_log_relpath  TEXT,
    verify_log_relpath  TEXT,
    render_pid          INTEGER,
    verify_pid          INTEGER,
    render_exit         INTEGER,
    verify_exit         INTEGER,
    render_started_at   TEXT,
    render_finished_at  TEXT,
    verify_started_at   TEXT,
    verify_finished_at  TEXT,
    error               TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    UNIQUE(frame_id, round)
);
CREATE TABLE IF NOT EXISTS films (
    id             TEXT PRIMARY KEY,
    job_id         TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    round          INTEGER NOT NULL,
    zip_relpath    TEXT NOT NULL,
    manifest_relpath TEXT NOT NULL,
    sha256         TEXT NOT NULL,
    size_bytes     INTEGER NOT NULL,
    signature      TEXT NOT NULL,
    source_json    TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    UNIQUE(job_id, round)
);
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id      TEXT,
    frame_id    TEXT,
    attempt_id  TEXT,
    kind        TEXT NOT NULL,
    message     TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_attempts_job ON attempts(job_id);
CREATE INDEX IF NOT EXISTS idx_attempts_frame ON attempts(frame_id);
CREATE INDEX IF NOT EXISTS idx_events_job ON events(job_id, id);
"""


class Database:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()

    # -- generic helpers -------------------------------------------------
    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        cur = self.conn.execute(sql, params)
        self.conn.commit()
        return cur

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> Optional[sqlite3.Row]:
        return self.conn.execute(sql, params).fetchone()

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        return list(self.conn.execute(sql, params).fetchall())

    def add_event(
        self,
        kind: str,
        message: str,
        *,
        job_id: Optional[str] = None,
        frame_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> None:
        self.execute(
            "INSERT INTO events(job_id, frame_id, attempt_id, kind, message, created_at) "
            "VALUES (?,?,?,?,?,?)",
            (job_id, frame_id, attempt_id, kind, message, now_iso()),
        )

    def list_events(self, job_id: str, limit: int = 100) -> list[sqlite3.Row]:
        return self.query_all(
            "SELECT * FROM events WHERE job_id=? ORDER BY id DESC LIMIT ?", (job_id, limit)
        )

    # -- jobs ------------------------------------------------------------
    def create_job(
        self,
        *,
        name: Optional[str],
        numbers: list[int],
        injection_json: str,
    ) -> sqlite3.Row:
        job_id = new_id("job")
        ts = now_iso()
        self.execute(
            "INSERT INTO jobs(id, name, frame_count, numbers_json, injection_json, "
            "published_round, published_signature, created_at, updated_at) "
            "VALUES (?,?,?,?,?,0,NULL,?,?)",
            (job_id, name, len(numbers), json.dumps(numbers), injection_json, ts, ts),
        )
        return self.get_job(job_id)  # type: ignore[return-value]

    def get_job(self, job_id: str) -> Optional[sqlite3.Row]:
        return self.query_one("SELECT * FROM jobs WHERE id=?", (job_id,))

    def list_jobs(self) -> list[sqlite3.Row]:
        return self.query_all("SELECT * FROM jobs ORDER BY rowid DESC")

    def set_job_published(self, job_id: str, round_: int, signature: str) -> None:
        ts = now_iso()
        self.execute(
            "UPDATE jobs SET published_round=?, published_signature=?, updated_at=? WHERE id=?",
            (round_, signature, ts, job_id),
        )

    def publish_film_atomic(
        self,
        *,
        job_id: str,
        round_: int,
        zip_relpath: str,
        manifest_relpath: str,
        sha256: str,
        size_bytes: int,
        signature: str,
        source_json: str,
    ) -> sqlite3.Row:
        """Insert the film history row AND move the current-download pointer.

        Both writes commit in a single SQLite transaction, so a crash can never
        leave the state where the new film is in ``films`` history while
        ``jobs.published_round`` still points at the previous version. The ZIP
        bytes are already durable on disk (temp file + ``os.replace`` in
        ``storage.build_film``) before this call.
        """
        ts = now_iso()
        film_id = new_id("film")
        conn = self.conn
        try:
            conn.execute(
                "INSERT INTO films(id, job_id, round, zip_relpath, manifest_relpath, sha256, "
                "size_bytes, signature, source_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    film_id,
                    job_id,
                    round_,
                    zip_relpath,
                    manifest_relpath,
                    sha256,
                    size_bytes,
                    signature,
                    source_json,
                    ts,
                ),
            )
            conn.execute(
                "UPDATE jobs SET published_round=?, published_signature=?, updated_at=? "
                "WHERE id=?",
                (round_, signature, ts, job_id),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return self.get_film_round(job_id, round_)  # type: ignore[return-value]

    # -- frames ----------------------------------------------------------
    def create_frame(self, job_id: str, number: int) -> sqlite3.Row:
        frame_id = new_id("frm")
        ts = now_iso()
        self.execute(
            "INSERT INTO frames(id, job_id, number, active_round, note, created_at, updated_at) "
            "VALUES (?,?,?,1,NULL,?,?)",
            (frame_id, job_id, number, ts, ts),
        )
        return self.get_frame(frame_id)  # type: ignore[return-value]

    def get_frame(self, frame_id: str) -> Optional[sqlite3.Row]:
        return self.query_one("SELECT * FROM frames WHERE id=?", (frame_id,))

    def get_frame_by_number(self, job_id: str, number: int) -> Optional[sqlite3.Row]:
        return self.query_one(
            "SELECT * FROM frames WHERE job_id=? AND number=?", (job_id, number)
        )

    def list_frames(self, job_id: str) -> list[sqlite3.Row]:
        return self.query_all(
            "SELECT * FROM frames WHERE job_id=? ORDER BY number ASC", (job_id,)
        )

    def set_frame_active_round(self, frame_id: str, round_: int, note: Optional[str]) -> None:
        self.execute(
            "UPDATE frames SET active_round=?, note=?, updated_at=? WHERE id=?",
            (round_, note, now_iso(), frame_id),
        )

    # -- attempts --------------------------------------------------------
    def create_attempt(
        self,
        *,
        job_id: str,
        frame_id: str,
        number: int,
        round_: int,
        injection_json: str,
        note: Optional[str] = None,
        paths: Optional[dict[str, str]] = None,
    ) -> sqlite3.Row:
        attempt_id = new_id("att")
        ts = now_iso()
        paths = paths or {}
        self.execute(
            "INSERT INTO attempts(id, job_id, frame_id, number, round, note, injection_json, "
            "status, frame_relpath, report_relpath, render_log_relpath, verify_log_relpath, "
            "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                attempt_id,
                job_id,
                frame_id,
                number,
                round_,
                note,
                injection_json,
                ST_PENDING,
                paths.get("frame_relpath"),
                paths.get("report_relpath"),
                paths.get("render_log_relpath"),
                paths.get("verify_log_relpath"),
                ts,
                ts,
            ),
        )
        return self.get_attempt(attempt_id)  # type: ignore[return-value]

    def get_attempt(self, attempt_id: str) -> Optional[sqlite3.Row]:
        return self.query_one("SELECT * FROM attempts WHERE id=?", (attempt_id,))

    def get_attempt_for_round(self, frame_id: str, round_: int) -> Optional[sqlite3.Row]:
        return self.query_one(
            "SELECT * FROM attempts WHERE frame_id=? AND round=?", (frame_id, round_)
        )

    def list_attempts(self, frame_id: str) -> list[sqlite3.Row]:
        return self.query_all(
            "SELECT * FROM attempts WHERE frame_id=? ORDER BY round ASC", (frame_id,)
        )

    def update_attempt(self, attempt_id: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = now_iso()
        cols = ", ".join(f"{k}=?" for k in fields)
        params = tuple(fields.values()) + (attempt_id,)
        self.execute(f"UPDATE attempts SET {cols} WHERE id=?", params)

    def attempts_in_flight(self) -> list[sqlite3.Row]:
        placeholders = ",".join("?" for _ in NON_TERMINAL)
        return self.query_all(
            f"SELECT * FROM attempts WHERE status IN ({placeholders})", tuple(NON_TERMINAL)
        )

    # -- films -----------------------------------------------------------
    def create_film(
        self,
        *,
        job_id: str,
        round_: int,
        zip_relpath: str,
        manifest_relpath: str,
        sha256: str,
        size_bytes: int,
        signature: str,
        source_json: str,
    ) -> sqlite3.Row:
        film_id = new_id("film")
        ts = now_iso()
        self.execute(
            "INSERT INTO films(id, job_id, round, zip_relpath, manifest_relpath, sha256, "
            "size_bytes, signature, source_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                film_id,
                job_id,
                round_,
                zip_relpath,
                manifest_relpath,
                sha256,
                size_bytes,
                signature,
                source_json,
                ts,
            ),
        )
        return self.get_film_round(job_id, round_)  # type: ignore[return-value]

    def get_film(self, film_id: str) -> Optional[sqlite3.Row]:
        return self.query_one("SELECT * FROM films WHERE id=?", (film_id,))

    def get_film_round(self, job_id: str, round_: int) -> Optional[sqlite3.Row]:
        return self.query_one(
            "SELECT * FROM films WHERE job_id=? AND round=?", (job_id, round_)
        )

    def list_films(self, job_id: str) -> list[sqlite3.Row]:
        return self.query_all(
            "SELECT * FROM films WHERE job_id=? ORDER BY round ASC", (job_id,)
        )

    def list_films_by_signature(self, job_id: str, signature: str) -> list[sqlite3.Row]:
        """All history films assembled from exactly this frame-round set.

        Normally at most one row per signature; the lookup is what makes
        publication idempotent across restarts (a crash-recovered volume may
        contain legacy duplicate rows produced by the old non-atomic chain,
        and all of them must keep their round numbers and ZIP bytes).
        """
        return self.query_all(
            "SELECT * FROM films WHERE job_id=? AND signature=? ORDER BY round ASC",
            (job_id, signature),
        )
