"""Serialize database rows into the JSON API representation."""

from __future__ import annotations

import json
import sqlite3
from typing import Any, Optional

from .db import NON_TERMINAL, VERIFIED, Database


def _loads(raw: Optional[str], default: Any) -> Any:
    if not raw:
        return default
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return default


def serialize_attempt(row: sqlite3.Row, *, current: bool) -> dict[str, Any]:
    return {
        "id": row["id"],
        "number": row["number"],
        "round": row["round"],
        "current": current,
        "status": row["status"],
        "note": row["note"],
        "injection": _loads(row["injection_json"], {}),
        "render_pid": row["render_pid"],
        "verify_pid": row["verify_pid"],
        "render_exit_code": row["render_exit"],
        "verify_exit_code": row["verify_exit"],
        "frame_url": f"/api/v1/attempts/{row['id']}/frame" if row["frame_relpath"] else None,
        "report_url": f"/api/v1/attempts/{row['id']}/report" if row["report_relpath"] else None,
        "error": row["error"],
        "created_at": row["created_at"],
        "render_started_at": row["render_started_at"],
        "render_finished_at": row["render_finished_at"],
        "verify_started_at": row["verify_started_at"],
        "verify_finished_at": row["verify_finished_at"],
    }


def serialize_frame(db: Database, frame: sqlite3.Row) -> dict[str, Any]:
    attempts = db.list_attempts(frame["id"])
    active_round = frame["active_round"]
    active_row = next((a for a in attempts if a["round"] == active_round), None)
    return {
        "number": frame["number"],
        "id": frame["id"],
        "active_round": active_round,
        "status": active_row["status"] if active_row else "pending",
        "active_attempt": serialize_attempt(active_row, current=True) if active_row else None,
        "attempts": [
            serialize_attempt(a, current=(a["round"] == active_round)) for a in attempts
        ],
    }


def compute_job_status(db: Database, job: sqlite3.Row, frames: list[sqlite3.Row]) -> str:
    """Derived job state from the *active* attempt of every frame."""
    active_statuses: list[str] = []
    for frame in frames:
        att = db.get_attempt_for_round(frame["id"], frame["active_round"])
        active_statuses.append(att["status"] if att else "pending")
    if any(s in NON_TERMINAL for s in active_statuses):
        return "in_progress"
    if active_statuses and all(s == VERIFIED for s in active_statuses):
        return "published"
    return "failed"


def serialize_film(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "round": row["round"],
        "id": row["id"],
        "sha256": row["sha256"],
        "size_bytes": row["size_bytes"],
        "frame_count": len(_loads(row["source_json"], {}).get("frames", [])),
        "created_at": row["created_at"],
        "download_url": f"/api/v1/jobs/{row['job_id']}/films/{row['round']}/download",
        "manifest_url": f"/api/v1/jobs/{row['job_id']}/films/{row['round']}/manifest",
    }


def serialize_job(db: Database, job: sqlite3.Row, *, include_events: bool = False) -> dict[str, Any]:
    frames = db.list_frames(job["id"])
    films = db.list_films(job["id"])
    payload: dict[str, Any] = {
        "id": job["id"],
        "name": job["name"],
        "frame_count": job["frame_count"],
        "frame_numbers": _loads(job["numbers_json"], []),
        "injection": _loads(job["injection_json"], {}),
        "status": compute_job_status(db, job, frames),
        "published_round": job["published_round"],
        "published_signature": job["published_signature"],
        "created_at": job["created_at"],
        "updated_at": job["updated_at"],
        "frames": [serialize_frame(db, f) for f in frames],
        "films": [serialize_film(f) for f in films],
        "current_film_download_url": (
            f"/api/v1/jobs/{job['id']}/film/download" if job["published_round"] > 0 else None
        ),
    }
    if include_events:
        payload["events"] = [
            {
                "id": e["id"],
                "kind": e["kind"],
                "message": e["message"],
                "created_at": e["created_at"],
                "attempt_id": e["attempt_id"],
                "frame_id": e["frame_id"],
            }
            for e in db.list_events(job["id"])
        ]
    return payload


def serialize_job_summary(db: Database, job: sqlite3.Row) -> dict[str, Any]:
    detail = serialize_job(db, job)
    return {
        "id": job["id"],
        "name": job["name"],
        "frame_count": job["frame_count"],
        "frame_numbers": _loads(job["numbers_json"], []),
        "status": detail["status"],
        "published_round": job["published_round"],
        "created_at": job["created_at"],
        "updated_at": job["updated_at"],
        "frame_status_counts": _frame_status_counts(detail["frames"]),
    }


def _frame_status_counts(frames: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for frame in frames:
        counts[frame["status"]] = counts.get(frame["status"], 0) + 1
    return counts
