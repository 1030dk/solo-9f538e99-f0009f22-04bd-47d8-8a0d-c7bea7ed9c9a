"""Filesystem layout and final-film assembly.

All paths stored in SQLite are relative to ``DATA_DIR`` so the same data
directory can be bind-mounted into a container at a different absolute path.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import zipfile
from pathlib import Path
from typing import Any, Iterable

from .util import now_iso

logger = logging.getLogger("render-farm.storage")

FILM_FORMAT = "render-farm-frame-sequence-zip/v1"
FILM_ZIP_RE = re.compile(r"^film-r(\d+)\.zip$")
FILM_TMP_RE = re.compile(r"^film-r\d+\.zip\.tmp-")


def job_dir(data_dir: Path, job_id: str) -> Path:
    return data_dir / "jobs" / job_id


def film_dir(data_dir: Path, job_id: str) -> Path:
    return job_dir(data_dir, job_id) / "films"


def attempt_dir(data_dir: Path, job_id: str, number: int, round_: int) -> Path:
    return job_dir(data_dir, job_id) / "frames" / f"frame-{number:03d}" / f"round-{round_}"


def attempt_relpaths(job_id: str, number: int, round_: int) -> dict[str, str]:
    base = f"jobs/{job_id}/frames/frame-{number:03d}/round-{round_}"
    return {
        "frame_relpath": f"{base}/frame.png",
        "report_relpath": f"{base}/verify-report.json",
        "render_log_relpath": f"{base}/render.log",
        "verify_log_relpath": f"{base}/verify.log",
    }


def resolve(data_dir: Path, relpath: str | None) -> Path | None:
    if not relpath:
        return None
    return data_dir / relpath


def signature_for_active(active: Iterable[tuple[int, int]]) -> str:
    """Canonical identity of the frame-round set currently wanted.

    A rework changes one ``(frame number, active round)`` pair, which changes
    the signature; a late verification of an old round therefore cannot
    republish the same film.
    """
    return ",".join(f"{number}:{round_}" for number, round_ in sorted(active))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


def build_film(
    *,
    data_dir: Path,
    job_id: str,
    film_round: int,
    entries: list[dict[str, Any]],
    signature: str,
) -> dict[str, Any]:
    """Assemble the current verified frame set into a versioned film zip.

    The zip and its manifest are written via temp file + ``os.replace`` so a
    downloader can never observe a half-written film. Existing published rounds
    are never touched.
    """
    fdir = film_dir(data_dir, job_id)
    fdir.mkdir(parents=True, exist_ok=True)
    zip_name = f"film-r{film_round}.zip"
    manifest_name = f"film-r{film_round}.manifest.json"
    zip_rel = f"jobs/{job_id}/films/{zip_name}"
    manifest_rel = f"jobs/{job_id}/films/{manifest_name}"
    zip_final = fdir / zip_name
    zip_tmp = fdir / f"{zip_name}.tmp-{os.getpid()}"
    manifest_final = fdir / manifest_name

    manifest_frames: list[dict[str, Any]] = []
    with zipfile.ZipFile(zip_tmp, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for entry in sorted(entries, key=lambda e: e["number"]):
            number = entry["number"]
            round_ = entry["round"]
            frame_path: Path = entry["frame_path"]
            report_path: Path | None = entry.get("report_path")
            frame_arc = f"frames/frame_{number:03d}_r{round_}.png"
            zf.write(frame_path, arcname=frame_arc)
            frame_sha = sha256_file(frame_path)
            frame_size = frame_path.stat().st_size
            report_info: dict[str, Any] = {}
            report_arc: str | None = None
            if report_path is not None and report_path.is_file():
                report_arc = f"reports/frame_{number:03d}_r{round_}.verify.json"
                zf.write(report_path, arcname=report_arc)
                try:
                    report_info = json.loads(report_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    report_info = {}
            manifest_frames.append(
                {
                    "number": number,
                    "attempt_round": round_,
                    "frame_archive": frame_arc,
                    "frame_sha256": frame_sha,
                    "frame_bytes": frame_size,
                    "report_archive": report_arc,
                    "verify_passed": bool(report_info.get("passed", True)),
                    "frame_png_sha256": report_info.get("frame_png_sha256"),
                }
            )

        manifest = {
            "format": FILM_FORMAT,
            "job_id": job_id,
            "film_round": film_round,
            "signature": signature,
            "frame_count": len(manifest_frames),
            "published_at": now_iso(),
            "frames": manifest_frames,
        }
        zf.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True))

    os.replace(zip_tmp, zip_final)
    _atomic_write_json(manifest_final, manifest)

    return {
        "zip_relpath": zip_rel,
        "manifest_relpath": manifest_rel,
        "sha256": sha256_file(zip_final),
        "size_bytes": zip_final.stat().st_size,
        "manifest": manifest,
    }


# ---------------------------------------------------------------------------
# Crash-recovery helpers
# ---------------------------------------------------------------------------
def film_zip_path(data_dir: Path, job_id: str, round_: int) -> Path:
    return film_dir(data_dir, job_id) / f"film-r{round_}.zip"


def film_manifest_path(data_dir: Path, job_id: str, round_: int) -> Path:
    return film_dir(data_dir, job_id) / f"film-r{round_}.manifest.json"


def list_film_zip_rounds(data_dir: Path, job_id: str) -> list[int]:
    """All ``film-rN.zip`` round numbers currently on disk (tracked or not)."""
    fdir = film_dir(data_dir, job_id)
    if not fdir.is_dir():
        return []
    rounds: list[int] = []
    for path in fdir.iterdir():
        match = FILM_ZIP_RE.match(path.name)
        if match and path.is_file():
            rounds.append(int(match.group(1)))
    return sorted(set(rounds))


def list_unrecorded_film_zips(
    data_dir: Path, job_id: str, recorded_rounds: Iterable[int]
) -> list[tuple[int, Path, Path | None]]:
    """``(round, zip_path, sidecar_manifest_path_or_None)`` for zips with no
    ``films`` history row. These are the "ZIP already on disk but history has
    no record" interruption artifacts."""
    recorded = set(recorded_rounds)
    fdir = film_dir(data_dir, job_id)
    if not fdir.is_dir():
        return []
    out: list[tuple[int, Path, Path | None]] = []
    for path in sorted(fdir.iterdir(), key=lambda p: p.name):
        match = FILM_ZIP_RE.match(path.name)
        if not match or not path.is_file():
            continue
        round_ = int(match.group(1))
        if round_ in recorded:
            continue
        sidecar = fdir / f"film-r{round_}.manifest.json"
        out.append((round_, path, sidecar if sidecar.is_file() else None))
    return out


def cleanup_tmp_film_files(data_dir: Path, job_id: str) -> list[str]:
    """Remove leftover ``film-r*.zip.tmp-*`` assembly temp files.

    Temp files are only renamed into the final zip by ``os.replace`` at the
    commit point; anything still carrying the ``.tmp-`` suffix belonged to a
    process that died mid-assembly and can never be downloaded.
    """
    removed: list[str] = []
    fdir = film_dir(data_dir, job_id)
    if not fdir.is_dir():
        return removed
    for path in fdir.iterdir():
        if FILM_TMP_RE.match(path.name) and path.is_file():
            try:
                path.unlink()
                removed.append(path.name)
            except OSError:
                pass
    return removed


def inspect_film_archive(zip_path: Path) -> dict[str, Any] | None:
    """Validate an existing film zip for crash-recovery adoption.

    Checks: zip integrity (CRC of every entry), the embedded manifest is a
    well-formed film manifest with frames, and every packaged frame's SHA-256
    matches the manifest's recorded ``frame_sha256``. Returns the manifest
    dict, or ``None`` when the archive is missing/corrupt/inconsistent.
    """
    try:
        with zipfile.ZipFile(zip_path) as zf:
            if zf.testzip() is not None:
                return None
            names = set(zf.namelist())
            if "manifest.json" not in names:
                return None
            manifest = json.loads(zf.read("manifest.json").decode("utf-8"))
            if not isinstance(manifest, dict):
                return None
            if manifest.get("format") != FILM_FORMAT:
                return None
            frames = manifest.get("frames")
            if not isinstance(frames, list) or not frames:
                return None
            for frame in frames:
                arc = frame.get("frame_archive")
                expected_sha = frame.get("frame_sha256")
                if not arc or arc not in names or not expected_sha:
                    return None
                actual_sha = hashlib.sha256(zf.read(arc)).hexdigest()
                if actual_sha != expected_sha:
                    return None
            return manifest
    except (OSError, zipfile.BadZipFile, KeyError, json.JSONDecodeError, ValueError):
        return None


def discard_film_artifacts(
    zip_path: Path, manifest_path: Path | None
) -> None:
    """Delete an unreferenced orphan zip and its sidecar manifest (rebuild)."""
    for path in (zip_path, manifest_path):
        if path is None:
            continue
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            logger.exception("failed to discard orphan film artifact %s", path)
