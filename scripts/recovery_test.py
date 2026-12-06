#!/usr/bin/env python3
"""Crash-recovery end-to-end test for the render-farm publication chain.

This is the rework acceptance test for the fix described in DELIVERY.md
("返工发布链路修复"). It manages real uvicorn processes itself and covers:

  R0  Normal publication on a fresh volume: job -> film r1, current and
      versioned downloads agree, /docs and OpenAPI expose the film routes;
      repeated restarts never produce another version for the same set.

  R1  Interruption #1 (ZIP durable, history missing): the server is started
      with RF_CRASH_AFTER=zip_built, so the publication path hard-exits
      (os._exit(137)) right after film-r1.zip is atomically renamed and
      before the history/pointer transaction. On restart the orphan zip is
      CRC/hash verified and *adopted* with its original bytes; a second
      restart stays idempotent.

  R2  Interruption #2 (history row committed, current pointer still on the
      previous version) — the exact "返工成片已列入历史、当前下载还指向上一版"
      state produced by the old non-atomic chain / a crash in its commit
      window. The volume is seeded with the app's own storage/db modules
      (real worker subprocesses produce the frame artifacts), then the fixed
      server must promote the waiting film to current, preserve its round
      number and ZIP bytes, and never build a duplicate.

  R3  The waiting film's set is stale because one frame has since accepted a
      rework whose new active round ends in verify_failed: the orphan film
      stays available ONLY via /films/{round}/download, the previous version
      keeps serving /film/download byte-identically, and the job detail event
      trail explains the recovery skip. A later successful rework publishes a
      new version; the stale film remains version-only with preserved bytes;
      restart is idempotent.

  R4  Same stale-orphan shape but the later rework's current round is fully
      verified at startup: recovery publishes the new current set as the next
      film while the orphan is never promoted (no film_recovered event for
      it) and keeps its bytes via the versioned route.

  R5  A corrupt zip-only orphan (garbage bytes, no history row) is detected
      by archive verification, discarded and rebuilt as the same next round
      — "可以重打".

The script uses only the Python standard library for HTTP/process control;
it imports the project's own stdlib-only app.db/app.storage helpers to seed
crash states. Exit code 0 means every assertion passed.

Usage:
    python3 scripts/recovery_test.py            # auto-managed servers
    RECOVERY_REPORT=docs/recovery-report.json python3 scripts/recovery_test.py
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Callable, Optional

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.db import Database, ST_VERIFIED, ST_VERIFY_FAILED  # noqa: E402
from app.storage import (  # noqa: E402
    attempt_relpaths,
    build_film,
    inspect_film_archive,
    resolve,
    signature_for_active,
)
from app.util import now_iso  # noqa: E402

DATA_ROOT = Path(os.environ.get("RECOVERY_DATA_ROOT", "/tmp/rf-recovery"))
PORT_BASE = int(os.environ.get("RECOVERY_PORT_BASE", "8031"))
PYTHON = os.environ.get("RECOVERY_PYTHON", sys.executable)

checks: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    checks.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  :: {detail}" if detail else ""), flush=True)


def section(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78, flush=True)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------
def http_request(base: str, method: str, path: str, body: Any = None,
                 timeout: float = 30.0) -> tuple[int, dict[str, str], bytes]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k: v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k: v for k, v in (exc.headers or {}).items()}, exc.read()


def header(headers: dict[str, str], name: str) -> Optional[str]:
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def wait_until(description: str, predicate: Callable[[], tuple[bool, Any]],
               timeout: float = 45.0, interval: float = 0.25) -> Any:
    deadline = time.time() + timeout
    last: Any = None
    while time.time() < deadline:
        try:
            ok, info = predicate()
        except Exception as exc:  # noqa: BLE001
            ok, info = False, f"predicate error: {type(exc).__name__}: {exc}"
        if ok:
            return info
        last = info
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {description}; last={last!r}")


# ---------------------------------------------------------------------------
# Managed uvicorn server
# ---------------------------------------------------------------------------
class Server:
    def __init__(self, data_dir: Path, port: int, *, crash: Optional[str] = None,
                 tag: str = "srv") -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.port = port
        self.tag = tag
        self.log_path = DATA_ROOT / f"server-{tag}-{port}.log"
        self.log_fh = self.log_path.open("wb")
        env = dict(os.environ)
        env["DATA_DIR"] = str(self.data_dir)
        env["PYTHONUNBUFFERED"] = "1"
        if crash:
            env["RF_CRASH_AFTER"] = crash
        self.proc = subprocess.Popen(
            [PYTHON, "-m", "uvicorn", "app.main:app",
             "--app-dir", str(ROOT), "--host", "127.0.0.1", "--port", str(port)],
            cwd=str(ROOT), env=env, stdout=self.log_fh, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.base = f"http://127.0.0.1:{port}"

    def health_ok(self) -> bool:
        try:
            return http_request(self.base, "GET", "/healthz", timeout=5)[0] == 200
        except Exception:
            return False

    def wait_health(self, timeout: float = 45.0) -> None:
        wait_until(f"health on {self.port}", lambda: (self.health_ok(), True), timeout=timeout)

    def get_job(self, job_id: str) -> dict[str, Any]:
        status, _h, raw = http_request(self.base, "GET", f"/api/v1/jobs/{job_id}")
        assert status == 200, f"GET job -> {status}: {raw[:300]!r}"
        return json.loads(raw.decode("utf-8"))

    def post_job(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        status, _h, raw = http_request(self.base, "POST", "/api/v1/jobs", body)
        try:
            return status, json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            return status, {"_raw": raw.decode("utf-8", "replace")}

    def rework(self, job_id: str, number: int, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        status, _h, raw = http_request(
            self.base, "POST", f"/api/v1/jobs/{job_id}/frames/{number}/rework", body
        )
        try:
            return status, json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            return status, {"_raw": raw.decode("utf-8", "replace")}

    def download(self, job_id: str, round_: Optional[int] = None) -> tuple[dict[str, str], bytes]:
        path = (f"/api/v1/jobs/{job_id}/film/download" if round_ is None
                else f"/api/v1/jobs/{job_id}/films/{round_}/download")
        status, headers, raw = http_request(self.base, "GET", path)
        assert status == 200, f"download {path} -> {status}: {raw[:200]!r}"
        return headers, raw

    def stop(self, timeout: float = 25.0) -> None:
        if self.proc.poll() is not None:
            self.log_fh.close()
            return
        try:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.proc.wait(timeout=10)
        self.log_fh.close()
        time.sleep(0.6)  # let the listening socket / WAL handles settle

    def wait_exit(self, timeout: float = 30.0) -> int:
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.stop()
            raise AssertionError("crash-hook server did not exit as expected")


# ---------------------------------------------------------------------------
# State seeding (uses the project's own persistence/assembly modules and the
# real stdlib worker subprocesses; server is stopped while seeding)
# ---------------------------------------------------------------------------
def materialize_attempt(db: Database, data_dir: Path, job_id: str, number: int,
                        round_: int, *, fail: Optional[str] = None) -> sqlite3.Row:
    """Create an attempt row + real rendered PNG (+ verify report)."""
    frame = db.get_frame_by_number(job_id, number)
    assert frame is not None, f"frame {number} missing in {job_id}"
    rels = attempt_relpaths(job_id, number, round_)
    frame_path = resolve(data_dir, rels["frame_relpath"])
    render_log = resolve(data_dir, rels["render_log_relpath"])
    report_path = resolve(data_dir, rels["report_relpath"])
    verify_log = resolve(data_dir, rels["verify_log_relpath"])
    assert frame_path and render_log and report_path and verify_log
    frame_path.parent.mkdir(parents=True, exist_ok=True)

    att = db.create_attempt(
        job_id=job_id, frame_id=frame["id"], number=number, round_=round_,
        injection_json=json.dumps({"render_delay": 0.0, "verify_delay": 0.0}),
        paths=rels,
    )
    cmd_r = [PYTHON, str(ROOT / "workers" / "sample_render.py"),
             "--job-id", job_id, "--frame-number", str(number), "--round", str(round_),
             "--out", str(frame_path)]
    if fail == "render":
        cmd_r.append("--fail")
    rr = subprocess.run(cmd_r, capture_output=True, text=True, timeout=60)
    render_log.write_text(rr.stdout + "\n----- stderr -----\n" + rr.stderr, encoding="utf-8")
    db.update_attempt(att["id"], status="rendering", render_started_at=now_iso())
    db.update_attempt(att["id"], render_finished_at=now_iso(), render_exit=rr.returncode)
    if rr.returncode != 0:
        db.update_attempt(
            att["id"], status="render_failed",
            error=(rr.stderr or rr.stdout or f"render exit {rr.returncode}")[-1200:],
        )
        return db.get_attempt(att["id"])  # type: ignore[return-value]

    cmd_v = [PYTHON, str(ROOT / "workers" / "sample_verify.py"),
             "--frame", str(frame_path), "--report", str(report_path),
             "--job-id", job_id, "--frame-number", str(number), "--round", str(round_)]
    if fail == "verify":
        cmd_v.append("--fail")
    vr = subprocess.run(cmd_v, capture_output=True, text=True, timeout=60)
    verify_log.write_text(vr.stdout + "\n----- stderr -----\n" + vr.stderr, encoding="utf-8")
    db.update_attempt(att["id"], status="verifying", verify_started_at=now_iso())
    db.update_attempt(att["id"], verify_finished_at=now_iso(), verify_exit=vr.returncode)
    report: dict[str, Any] = {}
    if report_path.is_file():
        try:
            report = json.loads(report_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            report = {}
    passed = vr.returncode == 0 and report.get("passed") is True
    db.update_attempt(
        att["id"],
        status=ST_VERIFIED if passed else ST_VERIFY_FAILED,
        error=None if passed else str(report.get("reason") or vr.stderr or f"verify exit {vr.returncode}")[-1200:],
    )
    return db.get_attempt(att["id"])  # type: ignore[return-value]


def build_and_insert_history_orphan(
    db: Database, data_dir: Path, job_id: str, film_round: int
) -> dict[str, Any]:
    """Build a film for the frames' CURRENT active rounds and insert the
    history row WITHOUT moving jobs.published_round (old non-atomic window)."""
    frames = db.list_frames(job_id)
    pairs = [(f["number"], f["active_round"]) for f in frames]
    sig = signature_for_active(pairs)
    entries = []
    for frame in frames:
        att = db.get_attempt_for_round(frame["id"], frame["active_round"])
        assert att is not None and att["status"] == ST_VERIFIED, (
            frame["number"], att["status"] if att else None
        )
        fp = resolve(data_dir, att["frame_relpath"])
        rp = resolve(data_dir, att["report_relpath"])
        assert fp is not None and fp.is_file()
        entries.append({"number": frame["number"], "round": frame["active_round"],
                        "frame_path": fp, "report_path": rp})
    built = build_film(data_dir=data_dir, job_id=job_id, film_round=film_round,
                       entries=entries, signature=sig)
    db.create_film(
        job_id=job_id, round_=film_round, zip_relpath=built["zip_relpath"],
        manifest_relpath=built["manifest_relpath"], sha256=built["sha256"],
        size_bytes=built["size_bytes"], signature=sig,
        source_json=json.dumps({"frames": [{"number": n, "round": r} for n, r in pairs]},
                               ensure_ascii=False),
    )
    return {"round": film_round, "sig": sig, "sha256": built["sha256"],
            "size": built["size_bytes"],
            "zip_path": data_dir / built["zip_relpath"]}


def fresh_job_via_api(srv: Server, *, frames: int = 2) -> str:
    status, job = srv.post_job({
        "name": "recovery-test", "frame_count": frames,
        "injection": {"render_delay": 0.05, "verify_delay": 0.05},
    })
    assert status == 201, f"POST job -> {status}: {job}"
    jid = job["id"]
    wait_until(
        f"job {jid} r1 published",
        lambda: (srv.get_job(jid)["published_round"] == 1, srv.get_job(jid)),
        timeout=40,
    )
    return jid


def film_rows(db: Database, jid: str) -> list[sqlite3.Row]:
    return db.list_films(jid)


def event_kinds(job: dict[str, Any]) -> set[str]:
    return {e["kind"] for e in job.get("events", [])}


def event_messages(job: dict[str, Any]) -> str:
    return "\n".join(e["message"] for e in job.get("events", []))


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
def scenario_r0_normal_and_restart_idempotent(port: int) -> None:
    section("R0. 正常发布 + /docs + 重复重启不重复发版")
    data = DATA_ROOT / "r0"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, tag="r0-1")
    try:
        srv.wait_health()
        status, _h, raw = http_request(srv.base, "GET", "/docs")
        check("R0 GET /docs -> 200 Swagger", status == 200 and b"swagger" in raw.lower(),
              f"status={status}")
        status, _h, raw = http_request(srv.base, "GET", "/openapi.json")
        spec = json.loads(raw.decode())
        paths = set(spec.get("paths", {}))
        required = {
            "/api/v1/jobs", "/api/v1/jobs/{job_id}",
            "/api/v1/jobs/{job_id}/frames/{number}/rework",
            "/api/v1/jobs/{job_id}/film/download",
            "/api/v1/jobs/{job_id}/films/{round}/download",
            "/api/v1/jobs/{job_id}/films/{round}/manifest",
        }
        check("R0 OpenAPI exposes film query/download routes", required <= paths,
              f"missing={sorted(required - paths)}")

        jid = fresh_job_via_api(srv)
        job = srv.get_job(jid)
        check("R0 job published round 1", job["published_round"] == 1 and job["status"] == "published",
              f"round={job['published_round']} status={job['status']}")
        h_cur, raw_cur = srv.download(jid)
        h_v1, raw_v1 = srv.download(jid, 1)
        hash_r1 = sha256_bytes(raw_cur)
        check("R0 current header X-Film-Round=1", header(h_cur, "x-film-round") == "1",
              str({k: v for k, v in h_cur.items() if k.lower().startswith("x-film")}))
        check("R0 current bytes == /films/1 bytes", sha256_bytes(raw_v1) == hash_r1)
        with zipfile.ZipFile(io.BytesIO(raw_cur)) as zf:
            manifest = json.loads(zf.read("manifest.json"))
        check("R0 r1 zip manifest 2 frames all round 1",
              manifest["frame_count"] == 2 and all(f["attempt_round"] == 1 for f in manifest["frames"]),
              json.dumps(manifest["frames"], ensure_ascii=False))
        check("R0 X-Film-Sha256 matches body", header(h_cur, "x-film-sha256") == hash_r1)
    finally:
        srv.stop()

    # Restart 1: same volume, no new work.
    srv2 = Server(data, port, tag="r0-2")
    try:
        srv2.wait_health()
        job = srv2.get_job(jid)
        check("R0 after restart #1 pointer still r1", job["published_round"] == 1,
              f"round={job['published_round']}")
        check("R0 after restart #1 film history still exactly [1]",
              [f["round"] for f in job["films"]] == [1], str([f["round"] for f in job["films"]]))
        _h, raw = srv2.download(jid)
        check("R0 after restart #1 current ZIP bytes unchanged", sha256_bytes(raw) == hash_r1)
    finally:
        srv2.stop()

    # Restart 2: must still be exactly one version.
    srv3 = Server(data, port, tag="r0-3")
    try:
        srv3.wait_health()
        job = srv3.get_job(jid)
        db = Database(data / "state.db")
        rounds = [r["round"] for r in film_rows(db, jid)]
        db.close()
        check("R0 after restart #2 history rounds still [1] (no duplicate version)", rounds == [1],
              f"db rounds={rounds} api films={[f['round'] for f in job['films']]}")
        _h, raw = srv3.download(jid)
        check("R0 after restart #2 current ZIP bytes unchanged", sha256_bytes(raw) == hash_r1)
    finally:
        srv3.stop()


def scenario_r1_zip_only_interruption(port: int) -> None:
    section("R1. 中断一：ZIP 已落盘、历史无记录 -> 重启核对采纳原字节")
    data = DATA_ROOT / "r1"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, crash="zip_built", tag="r1-crash")
    jid: Optional[str] = None
    try:
        srv.wait_health()
        status, job = srv.post_job({
            "name": "recovery-r1-zip-orphan", "frame_count": 2,
            "injection": {"render_delay": 0.05, "verify_delay": 0.05},
        })
        check("R1 job accepted under crash hook", status == 201, f"status={status} {job.get('detail')}")
        jid = job["id"]
        rc = srv.wait_exit(timeout=40)
        check("R1 server hard-exited via crash seam (exit 137)", rc == 137, f"rc={rc}")
    finally:
        # Server already exited; stop() is a no-op-ish cleanup.
        srv.stop()

    assert jid is not None
    zip_final = data / "jobs" / jid / "films" / "film-r1.zip"
    manifest_final = data / "jobs" / jid / "films" / "film-r1.manifest.json"
    check("R1 orphan zip exists on disk", zip_final.is_file(), str(zip_final))
    orphan_hash = sha256_file(zip_final) if zip_final.is_file() else ""
    db = Database(data / "state.db")
    rows = film_rows(db, jid)
    pointer = db.get_job(jid)["published_round"]
    db.close()
    check("R1 at crash point history has NO film row", rows == [], f"rows={[r['round'] for r in rows]}")
    check("R1 at crash point current pointer still 0", pointer == 0, f"pointer={pointer}")
    check("R1 sidecar manifest also durable", manifest_final.is_file())

    # Restart WITHOUT the crash hook -> recovery must adopt the orphan zip.
    srv2 = Server(data, port + 1, tag="r1-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R1 adopted film r1 becomes current",
            lambda: (srv2.get_job(jid)["published_round"] == 1, srv2.get_job(jid)),
            timeout=40,
        )
        check("R1 recovery set pointer to adopted round 1", job["published_round"] == 1,
              f"round={job['published_round']}")
        check("R1 history exactly [1] (adopt, no rebuild duplicate)",
              [f["round"] for f in job["films"]] == [1],
              str([f["round"] for f in job["films"]]))
        h, raw = srv2.download(jid)
        check("R1 current download header r1", header(h, "x-film-round") == "1")
        check("R1 adopted ZIP bytes are the ORIGINAL orphan bytes (not repacked)",
              sha256_bytes(raw) == orphan_hash,
              f"served={sha256_bytes(raw)[:16]} orphan={orphan_hash[:16]}")
        check("R1 X-Film-Sha256 is the orphan zip sha", header(h, "x-film-sha256") == orphan_hash)
        h2, raw2 = srv2.download(jid, 1)
        check("R1 versioned /films/1/download serves same bytes", sha256_bytes(raw2) == orphan_hash)
        msgs = event_messages(job)
        check("R1 event trail records verified adoption (film_recovered)",
              "film_recovered" in event_kinds(job) and "核对通过" in msgs and "未重打" in msgs,
              msgs[-400:])
    finally:
        srv2.stop()

    # Another restart must not publish anything new.
    srv3 = Server(data, port + 2, tag="r1-restart2")
    try:
        srv3.wait_health()
        job = srv3.get_job(jid)
        db = Database(data / "state.db")
        rounds = [r["round"] for r in film_rows(db, jid)]
        sigs = [r["signature"] for r in film_rows(db, jid)]
        db.close()
        check("R1 second restart: history still [1]", rounds == [1], f"rounds={rounds}")
        check("R1 second restart: single signature row", len(sigs) == 1, f"sigs={sigs}")
        _h, raw = srv3.download(jid)
        check("R1 second restart: bytes still identical", sha256_bytes(raw) == orphan_hash)
    finally:
        srv3.stop()


def scenario_r1b_zip_orphan_without_manifest(port: int) -> None:
    section("R1b. 中断一之窄窗：ZIP 已落盘但 sidecar manifest 未写 -> 从 zip 内 manifest 重建并采纳")
    data = DATA_ROOT / "r1b"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, crash="zip_built", tag="r1b-crash")
    jid: Optional[str] = None
    try:
        srv.wait_health()
        status, job = srv.post_job({
            "name": "recovery-r1b-no-sidecar", "frame_count": 2,
            "injection": {"render_delay": 0.05, "verify_delay": 0.05},
        })
        check("R1b job accepted under crash hook", status == 201, f"status={status}")
        jid = job["id"]
        rc = srv.wait_exit(timeout=40)
        check("R1b crash hook exited 137", rc == 137, f"rc={rc}")
    finally:
        srv.stop()

    assert jid is not None
    fdir = data / "jobs" / jid / "films"
    zip_final = fdir / "film-r1.zip"
    sidecar = fdir / "film-r1.manifest.json"
    check("R1b orphan zip exists", zip_final.is_file())
    orphan_hash = sha256_file(zip_final)
    embedded = inspect_film_archive(zip_final)
    check("R1b orphan zip itself passes full verification", embedded is not None
          and embedded.get("signature") == "1:1,2:1",
          f"sig={embedded.get('signature') if embedded else None}")
    # Simulate the narrower crash window: zip renamed into place, sidecar
    # manifest write never happened.
    if sidecar.is_file():
        sidecar.unlink()
    check("R1b sidecar manifest absent before recovery", not sidecar.is_file())

    srv2 = Server(data, port + 1, tag="r1b-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R1b orphan adopted (with sidecar rebuild)",
            lambda: (srv2.get_job(jid)["published_round"] == 1, srv2.get_job(jid)),
            timeout=40,
        )
        check("R1b pointer set to adopted r1", job["published_round"] == 1
              and [f["round"] for f in job["films"]] == [1],
              f"round={job['published_round']} films={[f['round'] for f in job['films']]}")
        check("R1b sidecar manifest regenerated on disk", sidecar.is_file())
        if sidecar.is_file():
            side_manifest = json.loads(sidecar.read_text(encoding="utf-8"))
            check("R1b regenerated sidecar matches embedded manifest signature",
                  side_manifest.get("signature") == "1:1,2:1"
                  and side_manifest.get("film_round") == 1,
                  f"sig={side_manifest.get('signature')}")
        _h, raw = srv2.download(jid)
        check("R1b served bytes are the original orphan zip", sha256_bytes(raw) == orphan_hash,
              f"served={sha256_bytes(raw)[:16]} orphan={orphan_hash[:16]}")
        check("R1b adoption event recorded", "film_recovered" in event_kinds(job)
              and "核对通过" in event_messages(job), "")
    finally:
        srv2.stop()


def scenario_r2_history_orphan_promoted(port: int) -> None:
    section("R2. 中断二：成片已入历史、当前仍指上一版 -> 重启设为当前且不重发")
    data = DATA_ROOT / "r2"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, tag="r2-base")
    try:
        srv.wait_health()
        jid = fresh_job_via_api(srv)
        _h, r1_raw = srv.download(jid)
        hash_r1 = sha256_bytes(r1_raw)
    finally:
        srv.stop()

    # Seed the exact legacy crash-window state with the app's own modules.
    db = Database(data / "state.db")
    try:
        a = materialize_attempt(db, data, jid, 1, 2)
        assert a["status"] == ST_VERIFIED, f"seed r2 attempt status={a['status']} error={a['error']}"
        frame1 = db.get_frame_by_number(jid, 1)
        db.set_frame_active_round(frame1["id"], 2, "seeded: rework accepted before crash window")
        orphan = build_and_insert_history_orphan(db, data, jid, film_round=2)
        pointer_before = db.get_job(jid)["published_round"]
        sig_before = db.get_job(jid)["published_signature"]
    finally:
        db.close()
    check("R2 seed: pointer still at previous r1", pointer_before == 1 and sig_before == "1:1,2:1",
          f"pointer={pointer_before} sig={sig_before}")
    check("R2 seed: orphan film r2 signature is the reworked set",
          orphan["sig"] == "1:2,2:1", orphan["sig"])
    r2_hash_on_disk = orphan["sha256"]

    srv2 = Server(data, port + 1, tag="r2-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R2 orphan r2 promoted to current",
            lambda: (srv2.get_job(jid)["published_round"] == 2, srv2.get_job(jid)),
            timeout=40,
        )
        check("R2 restart sets waiting film r2 as current", job["published_round"] == 2,
              f"round={job['published_round']} status={job['status']}")
        check("R2 history rounds preserved [1,2] — no duplicate r3",
              [f["round"] for f in job["films"]] == [1, 2],
              str([f["round"] for f in job["films"]]))
        h_cur, raw_cur = srv2.download(jid)
        check("R2 current download now X-Film-Round=2", header(h_cur, "x-film-round") == "2",
              header(h_cur, "x-film-round"))
        check("R2 current bytes are the preserved orphan r2 ZIP bytes",
              sha256_bytes(raw_cur) == r2_hash_on_disk,
              f"served={sha256_bytes(raw_cur)[:16]} seeded={r2_hash_on_disk[:16]}")
        h2, raw_r2 = srv2.download(jid, 2)
        check("R2 versioned /films/2/download preserves same bytes",
              header(h2, "x-film-round") == "2" and sha256_bytes(raw_r2) == r2_hash_on_disk)
        _h1, raw_r1 = srv2.download(jid, 1)
        check("R2 previous r1 still version-downloadable and unchanged",
              sha256_bytes(raw_r1) == hash_r1)
        kinds = event_kinds(job)
        msgs = event_messages(job)
        check("R2 job detail records film_recovered promotion reason",
              "film_recovered" in kinds and "已将 r2 设为当前版" in msgs,
              f"kinds={sorted(kinds)}")
    finally:
        srv2.stop()

    # Repeated restart: must not create r3/r4 for the same signature.
    srv3 = Server(data, port + 2, tag="r2-restart")
    try:
        srv3.wait_health()
        job = srv3.get_job(jid)
        db = Database(data / "state.db")
        rows = film_rows(db, jid)
        pointer = db.get_job(jid)["published_round"]
        db.close()
        check("R2 repeated restart: rounds still [1,2]", [r["round"] for r in rows] == [1, 2],
              str([r["round"] for r in rows]))
        check("R2 repeated restart: pointer stays 2", pointer == 2 and job["published_round"] == 2,
              f"pointer={pointer}")
        _h, raw = srv3.download(jid)
        check("R2 repeated restart: current r2 bytes stable", sha256_bytes(raw) == r2_hash_on_disk)
        sig_counts: dict[str, int] = {}
        db = Database(data / "state.db")
        for r in film_rows(db, jid):
            sig_counts[r["signature"]] = sig_counts.get(r["signature"], 0) + 1
        db.close()
        check("R2 repeated restart: no duplicate signature rows for 1:2,2:1",
              sig_counts.get("1:2,2:1") == 1, str(sig_counts))
    finally:
        srv3.stop()


def scenario_r3_stale_orphan_failed_rework(port: int) -> None:
    section("R3. 孤儿片对应帧已再返工且新轮失败 -> 只保留按版下载，旧片照常，原因可查")
    data = DATA_ROOT / "r3"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, tag="r3-base")
    try:
        srv.wait_health()
        jid = fresh_job_via_api(srv)
        _h, r1_raw = srv.download(jid)
        hash_r1 = sha256_bytes(r1_raw)
    finally:
        srv.stop()

    db = Database(data / "state.db")
    try:
        a2 = materialize_attempt(db, data, jid, 1, 2)
        assert a2["status"] == ST_VERIFIED
        f1 = db.get_frame_by_number(jid, 1)
        db.set_frame_active_round(f1["id"], 2, "seeded rework r2")
        orphan = build_and_insert_history_orphan(db, data, jid, film_round=2)
        # One frame accepts ANOTHER rework (r3) and its verification fails.
        a3 = materialize_attempt(db, data, jid, 1, 3, fail="verify")
        assert a3["status"] == ST_VERIFY_FAILED, a3["status"]
        db.set_frame_active_round(f1["id"], 3, "seeded later rework r3 verify-failed")
    finally:
        db.close()
    r2_hash = orphan["sha256"]

    srv2 = Server(data, port + 1, tag="r3-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R3 frame1 active r3 verify_failed visible after restart",
            lambda: (
                (lambda j: (
                    next(f for f in j["frames"] if f["number"] == 1)["active_attempt"]["status"]
                    == "verify_failed", j))(srv2.get_job(jid))
            ),
            timeout=30,
        )
        check("R3 job status=failed while current round broken", job["status"] == "failed",
              job["status"])
        check("R3 pointer remains on previous r1", job["published_round"] == 1,
              f"round={job['published_round']}")
        check("R3 history still [1,2] (orphan r2 retained)",
              [f["round"] for f in job["films"]] == [1, 2],
              str([f["round"] for f in job["films"]]))
        h_cur, raw_cur = srv2.download(jid)
        check("R3 current download still r1 and byte-identical",
              header(h_cur, "x-film-round") == "1" and sha256_bytes(raw_cur) == hash_r1)
        h2, raw_r2 = srv2.download(jid, 2)
        check("R3 stale orphan r2 remains available via versioned download with preserved bytes",
              header(h2, "x-film-round") == "2" and sha256_bytes(raw_r2) == r2_hash,
              f"served={sha256_bytes(raw_r2)[:16]} seeded={r2_hash[:16]}")
        kinds = event_kinds(job)
        msgs = event_messages(job)
        check("R3 job detail has film_recovery_skipped reason",
              "film_recovery_skipped" in kinds and "r2 已列入历史" in msgs
              and "活动轮为 round 3" in msgs and "verify_failed" in msgs
              and "/films/2/download" in msgs,
              [e["message"][:300] for e in job["events"]
               if e["kind"] == "film_recovery_skipped"][:1])

        # Now a successful API rework of frame 1 -> active round 4 -> new film.
        status, rw = srv2.rework(jid, 1, {
            "note": "R3 successful recovery rework",
            "injection": {"render_delay": 0.05, "verify_delay": 0.05},
        })
        check("R3 successful rework accepted 201", status == 201, f"status={status} {rw.get('detail')}")
        job2 = wait_until(
            "R3 new current set published as film round 3",
            lambda: (srv2.get_job(jid)["published_round"] == 3, srv2.get_job(jid)),
            timeout=40,
        )
        check("R3 pointer advanced to new film r3", job2["published_round"] == 3 and job2["status"] == "published",
              f"round={job2['published_round']} status={job2['status']}")
        h3, raw_r3 = srv2.download(jid)
        hash_r3 = sha256_bytes(raw_r3)
        check("R3 current serves new r3 header", header(h3, "x-film-round") == "3")
        with zipfile.ZipFile(io.BytesIO(raw_r3)) as zf:
            manifest3 = json.loads(zf.read("manifest.json"))
        by_num = {f["number"]: f for f in manifest3["frames"]}
        check("R3 new film manifest records frame1 at active round 4, frame2 at r1",
              by_num[1]["attempt_round"] == 4 and by_num[2]["attempt_round"] == 1,
              json.dumps(manifest3["frames"], ensure_ascii=False))
        _h2b, raw_r2b = srv2.download(jid, 2)
        check("R3 old orphan r2 STILL version-only and byte-preserved after new publish",
              sha256_bytes(raw_r2b) == r2_hash)
        _h1b, raw_r1b = srv2.download(jid, 1)
        check("R3 original r1 still unchanged", sha256_bytes(raw_r1b) == hash_r1)
        check("R3 film list rounds [1,2,3]",
              [f["round"] for f in job2["films"]] == [1, 2, 3],
              str([f["round"] for f in job2["films"]]))
    finally:
        srv2.stop()

    srv3 = Server(data, port + 2, tag="r3-restart")
    try:
        srv3.wait_health()
        job = srv3.get_job(jid)
        db = Database(data / "state.db")
        rounds = [r["round"] for r in film_rows(db, jid)]
        db.close()
        check("R3 restart after recovery: rounds stable [1,2,3] (no republish)", rounds == [1, 2, 3],
              str(rounds))
        _h, raw = srv3.download(jid)
        check("R3 restart: current header r3 and bytes stable",
              header(_h, "x-film-round") == "3" and sha256_bytes(raw) == hash_r3,
              f"header={header(_h, 'x-film-round')}")
        _h2, raw2 = srv3.download(jid, 2)
        check("R3 restart: orphan r2 bytes still preserved", sha256_bytes(raw2) == r2_hash)
    finally:
        srv3.stop()


def scenario_r4_stale_orphan_verified_later(port: int) -> None:
    section("R4. 孤儿片后帧已成功返工验过 -> 启动即发新片，孤儿片绝不提升")
    data = DATA_ROOT / "r4"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, tag="r4-base")
    try:
        srv.wait_health()
        jid = fresh_job_via_api(srv)
    finally:
        srv.stop()

    db = Database(data / "state.db")
    try:
        a2 = materialize_attempt(db, data, jid, 1, 2)
        assert a2["status"] == ST_VERIFIED
        f1 = db.get_frame_by_number(jid, 1)
        db.set_frame_active_round(f1["id"], 2, "seeded r2")
        orphan = build_and_insert_history_orphan(db, data, jid, film_round=2)
        # Later rework r3 is fully verified at the time of restart.
        a3 = materialize_attempt(db, data, jid, 1, 3)
        assert a3["status"] == ST_VERIFIED, a3["status"]
        db.set_frame_active_round(f1["id"], 3, "seeded later rework r3 verified")
    finally:
        db.close()
    r2_hash = orphan["sha256"]

    srv2 = Server(data, port + 1, tag="r4-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R4 current set 1:3,2:1 published as film r3",
            lambda: (srv2.get_job(jid)["published_round"] == 3, srv2.get_job(jid)),
            timeout=40,
        )
        check("R4 startup published new current film round 3",
              job["published_round"] == 3 and job["status"] == "published",
              f"round={job['published_round']} status={job['status']}")
        check("R4 history rounds [1,2,3]", [f["round"] for f in job["films"]] == [1, 2, 3],
              str([f["round"] for f in job["films"]]))
        h, raw = srv2.download(jid)
        check("R4 current header r3", header(h, "x-film-round") == "3")
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            manifest = json.loads(zf.read("manifest.json"))
        by_num = {f["number"]: f for f in manifest["frames"]}
        check("R4 new film manifest frame1 at round 3", by_num[1]["attempt_round"] == 3,
              json.dumps(manifest["frames"], ensure_ascii=False))
        _h2, raw_r2 = srv2.download(jid, 2)
        check("R4 stale orphan r2 kept version-only with original bytes",
              header(_h2, "x-film-round") == "2" and sha256_bytes(raw_r2) == r2_hash)
        check("R4 no film_recovered promotion of the stale r2",
              "film_recovered" not in event_kinds(job),
              f"kinds={sorted(event_kinds(job))}")
    finally:
        srv2.stop()


def scenario_r5_corrupt_zip_rebuild(port: int) -> None:
    section("R5. 无历史记录的损坏 ZIP -> 核对失败后重打同一版号")
    data = DATA_ROOT / "r5"
    if data.exists():
        shutil.rmtree(data)
    srv = Server(data, port, tag="r5-base")
    try:
        srv.wait_health()
        jid = fresh_job_via_api(srv)
    finally:
        srv.stop()

    db = Database(data / "state.db")
    try:
        a2 = materialize_attempt(db, data, jid, 1, 2)
        assert a2["status"] == ST_VERIFIED
        f1 = db.get_frame_by_number(jid, 1)
        db.set_frame_active_round(f1["id"], 2, "seeded rework r2")
        # Garbage zip at the r2 path, no films row, no sidecar manifest.
        bad_zip = data / "jobs" / jid / "films" / "film-r2.zip"
        bad_zip.parent.mkdir(parents=True, exist_ok=True)
        bad_zip.write_bytes(b"this is not a zip archive - interrupted write\n")
        sidecar = data / "jobs" / jid / "films" / "film-r2.manifest.json"
        if sidecar.exists():
            sidecar.unlink()
    finally:
        db.close()

    srv2 = Server(data, port + 1, tag="r5-recover")
    try:
        srv2.wait_health()
        job = wait_until(
            "R5 rebuilt film r2 becomes current",
            lambda: (srv2.get_job(jid)["published_round"] == 2, srv2.get_job(jid)),
            timeout=40,
        )
        check("R5 pointer at rebuilt r2", job["published_round"] == 2,
              f"round={job['published_round']}")
        check("R5 history rounds exactly [1,2] (reused r2, no r3)",
              [f["round"] for f in job["films"]] == [1, 2],
              str([f["round"] for f in job["films"]]))
        h, raw = srv2.download(jid)
        check("R5 rebuilt current download is a valid zip", header(h, "x-film-round") == "2")
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as zf:
                bad = zf.testzip()
                manifest = json.loads(zf.read("manifest.json"))
            zip_valid = bad is None and manifest.get("signature") == "1:2,2:1"
            detail = f"sig={manifest.get('signature')}"
        except Exception as exc:  # noqa: BLE001
            zip_valid, detail = False, repr(exc)
        check("R5 rebuilt r2 zip valid with correct current signature", zip_valid, detail)
        check("R5 event trail records orphan rebuild",
              "film_orphan_rebuilt" in event_kinds(job), f"kinds={sorted(event_kinds(job))}")
    finally:
        srv2.stop()


def main() -> int:
    print(f"Render-farm RECOVERY self-test; python={PYTHON}; data_root={DATA_ROOT}; port_base={PORT_BASE}")
    if DATA_ROOT.exists():
        shutil.rmtree(DATA_ROOT)
    DATA_ROOT.mkdir(parents=True, exist_ok=True)

    scenario_r0_normal_and_restart_idempotent(PORT_BASE + 0)
    scenario_r1_zip_only_interruption(PORT_BASE + 10)
    scenario_r1b_zip_orphan_without_manifest(PORT_BASE + 15)
    scenario_r2_history_orphan_promoted(PORT_BASE + 20)
    scenario_r3_stale_orphan_failed_rework(PORT_BASE + 30)
    scenario_r4_stale_orphan_verified_later(PORT_BASE + 40)
    scenario_r5_corrupt_zip_rebuild(PORT_BASE + 50)

    section("RECOVERY SUMMARY")
    passed = sum(1 for _n, ok, _d in checks if ok)
    failed = sum(1 for _n, ok, _d in checks if not ok)
    print(f"TOTAL={len(checks)} PASSED={passed} FAILED={failed}")
    if failed:
        print("\nFailed assertions:")
        for name, ok, detail in checks:
            if not ok:
                print(f"  - {name} :: {detail}")
    report_path = os.environ.get("RECOVERY_REPORT")
    if report_path:
        rp = Path(report_path)
        rp.parent.mkdir(parents=True, exist_ok=True)
        rp.write_text(json.dumps(
            {"total": len(checks), "passed": passed, "failed": failed,
             "checks": [{"name": n, "passed": ok, "detail": d} for n, ok, d in checks]},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"report written: {rp}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
