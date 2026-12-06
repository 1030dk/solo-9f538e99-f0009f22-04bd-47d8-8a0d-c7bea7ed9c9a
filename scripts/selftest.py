#!/usr/bin/env python3
"""End-to-end self-test for the render-farm API.

Exercises the required key flows against a running server
(``BASE_URL`` defaults to http://127.0.0.1:8000):

  A. 4 frames render in parallel (timestamps overlap), all verify, film r1
     is published as a valid zip with per-frame rounds.
  B. A rework is accepted *while the old-round verify process is still
     running* in the single shared slot; the late old-round verification is
     recorded but never publishes; exactly one verify process exists at a
     time; the new mixed-round set eventually publishes.
  C. A failed rework (verify failure, then render failure) keeps the previous
     film downloadable byte-for-byte; a later successful rework replaces the
     film (round increments) while older rounds stay available.

The script uses only the Python standard library so it can run with the
container's own interpreter via ``docker compose exec render-farm python
/app/scripts/selftest.py`` (the file is copied to /app/scripts and the workdir
is /app; use ``python /app/scripts/selftest.py``).

Exit code 0 means every assertion passed.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import threading
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime
from typing import Any, Callable

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
PNG_SIG = b"\x89PNG\r\n\x1a\n"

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
def http_request(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], bytes]:
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k: v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k: v for k, v in (exc.headers or {}).items()}, exc.read()


def get_json(path: str) -> Any:
    status, _headers, raw = http_request("GET", path)
    if status != 200:
        raise AssertionError(f"GET {path} -> {status}: {raw[:300]!r}")
    return json.loads(raw.decode("utf-8"))


def post_json(path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    status, _headers, raw = http_request("POST", path, body)
    try:
        payload = json.loads(raw.decode("utf-8")) if raw else {}
    except json.JSONDecodeError:
        payload = {"_raw": raw.decode("utf-8", "replace")}
    return status, payload


def wait_until(
    description: str,
    predicate: Callable[[], tuple[bool, Any]],
    timeout: float = 40.0,
    interval: float = 0.25,
) -> Any:
    deadline = time.time() + timeout
    last_info: Any = None
    while time.time() < deadline:
        try:
            ok, info = predicate()
        except Exception as exc:  # noqa: BLE001 - poll loops must survive transient errors
            ok, info = False, f"predicate error: {type(exc).__name__}: {exc}"
        if ok:
            return info
        last_info = info
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {description}; last info: {last_info!r}")


def get_job(job_id: str) -> dict[str, Any]:
    return get_json(f"/api/v1/jobs/{job_id}")


def header(headers: dict[str, str], name: str) -> str | None:
    """Case-insensitive response-header lookup (Starlette lowercases names)."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def get_system() -> dict[str, Any]:
    return get_json("/api/v1/system")


def find_frame(job: dict[str, Any], number: int) -> dict[str, Any]:
    for frame in job["frames"]:
        if frame["number"] == number:
            return frame
    raise AssertionError(f"frame {number} missing in job {job['id']}")


def iso_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value)


# ---------------------------------------------------------------------------
# /proc process observation (works inside the container PID namespace too)
# ---------------------------------------------------------------------------
def scan_proc_cmdline(needle: str) -> list[tuple[int, list[str]]]:
    found: list[tuple[int, list[str]]] = []
    proc_root = "/proc"
    try:
        entries = os.listdir(proc_root)
    except OSError:
        return found
    for pid_s in entries:
        if not pid_s.isdigit():
            continue
        try:
            raw = Path_read_bytes(f"/proc/{pid_s}/cmdline")
            args = [part.decode("utf-8", "replace") for part in raw.split(b"\x00") if part]
        except OSError:
            continue
        if any(needle in arg for arg in args):
            found.append((int(pid_s), args))
    return found


def Path_read_bytes(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


class ProcSampler(threading.Thread):
    def __init__(self, needle: str, interval: float = 0.03):
        super().__init__(daemon=True)
        self.needle = needle
        self.interval = interval
        self.max_count = 0
        self.observed_pids: set[int] = set()
        self._stop_event = threading.Event()

    def run(self) -> None:
        while not self._stop_event.is_set():
            procs = scan_proc_cmdline(self.needle)
            self.max_count = max(self.max_count, len(procs))
            for pid, _args in procs:
                self.observed_pids.add(pid)
            self._stop_event.wait(self.interval)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=3)


# ---------------------------------------------------------------------------
# PNG / zip inspection
# ---------------------------------------------------------------------------
def png_text_metadata(png_bytes: bytes) -> dict[str, Any]:
    assert png_bytes[:8] == PNG_SIG, "bad PNG signature"
    pos = 8
    texts: dict[str, bytes] = {}
    while pos + 12 <= len(png_bytes):
        length = int.from_bytes(png_bytes[pos : pos + 4], "big")
        kind = png_bytes[pos + 4 : pos + 8]
        body = png_bytes[pos + 8 : pos + 8 + length]
        if kind == b"tEXt" and b"\x00" in body:
            key, value = body.split(b"\x00", 1)
            texts[key.decode("latin-1")] = value
        if kind == b"IEND":
            break
        pos += 12 + length
    return json.loads(texts["RenderFarmMeta"].decode("utf-8"))


def download_film(job_id: str, round_: int | None = None) -> tuple[dict[str, str], bytes]:
    path = f"/api/v1/jobs/{job_id}/film/download" if round_ is None else (
        f"/api/v1/jobs/{job_id}/films/{round_}/download"
    )
    status, headers, raw = http_request("GET", path)
    assert status == 200, f"download {path} -> {status}: {raw[:200]!r}"
    return headers, raw


def film_manifest_from_zip(raw: bytes) -> dict[str, Any]:
    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        return json.loads(zf.read("manifest.json").decode("utf-8"))


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
def wait_health() -> None:
    wait_until(
        "server /healthz",
        lambda: (http_request("GET", "/healthz")[0] == 200, True),
        timeout=40,
        interval=0.5,
    )


def check_docs() -> None:
    section("0. /docs 与 OpenAPI 可用")
    status, _h, raw = http_request("GET", "/docs")
    check("GET /docs -> 200 (Swagger UI)", status == 200 and b"swagger" in raw.lower(), f"status={status}")
    status, _h, raw = http_request("GET", "/openapi.json")
    spec = json.loads(raw.decode())
    paths = set(spec.get("paths", {}))
    required = {
        "/api/v1/jobs",
        "/api/v1/jobs/{job_id}",
        "/api/v1/jobs/{job_id}/frames/{number}/rework",
        "/api/v1/jobs/{job_id}/film/download",
        "/api/v1/system",
    }
    check("OpenAPI exposes all key routes", required <= paths, f"missing={sorted(required - paths)}")
    status, _h, _r = http_request("GET", "/api/v1/jobs/does-not-exist")
    check("unknown job -> 404", status == 404, f"status={status}")
    status, _r = post_json_raw("/api/v1/jobs", {"frame_count": 0})
    check("invalid frame_count -> 422", status == 422, f"status={status}")


def post_json_raw(path: str, body: dict[str, Any]) -> tuple[int, bytes]:
    status, _h, raw = http_request("POST", path, body)
    return status, raw


def scenario_a() -> str:
    section("A. 并行渲染 4 帧 -> 全部验过 -> 发布成片轮次 1")
    status, job = post_json(
        "/api/v1/jobs",
        {
            "name": "selftest-A-parallel",
            "frame_count": 4,
            "injection": {"render_delay": 0.8, "verify_delay": 0.05},
        },
    )
    check("POST /jobs -> 201", status == 201, f"status={status} detail={job.get('detail')}")
    job_id = job["id"]

    final = wait_until(
        "job A published_round=1",
        lambda: (get_job(job_id)["published_round"] == 1, get_job(job_id)),
        timeout=45,
    )
    check("job A status=published", final["status"] == "published", final["status"])
    check("job A published_round=1", final["published_round"] == 1)
    frame_statuses = [f["status"] for f in final["frames"]]
    check("all 4 active frames verified", frame_statuses == ["verified"] * 4, str(frame_statuses))

    # Render parallelism from recorded intervals.
    intervals: list[tuple[datetime, datetime]] = []
    max_overlap = 1
    for frame in final["frames"]:
        att = frame["active_attempt"]
        intervals.append((iso_dt(att["render_started_at"]), iso_dt(att["render_finished_at"])))  # type: ignore[arg-type]
    events: list[tuple[datetime, int]] = []
    for start, finish in intervals:
        events.append((start, +1))
        events.append((finish, -1))
    events.sort(key=lambda e: e[0])
    current = 0
    for _ts, delta in events:
        current += delta
        max_overlap = max(max_overlap, current)
    span = max(f for _s, f in intervals) - min(s for s, _f in intervals)
    check("at least 2 render processes overlapped", max_overlap >= 2, f"max_overlap={max_overlap}")
    check("render phase wall time < 3.0s (4x0.8s delay would be >=3.2s serial)",
          span.total_seconds() < 3.0, f"span={span.total_seconds():.2f}s")

    # Current film download is a valid zip with round-1 manifest.
    headers, raw = download_film(job_id)
    check("current film download 200 + X-Film-Round=1",
          header(headers, "x-film-round") == "1",
          f"headers={ {k:v for k,v in headers.items() if k.lower().startswith('x-film')} }")
    try:
        manifest = film_manifest_from_zip(raw)
        zip_ok = True
        zip_detail = f"frames={manifest.get('frame_count')}"
    except Exception as exc:  # noqa: BLE001
        manifest, zip_ok, zip_detail = {}, False, repr(exc)
    check("film is a valid zip with manifest", zip_ok, zip_detail)
    check("manifest has 4 frames all at attempt round 1",
          manifest.get("frame_count") == 4 and all(f["attempt_round"] == 1 for f in manifest.get("frames", [])),
          json.dumps(manifest.get("frames"), ensure_ascii=False))

    with zipfile.ZipFile(io.BytesIO(raw)) as zf:
        for entry in manifest["frames"]:
            png = zf.read(entry["frame_archive"])
            meta = png_text_metadata(png)
            check(f"packaged PNG frame {entry['number']} meta round=1",
                  meta["frame"] == entry["number"] and meta["round"] == 1, str(meta))

    # Artifact + report endpoints for one attempt.
    aid = final["frames"][0]["active_attempt"]["id"]
    st, h, png = http_request("GET", f"/api/v1/attempts/{aid}/frame")
    check("attempt frame endpoint serves PNG", st == 200 and png[:8] == PNG_SIG,
          f"status={st} ctype={header(h, 'content-type')}")
    st, _h, rep_raw = http_request("GET", f"/api/v1/attempts/{aid}/report")
    report = json.loads(rep_raw.decode())
    check("verify report endpoint returns passed=true with checks",
          st == 200 and report.get("passed") is True and len(report.get("checks", [])) >= 5,
          f"status={st} checks={len(report.get('checks', []))}")

    status, _h, films_raw = http_request("GET", f"/api/v1/jobs/{job_id}/films")
    films_payload = json.loads(films_raw.decode())
    check("films list contains exactly round 1",
          status == 200 and [f["round"] for f in films_payload["items"]] == [1],
          films_raw.decode()[:200])

    # Rework of a non-existent frame is a 404.
    status, payload = post_json(f"/api/v1/jobs/{job_id}/frames/999/rework", {"note": "negative"})
    check("rework unknown frame -> 404", status == 404, f"status={status}")
    return job_id


def scenario_b() -> None:
    section("B. 返工与旧轮验片并发：旧轮验过也不可发布 + 唯一槽位")
    sampler = ProcSampler("sample_verify.py")
    sampler.start()
    job_id: str | None = None
    try:
        status, job = post_json(
            "/api/v1/jobs",
            {
                "name": "selftest-B-overlap",
                "frame_count": 3,
                "injection": {"render_delay": 0.2, "verify_delay": 1.0},
            },
        )
        check("B POST /jobs -> 201", status == 201, f"status={status}")
        job_id = job["id"]

        slot = wait_until(
            "B old round-1 verify occupying the shared slot",
            lambda: (
                (lambda s: (s["occupied"] and s["round"] == 1 and bool(s["pid"]), s))(
                    get_system()["verify_slot"]
                )
            ),
            timeout=20,
        )
        old_pid = slot["pid"]
        old_frame = slot["frame_number"]
        check("observed old-round verify process in slot", old_pid is not None and old_frame is not None,
              f"pid={old_pid} frame={old_frame}")

        t_rework = datetime.now().astimezone()
        status, rework_job = post_json(
            f"/api/v1/jobs/{job_id}/frames/{old_frame}/rework",
            {"note": "overlap rework", "injection": {"render_delay": 0.2, "verify_delay": 0.2}},
        )
        check("B rework accepted -> 201", status == 201,
              f"status={status} detail={rework_job.get('detail')}")
        reworked = find_frame(rework_job, old_frame)
        check("B frame active_round bumped 1 -> 2", reworked["active_round"] == 2,
              f"active_round={reworked['active_round']} status={reworked['status']}")

        slot_now = get_system()["verify_slot"]
        check(
            "B immediately after rework the OLD r1 verify is still running (same pid, round 1)",
            slot_now["occupied"] and slot_now["round"] == 1 and slot_now["pid"] == old_pid,
            f"slot={json.dumps(slot_now)}",
        )

        a1 = wait_until(
            "B stale round-1 verification finishes (and passes)",
            lambda: (
                (lambda f: (next(a for a in f["attempts"] if a["round"] == 1)["status"] == "verified",
                            next(a for a in f["attempts"] if a["round"] == 1)))(
                    find_frame(get_job(job_id), old_frame)
                )
            ),
            timeout=20,
        )
        finished_at = iso_dt(a1["verify_finished_at"])
        check("B stale r1 verify finished after the rework was accepted",
              finished_at is not None and finished_at >= t_rework - _seconds(1.0),
              f"rework@{t_rework.isoformat()} verify_finished@{a1['verify_finished_at']}")

        # Give the worker time to move to the next queued round-1 verification;
        # the new round-2 verify is behind two other r1 entries (1s each).
        time.sleep(0.8)
        mid_job = get_job(job_id)
        check("B while current set incomplete, published_round stays 0 (old set never published)",
              mid_job["published_round"] == 0 and len(mid_job["films"]) == 0,
              f"published_round={mid_job['published_round']} films={len(mid_job['films'])}")

        final = wait_until(
            "B mixed current set (frame reworked at r2 + others r1) published",
            lambda: (get_job(job_id)["published_round"] == 1, get_job(job_id)),
            timeout=40,
        )
        check("B eventually published film round 1 for this job",
              final["published_round"] == 1 and final["status"] == "published",
              f"round={final['published_round']} status={final['status']}")

        sampler.stop()
        check("single verify slot: max concurrent sample_verify processes == 1",
              sampler.max_count == 1, f"max_concurrent={sampler.max_count}")
        check("verify processes were actually sampled from /proc",
              len(sampler.observed_pids) >= 1, f"pids={sorted(sampler.observed_pids)}")

        _h, raw = download_film(job_id)
        manifest = film_manifest_from_zip(raw)
        by_number = {f["number"]: f for f in manifest["frames"]}
        check("B published manifest carries reworked frame at attempt round 2",
              by_number[old_frame]["attempt_round"] == 2, json.dumps(manifest["frames"], ensure_ascii=False))
        check("B other frames remain at round 1",
              all(by_number[n]["attempt_round"] == 1 for n in by_number if n != old_frame),
              json.dumps(manifest["frames"], ensure_ascii=False))

        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            new_png = zf.read(by_number[old_frame]["frame_archive"])
        meta_new = png_text_metadata(new_png)
        check("B packaged r2 PNG metadata identity",
              meta_new["frame"] == old_frame and meta_new["round"] == 2, str(meta_new))

        current_job = get_job(job_id)
        frame_now = find_frame(current_job, old_frame)
        a1_id = next(a["id"] for a in frame_now["attempts"] if a["round"] == 1)
        _st, _h, old_png = http_request("GET", f"/api/v1/attempts/{a1_id}/frame")
        check("B r1 and r2 frame files are different bytes",
              hashlib.sha256(old_png).hexdigest() != hashlib.sha256(new_png).hexdigest())

        kinds = {e["kind"] for e in current_job.get("events", [])}
        check("B event trail records rework_accepted / verify_ok / film_published",
              {"rework_accepted", "verify_ok", "film_published"} <= kinds,
              f"kinds={sorted(kinds)}")

        sys_status = get_system()
        check("B slot reported free and queue drained after completion",
              sys_status["verify_slot"]["occupied"] is False and sys_status["verify_queue_depth"] == 0,
              json.dumps(sys_status, ensure_ascii=False)[:300])
    finally:
        sampler.stop()
    return job_id


def _seconds(value: float):
    from datetime import timedelta

    return timedelta(seconds=value)


def scenario_c() -> None:
    section("C. 本轮失败保留原成片；成功返工后替换；渲染失败同样保旧片")
    status, job = post_json(
        "/api/v1/jobs",
        {
            "name": "selftest-C-failure-retention",
            "frame_count": 2,
            "injection": {"render_delay": 0.05, "verify_delay": 0.05},
        },
    )
    check("C POST /jobs -> 201", status == 201, f"status={status}")
    job_id = job["id"]

    baseline = wait_until(
        "C baseline film r1 published",
        lambda: (get_job(job_id)["published_round"] == 1, get_job(job_id)),
        timeout=30,
    )
    check("C baseline published_round=1", baseline["published_round"] == 1)
    h1, raw_r1 = download_film(job_id)
    _, raw_r1_explicit = download_film(job_id, 1)
    hash_r1 = hashlib.sha256(raw_r1).hexdigest()
    check("C current download is film r1 with header", header(h1, "x-film-round") == "1")
    check("C /film/download equals /films/1/download",
          hashlib.sha256(raw_r1_explicit).hexdigest() == hash_r1)

    # --- verify-failure rework of frame 2 --------------------------------
    status, _rw = post_json(
        f"/api/v1/jobs/{job_id}/frames/2/rework",
        {"note": "force verify fail", "injection": {"verify_delay": 0.1, "verify_fail": True}},
    )
    check("C verify-fail rework accepted -> 201", status == 201, f"status={status}")
    failed_att = wait_until(
        "C frame 2 round 2 verify_failed",
        lambda: (
            (lambda a: (a["status"] == "verify_failed", a))(
                find_frame(get_job(job_id), 2)["active_attempt"]
            )
        ),
        timeout=25,
    )
    check("C active attempt status=verify_failed", failed_att["status"] == "verify_failed")
    check("C failure reason recorded", bool(failed_att.get("error")), (failed_att.get("error") or "")[:160])
    _st, _h, rep_raw = http_request("GET", f"/api/v1/attempts/{failed_att['id']}/report")
    report = json.loads(rep_raw.decode())
    check("C verify report persisted with passed=false",
          report.get("passed") is False and any(c["check"] == "injected_failure" and not c["passed"] for c in report.get("checks", [])),
          f"reason={report.get('reason')}")

    job_now = get_job(job_id)
    check("C after failed round published_round stays 1", job_now["published_round"] == 1,
          f"round={job_now['published_round']} status={job_now['status']}")
    h_now, raw_now = download_film(job_id)
    check("C current film still byte-identical to the original r1",
          header(h_now, "x-film-round") == "1" and hashlib.sha256(raw_now).hexdigest() == hash_r1,
          f"header={header(h_now, 'x-film-round')}")

    # --- successful recovery rework of frame 2 -> round 3 -> film r2 ---
    status, _rw2 = post_json(
        f"/api/v1/jobs/{job_id}/frames/2/rework",
        {"note": "recovery success", "injection": {"verify_delay": 0.05}},
    )
    check("C recovery rework accepted -> 201", status == 201, f"status={status}")
    replaced = wait_until(
        "C film round 2 published after successful rework",
        lambda: (get_job(job_id)["published_round"] == 2, get_job(job_id)),
        timeout=30,
    )
    check("C published_round advanced to 2 and job published",
          replaced["published_round"] == 2 and replaced["status"] == "published",
          f"round={replaced['published_round']} status={replaced['status']}")
    h2, raw_r2 = download_film(job_id)
    hash_r2 = hashlib.sha256(raw_r2).hexdigest()
    check("C current download now serves film r2 (header + different bytes)",
          header(h2, "x-film-round") == "2" and hash_r2 != hash_r1,
          f"header={header(h2, 'x-film-round')}")
    manifest2 = film_manifest_from_zip(raw_r2)
    by_num = {f["number"]: f for f in manifest2["frames"]}
    check("C film r2 manifest: frame2 at attempt round 3, frame1 at round 1",
          by_num[2]["attempt_round"] == 3 and by_num[1]["attempt_round"] == 1,
          json.dumps(manifest2["frames"], ensure_ascii=False))
    _h, old_r1_again = download_film(job_id, 1)
    check("C old film r1 remains downloadable and unchanged after replacement",
          hashlib.sha256(old_r1_again).hexdigest() == hash_r1)
    films_payload = get_json(f"/api/v1/jobs/{job_id}/films")
    check("C film list rounds are [1,2]", [f["round"] for f in films_payload["items"]] == [1, 2])

    # --- render failure rework of frame 1 must also keep film r2 --------
    status, _rw3 = post_json(
        f"/api/v1/jobs/{job_id}/frames/1/rework",
        {"note": "force render fail", "injection": {"render_delay": 0.05, "render_fail": True}},
    )
    check("C render-fail rework accepted -> 201", status == 201, f"status={status}")
    render_failed = wait_until(
        "C frame 1 new round render_failed",
        lambda: (
            (lambda a: (a["status"] == "render_failed", a))(
                find_frame(get_job(job_id), 1)["active_attempt"]
            )
        ),
        timeout=25,
    )
    check("C active attempt status=render_failed", render_failed["status"] == "render_failed",
          (render_failed.get("error") or "")[:160])
    job_final = get_job(job_id)
    check("C after render failure published_round stays 2", job_final["published_round"] == 2,
          f"round={job_final['published_round']} status={job_final['status']}")
    h_final, raw_final = download_film(job_id)
    check("C current film still byte-identical to film r2",
          header(h_final, "x-film-round") == "2" and hashlib.sha256(raw_final).hexdigest() == hash_r2)
    _h, r2_explicit = download_film(job_id, 2)
    check("C /films/2/download also unchanged", hashlib.sha256(r2_explicit).hexdigest() == hash_r2)


def scenario_listing() -> None:
    section("D. 作业列表与系统状态")
    payload = get_json("/api/v1/jobs")
    ids = {item["id"] for item in payload["items"]}
    check("job list contains all selftest jobs", payload["count"] >= 3 and len(ids) >= 3,
          f"count={payload['count']}")
    sysinfo = get_system()
    check("system endpoint reports worker alive and slot free",
          sysinfo["verify_worker_alive"] is True and sysinfo["verify_slot"]["occupied"] is False,
          json.dumps(sysinfo, ensure_ascii=False)[:240])


def main() -> int:
    print(f"Render-farm self-test against {BASE}")
    wait_health()
    check_docs()
    scenario_a()
    scenario_b()
    scenario_c()
    scenario_listing()

    section("SUMMARY")
    passed = sum(1 for _n, ok, _d in checks if ok)
    failed = sum(1 for _n, ok, _d in checks if not ok)
    print(f"TOTAL={len(checks)} PASSED={passed} FAILED={failed}")
    if failed:
        print("\nFailed assertions:")
        for name, ok, detail in checks:
            if not ok:
                print(f"  - {name} :: {detail}")
    report_path = os.environ.get("SELFTEST_REPORT")
    if report_path:
        with open(report_path, "w", encoding="utf-8") as fh:
            json.dump(
                {"base_url": BASE, "total": len(checks), "passed": passed, "failed": failed,
                 "checks": [{"name": n, "passed": ok, "detail": d} for n, ok, d in checks]},
                fh, ensure_ascii=False, indent=2,
            )
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
