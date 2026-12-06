"""Orchestration core: parallel renders, one shared verify slot, publish guard."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from . import config
from .db import (
    ST_RENDER_FAILED,
    ST_RENDERING,
    ST_VERIFIED,
    ST_VERIFY_FAILED,
    ST_VERIFY_QUEUED,
    ST_VERIFYING,
    ST_INTERRUPTED,
    Database,
)
from .models import InjectionConfig, JobCreate, ReworkRequest
from .storage import attempt_relpaths, build_film, resolve, signature_for_active
from .util import now_iso, short_tail

logger = logging.getLogger("render-farm.coordinator")

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


@dataclass
class VerifyRequest:
    attempt_id: str
    job_id: str
    frame_id: str
    number: int
    round: int
    frame_relpath: str
    report_relpath: str
    injection: InjectionConfig


class VerifySlot:
    """The single shared verification slot.

    Occupancy is set when a verify subprocess is spawned and cleared only
    after ``process.wait()/communicate()`` has returned, i.e. after the
    process has actually exited.
    """

    def __init__(self) -> None:
        self.occupied = False
        self.attempt_id: Optional[str] = None
        self.job_id: Optional[str] = None
        self.frame_number: Optional[int] = None
        self.round: Optional[int] = None
        self.pid: Optional[int] = None
        self.started_at: Optional[str] = None
        self.finished_at: Optional[str] = None
        self.last_result: Optional[dict[str, Any]] = None

    def begin(self, req: VerifyRequest) -> None:
        self.occupied = True
        self.attempt_id = req.attempt_id
        self.job_id = req.job_id
        self.frame_number = req.number
        self.round = req.round
        self.pid = None
        self.started_at = now_iso()
        self.finished_at = None

    def set_pid(self, pid: int) -> None:
        self.pid = pid

    def end(self, result: dict[str, Any]) -> None:
        self.occupied = False
        self.finished_at = now_iso()
        self.last_result = result
        # Identity fields are retained as "last run" info; the occupied flag
        # is the authoritative slot-free signal.

    def to_dict(self) -> dict[str, Any]:
        return {
            "occupied": self.occupied,
            "attempt_id": self.attempt_id if self.occupied else None,
            "job_id": self.job_id if self.occupied else None,
            "frame_number": self.frame_number if self.occupied else None,
            "round": self.round if self.occupied else None,
            "pid": self.pid if self.occupied else None,
            "started_at": self.started_at if self.occupied else None,
            "finished_at": self.finished_at,
            "last_result": self.last_result,
        }


class Coordinator:
    def __init__(self, db: Database, data_dir: Path):
        self.db = db
        self.data_dir = Path(data_dir)
        self.verify_queue: asyncio.Queue[VerifyRequest] = asyncio.Queue()
        self.slot = VerifySlot()
        self._worker: Optional[asyncio.Task] = None
        self._render_tasks: set[asyncio.Task] = set()
        self._procs: set[asyncio.subprocess.Process] = set()
        self._job_locks: dict[str, asyncio.Lock] = {}
        self._stopping = False

    # -- lifecycle -------------------------------------------------------
    async def start(self) -> None:
        self._worker = asyncio.create_task(self._verify_worker(), name="verify-slot-worker")
        await self._reconcile_after_restart()
        # Recover any publish that may have been interrupted between verify and
        # publication (best effort).
        for job in self.db.list_jobs():
            await self.maybe_publish(job["id"])
        logger.info("coordinator started; data_dir=%s", self.data_dir)

    async def stop(self) -> None:
        self._stopping = True
        if self._worker is not None:
            self._worker.cancel()
        for task in list(self._render_tasks):
            task.cancel()
        for proc in list(self._procs):
            self._terminate_proc(proc)
        await asyncio.sleep(0.2)
        for proc in list(self._procs):
            if proc.returncode is None:
                self._terminate_proc(proc, kill=True)
        tasks = ([self._worker] if self._worker else []) + list(self._render_tasks)
        await asyncio.gather(*tasks, return_exceptions=True)
        logger.info("coordinator stopped")

    @staticmethod
    def _terminate_proc(proc: asyncio.subprocess.Process, *, kill: bool = False) -> None:
        try:
            if proc.returncode is not None:
                return
            if kill:
                proc.kill()
            else:
                proc.terminate()
        except ProcessLookupError:
            pass
        except Exception:  # noqa: BLE001 - shutdown best effort
            logger.exception("failed to terminate child process")

    async def _reconcile_after_restart(self) -> None:
        """Mark attempts whose subprocesses died with the previous process."""
        for att in self.db.attempts_in_flight():
            reason = "API 进程重启，该轮样例子进程已随旧进程退出"
            self.db.update_attempt(
                att["id"], status=ST_INTERRUPTED, error=reason, updated_at=now_iso()
            )
            self.db.add_event(
                "attempt_interrupted",
                f"frame {att['number']} round {att['round']} "
                f"({att['status']}) marked interrupted after restart",
                job_id=att["job_id"],
                frame_id=att["frame_id"],
                attempt_id=att["id"],
            )

    def job_lock(self, job_id: str) -> asyncio.Lock:
        lock = self._job_locks.get(job_id)
        if lock is None:
            lock = asyncio.Lock()
            self._job_locks[job_id] = lock
        return lock

    def system_status(self) -> dict[str, Any]:
        return {
            "time": now_iso(),
            "verify_slot": self.slot.to_dict(),
            "verify_queue_depth": self.verify_queue.qsize(),
            "active_render_tasks": len(self._render_tasks),
            "live_subprocesses": len(self._procs),
            "verify_worker_alive": self._worker is not None and not self._worker.done(),
        }

    # -- job / rework entry points --------------------------------------
    async def create_job(self, req: JobCreate) -> Any:
        numbers = req.resolved_numbers()
        injection = req.injection
        job = self.db.create_job(
            name=req.name,
            numbers=numbers,
            injection_json=injection.model_dump_json(),
        )
        for number in numbers:
            frame = self.db.create_frame(job["id"], number)
            rels = attempt_relpaths(job["id"], number, 1)
            att = self.db.create_attempt(
                job_id=job["id"],
                frame_id=frame["id"],
                number=number,
                round_=1,
                injection_json=injection.model_dump_json(),
                paths=rels,
            )
            self._spawn_render(att["id"])
        self.db.add_event(
            "job_created",
            f"job accepted with {len(numbers)} numbered frames: {numbers}",
            job_id=job["id"],
        )
        logger.info("created job %s with frames %s", job["id"], numbers)
        return self.db.get_job(job["id"])

    async def accept_rework(self, job_id: str, number: int, req: ReworkRequest) -> Any:
        job = self.db.get_job(job_id)
        if job is None:
            raise KeyError(job_id)
        frame = self.db.get_frame_by_number(job_id, number)
        if frame is None:
            raise KeyError(f"{job_id}:{number}")

        async with self.job_lock(job_id):
            base = InjectionConfig(**json.loads(job["injection_json"]))
            injection = req.injection.merge(base) if req.injection is not None else base.model_copy(deep=True)
            old_round = frame["active_round"]
            new_round = old_round + 1
            rels = attempt_relpaths(job_id, number, new_round)
            att = self.db.create_attempt(
                job_id=job_id,
                frame_id=frame["id"],
                number=number,
                round_=new_round,
                injection_json=injection.model_dump_json(),
                note=req.note,
                paths=rels,
            )
            self.db.set_frame_active_round(frame["id"], new_round, req.note)
            self.db.add_event(
                "rework_accepted",
                f"single-frame rework accepted for frame {number}: active round "
                f"{old_round} -> {new_round}; round {old_round} results are now stale "
                f"and can never be published",
                job_id=job_id,
                frame_id=frame["id"],
                attempt_id=att["id"],
            )
        self._spawn_render(att["id"])
        logger.info(
            "rework job=%s frame=%s round %s->%s", job_id, number, old_round, new_round
        )
        return self.db.get_job(job_id), att

    def _spawn_render(self, attempt_id: str) -> None:
        task = asyncio.create_task(self._run_render(attempt_id), name=f"render-{attempt_id}")
        self._render_tasks.add(task)
        task.add_done_callback(self._render_tasks.discard)

    # -- render stage ----------------------------------------------------
    async def _run_render(self, attempt_id: str) -> None:
        attempt = self.db.get_attempt(attempt_id)
        if attempt is None or self._stopping:
            return
        injection = InjectionConfig(**json.loads(attempt["injection_json"]))
        rels = attempt_relpaths(attempt["job_id"], attempt["number"], attempt["round"])
        frame_path = resolve(self.data_dir, rels["frame_relpath"])
        log_path = resolve(self.data_dir, rels["render_log_relpath"])
        assert frame_path is not None and log_path is not None
        frame_path.parent.mkdir(parents=True, exist_ok=True)

        self.db.update_attempt(
            attempt_id, status=ST_RENDERING, render_started_at=now_iso(), error=None
        )
        cmd = [
            sys.executable,
            str(config.WORKERS_DIR / "sample_render.py"),
            "--job-id",
            attempt["job_id"],
            "--frame-number",
            str(attempt["number"]),
            "--round",
            str(attempt["round"]),
            "--out",
            str(frame_path),
            "--delay",
            str(injection.render_delay),
        ]
        if injection.render_fail or attempt["number"] in injection.render_fail_frames:
            cmd.append("--fail")

        proc: Optional[asyncio.subprocess.Process] = None
        stdout = b""
        stderr = b""
        rc = -1
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            self._procs.add(proc)
            self.db.update_attempt(attempt_id, render_pid=proc.pid)
            stdout, stderr = await proc.communicate()
            rc = proc.returncode if proc.returncode is not None else -1
        except Exception as exc:  # noqa: BLE001
            stderr = f"failed to launch render subprocess: {exc}".encode()
            logger.exception("render launch failed attempt=%s", attempt_id)
        finally:
            if proc is not None:
                self._procs.discard(proc)

        self._write_log(log_path, stdout, stderr)
        self.db.update_attempt(
            attempt_id, render_finished_at=now_iso(), render_exit=rc
        )

        frame_ok = (
            rc == 0
            and frame_path.is_file()
            and frame_path.stat().st_size > 8
            and frame_path.open("rb").read(len(PNG_MAGIC)) == PNG_MAGIC
        )
        if frame_ok:
            self.db.update_attempt(
                attempt_id,
                status=ST_VERIFY_QUEUED,
                frame_relpath=rels["frame_relpath"],
                error=None,
            )
            self.db.add_event(
                "render_ok",
                f"frame {attempt['number']} round {attempt['round']} render succeeded "
                f"(pid={attempt['render_pid']}, exit={rc}); queued for verification",
                job_id=attempt["job_id"],
                frame_id=attempt["frame_id"],
                attempt_id=attempt_id,
            )
            await self.verify_queue.put(
                VerifyRequest(
                    attempt_id=attempt_id,
                    job_id=attempt["job_id"],
                    frame_id=attempt["frame_id"],
                    number=attempt["number"],
                    round=attempt["round"],
                    frame_relpath=rels["frame_relpath"],
                    report_relpath=rels["report_relpath"],
                    injection=injection,
                )
            )
            logger.info(
                "render ok job=%s frame=%s round=%s",
                attempt["job_id"],
                attempt["number"],
                attempt["round"],
            )
        else:
            stderr_text = (stderr or b"").decode("utf-8", "replace").strip()
            stdout_text = (stdout or b"").decode("utf-8", "replace").strip()
            detail = stderr_text or short_tail(log_path) or stdout_text
            self.db.update_attempt(
                attempt_id,
                status=ST_RENDER_FAILED,
                error=detail[-1200:] or f"render exited with code {rc} and produced no frame",
            )
            self.db.add_event(
                "render_failed",
                f"frame {attempt['number']} round {attempt['round']} render failed "
                f"(exit={rc}): {detail[-200:]}",
                job_id=attempt["job_id"],
                frame_id=attempt["frame_id"],
                attempt_id=attempt_id,
            )
            logger.warning(
                "render failed job=%s frame=%s round=%s rc=%s",
                attempt["job_id"],
                attempt["number"],
                attempt["round"],
                rc,
            )

    # -- verify stage (single slot worker) -------------------------------
    async def _verify_worker(self) -> None:
        while not self._stopping:
            req = await self.verify_queue.get()
            try:
                await self._run_verify(req)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception("verify worker iteration failed")
            finally:
                self.verify_queue.task_done()

    async def _run_verify(self, req: VerifyRequest) -> None:
        attempt = self.db.get_attempt(req.attempt_id)
        if attempt is None:
            return
        rels = attempt_relpaths(req.job_id, req.number, req.round)
        frame_path = resolve(self.data_dir, req.frame_relpath)
        report_path = resolve(self.data_dir, rels["report_relpath"])
        log_path = resolve(self.data_dir, rels["verify_log_relpath"])
        assert frame_path is not None and report_path is not None and log_path is not None
        report_path.parent.mkdir(parents=True, exist_ok=True)

        self.slot.begin(req)
        self.db.update_attempt(
            req.attempt_id, status=ST_VERIFYING, verify_started_at=now_iso(), error=None
        )

        cmd = [
            sys.executable,
            str(config.WORKERS_DIR / "sample_verify.py"),
            "--frame",
            str(frame_path),
            "--report",
            str(report_path),
            "--job-id",
            req.job_id,
            "--frame-number",
            str(req.number),
            "--round",
            str(req.round),
            "--delay",
            str(req.injection.verify_delay),
        ]
        if req.injection.verify_fail or req.number in req.injection.verify_fail_frames:
            cmd.append("--fail")

        proc: Optional[asyncio.subprocess.Process] = None
        stdout = b""
        stderr = b""
        rc = -1
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            self._procs.add(proc)
            self.slot.set_pid(proc.pid)
            self.db.update_attempt(req.attempt_id, verify_pid=proc.pid)
            stdout, stderr = await proc.communicate()
            rc = proc.returncode if proc.returncode is not None else -1
        except Exception as exc:  # noqa: BLE001
            stderr = f"failed to launch verify subprocess: {exc}".encode()
            logger.exception("verify launch failed attempt=%s", req.attempt_id)
        finally:
            if proc is not None:
                self._procs.discard(proc)

        # The verify process has exited here -> the shared slot is freed.
        self.slot.end({"frame": req.number, "round": req.round, "exit_code": rc})

        self._write_log(log_path, stdout, stderr)
        self.db.update_attempt(
            req.attempt_id, verify_finished_at=now_iso(), verify_exit=rc
        )

        report: Optional[dict[str, Any]] = None
        if report_path.is_file():
            try:
                report = json.loads(report_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                report = None

        passed = rc == 0 and isinstance(report, dict) and report.get("passed") is True
        frame_row = self.db.get_frame(req.frame_id)
        current_round = frame_row["active_round"] if frame_row else req.round
        is_stale = current_round != req.round

        if passed:
            self.db.update_attempt(req.attempt_id, status=ST_VERIFIED, error=None)
            self.db.add_event(
                "verify_ok",
                f"frame {req.number} round {req.round} verification passed "
                f"(exit={rc}, pid={self.slot.pid or attempt['verify_pid']})"
                + ("; NOTE: this round is superseded by a newer rework and will not publish"
                   if is_stale else ""),
                job_id=req.job_id,
                frame_id=req.frame_id,
                attempt_id=req.attempt_id,
            )
            logger.info(
                "verify ok job=%s frame=%s round=%s stale=%s",
                req.job_id, req.number, req.round, is_stale,
            )
        else:
            reason = None
            if isinstance(report, dict):
                reason = report.get("reason")
            detail = reason or short_tail(log_path) or (stderr or stdout).decode("utf-8", "replace")
            self.db.update_attempt(
                req.attempt_id,
                status=ST_VERIFY_FAILED,
                error=str(detail)[-1200:] or f"verification exited with code {rc}",
            )
            self.db.add_event(
                "verify_failed",
                f"frame {req.number} round {req.round} verification failed (exit={rc}): "
                f"{str(detail)[-200:]}"
                + ("; stale round" if is_stale else ""),
                job_id=req.job_id,
                frame_id=req.frame_id,
                attempt_id=req.attempt_id,
            )
            logger.warning(
                "verify failed job=%s frame=%s round=%s rc=%s stale=%s",
                req.job_id, req.number, req.round, rc, is_stale,
            )

        await self.maybe_publish(req.job_id)

    # -- publication ------------------------------------------------------
    async def maybe_publish(self, job_id: str) -> None:
        """Publish a new film iff every frame's *active* round is verified.

        The per-job lock serializes this against rework acceptance; the
        signature makes sure an already-published frame-round set is never
        assembled again, so a late verification of a superseded round can
        never trigger publication of the old film.
        """
        async with self.job_lock(job_id):
            job = self.db.get_job(job_id)
            if job is None:
                return
            frames = self.db.list_frames(job_id)
            if not frames:
                return  # a job with no frames can never produce a film
            active: list[tuple[int, int, Any]] = []
            for frame in frames:
                att = self.db.get_attempt_for_round(frame["id"], frame["active_round"])
                if att is None or att["status"] != ST_VERIFIED:
                    return
                active.append((frame["number"], frame["active_round"], att))

            sig = signature_for_active((number, round_) for number, round_, _ in active)
            if job["published_signature"] == sig:
                return  # current active set already published

            existing_rounds = [f["round"] for f in self.db.list_films(job_id)]
            new_round = max([job["published_round"], *existing_rounds], default=0) + 1

            entries: list[dict[str, Any]] = []
            for number, round_, att in active:
                frame_path = resolve(self.data_dir, att["frame_relpath"])
                report_path = resolve(self.data_dir, att["report_relpath"])
                if frame_path is None or not frame_path.is_file():
                    logger.error(
                        "publish aborted job=%s frame=%s round=%s missing frame",
                        job_id, number, round_,
                    )
                    return
                entries.append(
                    {
                        "number": number,
                        "round": round_,
                        "frame_path": frame_path,
                        "report_path": report_path,
                    }
                )

            try:
                built = build_film(
                    data_dir=self.data_dir,
                    job_id=job_id,
                    film_round=new_round,
                    entries=entries,
                    signature=sig,
                )
            except Exception:  # noqa: BLE001
                logger.exception("film assembly failed job=%s round=%s", job_id, new_round)
                self.db.add_event(
                    "film_build_error",
                    f"failed to assemble film round {new_round}",
                    job_id=job_id,
                )
                return

            source = {
                "frames": [
                    {"number": n, "round": r, "attempt_id": a["id"]}
                    for n, r, a in active
                ]
            }
            self.db.create_film(
                job_id=job_id,
                round_=new_round,
                zip_relpath=built["zip_relpath"],
                manifest_relpath=built["manifest_relpath"],
                sha256=built["sha256"],
                size_bytes=built["size_bytes"],
                signature=sig,
                source_json=json.dumps(source, ensure_ascii=False),
            )
            self.db.set_job_published(job_id, new_round, sig)
            self.db.add_event(
                "film_published",
                f"current round set verified -> film round {new_round} published "
                f"({built['size_bytes']} bytes, sha256 {built['sha256'][:16]}…); "
                f"download pointer updated atomically",
                job_id=job_id,
            )
            logger.info("published film job=%s round=%s sig=%s", job_id, new_round, sig)

    # -- helpers ----------------------------------------------------------
    @staticmethod
    def _write_log(log_path: Path, stdout: bytes, stderr: bytes) -> None:
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            with log_path.open("wb") as fh:
                if stdout:
                    fh.write(stdout)
                    if stderr:
                        fh.write(b"\n----- stderr -----\n")
                if stderr:
                    fh.write(stderr)
        except OSError:
            logger.exception("failed writing child log %s", log_path)
