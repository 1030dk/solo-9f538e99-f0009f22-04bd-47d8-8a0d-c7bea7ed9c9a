"""FastAPI application: render-farm batch management API.

Run locally:
    DATA_DIR=./data python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
Then open http://127.0.0.1:8000/docs to submit jobs.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse

from . import __version__, config
from .coordinator import Coordinator
from .db import Database
from .models import JobCreate, ReworkRequest
from .serialization import serialize_job, serialize_job_summary
from .storage import resolve

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s :: %(message)s",
)
logger = logging.getLogger("render-farm.api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    db = Database(config.DB_PATH)
    coordinator = Coordinator(db, config.DATA_DIR)
    await coordinator.start()
    app.state.db = db
    app.state.coordinator = coordinator
    logger.info(
        "Render Farm API %s ready; DATA_DIR=%s DB=%s",
        __version__,
        config.DATA_DIR,
        config.DB_PATH,
    )
    try:
        yield
    finally:
        await coordinator.stop()
        db.close()


app = FastAPI(
    title="渲染农场帧批管理 API (Render Farm Frame Manager)",
    version=__version__,
    description=(
        "管理一批编号帧：样例子进程并行渲染真实帧文件，另一个子进程在**全局唯一验片槽位**中"
        "读取验片。单帧渲染成功即排队验片；单帧返工产生新轮次，旧轮即使验过也不会发布；"
        "只有每帧当前轮全部验过才原子替换成片，本轮失败时上一版成片仍可下载。"
    ),
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)


def _db(request: Request) -> Database:
    return request.app.state.db


def _coord(request: Request) -> Coordinator:
    return request.app.state.coordinator


# ---------------------------------------------------------------------------
# Health / system
# ---------------------------------------------------------------------------
@app.get("/", tags=["meta"], summary="服务入口与链接")
async def root() -> dict[str, Any]:
    return {
        "service": "render-farm-frame-manager",
        "version": __version__,
        "docs": "/docs",
        "health": "/healthz",
        "api": "/api/v1",
    }


@app.get("/healthz", tags=["meta"], summary="健康检查")
async def healthz(request: Request) -> dict[str, Any]:
    coord: Coordinator = _coord(request)
    return {"status": "ok", "version": __version__, "system": coord.system_status()}


@app.get("/health", tags=["meta"], include_in_schema=False)
async def health(request: Request) -> dict[str, Any]:
    return await healthz(request)


@app.get("/api/v1/system", tags=["system"], summary="查看唯一验片槽位与队列状态")
async def system_status(request: Request) -> dict[str, Any]:
    return _coord(request).system_status()


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------
@app.post(
    "/api/v1/jobs",
    tags=["jobs"],
    status_code=201,
    summary="提交一批编号帧作业（立即开始并行渲染）",
)
async def create_job(payload: JobCreate, request: Request) -> dict[str, Any]:
    coord = _coord(request)
    job = await coord.create_job(payload)
    logger.info("POST /jobs -> %s", job["id"])
    return serialize_job(_db(request), job, include_events=True)


@app.get("/api/v1/jobs", tags=["jobs"], summary="列出所有作业（摘要）")
async def list_jobs(request: Request) -> dict[str, Any]:
    db = _db(request)
    jobs = db.list_jobs()
    return {"items": [serialize_job_summary(db, j) for j in jobs], "count": len(jobs)}


@app.get("/api/v1/jobs/{job_id}", tags=["jobs"], summary="查询作业：每帧进度、各轮次与成片轮次")
async def get_job(job_id: str, request: Request) -> dict[str, Any]:
    db = _db(request)
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job not found: {job_id}")
    return serialize_job(db, job, include_events=True)


@app.post(
    "/api/v1/jobs/{job_id}/frames/{number}/rework",
    tags=["frames"],
    status_code=201,
    summary="受理单帧返工（该帧轮次 +1，旧轮结果随即失效且不可发布）",
)
async def rework_frame(
    job_id: str, number: int, payload: ReworkRequest, request: Request
) -> dict[str, Any]:
    coord = _coord(request)
    db = _db(request)
    try:
        job, _attempt = await coord.accept_rework(job_id, number, payload)
    except KeyError:
        raise HTTPException(
            status_code=404, detail=f"frame {number} not found in job {job_id}"
        ) from None
    logger.info("POST rework job=%s frame=%s", job_id, number)
    return serialize_job(db, job, include_events=True)


@app.get(
    "/api/v1/jobs/{job_id}/frames/{number}",
    tags=["frames"],
    summary="查询单帧的当前进度与全部历史轮次",
)
async def get_frame(job_id: str, number: int, request: Request) -> dict[str, Any]:
    db = _db(request)
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job not found: {job_id}")
    frame = db.get_frame_by_number(job_id, number)
    if frame is None:
        raise HTTPException(status_code=404, detail=f"frame {number} not found in job {job_id}")
    from .serialization import serialize_frame

    return {"job_id": job_id, "frame": serialize_frame(db, frame)}


# ---------------------------------------------------------------------------
# Films (成片)
# ---------------------------------------------------------------------------
@app.get("/api/v1/jobs/{job_id}/films", tags=["films"], summary="列出已发布的成片轮次")
async def list_films(job_id: str, request: Request) -> dict[str, Any]:
    db = _db(request)
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job not found: {job_id}")
    films = db.list_films(job_id)
    from .serialization import serialize_film

    return {
        "job_id": job_id,
        "published_round": job["published_round"],
        "items": [serialize_film(f) for f in films],
    }


def _film_response(db: Database, job_id: str, round_: int) -> FileResponse:
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job not found: {job_id}")
    film = db.get_film_round(job_id, round_)
    if film is None:
        raise HTTPException(
            status_code=404,
            detail=f"film round {round_} not published for job {job_id}",
        )
    zip_path = resolve(config.DATA_DIR, film["zip_relpath"])
    if zip_path is None or not zip_path.is_file():
        raise HTTPException(status_code=409, detail="film archive missing on disk")
    headers = {
        "X-Film-Round": str(film["round"]),
        "X-Film-Sha256": film["sha256"],
        "X-Film-Size": str(film["size_bytes"]),
    }
    return FileResponse(
        str(zip_path),
        media_type="application/zip",
        filename=f"{job_id}-film-r{film['round']}.zip",
        headers=headers,
    )


@app.get(
    "/api/v1/jobs/{job_id}/films/{round_}/download",
    tags=["films"],
    summary="下载指定轮次的成片（帧序列 zip + manifest）",
)
async def download_film_round(job_id: str, round_: int, request: Request) -> FileResponse:
    return _film_response(_db(request), job_id, round_)


@app.get(
    "/api/v1/jobs/{job_id}/film/download",
    tags=["films"],
    summary="下载**当前已发布**成片（本轮失败时仍返回上一版）",
)
async def download_current_film(job_id: str, request: Request) -> FileResponse:
    db = _db(request)
    job = db.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job not found: {job_id}")
    if job["published_round"] <= 0:
        raise HTTPException(
            status_code=404,
            detail="该作业还没有任何验过并发布的成片（当前轮尚未全部验片通过）",
        )
    return _film_response(db, job_id, job["published_round"])


@app.get(
    "/api/v1/jobs/{job_id}/films/{round_}/manifest",
    tags=["films"],
    summary="查看指定成片轮次的 manifest（每帧对应轮次与校验值）",
)
async def film_manifest(job_id: str, round_: int, request: Request) -> JSONResponse:
    db = _db(request)
    film = db.get_film_round(job_id, round_)
    if film is None:
        raise HTTPException(status_code=404, detail=f"film round {round_} not found")
    manifest_path = resolve(config.DATA_DIR, film["manifest_relpath"])
    if manifest_path is None or not manifest_path.is_file():
        raise HTTPException(status_code=409, detail="manifest missing on disk")
    import json

    return JSONResponse(json.loads(manifest_path.read_text(encoding="utf-8")))


# ---------------------------------------------------------------------------
# Per-attempt artifacts (frame files / verify reports)
# ---------------------------------------------------------------------------
@app.get(
    "/api/v1/attempts/{attempt_id}/frame",
    tags=["artifacts"],
    summary="下载某一轮次实际生成的帧文件（PNG）",
)
async def attempt_frame(attempt_id: str, request: Request) -> FileResponse:
    db = _db(request)
    att = db.get_attempt(attempt_id)
    if att is None:
        raise HTTPException(status_code=404, detail=f"attempt not found: {attempt_id}")
    path = resolve(config.DATA_DIR, att["frame_relpath"])
    if path is None or not path.is_file():
        raise HTTPException(status_code=404, detail="frame file not ready")
    return FileResponse(
        str(path),
        media_type="image/png",
        filename=f"frame-{att['number']:03d}-r{att['round']}.png",
    )


@app.get(
    "/api/v1/attempts/{attempt_id}/report",
    tags=["artifacts"],
    summary="读取某一轮次验片子进程写出的 JSON 报告",
)
async def attempt_report(attempt_id: str, request: Request) -> FileResponse:
    db = _db(request)
    att = db.get_attempt(attempt_id)
    if att is None:
        raise HTTPException(status_code=404, detail=f"attempt not found: {attempt_id}")
    path = resolve(config.DATA_DIR, att["report_relpath"])
    if path is None or not path.is_file():
        raise HTTPException(status_code=404, detail="verify report not ready")
    return FileResponse(
        str(path),
        media_type="application/json",
        filename=f"verify-report-frame-{att['number']:03d}-r{att['round']}.json",
    )


# ---------------------------------------------------------------------------
# Error handling for malformed JSON etc. is FastAPI default (422).
# ---------------------------------------------------------------------------
@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:  # pragma: no cover
    logger.exception("unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(status_code=500, content={"detail": f"internal error: {exc}"})
