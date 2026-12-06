#!/usr/bin/env python3
"""Sample verification worker ("验片" process).

This is the *other* process that reads a frame file produced by
``sample_render.py``. It parses the PNG, verifies chunk CRCs, the pixel
payload checksum and the embedded job/frame/round identity, then writes a
JSON verification report. The orchestrator runs at most one of these
processes at a time (the shared verification slot) and only frees the slot
after this process exits.

Exit codes:
  0  verification passed (report.passed == true)
  3  verification ran but the frame did not pass (report.passed == false)
  2  bad arguments / setup error
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from frame_codec import FrameCodecError, read_frame_png  # noqa: E402


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_report(report_path: Path, report: dict) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = report_path.with_suffix(report_path.suffix + ".tmp")
    tmp.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(report_path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify one rendered frame file")
    parser.add_argument("--frame", required=True, help="path to the frame PNG to inspect")
    parser.add_argument("--report", required=True, help="path to write the JSON report")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--frame-number", required=True, type=int)
    parser.add_argument("--round", required=True, type=int)
    parser.add_argument("--delay", type=float, default=0.0, help="simulated verification seconds")
    parser.add_argument("--fail", action="store_true", help="inject a verification failure")
    parser.add_argument(
        "--fail-message", default="injected verification failure (--fail)",
        help="reason recorded for the injected failure",
    )
    args = parser.parse_args(argv)

    report_path = Path(args.report)
    checks: list[dict] = []

    def record(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail})
        print(f"[sample_verify] {'PASS' if ok else 'FAIL'} {name} {detail}".rstrip(), flush=True)

    print(
        json.dumps(
            {
                "event": "verify_start",
                "pid": os.getpid(),
                "job_id": args.job_id,
                "frame": args.frame_number,
                "round": args.round,
                "frame_path": args.frame,
                "delay": args.delay,
                "started_at": _now_iso(),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    try:
        if args.delay > 0:
            time.sleep(args.delay)

        info = read_frame_png(args.frame)
        meta = info["meta"]

        record("png_signature_and_chunks", True, f"{info['chunks']} chunks, crc ok")
        record(
            "pixel_checksum",
            True,
            f"raw_sha256={info['raw_sha256'][:16]}…",
        )
        record("metadata_job", meta.get("job") == args.job_id, f"meta.job={meta.get('job')!r}")
        record(
            "metadata_frame",
            meta.get("frame") == args.frame_number,
            f"meta.frame={meta.get('frame')!r} expected={args.frame_number}",
        )
        record(
            "metadata_round",
            meta.get("round") == args.round,
            f"meta.round={meta.get('round')!r} expected={args.round}",
        )
        record(
            "dimensions",
            info["width"] > 0 and info["height"] > 0,
            f"{info['width']}x{info['height']}",
        )

        if args.fail:
            record("injected_failure", False, args.fail_message)

        passed = all(c["passed"] for c in checks)
        report = {
            "passed": passed,
            "job_id": args.job_id,
            "frame_number": args.frame_number,
            "round": args.round,
            "frame_path": args.frame,
            "frame_png_sha256": info["png_sha256"],
            "frame_raw_sha256": info["raw_sha256"],
            "png_bytes": info["png_bytes"],
            "width": info["width"],
            "height": info["height"],
            "checks": checks,
            "reason": None if passed else next(
                (c["detail"] or c["check"] for c in checks if not c["passed"]),
                "verification failed",
            ),
            "verified_at": _now_iso(),
            "verifier_pid": os.getpid(),
        }
        _write_report(report_path, report)
        print(json.dumps({"event": "verify_done", "passed": passed, "report": str(report_path)}, ensure_ascii=False), flush=True)
        return 0 if passed else 3

    except FrameCodecError as exc:
        report = {
            "passed": False,
            "job_id": args.job_id,
            "frame_number": args.frame_number,
            "round": args.round,
            "frame_path": args.frame,
            "checks": checks,
            "reason": f"FrameCodecError: {exc}",
            "verified_at": _now_iso(),
            "verifier_pid": os.getpid(),
        }
        _write_report(report_path, report)
        print(f"[sample_verify] ERROR: {exc}", file=sys.stderr, flush=True)
        return 3
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        try:
            _write_report(
                report_path,
                {
                    "passed": False,
                    "job_id": args.job_id,
                    "frame_number": args.frame_number,
                    "round": args.round,
                    "reason": f"{type(exc).__name__}: {exc}",
                    "verified_at": _now_iso(),
                    "verifier_pid": os.getpid(),
                },
            )
        except Exception:
            pass
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
