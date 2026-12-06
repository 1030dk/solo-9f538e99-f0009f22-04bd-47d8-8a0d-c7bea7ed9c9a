#!/usr/bin/env python3
"""Sample render worker for the render-farm demo.

This is the "样例子进程" that actually produces a frame file. It is launched
by the FastAPI orchestrator as a detached subprocess (one per frame attempt,
all frames render in parallel). It writes a genuine PNG frame via
``frame_codec`` and supports deterministic delay / injected failure so the
orchestration's timing and failure paths can be exercised.

Exit codes:
  0  frame rendered and written
  1  injected / unexpected render failure
  2  bad arguments / setup error
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

# Allow `import frame_codec` regardless of the caller's CWD.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from frame_codec import write_frame_png  # noqa: E402


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Render one numbered frame to a PNG file")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--frame-number", required=True, type=int)
    parser.add_argument("--round", required=True, type=int, help="frame attempt round (1-based)")
    parser.add_argument("--out", required=True, help="output PNG path")
    parser.add_argument("--delay", type=float, default=0.0, help="simulated render seconds")
    parser.add_argument("--fail", action="store_true", help="inject a render failure")
    parser.add_argument(
        "--fail-message", default="injected render failure (--fail)",
        help="error message used for the injected failure",
    )
    args = parser.parse_args(argv)

    started = _now_iso()
    print(
        json.dumps(
            {
                "event": "render_start",
                "pid": os_getpid(),
                "job_id": args.job_id,
                "frame": args.frame_number,
                "round": args.round,
                "delay": args.delay,
                "started_at": started,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    try:
        if args.delay > 0:
            time.sleep(args.delay)

        if args.fail:
            print(f"[sample_render] ERROR: {args.fail_message}", file=sys.stderr, flush=True)
            print(
                json.dumps(
                    {
                        "event": "render_failed",
                        "job_id": args.job_id,
                        "frame": args.frame_number,
                        "round": args.round,
                        "reason": args.fail_message,
                        "finished_at": _now_iso(),
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
            return 1

        info = write_frame_png(
            args.out,
            job_id=args.job_id,
            frame_number=args.frame_number,
            round_=args.round,
        )
        result = {
            "event": "render_ok",
            "job_id": args.job_id,
            "frame": args.frame_number,
            "round": args.round,
            "finished_at": _now_iso(),
            **info,
        }
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 0
    except Exception as exc:  # noqa: BLE001 - sample worker must report any failure
        traceback.print_exc()
        print(
            json.dumps(
                {
                    "event": "render_error",
                    "job_id": args.job_id,
                    "frame": args.frame_number,
                    "round": args.round,
                    "reason": f"{type(exc).__name__}: {exc}",
                    "finished_at": _now_iso(),
                },
                ensure_ascii=False,
            ),
            file=sys.stderr,
            flush=True,
        )
        return 1


def os_getpid() -> int:
    import os

    return os.getpid()


if __name__ == "__main__":
    raise SystemExit(main())
