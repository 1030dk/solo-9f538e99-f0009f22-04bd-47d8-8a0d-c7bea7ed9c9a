"""Minimal, dependency-free PNG frame codec shared by the sample workers.

The render sample writes a real PNG (signature + IHDR + tEXt metadata +
IDAT + IEND) whose pixel payload deterministically encodes the job/frame/
round. The verify sample parses the PNG back, checks chunk CRCs, decompresses
the scanline payload and verifies the embedded SHA-256 and metadata.

Only filter type 0 (None) is emitted by the renderer; the reader accepts the
same contract and rejects anything else.
"""

from __future__ import annotations

import hashlib
import json
import struct
import zlib
from pathlib import Path
from typing import Any

PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
META_KEYWORD = "RenderFarmMeta"
CHECKSUM_KEYWORD = "RawSha256"

WIDTH = 192
HEIGHT = 128


class FrameCodecError(ValueError):
    """Raised when a frame file does not satisfy the frame contract."""


def _png_chunk(kind: bytes, data: bytes) -> bytes:
    return (
        struct.pack(">I", len(data))
        + kind
        + data
        + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)
    )


def build_pixel_payload(*, frame_number: int, round_: int, width: int, height: int) -> bytes:
    """Build raw RGB scanlines (one filter byte 0 per row).

    The colour pattern is deterministic and carries the frame number and the
    attempt round so different rounds of the same frame produce visibly and
    byte-wise different files.
    """
    payload = bytearray()
    for y in range(height):
        payload.append(0)  # filter: None
        for x in range(width):
            r = (x * 2 + frame_number * 41 + round_ * 7) & 0xFF
            g = (y * 2 + frame_number * 13 + round_ * 67) & 0xFF
            b = ((x + y * 3) & 0xFF) ^ ((frame_number * 17 + round_ * 31) & 0xFF)
            payload.extend((r, g, b))
    return bytes(payload)


def write_frame_png(
    out_path: str | Path,
    *,
    job_id: str,
    frame_number: int,
    round_: int,
    width: int = WIDTH,
    height: int = HEIGHT,
) -> dict[str, Any]:
    """Render a frame to a real PNG file and return its checksums."""
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)

    raw = build_pixel_payload(
        frame_number=frame_number, round_=round_, width=width, height=height
    )
    raw_sha = hashlib.sha256(raw).hexdigest()

    meta = {
        "job": job_id,
        "frame": frame_number,
        "round": round_,
        "width": width,
        "height": height,
        "codec": "render-farm-sample-png/v1",
    }
    meta_text = json.dumps(meta, separators=(",", ":"), sort_keys=True).encode("utf-8")
    checksum_text = raw_sha.encode("ascii")

    png = b"".join(
        [
            PNG_SIGNATURE,
            _png_chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)),
            _png_chunk(b"tEXt", META_KEYWORD.encode("latin-1") + b"\x00" + meta_text),
            _png_chunk(b"tEXt", CHECKSUM_KEYWORD.encode("latin-1") + b"\x00" + checksum_text),
            _png_chunk(b"IDAT", zlib.compress(raw, level=6)),
            _png_chunk(b"IEND", b""),
        ]
    )
    out.write_bytes(png)
    return {
        "path": str(out),
        "png_bytes": len(png),
        "png_sha256": hashlib.sha256(png).hexdigest(),
        "raw_sha256": raw_sha,
        "width": width,
        "height": height,
    }


def read_frame_png(path: str | Path) -> dict[str, Any]:
    """Parse and validate a frame PNG. Returns metadata and check results."""
    p = Path(path)
    if not p.is_file():
        raise FrameCodecError(f"frame file not found: {p}")
    data = p.read_bytes()
    if len(data) < 8 or data[:8] != PNG_SIGNATURE:
        raise FrameCodecError("bad PNG signature")

    pos = 8
    width = height = None
    color_type = bit_depth = None
    idat = bytearray()
    texts: dict[str, bytes] = {}
    chunk_count = 0

    while pos + 12 <= len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        kind = data[pos + 4 : pos + 8]
        body = data[pos + 8 : pos + 8 + length]
        crc_stored = struct.unpack(">I", data[pos + 8 + length : pos + 12 + length])[0]
        crc_calc = zlib.crc32(kind + body) & 0xFFFFFFFF
        if crc_stored != crc_calc:
            raise FrameCodecError(f"CRC mismatch in chunk {kind!r}")
        chunk_count += 1

        if kind == b"IHDR":
            if length != 13:
                raise FrameCodecError("bad IHDR length")
            width, height, bit_depth, color_type, _comp, _filt, _interlace = struct.unpack(
                ">IIBBBBB", body
            )
            if bit_depth != 8 or color_type != 2:
                raise FrameCodecError(
                    f"unsupported PNG format depth={bit_depth} color_type={color_type}"
                )
        elif kind == b"IDAT":
            idat.extend(body)
        elif kind == b"tEXt":
            if b"\x00" not in body:
                raise FrameCodecError("malformed tEXt chunk")
            key, value = body.split(b"\x00", 1)
            texts[key.decode("latin-1")] = value
        elif kind == b"IEND":
            break

        pos += 12 + length

    if width is None or height is None:
        raise FrameCodecError("missing IHDR")

    try:
        raw = zlib.decompress(bytes(idat))
    except zlib.error as exc:
        raise FrameCodecError(f"IDAT decompression failed: {exc}") from exc

    expected_row_len = 1 + width * 3
    if len(raw) != expected_row_len * height:
        raise FrameCodecError(
            f"scanline payload length {len(raw)} != expected {expected_row_len * height}"
        )
    for y in range(height):
        if raw[y * expected_row_len] != 0:
            raise FrameCodecError(
                f"unsupported PNG filter {raw[y * expected_row_len]} on row {y} (contract: filter 0)"
            )
    # The renderer's RawSha256 covers the exact decompressed IDAT scanline
    # payload (one filter byte + RGB pixels per row).
    actual_raw_sha = hashlib.sha256(raw).hexdigest()

    meta_raw = texts.get(META_KEYWORD)
    checksum_raw = texts.get(CHECKSUM_KEYWORD)
    if meta_raw is None or checksum_raw is None:
        raise FrameCodecError("missing RenderFarm frame metadata chunks")
    try:
        meta = json.loads(meta_raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FrameCodecError(f"bad metadata JSON: {exc}") from exc

    expected_raw_sha = checksum_raw.decode("ascii").strip()
    if actual_raw_sha != expected_raw_sha:
        raise FrameCodecError("scanline payload SHA-256 mismatch (frame corrupted or tampered)")

    return {
        "path": str(p),
        "png_bytes": len(data),
        "png_sha256": hashlib.sha256(data).hexdigest(),
        "raw_sha256": actual_raw_sha,
        "width": width,
        "height": height,
        "meta": meta,
        "chunks": chunk_count,
    }
