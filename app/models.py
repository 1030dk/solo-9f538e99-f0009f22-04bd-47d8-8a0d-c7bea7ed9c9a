"""Pydantic request schemas and injection-config helpers."""

from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field, field_validator

from .config import MAX_DELAY_SECONDS, MAX_FRAMES_PER_JOB


def _validate_frame_numbers(value: List[int]) -> List[int]:
    if any(n < 1 for n in value):
        raise ValueError("frame numbers must be positive")
    if len(set(value)) != len(value):
        raise ValueError("frame numbers must be unique")
    if len(value) > MAX_FRAMES_PER_JOB:
        raise ValueError(f"at most {MAX_FRAMES_PER_JOB} frames per job")
    return value


class InjectionConfig(BaseModel):
    """Delay / failure knobs handed to the sample subprocesses.

    ``*_fail_frames`` lists frame *numbers* (the human-facing 编号, not the
    internal row id) that should be forced to fail. ``*_fail: true`` forces
    every attempt using this config to fail.
    """

    render_delay: float = Field(
        0.0, ge=0.0, le=MAX_DELAY_SECONDS, description="Seconds the render sample sleeps"
    )
    render_fail: bool = Field(False, description="Force the render process to exit nonzero")
    render_fail_frames: List[int] = Field(
        default_factory=list, description="Frame numbers whose render must fail"
    )
    verify_delay: float = Field(
        0.0, ge=0.0, le=MAX_DELAY_SECONDS, description="Seconds the verify sample sleeps"
    )
    verify_fail: bool = Field(False, description="Force the verify process to report failure")
    verify_fail_frames: List[int] = Field(
        default_factory=list, description="Frame numbers whose verification must fail"
    )

    @field_validator("render_fail_frames", "verify_fail_frames")
    @classmethod
    def _positive_unique(cls, value: List[int]) -> List[int]:
        return _validate_frame_numbers(value)


class JobCreate(BaseModel):
    name: Optional[str] = Field(None, max_length=120, description="Optional human label")
    frame_count: int = Field(
        3, ge=1, le=MAX_FRAMES_PER_JOB, description="Number of numbered frames (1..N)"
    )
    frame_numbers: Optional[List[int]] = Field(
        None,
        description="Explicit frame numbers; when provided they are used as the "
        "batch numbering and frame_count is ignored",
    )
    injection: InjectionConfig = Field(default_factory=InjectionConfig)

    @field_validator("frame_numbers")
    @classmethod
    def _validate_numbers(cls, value: Optional[List[int]]) -> Optional[List[int]]:
        if value is None:
            return None
        if not value:
            raise ValueError("frame_numbers must not be empty")
        return _validate_frame_numbers(value)

    def resolved_numbers(self) -> List[int]:
        if self.frame_numbers is not None:
            return list(self.frame_numbers)
        return list(range(1, self.frame_count + 1))


class ReworkInjection(BaseModel):
    """Sparse injection overrides for one single-frame rework.

    Any field left unset inherits the job's original injection config.
    """

    render_delay: Optional[float] = Field(None, ge=0.0, le=MAX_DELAY_SECONDS)
    render_fail: Optional[bool] = None
    render_fail_frames: Optional[List[int]] = None
    verify_delay: Optional[float] = Field(None, ge=0.0, le=MAX_DELAY_SECONDS)
    verify_fail: Optional[bool] = None
    verify_fail_frames: Optional[List[int]] = None

    @field_validator("render_fail_frames", "verify_fail_frames")
    @classmethod
    def _positive_unique(cls, value: Optional[List[int]]) -> Optional[List[int]]:
        if value is None:
            return None
        return _validate_frame_numbers(value)

    def merge(self, base: InjectionConfig) -> InjectionConfig:
        data = base.model_dump()
        for key, value in self.model_dump(exclude_unset=True).items():
            data[key] = value
        return InjectionConfig(**data)


class ReworkRequest(BaseModel):
    """Accept a single-frame rework (补做一帧)."""

    note: Optional[str] = Field(None, max_length=500)
    injection: Optional[ReworkInjection] = Field(
        None, description="Optional per-rework delay/failure overrides"
    )
