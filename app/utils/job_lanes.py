"""Single-responsibility job queue lane resolution and ordering helpers."""

from __future__ import annotations

from typing import Literal

from app.config import AppConstants

JobLane = Literal["media", "io"]


def normalize_job_lane(lane: str | None) -> JobLane:
    """Normalize any persisted or caller-provided lane string into a valid lane."""
    cleaned = (lane or "").strip().lower()
    if cleaned == AppConstants.JOB_LANE_IO:
        return "io"
    return "media"


def resolve_job_lane(operation: str | None) -> JobLane:
    """Map a job operation (`remux`, `copy`, `delete`, `move`, `rename`) to its lane."""
    cleaned = (operation or "").strip().lower()
    if cleaned in AppConstants.JOB_IO_OPERATIONS:
        return "io"
    return "media"


def job_lane_sort_key(lane: str | None) -> int:
    """Return deterministic display/priority ordering (`media` before `io`)."""
    return 0 if normalize_job_lane(lane) == AppConstants.JOB_LANE_MEDIA else 1
