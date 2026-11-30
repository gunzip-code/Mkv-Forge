"""Async two-step `ffprobe` deep bitstream probe runner.

Single responsibility: invoke `ffprobe` safely with strict timeouts and optional
low I/O priority to inspect video/audio bitstream details (Dolby Vision profile,
HDR10+, Atmos/DTS:X, codec profile/level, bit depth, chroma, VFR) and gracefully
degrade to `None` on any subprocess failure so library scanning is never disrupted.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any, Awaitable, Callable

from app.config import AppConstants
from app.services.ffprobe_parser import (
    find_primary_pq_video_stream_index,
    parse_ffprobe_deep_payload,
)
from app.services.processing_policy import (
    build_nice_preexec_fn,
    wrap_command_with_io_priority,
)

logger = logging.getLogger(__name__)

ProbeExecFn = Callable[
    ...,
    Awaitable[tuple[int, bytes, bytes]],
]


def build_ffprobe_streams_argv(file_path: Path) -> list[str]:
    """Build deterministic argv for Step 1 (`-show_format -show_streams`) inspection."""
    return [
        AppConstants.TOOL_FFPROBE,
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(file_path),
    ]


def build_ffprobe_hdr10_plus_frame_argv(
    file_path: Path,
    *,
    stream_index: int | None = None,
) -> list[str]:
    """Build deterministic argv for Step 2 (1-frame side-data probe for HDR10+).

    When `stream_index` is provided (from Step 1), selects that exact FFprobe
    absolute stream index so embedded cover art never shadows the video track.
    """
    stream_spec = (
        str(stream_index)
        if stream_index is not None and stream_index >= 0
        else "v:0"
    )
    return [
        AppConstants.TOOL_FFPROBE,
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-select_streams",
        stream_spec,
        "-read_intervals",
        "%+#1",
        "-show_entries",
        "frame=side_data_list",
        str(file_path),
    ]


async def _default_exec_probe(
    base_argv: list[str],
    *,
    timeout_sec: float,
    low_io_priority: bool = False,
) -> tuple[int, bytes, bytes]:
    """Fallback async subprocess runner when caller does not supply a shared executor."""
    launch_argv = (
        wrap_command_with_io_priority(base_argv, use_ionice_idle=True)
        if low_io_priority
        else base_argv
    )
    preexec_fn = (
        build_nice_preexec_fn(AppConstants.LOW_PRIORITY_NICE_INCREMENT)
        if low_io_priority
        else None
    )
    proc = await asyncio.create_subprocess_exec(
        *launch_argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        preexec_fn=preexec_fn,
    )
    try:
        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            proc.communicate(),
            timeout=timeout_sec,
        )
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        await proc.wait()
        raise
    return int(proc.returncode or 0), stdout_bytes, stderr_bytes


async def _run_ffprobe_json(
    argv: list[str],
    *,
    timeout_sec: float,
    low_io_priority: bool,
    exec_fn: ProbeExecFn,
) -> dict[str, Any] | None:
    """Execute one `ffprobe` JSON command and safely parse its stdout dict."""
    try:
        returncode, stdout_bytes, _ = await exec_fn(
            argv,
            timeout_sec=timeout_sec,
            low_io_priority=low_io_priority,
        )
    except Exception as exc:
        logger.debug("ffprobe deep subprocess skipped/failed: %s", exc)
        return None

    if returncode != AppConstants.EXIT_CODE_SUCCESS:
        return None

    try:
        decoded = json.loads(
            stdout_bytes.decode(AppConstants.UTF8_ENCODING, errors="replace")
        )
    except json.JSONDecodeError:
        return None

    return decoded if isinstance(decoded, dict) else None


async def probe_file_deep(
    file_path: Path,
    *,
    stream_timeout_sec: float = AppConstants.FFPROBE_DEEP_STREAM_TIMEOUT_SEC,
    frame_timeout_sec: float = AppConstants.FFPROBE_DEEP_FRAME_TIMEOUT_SEC,
    low_io_priority: bool = False,
    exec_fn: ProbeExecFn | None = None,
) -> dict[str, Any] | None:
    """Run Step 1 stream/format `ffprobe` and conditional Step 2 HDR10+ frame probe.

    Returns a compact `ffprobe_deep` dict ready to embed in `raw_json`, or `None`
    if `ffprobe` is unavailable, fails, or times out.
    """
    runner = exec_fn or _default_exec_probe
    stream_data = await _run_ffprobe_json(
        build_ffprobe_streams_argv(file_path),
        timeout_sec=stream_timeout_sec,
        low_io_priority=low_io_priority,
        exec_fn=runner,
    )
    if stream_data is None or not isinstance(stream_data.get("streams"), list):
        return None

    frame_data: dict[str, Any] | None = None
    pq_stream_index = find_primary_pq_video_stream_index(stream_data)
    if pq_stream_index is not None:
        frame_data = await _run_ffprobe_json(
            build_ffprobe_hdr10_plus_frame_argv(
                file_path, stream_index=pq_stream_index
            ),
            timeout_sec=frame_timeout_sec,
            low_io_priority=low_io_priority,
            exec_fn=runner,
        )

    return parse_ffprobe_deep_payload(stream_data, frame_data=frame_data)


def merge_deep_probe_into_payload(
    parsed_dict: dict[str, Any],
    deep_payload: dict[str, Any] | None,
) -> tuple[dict[str, Any], bool]:
    """Attach `ffprobe_deep` (and fallback `container_tags`) into a copy of `parsed_dict`.

    Returns `(updated_dict, changed)`.
    """
    if not isinstance(deep_payload, dict):
        return parsed_dict, False

    updated = dict(parsed_dict)
    updated[AppConstants.FFPROBE_DEEP_PAYLOAD_KEY] = deep_payload

    global_tags = updated.get("global_tags")
    container_tags = deep_payload.get("container_tags")
    if (
        isinstance(global_tags, list)
        and len(global_tags) > 0
        and "container_tags" not in updated
        and isinstance(container_tags, dict)
        and container_tags
    ):
        updated["container_tags"] = container_tags

    return updated, True
