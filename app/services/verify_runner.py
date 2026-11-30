"""Async media file integrity verification runner using FFmpeg null muxer.

Single responsibility: execute read-only Quick (container/packet) or Deep (full
frame decode) integrity checks with real-time progress, capped stderr capture,
cancellation support, and persistent `verify_status` recording.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from app.config import AppConstants
from app.db.repositories import MediaFileRepository, utc_now_iso
from app.services.ffmpeg_runner import (
    LogCallback,
    ProcessCallback,
    ProgressCallback,
    parse_ffmpeg_progress_kv,
)
from app.services.library_events import LibraryEventBroker
from app.services.mkv_runner import JobCancelledError, StageCallback
from app.services.processing_policy import (
    ProcessingRuntimePolicy,
    build_nice_preexec_fn,
    wrap_command_with_io_priority,
)


class VerifyRunnerError(RuntimeError):
    """Raised on actual runner/system errors (missing file, missing ffmpeg, spawn error)."""


@dataclass(frozen=True, slots=True)
class VerifyJobResult:
    """Completed outcome of a Quick or Deep integrity verification job."""

    output_rel_filepath: str | None
    verify_status: str
    verify_mode: str
    error_count: int
    warnings: list[str] = field(default_factory=list)


def normalize_verify_mode(mode: str | None) -> str:
    """Validate and normalize a verify mode to `'quick'` or `'deep'`."""
    cleaned = (mode or AppConstants.VERIFY_MODE_QUICK).strip().lower()
    if cleaned not in AppConstants.ALLOWED_VERIFY_MODES:
        raise ValueError(f"Unsupported verify mode: {mode!r}")
    return cleaned


def build_verify_ffmpeg_command(
    source_path: Path,
    *,
    mode: str = AppConstants.VERIFY_MODE_QUICK,
    threads: int | None = None,
) -> list[str]:
    """Build deterministic, shell-free FFmpeg argv for Quick or Deep integrity checks.

    Guardrails enforced:
    1. Maps `-map 0:V? -map 0:a? -map 0:s?` (uppercase `V` skips `attached_pic`
       cover art and avoids `-map 0` failing on MKV font/attachment streams while
       still checking secondary audio & subtitle streams).
    2. Quick mode uses `-err_detect +crccheck+bitstream+buffer` + `-c copy` for
       fast disk-speed container/packet verification.
    3. Deep mode decodes all video & audio frames and uses `-c:s copy` so FFmpeg's
       `null` muxer verifies subtitle packets without failing on subtitle encoding.
    """
    resolved_mode = normalize_verify_mode(mode)

    argv: list[str] = [
        AppConstants.TOOL_FFMPEG,
        "-hide_banner",
        "-nostdin",
        "-v",
        "error",
        "-stats_period",
        AppConstants.VERIFY_PROGRESS_STATS_PERIOD_SEC,
        "-progress",
        "pipe:1",
    ]

    capped_threads: str | None = (
        str(int(threads))
        if threads is not None and threads >= AppConstants.MIN_FFMPEG_THREADS
        else None
    )
    if capped_threads is not None:
        argv.extend(["-threads", capped_threads])

    if resolved_mode == AppConstants.VERIFY_MODE_QUICK:
        argv.extend(["-err_detect", AppConstants.VERIFY_FFMPEG_ERR_DETECT])

    argv.extend(["-i", str(source_path), *AppConstants.VERIFY_MAP_ARGS])

    if resolved_mode == AppConstants.VERIFY_MODE_QUICK:
        argv.extend(["-c", "copy"])
    else:
        # Video & audio decode fully into rawvideo/pcm; subtitles packet-copy cleanly into null muxer
        argv.extend(["-c:s", "copy"])

    argv.extend(["-f", "null", "-"])
    return argv


def format_verify_corrupt_header(error_count: int, mode: str) -> str:
    """Build the standardized warning header persisted when corruption is detected."""
    mode_label = (
        "Deep" if normalize_verify_mode(mode) == AppConstants.VERIFY_MODE_DEEP else "Quick"
    )
    if error_count <= 0:
        return f"Corrupt ({mode_label} check failed)"
    unit = "error" if error_count == 1 else "errors"
    return f"Corrupt ({error_count} {unit} · {mode_label})"


async def execute_file_verify(
    source_path: Path,
    *,
    rel_filepath: str,
    mode: str = AppConstants.VERIFY_MODE_QUICK,
    duration_us: int = 0,
    media_repo: MediaFileRepository | None = None,
    media_row: dict[str, Any] | None = None,
    library_broker: LibraryEventBroker | None = None,
    processing_policy: ProcessingRuntimePolicy | None = None,
    on_stage: StageCallback | None = None,
    on_progress: ProgressCallback | None = None,
    on_log: LogCallback | None = None,
    on_process_started: ProcessCallback | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> VerifyJobResult:
    """Run read-only FFmpeg integrity verification and persist `verify_status`.

    - Raises `VerifyRunnerError` ONLY for system/runner errors (missing source file,
      missing `ffmpeg`, spawn error) so the job is marked `failed`.
    - When FFmpeg completes and detects corruption (`returncode != 0` OR any `-v error`
      stderr line), records `verify_status='corrupt'` and returns a `VerifyJobResult`
      so the worker marks the job `completed` with a clear `Corrupt (N errors)` summary.
    """
    resolved_mode = normalize_verify_mode(mode)
    if check_cancelled is not None:
        check_cancelled()

    if not await asyncio.to_thread(source_path.is_file):
        raise VerifyRunnerError(f"Source file not found on disk: {source_path.name}")

    stat_before = await asyncio.to_thread(source_path.stat)
    expected_mtime = float(stat_before.st_mtime)
    expected_size = int(stat_before.st_size)

    mode_label = (
        "Deep Decode"
        if resolved_mode == AppConstants.VERIFY_MODE_DEEP
        else "Quick Check"
    )
    if on_stage is not None:
        on_stage(
            AppConstants.JOB_STAGE_VERIFYING,
            f"Verifying integrity ({mode_label})",
        )

    policy = processing_policy or ProcessingRuntimePolicy()
    threads = policy.ffmpeg_threads if resolved_mode == AppConstants.VERIFY_MODE_DEEP else None
    base_argv = build_verify_ffmpeg_command(
        source_path,
        mode=resolved_mode,
        threads=threads,
    )
    launch_argv = wrap_command_with_io_priority(
        base_argv,
        use_ionice_idle=policy.use_ionice_idle,
    )
    preexec_fn = build_nice_preexec_fn(policy.nice_increment)

    if on_log is not None:
        on_log(f"Starting {mode_label} integrity verification for {source_path.name}")
        on_log(
            "Checking video, audio & subtitle streams (errors-only mode — silent while healthy)"
        )

    exec_kwargs: dict[str, Any] = {
        "stdout": asyncio.subprocess.PIPE,
        "stderr": asyncio.subprocess.PIPE,
    }
    if preexec_fn is not None:
        exec_kwargs["preexec_fn"] = preexec_fn

    try:
        proc = await asyncio.create_subprocess_exec(*launch_argv, **exec_kwargs)
    except FileNotFoundError as exc:
        raise VerifyRunnerError("ffmpeg executable not found in PATH") from exc
    except OSError as exc:
        raise VerifyRunnerError(f"Failed to launch ffmpeg for verification: {exc}") from exc

    if on_process_started is not None:
        on_process_started(proc)

    captured_errors: list[str] = []
    total_error_count = 0
    last_percent = 0
    last_speed: str | None = None
    logged_milestones: set[int] = set()

    async def _read_stdout() -> None:
        nonlocal last_percent, last_speed
        if proc.stdout is None:
            return
        while True:
            raw_line = await proc.stdout.readline()
            if not raw_line:
                break
            line = raw_line.decode(AppConstants.UTF8_ENCODING, errors="replace").strip()
            if not line:
                continue
            parsed = parse_ffmpeg_progress_kv(line, duration_us)
            if parsed is None:
                continue
            kind, value = parsed
            if kind == "percent":
                last_percent = int(value)
                if on_progress is not None:
                    on_progress(last_percent, last_speed)
                if on_log is not None:
                    for milestone in AppConstants.VERIFY_LOG_MILESTONE_PERCENTS:
                        if last_percent >= milestone and milestone not in logged_milestones:
                            logged_milestones.add(milestone)
                            err_unit = "error" if total_error_count == 1 else "errors"
                            speed_suffix = f" · {last_speed}" if last_speed else ""
                            on_log(
                                f"Progress {milestone}% · {total_error_count} {err_unit} so far{speed_suffix}"
                            )
            elif kind == "speed":
                last_speed = str(value)
                if on_progress is not None:
                    on_progress(last_percent, last_speed)

    async def _read_stderr() -> None:
        nonlocal total_error_count
        if proc.stderr is None:
            return
        while True:
            raw_line = await proc.stderr.readline()
            if not raw_line:
                break
            line = raw_line.decode(AppConstants.UTF8_ENCODING, errors="replace").strip()
            if not line:
                continue
            total_error_count += 1
            clipped = line[: AppConstants.VERIFY_STDERR_LINE_MAX_LEN]
            if len(captured_errors) < AppConstants.VERIFY_MAX_ERROR_LINES:
                captured_errors.append(clipped)
                if on_log is not None:
                    on_log(f"[error] {clipped}")

    await asyncio.gather(_read_stdout(), _read_stderr())
    returncode = await proc.wait()

    if check_cancelled is not None:
        check_cancelled()

    # Guardrail 2: Never trust exit code 0 alone — flag corrupt if rc != 0 OR stderr errors exist
    is_corrupt = returncode != AppConstants.EXIT_CODE_SUCCESS or total_error_count > 0
    verify_status = (
        AppConstants.VERIFY_STATUS_CORRUPT
        if is_corrupt
        else AppConstants.VERIFY_STATUS_OK
    )
    effective_error_count = (
        max(total_error_count, 1) if is_corrupt else 0
    )

    warnings: list[str] = []
    if is_corrupt:
        header = format_verify_corrupt_header(effective_error_count, resolved_mode)
        warnings.append(header)
        if captured_errors:
            max_body_slots = max(1, AppConstants.VERIFY_MAX_WARNING_LINES - 1)
            if total_error_count > max_body_slots:
                excerpt_slots = max(1, max_body_slots - 1)
                shown = captured_errors[:excerpt_slots]
                warnings.extend(shown)
                omitted = total_error_count - len(shown)
                warnings.append(f"… and {omitted} additional error(s) omitted")
            else:
                warnings.extend(captured_errors[:max_body_slots])
        else:
            warnings.append(
                f"FFmpeg exited with code {returncode} while reading streams."
            )
        if on_log is not None:
            on_log(header)
    else:
        if on_log is not None:
            on_log(f"Verified OK ({mode_label} · 0 errors)")

    if on_progress is not None:
        on_progress(100, last_speed)

    verified_at = utc_now_iso()
    if media_repo is not None and media_row is not None and media_row.get("id") is not None:
        updated = await asyncio.to_thread(
            media_repo.update_verify_status,
            int(media_row["id"]),
            verify_status=verify_status,
            verify_mode=resolved_mode,
            verify_error_count=effective_error_count,
            verified_at=verified_at,
            expected_mtime=expected_mtime,
            expected_size_bytes=expected_size,
        )
        if updated and library_broker is not None:
            library_broker.record_change(
                action=AppConstants.LIBRARY_EVENT_ACTION_METADATA,
                filepath=rel_filepath,
                file_id=int(media_row["id"]),
            )

    return VerifyJobResult(
        output_rel_filepath=None,
        verify_status=verify_status,
        verify_mode=resolved_mode,
        error_count=effective_error_count,
        warnings=warnings,
    )
