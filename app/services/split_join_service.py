"""Lossless MKV Split / Trim and Join / Append service (`mkvmerge --split` & `+`).

Provides:
- Pure `mkvmerge` command builders for timeline cuts, chapter splits, range trims,
  merged multi-range extracts, size-based splits, and multi-part `+` joins.
- Strict Join compatibility preflight checking video codec, resolution/dimensions,
  bit depth, HDR/Dolby Vision, audio track count/codec/channels/sample rate, and
  audio/video track ordering.
- Safe atomic staging (`.mkvforge_split_<jobid>/`) with strict output-count guards,
  no-overwrite commits, cancellation cleanup, SQLite re-probing, and folder cache
  invalidation.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import shlex
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

from app.config import AppConstants
from app.db.repositories import MediaFileRepository
from app.models.schemas import (
    JoinCompatibilityIssue,
    JoinJobConfig,
    JoinPartTrackSignature,
    SplitJobConfig,
    SplitSegmentSpec,
)
from app.services.ffmpeg_runner import LogCallback, ProcessCallback, ProgressCallback
from app.services.folder_sync import FolderReconcileCache
from app.services.mkv_runner import (
    MkvMergeError,
    PipelineExecutionResult,
    StageCallback,
    _is_warning_line,
    _move_without_overwrite,
    _safe_unlink,
    parse_mkvmerge_progress_line,
)
from app.services.preflight import TargetFileCollisionError
from app.services.probe_parser import parse_mkvmerge_json
from app.services.processing_policy import (
    ProcessingRuntimePolicy,
    build_nice_preexec_fn,
    wrap_command_with_io_priority,
)
from app.services.scanner import LibraryScanner
from app.services.library_events import LibraryEventBroker
from app.utils.paths import (
    PathSafetyError,
    build_temp_remux_path,
    extract_folder,
    safe_resolve_path,
    to_relative_storage_path,
)

logger = logging.getLogger(__name__)


class SplitJoinError(MkvMergeError):
    """Raised when a split/trim or join/append operation fails validation or execution."""


@dataclass(frozen=True, slots=True)
class JoinCompatibilityReport:
    """Result of strict preflight compatibility analysis across ordered join parts."""

    status: str  # "compatible" | "warning" | "incompatible"
    can_join: bool
    parts: list[JoinPartTrackSignature] = field(default_factory=list)
    issues: list[JoinCompatibilityIssue] = field(default_factory=list)
    total_size_bytes: int = 0
    total_duration_us: int = 0


def format_mkvmerge_timestamp_ms(ms: int) -> str:
    """Format non-negative milliseconds as canonical `HH:MM:SS.mmm` for `mkvmerge --split`."""
    safe_ms = max(0, int(ms))
    total_sec, rem_ms = divmod(safe_ms, AppConstants.MS_PER_SEC)
    hours, rem_sec = divmod(total_sec, 3600)
    minutes, seconds = divmod(rem_sec, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{rem_ms:03d}"


def resolve_destination_folder(
    raw_folder: str | None,
    storage_root: Path,
) -> tuple[Path, str]:
    """Resolve destination folder inside `storage_root`, returning `(abs_dir, display_folder)`."""
    cleaned = str(raw_folder or "/").strip().replace("\\", "/")
    if not cleaned or cleaned == "/":
        return storage_root.resolve(strict=False), "/"
    rel = cleaned.lstrip("/")
    abs_dir = safe_resolve_path(rel, storage_root, allow_root=True)
    if abs_dir.exists() and not abs_dir.is_dir():
        raise PathSafetyError(f"Destination path is not a directory: {cleaned!r}")
    display = f"/{abs_dir.relative_to(storage_root.resolve(strict=False)).as_posix()}"
    return abs_dir, display


def check_destination_disk_space(
    dest_dir: Path,
    required_source_bytes: int,
    storage_root: Path,
) -> tuple[bool, str | None]:
    """Best-effort free-space check against `dest_dir` (or nearest existing ancestor)."""
    probe_dir = dest_dir
    resolved_root = storage_root.resolve(strict=False)
    while not probe_dir.exists() and probe_dir != resolved_root and probe_dir.parent != probe_dir:
        probe_dir = probe_dir.parent
    if not probe_dir.exists():
        probe_dir = resolved_root
    try:
        free_bytes = int(shutil.disk_usage(probe_dir).free)
    except OSError:
        return True, None
    needed = (
        int(max(0, int(required_source_bytes)) * AppConstants.DISK_SPACE_SIZE_MULTIPLIER)
        + AppConstants.DISK_SPACE_BUFFER_BYTES
    )
    if free_bytes < needed:
        free_gb = free_bytes / float(AppConstants.BYTES_PER_GIB)
        need_gb = needed / float(AppConstants.BYTES_PER_GIB)
        return (
            False,
            f"Low disk space on destination ({free_gb:.2f} GiB free, ~{need_gb:.2f} GiB recommended).",
        )
    return True, None


_SIZE_SPLIT_PREVIEW_DISPLAY_LIMIT: int = 10


def compute_split_all_expected_outputs(
    split_cfg: SplitJobConfig,
    *,
    source_size_bytes: int = 0,
) -> tuple[list[str], int]:
    """Return `(all_expected_filenames, estimated_part_count)` for full collision preflight."""
    if split_cfg.mode == AppConstants.SPLIT_MODE_SIZE:
        assert split_cfg.max_size_mb is not None
        assert split_cfg.base_filename is not None
        chunk_bytes = split_cfg.max_size_mb * AppConstants.BYTES_PER_MIB
        est_count = (
            max(1, math.ceil(source_size_bytes / chunk_bytes))
            if source_size_bytes > 0
            else 1
        )
        est_count = min(est_count, AppConstants.SPLIT_MAX_PARTS_GUARD)
        pad = 3 if est_count >= 100 else 2
        base = split_cfg.base_filename.strip()
        all_names = [
            f"{base} - Part {idx:0{pad}d}{AppConstants.EXT_MKV}"
            for idx in range(1, est_count + 1)
        ]
        return all_names, est_count

    kept = [seg for seg in split_cfg.segments if seg.keep]
    if split_cfg.merge_kept_segments and len(kept) >= 2:
        assert split_cfg.merged_output_filename is not None
        return [split_cfg.merged_output_filename.strip()], 1
    names = [seg.filename.strip() for seg in kept]
    return names, len(names)


def compute_split_planned_outputs(
    split_cfg: SplitJobConfig,
    *,
    source_size_bytes: int = 0,
) -> tuple[list[str], int]:
    """Return `(concise_preview_filenames, estimated_part_count)` for UI preview responses."""
    all_names, est_count = compute_split_all_expected_outputs(
        split_cfg, source_size_bytes=source_size_bytes
    )
    if (
        split_cfg.mode == AppConstants.SPLIT_MODE_SIZE
        and len(all_names) > _SIZE_SPLIT_PREVIEW_DISPLAY_LIMIT
    ):
        preview = all_names[:_SIZE_SPLIT_PREVIEW_DISPLAY_LIMIT]
        preview.append(f"… ({est_count} estimated parts total)")
        return preview, est_count
    return all_names, est_count


def _build_split_arg_value(split_cfg: SplitJobConfig) -> str:
    """Build the exact `--split <spec>` argument value obeying open outer bounds."""
    if split_cfg.mode == AppConstants.SPLIT_MODE_SIZE:
        assert split_cfg.max_size_mb is not None
        return f"size:{split_cfg.max_size_mb}M"

    segments = split_cfg.segments
    kept_indices = [idx for idx, seg in enumerate(segments) if seg.keep]
    all_kept = len(kept_indices) == len(segments)

    if all_kept and not split_cfg.merge_kept_segments:
        if split_cfg.split_all_chapters:
            return "chapters:all"
        if split_cfg.chapter_split_numbers:
            valid_nums = sorted({int(n) for n in split_cfg.chapter_split_numbers if int(n) >= 2})
            if valid_nums and len(valid_nums) == len(split_cfg.cut_points_ms):
                return "chapters:" + ",".join(str(n) for n in valid_nums)
        ts_list = [format_mkvmerge_timestamp_ms(ms) for ms in split_cfg.cut_points_ms]
        return "timestamps:" + ",".join(ts_list)

    # Subset kept (Trim / Skip / Extract) or explicit Merge Kept Segments -> `--split parts:`
    # Guardrail #2: omit 00:00:00 on leading bound (`-END`) and omit trailing end (`START-`)
    last_idx = len(segments) - 1
    part_specs: list[str] = []
    for out_pos, seg_idx in enumerate(kept_indices):
        seg: SplitSegmentSpec = segments[seg_idx]
        start_str = "" if (seg_idx == 0 and seg.start_ms == 0) else format_mkvmerge_timestamp_ms(seg.start_ms)
        end_str = "" if (seg_idx == last_idx or seg.end_ms is None) else format_mkvmerge_timestamp_ms(seg.end_ms)
        token = f"{start_str}-{end_str}"
        if split_cfg.merge_kept_segments and out_pos > 0:
            token = f"+{token}"
        part_specs.append(token)
    return "parts:" + ",".join(part_specs)


def build_mkvmerge_split_command(
    source_path: Path,
    output_pattern_path: Path,
    split_cfg: SplitJobConfig,
) -> list[str]:
    """Build shell-free `mkvmerge --gui-mode -o <pattern> --split <spec> <source>` argv."""
    split_spec = _build_split_arg_value(split_cfg)
    return [
        AppConstants.TOOL_MKVMERGE,
        "--gui-mode",
        "-o",
        str(output_pattern_path),
        "--split",
        split_spec,
        str(source_path),
    ]


def build_mkvmerge_join_command(
    part_paths: Sequence[Path],
    output_path: Path,
    *,
    generate_boundary_chapters: bool = True,
) -> list[str]:
    """Build shell-free `mkvmerge` join argv using `+` (zsh-safe when copied from CLI preview)."""
    if len(part_paths) < AppConstants.JOIN_MIN_FILES:
        raise ValueError(f"At least {AppConstants.JOIN_MIN_FILES} files are required to join")
    argv: list[str] = [
        AppConstants.TOOL_MKVMERGE,
        "--gui-mode",
        "-o",
        str(output_path),
    ]
    if generate_boundary_chapters:
        argv.extend(["--generate-chapters", "when-appending"])
    argv.append(str(part_paths[0]))
    for part in part_paths[1:]:
        argv.extend(["+", str(part)])
    return argv


def _extract_raw_probe_dict(row: dict[str, Any]) -> dict[str, Any]:
    raw_json_str = str(row.get("raw_json") or "{}")
    try:
        parsed = json.loads(raw_json_str)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def _extract_part_track_details(
    row: dict[str, Any],
) -> tuple[
    JoinPartTrackSignature,
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[str],
    int,
]:
    """Extract strict video/audio/subtitle signatures from a media_files DB row."""
    payload = _extract_raw_probe_dict(row)
    probe = parse_mkvmerge_json(payload)
    raw_tracks = payload.get("tracks") if isinstance(payload.get("tracks"), list) else []
    deep = payload.get("ffprobe_deep") if isinstance(payload.get("ffprobe_deep"), dict) else {}
    deep_video = deep.get("video") if isinstance(deep.get("video"), list) else []
    deep_audio = deep.get("audio") if isinstance(deep.get("audio"), list) else []

    video_sigs: list[dict[str, Any]] = []
    audio_sigs: list[dict[str, Any]] = []
    av_order: list[str] = []
    sub_count = 0

    vid_idx = 0
    aud_idx = 0
    raw_by_id = {
        int(t["id"]): t
        for t in raw_tracks
        if isinstance(t, dict) and isinstance(t.get("id"), int)
    }

    for tr in probe.tracks:
        raw_t = raw_by_id.get(tr.id, {})
        props = raw_t.get("properties") if isinstance(raw_t.get("properties"), dict) else {}
        if tr.type == "video":
            av_order.append("video")
            dv_entry = deep_video[vid_idx] if vid_idx < len(deep_video) and isinstance(deep_video[vid_idx], dict) else {}
            bit_depth = dv_entry.get("bit_depth") or props.get("bits_per_sample")
            pixel_dims = str(tr.pixel_dimensions or props.get("pixel_dimensions") or "").strip().lower() or None
            video_sigs.append(
                {
                    "codec": (tr.codec or row.get("video_codec") or "").strip().lower(),
                    "resolution": (row.get("resolution") or "").strip().lower() or None,
                    "pixel_dimensions": pixel_dims,
                    "bit_depth": int(bit_depth) if isinstance(bit_depth, (int, float)) and not isinstance(bit_depth, bool) and bit_depth > 0 else None,
                    "dynamic_range": (row.get("video_dynamic_range") or probe.video_dynamic_range or "").strip().lower() or None,
                    "dv_profile": (row.get("video_dv_profile") or probe.video_dv_profile or "").strip().lower() or None,
                }
            )
            vid_idx += 1
        elif tr.type == "audio":
            av_order.append("audio")
            da_entry = deep_audio[aud_idx] if aud_idx < len(deep_audio) and isinstance(deep_audio[aud_idx], dict) else {}
            sample_rate = (
                tr.audio_sampling_frequency
                or da_entry.get("sample_rate")
                or props.get("audio_sampling_frequency")
            )
            try:
                sr_int = int(sample_rate) if sample_rate is not None else None
            except (TypeError, ValueError):
                sr_int = None
            audio_sigs.append(
                {
                    "codec": (tr.codec or "").strip().lower(),
                    "channels": int(tr.audio_channels) if tr.audio_channels is not None else None,
                    "sample_rate": sr_int if sr_int and sr_int > 0 else None,
                    "language": (tr.language or "und").strip().lower(),
                }
            )
            aud_idx += 1
        elif tr.type == "subtitles":
            sub_count += 1

    audio_summary_parts = []
    for a in audio_sigs:
        ch_txt = f"{a['channels']}ch" if a["channels"] else ""
        audio_summary_parts.append(" ".join(p for p in (a["codec"].upper(), ch_txt, a["language"]) if p))

    first_vid_depth = video_sigs[0]["bit_depth"] if video_sigs else None
    sig = JoinPartTrackSignature(
        file_id=int(row["id"]),
        filepath=str(row["filepath"]),
        filename=str(row["filename"]),
        size_bytes=int(row.get("size_bytes") or 0),
        duration_us=int(row.get("duration_us") or 0),
        resolution=row.get("resolution"),
        video_codec=row.get("video_codec") or (video_sigs[0]["codec"].upper() if video_sigs else None),
        video_dynamic_range=row.get("video_dynamic_range") or probe.video_dynamic_range,
        video_bit_depth=first_vid_depth,
        video_count=len(video_sigs),
        audio_summary=", ".join(audio_summary_parts[:3]) + (f" (+{len(audio_summary_parts) - 3})" if len(audio_summary_parts) > 3 else ""),
        audio_count=len(audio_sigs),
        subtitle_count=sub_count,
    )
    return sig, video_sigs, audio_sigs, av_order, probe.chapters_count


def analyze_join_compatibility(media_rows: Sequence[dict[str, Any]]) -> JoinCompatibilityReport:
    """Strictly verify lossless append compatibility across ordered parts (Guardrail #3).

    Blocks (`incompatible`) on video codec, resolution/pixel dimensions, bit depth,
    HDR/Dolby Vision, audio codec/channels/sample rate, or audio/video track count/order
    mismatches. Reserves `warning` for benign differences (subtitles, audio language tags,
    chapters).
    """
    if len(media_rows) < AppConstants.JOIN_MIN_FILES:
        return JoinCompatibilityReport(
            status=AppConstants.JOIN_COMPAT_INCOMPATIBLE,
            can_join=False,
            issues=[
                JoinCompatibilityIssue(
                    severity="error",
                    message=f"Select at least {AppConstants.JOIN_MIN_FILES} files to join.",
                )
            ],
        )

    parsed_parts = [_extract_part_track_details(r) for r in media_rows]
    sigs = [p[0] for p in parsed_parts]
    total_size = sum(s.size_bytes for s in sigs)
    total_dur = sum(s.duration_us for s in sigs)

    base_sig, base_vids, base_auds, base_order, base_chapters = parsed_parts[0]
    issues: list[JoinCompatibilityIssue] = []

    for idx in range(1, len(parsed_parts)):
        part_sig, vids, auds, av_order, chapters_cnt = parsed_parts[idx]
        p_num = idx + 1
        fname = part_sig.filename

        if len(vids) != len(base_vids):
            issues.append(
                JoinCompatibilityIssue(
                    severity="error",
                    part_index=idx,
                    filename=fname,
                    message=(
                        f"Part #{p_num} ({fname}) has {len(vids)} video track(s), "
                        f"but Part #1 ({base_sig.filename}) has {len(base_vids)}."
                    ),
                )
            )
        else:
            for vi, (bv, pv) in enumerate(zip(base_vids, vids), start=1):
                if bv["codec"] != pv["codec"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} video #{vi} codec ({pv['codec'] or 'unknown'}) "
                                f"does not match Part #1 ({bv['codec'] or 'unknown'})."
                            ),
                        )
                    )
                if bv["pixel_dimensions"] and pv["pixel_dimensions"]:
                    if bv["pixel_dimensions"] != pv["pixel_dimensions"]:
                        issues.append(
                            JoinCompatibilityIssue(
                                severity="error",
                                part_index=idx,
                                filename=fname,
                                message=(
                                    f"Part #{p_num} video #{vi} dimensions ({pv['pixel_dimensions']}) "
                                    f"do not match Part #1 ({bv['pixel_dimensions']})."
                                ),
                            )
                        )
                elif bv["resolution"] and pv["resolution"] and bv["resolution"] != pv["resolution"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} resolution ({pv['resolution']}) "
                                f"does not match Part #1 ({bv['resolution']})."
                            ),
                        )
                    )
                if bv["bit_depth"] and pv["bit_depth"] and bv["bit_depth"] != pv["bit_depth"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} video #{vi} bit depth ({pv['bit_depth']}-bit) "
                                f"does not match Part #1 ({bv['bit_depth']}-bit)."
                            ),
                        )
                    )
                if (bv["dynamic_range"] or "sdr") != (pv["dynamic_range"] or "sdr") or (
                    bv["dv_profile"] != pv["dv_profile"]
                ):
                    b_hdr = bv["dv_profile"] or bv["dynamic_range"] or "SDR"
                    p_hdr = pv["dv_profile"] or pv["dynamic_range"] or "SDR"
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} video #{vi} HDR/dynamic range ({p_hdr.upper()}) "
                                f"does not match Part #1 ({b_hdr.upper()})."
                            ),
                        )
                    )

        if len(auds) != len(base_auds):
            issues.append(
                JoinCompatibilityIssue(
                    severity="error",
                    part_index=idx,
                    filename=fname,
                    message=(
                        f"Part #{p_num} ({fname}) has {len(auds)} audio track(s), "
                        f"but Part #1 ({base_sig.filename}) has {len(base_auds)}."
                    ),
                )
            )
        else:
            for ai, (ba, pa) in enumerate(zip(base_auds, auds), start=1):
                if ba["codec"] != pa["codec"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} audio #{ai} codec ({pa['codec'] or 'unknown'}) "
                                f"does not match Part #1 ({ba['codec'] or 'unknown'})."
                            ),
                        )
                    )
                if ba["channels"] and pa["channels"] and ba["channels"] != pa["channels"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} audio #{ai} channels ({pa['channels']}ch) "
                                f"do not match Part #1 ({ba['channels']}ch)."
                            ),
                        )
                    )
                if ba["sample_rate"] and pa["sample_rate"] and ba["sample_rate"] != pa["sample_rate"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="error",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} audio #{ai} sample rate ({pa['sample_rate']} Hz) "
                                f"does not match Part #1 ({ba['sample_rate']} Hz)."
                            ),
                        )
                    )
                if ba["language"] != pa["language"]:
                    issues.append(
                        JoinCompatibilityIssue(
                            severity="warning",
                            part_index=idx,
                            filename=fname,
                            message=(
                                f"Part #{p_num} audio #{ai} language tag ({pa['language']}) "
                                f"differs from Part #1 ({ba['language']}); Part #1's tag will apply."
                            ),
                        )
                    )

        if av_order != base_order and len(vids) == len(base_vids) and len(auds) == len(base_auds):
            issues.append(
                JoinCompatibilityIssue(
                    severity="error",
                    part_index=idx,
                    filename=fname,
                    message=(
                        f"Part #{p_num} audio/video track order ({'/'.join(av_order)}) "
                        f"differs from Part #1 ({'/'.join(base_order)})."
                    ),
                )
            )

        if part_sig.subtitle_count != base_sig.subtitle_count:
            issues.append(
                JoinCompatibilityIssue(
                    severity="warning",
                    part_index=idx,
                    filename=fname,
                    message=(
                        f"Part #{p_num} has {part_sig.subtitle_count} subtitle track(s) "
                        f"vs {base_sig.subtitle_count} in Part #1."
                    ),
                )
            )

        if chapters_cnt != base_chapters and (chapters_cnt > 0 or base_chapters > 0):
            issues.append(
                JoinCompatibilityIssue(
                    severity="warning",
                    part_index=idx,
                    filename=fname,
                    message=(
                        f"Part #{p_num} has {chapters_cnt} chapter(s) vs {base_chapters} in Part #1; "
                        "chapters will be merged chronologically."
                    ),
                )
            )

    has_error = any(i.severity == "error" for i in issues)
    has_warning = any(i.severity == "warning" for i in issues)
    if has_error:
        status = AppConstants.JOIN_COMPAT_INCOMPATIBLE
    elif has_warning:
        status = AppConstants.JOIN_COMPAT_WARNING
    else:
        status = AppConstants.JOIN_COMPAT_COMPATIBLE

    return JoinCompatibilityReport(
        status=status,
        can_join=not has_error,
        parts=sigs,
        issues=issues,
        total_size_bytes=total_size,
        total_duration_us=total_dur,
    )


async def _run_mkvmerge_with_progress(
    argv: list[str],
    *,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    on_progress: ProgressCallback | None = None,
    on_log: LogCallback | None = None,
    on_process_started: ProcessCallback | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> tuple[int, list[str]]:
    """Run an `mkvmerge --gui-mode` subprocess with live progress & cooperative cancellation."""
    if check_cancelled is not None:
        check_cancelled()

    exec_cmd = wrap_command_with_io_priority(argv, use_ionice_idle=use_ionice_idle)
    preexec_fn = build_nice_preexec_fn(nice_increment)
    try:
        proc = await asyncio.create_subprocess_exec(
            *exec_cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            preexec_fn=preexec_fn,
        )
    except FileNotFoundError as exc:
        raise SplitJoinError(f"Required binary not found: {exec_cmd[0]}") from exc
    except OSError as exc:
        raise SplitJoinError(f"Failed to start mkvmerge: {exc}") from exc

    if on_process_started is not None:
        on_process_started(proc)

    warnings: list[str] = []
    log_lines: list[str] = []

    async def _drain(stream: asyncio.StreamReader) -> None:
        while True:
            raw = await stream.readline()
            if not raw:
                break
            line = raw.decode(AppConstants.UTF8_ENCODING, errors="replace").strip()
            if not line:
                continue
            log_lines.append(line)
            if _is_warning_line(line):
                warnings.append(line)
            if on_log is not None:
                on_log(line)
            pct = parse_mkvmerge_progress_line(line)
            if pct is not None and on_progress is not None:
                on_progress(pct, None)

    assert proc.stdout is not None and proc.stderr is not None
    await asyncio.gather(_drain(proc.stdout), _drain(proc.stderr))
    exit_code = await proc.wait()

    if check_cancelled is not None:
        check_cancelled()

    if exit_code not in (
        AppConstants.MKVMERGE_EXIT_OK,
        AppConstants.MKVMERGE_EXIT_WARNINGS,
    ):
        tail = " | ".join(log_lines[-3:])[: AppConstants.MAX_ERROR_EXCERPT_LEN]
        raise SplitJoinError(
            f"mkvmerge failed with exit code {exit_code}"
            + (f": {tail}" if tail else "")
        )

    return exit_code, warnings


def _commit_split_outputs_sync(
    staging_dir: Path,
    dest_dir: Path,
    source_path: Path,
    split_cfg: SplitJobConfig,
    storage_root: Path,
) -> tuple[list[Path], list[str], bool]:
    """Validate strict output count & collisions, commit all split files atomically, and optionally unlink source."""
    produced = sorted(
        p for p in staging_dir.iterdir()
        if p.is_file() and p.suffix.lower() == AppConstants.EXT_MKV
    )
    if not produced:
        raise SplitJoinError("mkvmerge produced no output files. Original file untouched.")

    if split_cfg.mode == AppConstants.SPLIT_MODE_SIZE:
        if len(produced) > AppConstants.SPLIT_MAX_PARTS_GUARD:
            raise SplitJoinError(
                f"Split produced {len(produced)} parts, exceeding safety cap "
                f"({AppConstants.SPLIT_MAX_PARTS_GUARD}). Increase chunk size."
            )
        pad = 3 if len(produced) >= 100 else 2
        base = str(split_cfg.base_filename or source_path.stem).strip()
        target_names = [
            f"{base} - Part {idx:0{pad}d}{AppConstants.EXT_MKV}"
            for idx in range(1, len(produced) + 1)
        ]
    else:
        kept = [seg for seg in split_cfg.segments if seg.keep]
        if split_cfg.merge_kept_segments and len(kept) >= 2:
            assert split_cfg.merged_output_filename is not None
            target_names = [split_cfg.merged_output_filename.strip()]
        else:
            target_names = [seg.filename.strip() for seg in kept]

        # Guardrail #2: Strict output count verification BEFORE moving/renaming anything
        if len(produced) != len(target_names):
            raise SplitJoinError(
                f"Expected {len(target_names)} output file(s), but mkvmerge produced "
                f"{len(produced)} (keyframe alignment may have merged or skipped a very short segment). "
                "Original file untouched."
            )

    dest_dir.mkdir(parents=True, exist_ok=True)
    resolved_src = source_path.resolve(strict=False)
    planned_targets: list[Path] = []
    for name in target_names:
        target = safe_resolve_path(dest_dir / name, storage_root)
        if target.resolve(strict=False) == resolved_src:
            raise TargetFileCollisionError(
                f"Split output {name!r} would collide with source file; choose another name or folder."
            )
        if target.exists():
            raise TargetFileCollisionError(
                f"Refusing to overwrite existing file at destination: {name}"
            )
        planned_targets.append(target)

    committed_paths: list[Path] = []
    try:
        for src_tmp, dst_final in zip(produced, planned_targets):
            _move_without_overwrite(src_tmp, dst_final)
            committed_paths.append(dst_final)
    except Exception as exc:
        # Roll back any already-committed split files on partial commit error so folder stays clean
        for partial in committed_paths:
            _safe_unlink(partial)
        if isinstance(exc, FileExistsError):
            raise TargetFileCollisionError(str(exc)) from exc
        raise

    if not all(p.is_file() for p in committed_paths):
        raise SplitJoinError("One or more split output files missing after commit.")

    original_deleted = False
    if split_cfg.delete_original:
        source_path.unlink(missing_ok=True)
        original_deleted = True

    rels = [to_relative_storage_path(p, storage_root) for p in committed_paths]
    return committed_paths, rels, original_deleted


async def execute_split_job(
    source_path: Path,
    split_cfg: SplitJobConfig,
    *,
    job_id: str,
    storage_root: Path,
    media_repo: MediaFileRepository | None = None,
    scanner: LibraryScanner | None = None,
    folder_cache: FolderReconcileCache | None = None,
    library_broker: LibraryEventBroker | None = None,
    processing_policy: ProcessingRuntimePolicy | None = None,
    on_stage: StageCallback | None = None,
    on_progress: ProgressCallback | None = None,
    on_log: LogCallback | None = None,
    on_process_started: ProcessCallback | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> PipelineExecutionResult:
    """Execute lossless MKV Split / Trim into hidden staging dir with atomic commit."""
    policy = processing_policy or ProcessingRuntimePolicy()
    dest_dir, _ = await asyncio.to_thread(
        resolve_destination_folder, split_cfg.destination_folder, storage_root
    )
    if not await asyncio.to_thread(source_path.is_file):
        raise SplitJoinError(f"Source file not found: {source_path.name}")

    source_size = int((await asyncio.to_thread(source_path.stat)).st_size)
    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, source_size, storage_root
    )
    if not disk_ok:
        raise SplitJoinError(disk_warn or "Insufficient free disk space on destination.")

    # Pre-check collisions before spending I/O on mkvmerge (timeline mode has exact names)
    if split_cfg.mode == AppConstants.SPLIT_MODE_TIMELINE:
        planned_names, _ = compute_split_planned_outputs(split_cfg, source_size_bytes=source_size)
        for name in planned_names:
            cand = safe_resolve_path(dest_dir / name, storage_root)
            if cand.exists():
                raise TargetFileCollisionError(
                    f"Refusing to overwrite existing file at destination: {name}"
                )

    safe_job_tag = "".join(ch for ch in str(job_id) if ch.isalnum() or ch in ("-", "_"))[:24] or "job"
    staging_dir = dest_dir / f"{AppConstants.SPLIT_STAGING_DIR_PREFIX}{safe_job_tag}"
    await asyncio.to_thread(staging_dir.mkdir, parents=True, exist_ok=True)
    output_pattern = staging_dir / f"part-%03d{AppConstants.EXT_MKV}"

    try:
        if on_stage is not None:
            stage_label = (
                "Splitting MKV by size"
                if split_cfg.mode == AppConstants.SPLIT_MODE_SIZE
                else "Splitting / trimming MKV"
            )
            on_stage(AppConstants.JOB_STAGE_SPLITTING, stage_label)

        argv = build_mkvmerge_split_command(source_path, output_pattern, split_cfg)
        if on_log is not None:
            on_log(f"Running: {shlex.join(argv)}")

        exit_code, warnings = await _run_mkvmerge_with_progress(
            argv,
            nice_increment=policy.nice_increment,
            use_ionice_idle=policy.use_ionice_idle,
            on_progress=on_progress,
            on_log=on_log,
            on_process_started=on_process_started,
            check_cancelled=check_cancelled,
        )

        if check_cancelled is not None:
            check_cancelled()

        committed_paths, committed_rels, original_deleted = await asyncio.to_thread(
            _commit_split_outputs_sync,
            staging_dir,
            dest_dir,
            source_path,
            split_cfg,
            storage_root,
        )
        source_rel = to_relative_storage_path(source_path, storage_root)
        if original_deleted and media_repo is not None:
            await asyncio.to_thread(media_repo.delete_by_filepaths, [source_rel])

        if folder_cache is not None:
            folder_cache.invalidate_folder(extract_folder(source_rel), include_parent=True)
            folder_cache.invalidate_for_filepath(source_rel)
            for rel in committed_rels:
                folder_cache.invalidate_folder(extract_folder(rel), include_parent=True)
                folder_cache.invalidate_for_filepath(rel)

        probed_ids: dict[str, int | None] = {}
        if scanner is not None:
            for rel in committed_rels:
                indexed = await scanner.probe_single_file(rel)
                probed_ids[rel] = (
                    int(indexed["id"])
                    if isinstance(indexed, dict) and indexed.get("id") is not None
                    else None
                )

        if library_broker is not None:
            for rel in committed_rels:
                library_broker.record_change(
                    action="added",
                    filepath=rel,
                    file_id=probed_ids.get(rel),
                )
            if original_deleted:
                library_broker.record_change(
                    action="deleted",
                    filepath=source_rel,
                )

        if on_progress is not None:
            on_progress(100, None)

        return PipelineExecutionResult(
            output_path=committed_paths[0],
            output_rel_filepath=committed_rels[0],
            mkvmerge_exit_code=exit_code,
            warnings=warnings,
            replaced_mp4_deleted=original_deleted,
        )
    finally:
        await asyncio.to_thread(shutil.rmtree, staging_dir, True)


def _commit_join_output_sync(
    output_tmp_path: Path,
    final_path: Path,
    part_paths: Sequence[Path],
    *,
    delete_originals: bool,
    storage_root: Path,
) -> tuple[str, list[str], bool]:
    """Commit joined MKV atomically without overwrite and optionally remove verified original parts."""
    final_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        _move_without_overwrite(output_tmp_path, final_path)
    except FileExistsError as exc:
        raise TargetFileCollisionError(str(exc)) from exc

    if not final_path.is_file():
        raise SplitJoinError(f"Expected joined output missing after commit: {final_path}")

    deleted_rels: list[str] = []
    final_resolved = final_path.resolve(strict=False)
    if delete_originals:
        for p in part_paths:
            if p.resolve(strict=False) != final_resolved:
                p.unlink(missing_ok=True)
                deleted_rels.append(to_relative_storage_path(p, storage_root))

    final_rel = to_relative_storage_path(final_path, storage_root)
    return final_rel, deleted_rels, bool(deleted_rels)


async def execute_join_job(
    join_cfg: JoinJobConfig,
    *,
    storage_root: Path,
    media_repo: MediaFileRepository | None = None,
    scanner: LibraryScanner | None = None,
    folder_cache: FolderReconcileCache | None = None,
    library_broker: LibraryEventBroker | None = None,
    processing_policy: ProcessingRuntimePolicy | None = None,
    on_stage: StageCallback | None = None,
    on_progress: ProgressCallback | None = None,
    on_log: LogCallback | None = None,
    on_process_started: ProcessCallback | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> PipelineExecutionResult:
    """Execute lossless multi-part MKV Join / Append with atomic commit and cleanup."""
    policy = processing_policy or ProcessingRuntimePolicy()
    dest_dir, _ = await asyncio.to_thread(
        resolve_destination_folder, join_cfg.destination_folder, storage_root
    )
    part_paths: list[Path] = []
    total_bytes = 0
    for rel in join_cfg.part_filepaths:
        abs_p = await asyncio.to_thread(safe_resolve_path, rel, storage_root)
        if not await asyncio.to_thread(abs_p.is_file):
            raise SplitJoinError(f"Join source file missing: {rel}")
        part_paths.append(abs_p)
        total_bytes += int((await asyncio.to_thread(abs_p.stat)).st_size)

    final_path = await asyncio.to_thread(
        safe_resolve_path, dest_dir / join_cfg.output_filename.strip(), storage_root
    )
    if await asyncio.to_thread(final_path.exists):
        raise TargetFileCollisionError(
            f"Refusing to overwrite existing file at destination: {final_path.name}"
        )

    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, total_bytes, storage_root
    )
    if not disk_ok:
        raise SplitJoinError(disk_warn or "Insufficient free disk space on destination.")

    await asyncio.to_thread(final_path.parent.mkdir, parents=True, exist_ok=True)
    output_tmp_path = build_temp_remux_path(final_path)
    finalized = False

    try:
        if on_stage is not None:
            on_stage(
                AppConstants.JOB_STAGE_JOINING,
                f"Joining {len(part_paths)} files",
            )

        argv = build_mkvmerge_join_command(
            part_paths,
            output_tmp_path,
            generate_boundary_chapters=bool(join_cfg.generate_boundary_chapters),
        )
        if on_log is not None:
            on_log(f"Running: {shlex.join(argv)}")

        exit_code, warnings = await _run_mkvmerge_with_progress(
            argv,
            nice_increment=policy.nice_increment,
            use_ionice_idle=policy.use_ionice_idle,
            on_progress=on_progress,
            on_log=on_log,
            on_process_started=on_process_started,
            check_cancelled=check_cancelled,
        )

        if check_cancelled is not None:
            check_cancelled()

        final_rel, deleted_rels, originals_deleted = await asyncio.to_thread(
            _commit_join_output_sync,
            output_tmp_path,
            final_path,
            part_paths,
            delete_originals=bool(join_cfg.delete_originals),
            storage_root=storage_root,
        )
        finalized = True

        if deleted_rels and media_repo is not None:
            await asyncio.to_thread(media_repo.delete_by_filepaths, deleted_rels)

        if folder_cache is not None:
            folder_cache.invalidate_folder(extract_folder(final_rel), include_parent=True)
            folder_cache.invalidate_for_filepath(final_rel)
            for rel in deleted_rels:
                folder_cache.invalidate_folder(extract_folder(rel), include_parent=True)
                folder_cache.invalidate_for_filepath(rel)

        joined_file_id: int | None = None
        if scanner is not None:
            indexed = await scanner.probe_single_file(final_rel)
            if isinstance(indexed, dict) and indexed.get("id") is not None:
                joined_file_id = int(indexed["id"])

        if library_broker is not None:
            library_broker.record_change(
                action="added",
                filepath=final_rel,
                file_id=joined_file_id,
            )
            for rel in deleted_rels:
                library_broker.record_change(
                    action="deleted",
                    filepath=rel,
                )

        if on_progress is not None:
            on_progress(100, None)

        return PipelineExecutionResult(
            output_path=final_path,
            output_rel_filepath=final_rel,
            mkvmerge_exit_code=exit_code,
            warnings=warnings,
            replaced_mp4_deleted=originals_deleted,
        )
    finally:
        if not finalized:
            await asyncio.to_thread(_safe_unlink, output_tmp_path)
