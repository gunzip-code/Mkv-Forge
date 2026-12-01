"""Single-responsibility `mkvpropedit` instant in-place Matroska header editor."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import os
from pathlib import Path
import shutil
from typing import Any, Callable, Sequence

from app.config import AppConstants
from app.models.schemas import AddAttachmentConfig, AttachmentInfo, JobConfig, ParsedTrackInfo
from app.services.ffmpeg_runner import LogCallback, ProcessCallback
from app.services.processing_policy import (
    build_nice_preexec_fn,
    wrap_command_with_io_priority,
)
from app.utils.language_tags import (
    extract_mkvtoolnix_language_error,
    resolve_effective_track_language,
)

_EDITABLE_TRACK_TYPES: frozenset[str] = frozenset(
    AppConstants.MKVPROPEDIT_TRACK_TYPE_PREFIX.keys()
)


class MkvPropEditError(RuntimeError):
    """Raised when `mkvpropedit` fails to patch Matroska headers in place."""


@dataclass(frozen=True, slots=True)
class MkvPropEditResult:
    """Result returned after a completed `mkvpropedit` header update."""

    target_path: Path
    exit_code: int
    warnings: list[str] = field(default_factory=list)
    log_lines: list[str] = field(default_factory=list)


def _flag_bit(value: bool) -> str:
    """Convert boolean track flag to mkvpropedit `'1'` / `'0'`."""
    return "1" if value else "0"


def _is_warning_line(line: str) -> bool:
    """Return True if an mkvpropedit stdout/stderr line represents a warning."""
    return line.strip().startswith("Warning:")


def is_mkvpropedit_available() -> bool:
    """Return True when the `mkvpropedit` executable is available on PATH."""
    return shutil.which(AppConstants.TOOL_MKVPROPEDIT) is not None


def _resolve_attachments_to_delete(
    config: JobConfig,
    source_attachments: Sequence[AttachmentInfo] | None,
) -> list[AttachmentInfo]:
    """Return the subset of `source_attachments` that should be deleted in place."""
    if not source_attachments:
        return []
    container = config.container
    if container.strip_attachments or (
        container.keep_attachment_ids is not None
        and len(container.keep_attachment_ids) == 0
    ):
        return list(source_attachments)
    if container.keep_attachment_ids is not None:
        keep_ids = set(container.keep_attachment_ids)
        return [att for att in source_attachments if att.id not in keep_ids]
    return []


def _append_delete_attachment_args(
    argv: list[str],
    attachments_to_delete: Sequence[AttachmentInfo],
) -> None:
    """Append `--delete-attachment` flags immune to 1-based index renumbering.

    Attachments without a valid positive UID are deleted first in strictly descending
    numeric ID order so higher deletions never shift lower indices; UID-bearing
    attachments are deleted via Matroska `=<uid>` selectors.
    """
    uid_selectors: list[str] = []
    numeric_ids: list[int] = []
    for att in attachments_to_delete:
        uid_str = (att.uid or "").strip()
        if uid_str.isdigit() and int(uid_str) > 0:
            uid_selectors.append(f"={uid_str}")
        else:
            numeric_ids.append(int(att.id))

    for att_id in sorted(set(numeric_ids), reverse=True):
        argv.extend(["--delete-attachment", str(att_id)])
    for uid_sel in uid_selectors:
        argv.extend(["--delete-attachment", uid_sel])


def _append_add_attachment_args(
    argv: list[str],
    resolved_add_attachments: Sequence[tuple[AddAttachmentConfig, Path]],
) -> None:
    """Append `--attachment-name` / `--attachment-mime-type` / `--add-attachment` flags in strict order."""
    for att_cfg, att_path in resolved_add_attachments:
        argv.extend(["--attachment-name", att_cfg.attachment_name])
        argv.extend(["--attachment-mime-type", att_cfg.mime_type])
        if att_cfg.description and att_cfg.description.strip():
            argv.extend(["--attachment-description", att_cfg.description.strip()])
        argv.extend(["--add-attachment", str(att_path)])


def is_instant_save_as_move(config: JobConfig) -> bool:
    """Return True when Save As is configured to move the file (delete original on success)."""
    return (
        config.output_mode == AppConstants.OUTPUT_MODE_SAVE_AS
        and bool(config.delete_original)
    )


def has_mkvpropedit_operations(argv: Sequence[str]) -> bool:
    """Return True when `argv` includes at least one mkvpropedit edit/tag/chapter/attachment action."""
    return len(argv) > 2


def can_use_instant_header_edit(
    source_path: Path,
    config: JobConfig,
    *,
    source_tracks: Sequence[ParsedTrackInfo] | None = None,
    source_attachments: Sequence[AttachmentInfo] | None = None,
    binary_available: bool | None = None,
) -> tuple[bool, str | None]:
    """Return `(eligible, reason)` indicating whether `config` can safely use `mkvpropedit`.

    Instant header editing supports `.mkv` Replace jobs and Save As + Delete original
    moves where no tracks are added, dropped, reordered, or transcoded. Track headers,
    BCP-47 languages, flags, chapters (`--chapters`), tag stripping (`--tags`), and
    attachment add/delete (`--delete-attachment` / `--add-attachment`) execute in under a second.
    """
    if not config.prefer_instant_edit:
        return False, "instant edit disabled by config"

    if source_path.suffix.lower() != AppConstants.EXT_MKV:
        return False, "instant edit supports MKV containers only"

    instant_move = is_instant_save_as_move(config)
    if config.output_mode != AppConstants.OUTPUT_MODE_REPLACE and not instant_move:
        return (
            False,
            "instant edit applies only to Replace Original or Save As (Delete original) mode",
        )
    if instant_move and not (config.output_path and config.output_path.strip()):
        return False, "Save As output path is required"

    if config.audio_conversion.enabled:
        return False, "audio conversion requires full remux"

    if config.external_tracks:
        return False, "external imported tracks require full remux"

    if any(track.convert_to_srt for track in config.tracks):
        return False, "subtitle conversion to SRT requires full remux"

    container = config.container
    needs_attachment_deletion = bool(
        container.strip_attachments or container.keep_attachment_ids is not None
    )
    if needs_attachment_deletion and source_attachments is None:
        return False, "source attachment manifest unavailable for instant attachment removal"

    if not config.tracks:
        return False, "no tracks specified"

    if any(not track.enabled for track in config.tracks):
        return False, "dropping tracks requires full remux"

    if source_tracks is None:
        return False, "source track manifest unavailable to verify track order"

    supported_source_ids = [
        track.id for track in source_tracks if track.type in _EDITABLE_TRACK_TYPES
    ]
    configured_ids = [track.id for track in config.tracks]
    if configured_ids != supported_source_ids:
        return False, "track selection or order changed"

    has_binary = (
        is_mkvpropedit_available() if binary_available is None else bool(binary_available)
    )
    if not has_binary:
        return False, "mkvpropedit binary is not available"

    return True, None


def build_mkvpropedit_command(
    source_path: Path,
    config: JobConfig,
    *,
    source_tracks: Sequence[ParsedTrackInfo] | None = None,
    source_attachments: Sequence[AttachmentInfo] | None = None,
    resolved_add_attachments: Sequence[tuple[AddAttachmentConfig, Path]] | None = None,
    chapters_xml_path: Path | None = None,
) -> list[str]:
    """Build a deterministic, shell-free `mkvpropedit` command for header, tag, attachment & track edits.

    Uses 1-based per-type track selectors (`track:v1`, `track:a1`, `track:s1`, ...)
    matching the verified order of `config.tracks`.

    When `source_tracks` is supplied, performs a strict per-field diff and ONLY emits
    `--edit` / `--set` / `--delete` operations for properties that actually changed —
    preserving regional `language_ietf` tags on untouched tracks and avoiding spurious
    `--delete name` warnings.
    """
    argv: list[str] = [
        AppConstants.TOOL_MKVPROPEDIT,
        str(source_path),
    ]

    if config.container.title is not None:
        argv.extend(["--edit", "info"])
        if config.container.title == "":
            argv.extend(["--delete", "title"])
        else:
            argv.extend(["--set", f"title={config.container.title}"])

    source_by_id: dict[int, ParsedTrackInfo] = (
        {t.id: t for t in source_tracks} if source_tracks is not None else {}
    )
    diff_mode = source_tracks is not None

    type_counters: dict[str, int] = {"video": 0, "audio": 0, "subtitles": 0}
    track_selectors: list[str] = []
    for track in config.tracks:
        if not track.enabled:
            continue
        prefix = AppConstants.MKVPROPEDIT_TRACK_TYPE_PREFIX.get(track.type)
        if prefix is None:
            continue
        type_counters[track.type] += 1
        selector = f"track:{prefix}{type_counters[track.type]}"
        track_selectors.append(selector)
        src = source_by_id.get(track.id) if diff_mode else None

        track_ops: list[str] = []
        if track.track_name is not None:
            src_name = src.track_name if src is not None else None
            if not diff_mode or track.track_name != src_name:
                if track.track_name == "":
                    track_ops.extend(["--delete", "name"])
                else:
                    track_ops.extend(["--set", f"name={track.track_name}"])

        if track.language is not None and track.language.strip():
            new_lang = track.language.strip()
            src_lang = (
                resolve_effective_track_language(src.language, src.language_ietf)
                if src is not None
                else None
            )
            if not diff_mode or new_lang.lower() != (src_lang or "").lower():
                track_ops.extend(["--set", f"language={new_lang}"])

        if not diff_mode or src is None or bool(track.default_track) != bool(src.default_track):
            track_ops.extend(["--set", f"flag-default={_flag_bit(track.default_track)}"])

        if not diff_mode or src is None or bool(track.forced_track) != bool(src.forced_track):
            track_ops.extend(["--set", f"flag-forced={_flag_bit(track.forced_track)}"])

        if track.flag_original is not None:
            if not diff_mode or src is None or bool(track.flag_original) != bool(src.flag_original):
                track_ops.extend(
                    ["--set", f"flag-original={_flag_bit(track.flag_original)}"]
                )
        if track.flag_commentary is not None:
            if not diff_mode or src is None or bool(track.flag_commentary) != bool(src.flag_commentary):
                track_ops.extend(
                    ["--set", f"flag-commentary={_flag_bit(track.flag_commentary)}"]
                )
        if track.flag_hearing_impaired is not None:
            if (
                not diff_mode
                or src is None
                or bool(track.flag_hearing_impaired) != bool(src.flag_hearing_impaired)
            ):
                track_ops.extend(
                    [
                        "--set",
                        f"flag-hearing-impaired={_flag_bit(track.flag_hearing_impaired)}",
                    ]
                )
        if track.flag_visual_impaired is not None:
            if (
                not diff_mode
                or src is None
                or bool(track.flag_visual_impaired) != bool(src.flag_visual_impaired)
            ):
                track_ops.extend(
                    [
                        "--set",
                        f"flag-visual-impaired={_flag_bit(track.flag_visual_impaired)}",
                    ]
                )

        if track_ops:
            argv.extend(["--edit", selector, *track_ops])

    # Instant in-place tag stripping (fast <100ms; does not run full-file stats rescan)
    strip_global = bool(config.container.strip_global_tags)
    strip_track = bool(config.container.strip_track_tags)
    if strip_global and strip_track:
        argv.extend(["--tags", "all:"])
    elif strip_global:
        argv.extend(["--tags", "global:"])
    elif strip_track:
        for selector in track_selectors:
            argv.extend(["--tags", f"{selector}:"])

    # Guardrail #3: emit --delete-attachment flags strictly BEFORE --add-attachment
    attachments_to_delete = _resolve_attachments_to_delete(config, source_attachments)
    if attachments_to_delete:
        _append_delete_attachment_args(argv, attachments_to_delete)

    add_att_list = list(resolved_add_attachments or [])
    if config.container.add_attachments and len(add_att_list) != len(
        config.container.add_attachments
    ):
        raise ValueError(
            "resolved_add_attachments must match config.container.add_attachments"
        )
    if add_att_list:
        _append_add_attachment_args(argv, add_att_list)

    chapters_action = config.container.chapters_action
    if chapters_action == AppConstants.CHAPTER_ACTION_REPLACE:
        if chapters_xml_path is None:
            raise ValueError(
                "chapters_xml_path is required when chapters_action is 'replace'"
            )
        argv.extend(["--chapters", str(chapters_xml_path)])
    elif (
        chapters_action == AppConstants.CHAPTER_ACTION_CLEAR
        or config.container.strip_chapters
    ):
        argv.extend(["--chapters", ""])

    return argv


async def run_mkvpropedit_edit(
    source_path: Path,
    config: JobConfig,
    *,
    source_tracks: Sequence[ParsedTrackInfo] | None = None,
    source_attachments: Sequence[AttachmentInfo] | None = None,
    resolved_add_attachments: Sequence[tuple[AddAttachmentConfig, Path]] | None = None,
    chapters_xml_path: Path | None = None,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    on_log: LogCallback | None = None,
    on_process_started: ProcessCallback | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> MkvPropEditResult:
    """Execute `mkvpropedit` asynchronously to patch Matroska headers in place.

    Exit code semantics match MKVToolNix: 0 = success, 1 = warnings, >= 2 = failure.
    """
    if check_cancelled is not None:
        check_cancelled()

    if not await asyncio.to_thread(source_path.is_file):
        raise MkvPropEditError(f"Source MKV file not found: {source_path.name}")

    if not await asyncio.to_thread(os.access, source_path, os.W_OK):
        raise MkvPropEditError(
            f"Cannot update headers for '{source_path.name}': file is read-only or not writable"
        )

    argv = build_mkvpropedit_command(
        source_path,
        config,
        source_tracks=source_tracks,
        source_attachments=source_attachments,
        resolved_add_attachments=resolved_add_attachments,
        chapters_xml_path=chapters_xml_path,
    )
    if len(argv) <= 2:
        return MkvPropEditResult(target_path=source_path, exit_code=0)

    launch_argv = wrap_command_with_io_priority(
        argv, use_ionice_idle=use_ionice_idle
    )
    preexec_fn = build_nice_preexec_fn(nice_increment)
    exec_kwargs: dict[str, Any] = {
        "stdout": asyncio.subprocess.PIPE,
        "stderr": asyncio.subprocess.PIPE,
    }
    if preexec_fn is not None:
        exec_kwargs["preexec_fn"] = preexec_fn

    try:
        proc = await asyncio.create_subprocess_exec(
            *launch_argv,
            **exec_kwargs,
        )
    except FileNotFoundError as exc:
        raise MkvPropEditError("mkvpropedit executable not found in PATH") from exc
    except OSError as exc:
        raise MkvPropEditError(f"Failed to launch mkvpropedit: {exc}") from exc

    if on_process_started is not None:
        on_process_started(proc)

    stdout_bytes, stderr_bytes = await proc.communicate()
    returncode = proc.returncode if proc.returncode is not None else 2

    log_lines: list[str] = []
    warnings: list[str] = []
    for raw_stream in (stdout_bytes, stderr_bytes):
        decoded = raw_stream.decode(AppConstants.UTF8_ENCODING, errors="replace")
        for raw_line in decoded.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            log_lines.append(line)
            if _is_warning_line(line):
                warnings.append(line)
            if on_log is not None:
                on_log(line)

    if returncode >= AppConstants.MKVMERGE_EXIT_ERROR:
        lang_err = extract_mkvtoolnix_language_error(log_lines)
        if lang_err is not None:
            raise MkvPropEditError(lang_err)
        tail = " | ".join(log_lines[-3:])[: AppConstants.MAX_ERROR_EXCERPT_LEN]
        raise MkvPropEditError(
            f"mkvpropedit failed with exit code {returncode}"
            + (f": {tail}" if tail else "")
        )

    return MkvPropEditResult(
        target_path=source_path,
        exit_code=returncode,
        warnings=warnings,
        log_lines=log_lines,
    )
