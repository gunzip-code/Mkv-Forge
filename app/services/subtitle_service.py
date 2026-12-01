"""Subtitle classification, UTF-8 normalization, clean SRT conversion, and sidecar export."""

from __future__ import annotations

import asyncio
import errno
import json
import logging
import os
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Sequence

from app.config import AppConstants
from app.services.ffmpeg_runner import parse_ffmpeg_progress_kv
from app.services.processing_policy import (
    build_nice_preexec_fn,
    wrap_command_with_io_priority,
)
from app.utils.language_tags import (
    is_valid_bcp47_language_tag,
    normalize_bcp47_language_tag,
)

if TYPE_CHECKING:
    from app.db.repositories import JobRepository, MediaFileRepository
    from app.models.schemas import ParsedTrackInfo
    from app.services.folder_sync import FolderReconcileCache
    from app.services.library_events import LibraryEventBroker

logger = logging.getLogger(__name__)


def _safe_unlink(path: Path) -> None:
    """Best-effort delete for temporary subtitle artifacts."""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.debug("Ignoring cleanup failure for temp subtitle %s", path)


async def _terminate_process_gracefully(proc: asyncio.subprocess.Process) -> None:
    """Send SIGTERM and escalate to SIGKILL if a subprocess ignores termination (e.g. stalled NAS I/O)."""
    if proc.returncode is not None:
        return
    try:
        proc.terminate()
    except ProcessLookupError:
        return
    try:
        await asyncio.wait_for(
            proc.wait(), timeout=AppConstants.SUBPROCESS_TERMINATE_GRACE_SEC
        )
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            return
        await proc.wait()

_SRT_TIMESTAMP_LINE_RE = re.compile(
    r"^\s*(\d{1,2}:\d{2}:\d{2}[,.]\d{3})\s*-->\s*(\d{1,2}:\d{2}:\d{2}[,.]\d{3})\b"
)
_ASS_DRAWING_BLOCK_RE = re.compile(
    r"\{\\[^}]*\\?p[1-9]\d*[^}]*\}.*?(?:\{\\[^}]*\\?p0[^}]*\}|$)",
    re.IGNORECASE,
)
# FFmpeg's subrip encoder strips {\p1}...{\p0} tags before writing SRT, leaving
# raw ASS vector drawing coordinates like "m 0 0 l 100 0 100 100 0 100".
_ASS_VECTOR_DRAWING_LINE_RE = re.compile(
    r"^\s*m\s+-?\d+(?:\.\d+)?\s+-?\d+(?:\.\d+)?(?:\s+(?:[mlnbsptc]|-?\d+(?:\.\d+)?))+\s*$",
    re.IGNORECASE,
)
_ASS_OVERRIDE_TAG_RE = re.compile(r"\{\\[^}]*\}")
_VTT_OR_FONT_TAG_RE = re.compile(
    r"</?(?:c(?:\.[^>\s]+)?|v(?:\s+[^>]*)?|lang(?:\s+[^>]*)?|ruby|rt|font(?:\s+[^>]*)?)>",
    re.IGNORECASE,
)
_ASS_HARD_NEWLINE_RE = re.compile(r"\\[Nn]")
_ASS_HARD_SPACE_RE = re.compile(r"\\h")
_SAFE_LANG_TAG_RE = re.compile(r"^[a-z]{2,3}(?:-[a-zA-Z0-9]{2,8})*$")
_MKVEXTRACT_PROGRESS_RE = re.compile(r"(?:#GUI#progress|Progress:)\s*(\d{1,3})%")


class SubtitleConversionError(RuntimeError):
    """Raised when subtitle conversion, sanitization, or sidecar export fails."""


class SubtitleConflictError(RuntimeError):
    """Raised when an active media job conflicts with sidecar subtitle export."""


class _MkvExtractFailedError(RuntimeError):
    """Internal signal that `mkvextract` failed and FFmpeg fallback should run."""


@dataclass(frozen=True)
class SubtitleExtractSpec:
    """Single embedded subtitle extraction/conversion target in a single-pass job."""

    track_id: int
    subtitle_index: int
    temp_output_path: Path
    label: str = ""
    codec_id: str | None = None


@dataclass(frozen=True)
class SubtitleExportResult:
    """Result summary produced by `execute_subtitle_export()`."""

    output_rel_filepath: str | None
    exported_rel_filepaths: list[str]
    warnings: list[str]


def classify_subtitle_track(
    codec: str | None,
    codec_id: str | None,
    text_subtitles: bool | None = None,
) -> str:
    """Classify a subtitle track as `srt`, `styled_text`, `bitmap`, or `unknown`."""
    norm_id = (codec_id or "").strip().lower()
    norm_codec = (codec or "").strip().lower()

    if (
        norm_id in AppConstants.SUBTITLE_BITMAP_CODEC_IDS
        or norm_codec in AppConstants.SUBTITLE_BITMAP_CODEC_IDS
        or "pgs" in norm_id
        or "pgs" in norm_codec
        or "vobsub" in norm_id
        or "vobsub" in norm_codec
        or "dvd_subtitle" in norm_codec
        or "dvb_subtitle" in norm_codec
        or text_subtitles is False
    ):
        return AppConstants.SUBTITLE_FORMAT_BITMAP

    if (
        norm_id in AppConstants.SUBTITLE_SRT_CODEC_IDS
        or norm_codec in AppConstants.SUBTITLE_SRT_CODEC_IDS
        or "subrip" in norm_codec
        or norm_codec == "srt"
    ):
        return AppConstants.SUBTITLE_FORMAT_SRT

    if (
        norm_id in AppConstants.SUBTITLE_CONVERTIBLE_TO_SRT_CODEC_IDS
        or norm_codec in AppConstants.SUBTITLE_CONVERTIBLE_TO_SRT_CODEC_IDS
        or "substationalpha" in norm_codec
        or "ass" in norm_codec
        or "ssa" in norm_codec
        or "webvtt" in norm_codec
        or "vtt" in norm_codec
        or "mov_text" in norm_codec
        or "tx3g" in norm_codec
        or "timed text" in norm_codec
        or text_subtitles is True
    ):
        return AppConstants.SUBTITLE_FORMAT_STYLED_TEXT

    return AppConstants.SUBTITLE_FORMAT_UNKNOWN


def is_text_subtitle_kind(kind: str | None) -> bool:
    """Return True if subtitle format kind is text-based (exportable to .srt)."""
    return kind in (
        AppConstants.SUBTITLE_FORMAT_SRT,
        AppConstants.SUBTITLE_FORMAT_STYLED_TEXT,
    )


def is_convertible_external_subtitle(path_or_name: str | Path) -> bool:
    """Return True if an external subtitle filename is eligible for `.srt` conversion."""
    suffix = Path(str(path_or_name)).suffix.lower()
    return suffix in AppConstants.SUBTITLE_CONVERTIBLE_EXTERNAL_EXTENSIONS


def format_sidecar_language_tag(
    language: str | None,
    language_ietf: str | None = None,
) -> str | None:
    """Resolve a Jellyfin/Plex-friendly sidecar language tag (e.g. `en`, `hi`, `es-419`, `pt-BR`)."""
    for raw_candidate in (language_ietf, language):
        candidate = (raw_candidate or "").strip()
        if not candidate or candidate.lower() == AppConstants.DEFAULT_LANGUAGE:
            continue
        if not is_valid_bcp47_language_tag(candidate):
            continue
        canonical = normalize_bcp47_language_tag(candidate)
        if "-" in canonical:
            parts = canonical.split("-")
            mapped_base = AppConstants.SUBTITLE_ISO639_2_TO_1_MAP.get(
                parts[0].lower(), parts[0].lower()
            )
            return "-".join([mapped_base, *parts[1:]])
        return AppConstants.SUBTITLE_ISO639_2_TO_1_MAP.get(
            canonical.lower(), canonical.lower()
        )
    return None


def build_sidecar_srt_path(
    media_path: Path,
    *,
    language: str | None = None,
    language_ietf: str | None = None,
    forced: bool = False,
    hearing_impaired: bool = False,
    reserved_paths: set[Path] | None = None,
) -> Path:
    """Build a non-colliding sidecar `.srt` path next to `media_path`.

    Uses Jellyfin/Plex naming: `<stem>[.<lang>][.forced][.sdh].srt`,
    auto-incrementing `<stem>[.<lang>][.forced][.sdh].<N>.srt` on collision.
    """
    lang_tag = format_sidecar_language_tag(language, language_ietf)
    suffix_parts: list[str] = []
    if lang_tag:
        suffix_parts.append(lang_tag)
    if forced:
        suffix_parts.append("forced")
    if hearing_impaired:
        suffix_parts.append("sdh")

    base_stem = media_path.stem
    tag_prefix = f".{'.'.join(suffix_parts)}" if suffix_parts else ""
    reserved = reserved_paths if reserved_paths is not None else set()

    first = media_path.parent / f"{base_stem}{tag_prefix}{AppConstants.SUBTITLE_EXT_SRT}"
    if not first.exists() and first not in reserved:
        return first

    for idx in range(2, AppConstants.SUBTITLE_MAX_COLLISIONS + 2):
        candidate = (
            media_path.parent
            / f"{base_stem}{tag_prefix}.{idx}{AppConstants.SUBTITLE_EXT_SRT}"
        )
        if not candidate.exists() and candidate not in reserved:
            return candidate

    raise SubtitleConversionError(
        f"Too many colliding sidecar subtitle files for {media_path.name}"
    )


def sanitize_srt_text(raw_srt: str) -> tuple[str, int]:
    """Strip ASS/VTT styling tags, drop pure drawing/empty cues, and re-index SRT.

    Returns `(sanitized_srt_text, cue_count)`. Callers must reject `cue_count == 0`
    so 0-byte or drawing-only tracks never produce empty `.srt` outputs.
    """
    if not raw_srt:
        return "", 0

    normalized = raw_srt.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")

    cleaned_cues: list[tuple[str, list[str]]] = []
    idx = 0
    total = len(lines)

    while idx < total:
        line = lines[idx]
        ts_match = _SRT_TIMESTAMP_LINE_RE.match(line)
        if not ts_match:
            idx += 1
            continue

        start_ts = ts_match.group(1).replace(".", ",")
        end_ts = ts_match.group(2).replace(".", ",")
        timestamp_line = f"{start_ts} --> {end_ts}"
        idx += 1

        text_lines: list[str] = []
        while idx < total and lines[idx].strip() != "":
            raw_line = lines[idx]
            idx += 1

            # Drop ASS vector-drawing blocks ({\p1}...{\p0}) before stripping override tags
            cleaned = _ASS_DRAWING_BLOCK_RE.sub("", raw_line)
            cleaned = _ASS_OVERRIDE_TAG_RE.sub("", cleaned)
            cleaned = _VTT_OR_FONT_TAG_RE.sub("", cleaned)
            cleaned = _ASS_HARD_SPACE_RE.sub(" ", cleaned)
            cleaned = _ASS_HARD_NEWLINE_RE.sub("\n", cleaned)

            for sub_line in cleaned.split("\n"):
                stripped = sub_line.strip()
                if stripped and not _ASS_VECTOR_DRAWING_LINE_RE.match(stripped):
                    text_lines.append(stripped)

        if text_lines:
            cleaned_cues.append((timestamp_line, text_lines))

    if not cleaned_cues:
        return "", 0

    output_blocks: list[str] = []
    for cue_num, (timestamp_line, cue_lines) in enumerate(cleaned_cues, start=1):
        block = "\n".join([str(cue_num), timestamp_line, *cue_lines])
        output_blocks.append(block)

    return "\n\n".join(output_blocks) + "\n", len(cleaned_cues)


def decode_subtitle_bytes_to_utf8_text(raw_bytes: bytes, *, filename: str = "") -> str:
    """Decode raw subtitle file bytes (UTF-8, UTF-8 BOM, UTF-16, CP1252, Latin-1) to str."""
    if not raw_bytes:
        raise SubtitleConversionError(
            f"Subtitle file {filename or '(unnamed)'} is empty."
        )
    if len(raw_bytes) > AppConstants.SUBTITLE_MAX_EXTERNAL_READ_BYTES:
        raise SubtitleConversionError(
            f"Subtitle file {filename or '(unnamed)'} exceeds maximum supported size."
        )

    # Explicit BOM detection first so UTF-16 LE/BE never gets misread as Latin-1
    if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            text = raw_bytes.decode("utf-16")
        except UnicodeDecodeError as exc:
            raise SubtitleConversionError(
                f"Failed to decode UTF-16 subtitle file {filename}: {exc}"
            ) from exc
    elif raw_bytes.startswith(b"\xef\xbb\xbf"):
        try:
            text = raw_bytes.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise SubtitleConversionError(
                f"Failed to decode UTF-8 BOM subtitle file {filename}: {exc}"
            ) from exc
    else:
        decoded: str | None = None
        for encoding in AppConstants.SUBTITLE_FALLBACK_ENCODINGS:
            try:
                decoded = raw_bytes.decode(encoding)
                break
            except UnicodeDecodeError:
                continue
        if decoded is None:
            raise SubtitleConversionError(
                f"Could not decode subtitle file {filename} with supported text encodings."
            )
        text = decoded

    text = text.lstrip("\ufeff")
    if not text.strip():
        raise SubtitleConversionError(
            f"Subtitle file {filename or '(unnamed)'} contains no text content."
        )
    return text


def normalize_external_subtitle_to_utf8_sync(
    source_path: Path,
    temp_dir: Path,
    *,
    temp_stem: str | None = None,
) -> tuple[Path, Path | None]:
    """Ensure external subtitle file is valid UTF-8 (no BOM) before invoking FFmpeg.

    Returns `(path_for_ffmpeg, temp_utf8_copy_to_cleanup)`.
    """
    raw_bytes = source_path.read_bytes()
    needs_rewrite = False
    if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff", b"\xef\xbb\xbf")):
        needs_rewrite = True
    else:
        try:
            decoded_utf8 = raw_bytes.decode("utf-8")
            if not decoded_utf8.strip():
                raise SubtitleConversionError(
                    f"Subtitle file {source_path.name} contains no text content."
                )
        except UnicodeDecodeError:
            needs_rewrite = True

    if not needs_rewrite:
        return source_path, None

    utf8_text = decode_subtitle_bytes_to_utf8_text(
        raw_bytes, filename=source_path.name
    )
    temp_dir.mkdir(parents=True, exist_ok=True)
    safe_stem = temp_stem or source_path.stem
    temp_input = (
        temp_dir
        / f"{safe_stem}{AppConstants.SUBTITLE_TEMP_UTF8_INPUT_SUFFIX}{source_path.suffix.lower()}"
    )
    temp_input.write_text(utf8_text, encoding="utf-8", newline="\n")
    return temp_input, temp_input


def build_external_subtitle_convert_command(
    input_path: Path,
    output_srt_path: Path,
) -> list[str]:
    """Build shell-free FFmpeg argv to convert a standalone `.ass`/`.ssa`/`.vtt` file to `.srt`."""
    return [
        AppConstants.TOOL_FFMPEG,
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-y",
        "-i",
        str(input_path),
        "-map",
        "0:s:0",
        "-c:s",
        "srt",
        "-f",
        "srt",
        str(output_srt_path),
    ]


def build_multi_subtitle_extract_command(
    media_path: Path,
    specs: Sequence[SubtitleExtractSpec],
) -> list[str]:
    """Build a single-pass multi-output FFmpeg argv for 1..N embedded subtitle streams.

    Scanning the media container once avoids repeated multi-gigabyte reads on NAS/4K MKVs.
    """
    if not specs:
        raise ValueError("At least one SubtitleExtractSpec is required")

    argv: list[str] = [
        AppConstants.TOOL_FFMPEG,
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-progress",
        "pipe:1",
        "-stats_period",
        AppConstants.VERIFY_PROGRESS_STATS_PERIOD_SEC,
        "-y",
        "-i",
        str(media_path),
    ]
    for spec in specs:
        argv.extend(
            [
                "-map",
                f"0:s:{spec.subtitle_index}",
                "-c:s",
                "srt",
                "-f",
                "srt",
                str(spec.temp_output_path),
            ]
        )
    return argv


def _sanitize_srt_file_in_place_sync(srt_path: Path, *, label: str) -> int:
    """Read raw FFmpeg `.srt` output, sanitize tags, reject 0-cue output, and save UTF-8."""
    if not srt_path.exists():
        raise SubtitleConversionError(
            f"FFmpeg did not produce subtitle output for {label}"
        )
    raw_text = srt_path.read_text(encoding="utf-8", errors="replace")
    sanitized, cue_count = sanitize_srt_text(raw_text)
    if cue_count <= 0:
        raise SubtitleConversionError(
            f"Subtitle conversion for {label} produced 0 text cues "
            "(track may contain only ASS drawing commands or no dialogue)."
        )
    srt_path.write_text(sanitized, encoding="utf-8", newline="\n")
    return cue_count


async def convert_external_subtitle_to_srt(
    source_path: Path,
    output_srt_path: Path,
    *,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    timeout_sec: float = AppConstants.SUBTITLE_CONVERT_TIMEOUT_SEC,
    on_log: Callable[[str], None] | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> int:
    """Normalize encoding, convert an external `.ass`/`.ssa`/`.vtt` to clean `.srt`, and sanitize."""
    if not is_convertible_external_subtitle(source_path):
        raise SubtitleConversionError(
            f"External subtitle {source_path.name!r} is not a convertible styled subtitle format."
        )

    if check_cancelled is not None:
        check_cancelled()

    temp_utf8_path: Path | None = None
    try:
        ffmpeg_input, temp_utf8_path = await asyncio.to_thread(
            normalize_external_subtitle_to_utf8_sync,
            source_path,
            output_srt_path.parent,
            temp_stem=output_srt_path.stem,
        )
        raw_argv = build_external_subtitle_convert_command(ffmpeg_input, output_srt_path)
        argv = wrap_command_with_io_priority(
            raw_argv,
            use_ionice_idle=use_ionice_idle,
        )
        preexec_fn = build_nice_preexec_fn(nice_increment)
        exec_kwargs: dict[str, Any] = {
            "stdout": asyncio.subprocess.PIPE,
            "stderr": asyncio.subprocess.PIPE,
        }
        if preexec_fn is not None:
            exec_kwargs["preexec_fn"] = preexec_fn
        if on_log is not None:
            on_log(f"Converting external subtitle {source_path.name} → clean .srt")

        try:
            proc = await asyncio.create_subprocess_exec(
                *argv,
                **exec_kwargs,
            )
        except FileNotFoundError as exc:
            raise SubtitleConversionError("ffmpeg executable not found in PATH") from exc

        try:
            _stdout, stderr_bytes = await asyncio.wait_for(
                proc.communicate(), timeout=timeout_sec
            )
        except asyncio.TimeoutError as exc:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
            raise SubtitleConversionError(
                f"Subtitle conversion timed out after {timeout_sec:.0f}s for {source_path.name}"
            ) from exc

        if check_cancelled is not None:
            check_cancelled()

        if proc.returncode != 0:
            err_excerpt = stderr_bytes.decode("utf-8", errors="replace").strip()[:300]
            raise SubtitleConversionError(
                f"FFmpeg failed converting {source_path.name} (exit {proc.returncode}): "
                f"{err_excerpt or 'unknown error'}"
            )

        cue_count = await asyncio.to_thread(
            _sanitize_srt_file_in_place_sync,
            output_srt_path,
            label=source_path.name,
        )
        if on_log is not None:
            on_log(f"Converted {source_path.name} → clean .srt ({cue_count} cues)")
        return cue_count
    except BaseException:
        await asyncio.to_thread(_safe_unlink, output_srt_path)
        raise
    finally:
        if temp_utf8_path is not None:
            await asyncio.to_thread(_safe_unlink, temp_utf8_path)


def parse_mkvextract_progress_line(line: str) -> int | None:
    """Parse `#GUI#progress N%` or `Progress: N%` emitted by `mkvextract --gui-mode`."""
    match = _MKVEXTRACT_PROGRESS_RE.search(line)
    if not match:
        return None
    try:
        pct = int(match.group(1))
    except ValueError:
        return None
    return max(0, min(100, pct))


def can_use_mkvextract_for_subtitles(
    media_path: Path,
    specs: Sequence[SubtitleExtractSpec],
    *,
    binary_available: bool | None = None,
) -> bool:
    """Return True when all requested subtitle tracks can use the fast `mkvextract` path.

    Scoped strictly to `.mkv` containers with `S_TEXT/UTF8`, `S_TEXT/ASS`,
    `S_TEXT/SSA`, or `S_TEXT/WEBVTT` tracks so `mkvextract` can `lseek()` past
    video/audio `SimpleBlock` payloads in a single pass. Non-MKV files (`.mp4`
    `mov_text`) and uncommon codecs (`S_TEXT/USF`) use FFmpeg directly.
    """
    if not specs or media_path.suffix.lower() != AppConstants.EXT_MKV:
        return False
    for spec in specs:
        norm_id = (spec.codec_id or "").strip().lower()
        if norm_id not in AppConstants.SUBTITLE_MKVEXTRACT_EXT_BY_CODEC_ID:
            return False
    has_bin = (
        shutil.which(AppConstants.TOOL_MKVEXTRACT) is not None
        if binary_available is None
        else bool(binary_available)
    )
    return has_bin


def build_mkvextract_tracks_command(
    media_path: Path,
    track_output_pairs: Sequence[tuple[int, Path]],
) -> list[str]:
    """Build canonical MKVToolNix v17+ single-pass `mkvextract tracks` argv."""
    if not track_output_pairs:
        raise ValueError("At least one (track_id, output_path) pair is required")
    argv: list[str] = [
        AppConstants.TOOL_MKVEXTRACT,
        "--gui-mode",
        str(media_path),
        "tracks",
    ]
    for track_id, out_path in track_output_pairs:
        argv.append(f"{track_id}:{out_path}")
    return argv


async def _extract_embedded_subtitles_via_mkvextract(
    media_path: Path,
    specs: Sequence[SubtitleExtractSpec],
    *,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    timeout_sec: float = AppConstants.SUBTITLE_EXPORT_TIMEOUT_SEC,
    on_progress: Callable[[int, str | None], None] | None = None,
    on_log: Callable[[str], None] | None = None,
    on_process_started: Callable[[asyncio.subprocess.Process], None] | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> dict[int, int]:
    """Fast-path `.mkv` extraction via `mkvextract` + lightweight SRT sanitization/conversion."""
    raw_pairs: list[tuple[SubtitleExtractSpec, Path, str]] = []
    for spec in specs:
        norm_id = (spec.codec_id or "").strip().lower()
        raw_ext = AppConstants.SUBTITLE_MKVEXTRACT_EXT_BY_CODEC_ID[norm_id]
        raw_temp_path = (
            spec.temp_output_path.parent
            / f"{spec.temp_output_path.stem}{AppConstants.SUBTITLE_TEMP_RAW_EXTRACT_SUFFIX}{raw_ext}"
        )
        raw_pairs.append((spec, raw_temp_path, raw_ext))

    raw_argv = build_mkvextract_tracks_command(
        media_path,
        [(spec.track_id, raw_path) for spec, raw_path, _ext in raw_pairs],
    )
    argv = wrap_command_with_io_priority(
        raw_argv,
        use_ionice_idle=use_ionice_idle,
    )
    preexec_fn = build_nice_preexec_fn(nice_increment)
    exec_kwargs: dict[str, Any] = {
        "stdout": asyncio.subprocess.PIPE,
        "stderr": asyncio.subprocess.PIPE,
    }
    if preexec_fn is not None:
        exec_kwargs["preexec_fn"] = preexec_fn

    if on_log is not None:
        on_log(
            f"Using fast mkvextract single-pass extraction for {len(specs)} "
            f"subtitle track{'s' if len(specs) != 1 else ''} in {media_path.name}"
        )

    try:
        proc = await asyncio.create_subprocess_exec(*argv, **exec_kwargs)
    except FileNotFoundError as exc:
        raise _MkvExtractFailedError("mkvextract executable not found in PATH") from exc

    if on_process_started is not None:
        on_process_started(proc)

    error_lines: list[str] = []
    last_percent = -1

    async def _drain_stderr() -> None:
        assert proc.stderr is not None
        while True:
            raw = await proc.stderr.readline()
            if not raw:
                break
            line = raw.decode("utf-8", errors="replace").strip()
            if line and len(error_lines) < AppConstants.VERIFY_MAX_ERROR_LINES:
                error_lines.append(line[: AppConstants.VERIFY_STDERR_LINE_MAX_LEN])

    async def _read_stdout() -> None:
        nonlocal last_percent
        assert proc.stdout is not None
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            if check_cancelled is not None:
                check_cancelled()
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            pct = parse_mkvextract_progress_line(line)
            if pct is not None:
                bounded = min(AppConstants.SUBTITLE_EXTRACT_MAX_PRE_DONE_PERCENT, pct)
                if bounded > last_percent:
                    last_percent = bounded
                    if on_progress is not None:
                        on_progress(bounded, None)
            elif line.startswith("#GUI#error") or line.lower().startswith("error:"):
                if len(error_lines) < AppConstants.VERIFY_MAX_ERROR_LINES:
                    error_lines.append(line[: AppConstants.VERIFY_STDERR_LINE_MAX_LEN])

    try:
        try:
            await asyncio.wait_for(
                asyncio.gather(_read_stdout(), _drain_stderr()),
                timeout=timeout_sec,
            )
            returncode = await proc.wait()
        except asyncio.TimeoutError as exc:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
            raise SubtitleConversionError(
                f"mkvextract timed out after {timeout_sec:.0f}s for {media_path.name}"
            ) from exc
        except BaseException:
            await _terminate_process_gracefully(proc)
            raise

        if check_cancelled is not None:
            check_cancelled()

        if returncode != 0:
            excerpt = "; ".join(error_lines[:3]) or f"exit code {returncode}"
            raise _MkvExtractFailedError(f"mkvextract exited with {returncode}: {excerpt}")

        # Verify every expected raw track file exists before post-processing
        for spec, raw_path, _ext in raw_pairs:
            if not raw_path.exists():
                raise _MkvExtractFailedError(
                    f"mkvextract did not produce raw subtitle file for track #{spec.track_id}"
                )

        # Post-process each tiny extracted raw subtitle file into clean UTF-8 .srt
        # Note: SubtitleConversionError here (e.g., 0-cue drawing-only track) is NOT
        # a container-read error and propagates directly without retrying FFmpeg.
        cue_counts: dict[int, int] = {}
        for spec, raw_path, raw_ext in raw_pairs:
            if check_cancelled is not None:
                check_cancelled()
            label = spec.label or f"track #{spec.track_id}"
            if raw_ext == AppConstants.SUBTITLE_EXT_SRT:
                raw_bytes = await asyncio.to_thread(raw_path.read_bytes)
                decoded_text = await asyncio.to_thread(
                    decode_subtitle_bytes_to_utf8_text,
                    raw_bytes,
                    filename=label,
                )
                sanitized, cue_count = await asyncio.to_thread(
                    sanitize_srt_text, decoded_text
                )
                if cue_count <= 0:
                    raise SubtitleConversionError(
                        f"Subtitle conversion for {label} produced 0 text cues "
                        "(track may contain only drawing commands or no dialogue)."
                    )
                await asyncio.to_thread(
                    spec.temp_output_path.write_text,
                    sanitized,
                    encoding="utf-8",
                    newline="\n",
                )
                cue_counts[spec.track_id] = cue_count
                if on_log is not None:
                    on_log(f"Extracted {label} → clean .srt ({cue_count} cues)")
            else:
                cue_count = await convert_external_subtitle_to_srt(
                    raw_path,
                    spec.temp_output_path,
                    nice_increment=nice_increment,
                    use_ionice_idle=use_ionice_idle,
                    on_log=on_log,
                    check_cancelled=check_cancelled,
                )
                cue_counts[spec.track_id] = cue_count

        if on_progress is not None:
            on_progress(100, None)
        return cue_counts
    except BaseException:
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        raise
    finally:
        for _spec, raw_path, _ext in raw_pairs:
            await asyncio.to_thread(_safe_unlink, raw_path)


async def _extract_embedded_subtitles_via_ffmpeg(
    media_path: Path,
    specs: Sequence[SubtitleExtractSpec],
    *,
    duration_us: int = 0,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    timeout_sec: float = AppConstants.SUBTITLE_EXPORT_TIMEOUT_SEC,
    on_progress: Callable[[int, str | None], None] | None = None,
    on_log: Callable[[str], None] | None = None,
    on_process_started: Callable[[asyncio.subprocess.Process], None] | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> dict[int, int]:
    """Extract and sanitize 1..N embedded subtitle tracks in a single FFmpeg pass."""
    raw_argv = build_multi_subtitle_extract_command(media_path, specs)
    argv = wrap_command_with_io_priority(
        raw_argv,
        use_ionice_idle=use_ionice_idle,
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
            *argv,
            **exec_kwargs,
        )
    except FileNotFoundError as exc:
        raise SubtitleConversionError("ffmpeg executable not found in PATH") from exc

    if on_process_started is not None:
        on_process_started(proc)

    stderr_lines: list[str] = []
    last_percent = -1
    current_speed: str | None = None

    async def _drain_stderr() -> None:
        assert proc.stderr is not None
        while True:
            raw = await proc.stderr.readline()
            if not raw:
                break
            line = raw.decode("utf-8", errors="replace").strip()
            if line and len(stderr_lines) < AppConstants.VERIFY_MAX_ERROR_LINES:
                stderr_lines.append(line[: AppConstants.VERIFY_STDERR_LINE_MAX_LEN])

    async def _read_progress() -> None:
        nonlocal last_percent, current_speed
        assert proc.stdout is not None
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            if check_cancelled is not None:
                check_cancelled()
            line = raw.decode("utf-8", errors="replace").strip()
            if line == "progress=end":
                if on_progress is not None:
                    on_progress(100, current_speed)
                continue
            parsed = parse_ffmpeg_progress_kv(line, duration_us)
            if parsed is None:
                continue
            key, val = parsed
            if key == "speed":
                current_speed = str(val)
            elif key == "percent":
                pct = int(val)
                if pct > last_percent:
                    last_percent = pct
                    if on_progress is not None:
                        on_progress(pct, current_speed)

    try:
        await asyncio.wait_for(
            asyncio.gather(_read_progress(), _drain_stderr()),
            timeout=timeout_sec,
        )
        returncode = await proc.wait()
    except asyncio.TimeoutError as exc:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        await proc.wait()
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        raise SubtitleConversionError(
            f"Subtitle extraction timed out after {timeout_sec:.0f}s for {media_path.name}"
        ) from exc
    except BaseException:
        await _terminate_process_gracefully(proc)
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        raise

    if check_cancelled is not None:
        try:
            check_cancelled()
        except BaseException:
            for spec in specs:
                await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
            raise

    if returncode != 0:
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        excerpt = "; ".join(stderr_lines[:3]) or "unknown FFmpeg error"
        raise SubtitleConversionError(
            f"FFmpeg subtitle extraction failed for {media_path.name} "
            f"(exit {returncode}): {excerpt}"
        )

    cue_counts: dict[int, int] = {}
    try:
        for spec in specs:
            label = spec.label or f"track #{spec.track_id}"
            cue_count = await asyncio.to_thread(
                _sanitize_srt_file_in_place_sync,
                spec.temp_output_path,
                label=label,
            )
            cue_counts[spec.track_id] = cue_count
            if on_log is not None:
                on_log(f"Extracted {label} → clean .srt ({cue_count} cues)")
    except BaseException:
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        raise

    return cue_counts


async def extract_embedded_subtitles_to_srt(
    media_path: Path,
    specs: Sequence[SubtitleExtractSpec],
    *,
    duration_us: int = 0,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    timeout_sec: float = AppConstants.SUBTITLE_EXPORT_TIMEOUT_SEC,
    on_progress: Callable[[int, str | None], None] | None = None,
    on_log: Callable[[str], None] | None = None,
    on_process_started: Callable[[asyncio.subprocess.Process], None] | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> dict[int, int]:
    """Extract and sanitize 1..N embedded subtitle tracks in a single pass.

    Uses the fast `mkvextract` path (`lseek()` past video/audio payloads) for `.mkv`
    files whose tracks are standard text codecs (`S_TEXT/UTF8`, `ASS`, `SSA`,
    `WEBVTT`), automatically falling back to single-pass FFmpeg if `mkvextract`
    fails or is unavailable, and using FFmpeg directly for `.mp4` (`mov_text`).
    """
    if not specs:
        return {}
    if check_cancelled is not None:
        check_cancelled()

    if can_use_mkvextract_for_subtitles(media_path, specs):
        try:
            return await _extract_embedded_subtitles_via_mkvextract(
                media_path,
                specs,
                nice_increment=nice_increment,
                use_ionice_idle=use_ionice_idle,
                timeout_sec=timeout_sec,
                on_progress=on_progress,
                on_log=on_log,
                on_process_started=on_process_started,
                check_cancelled=check_cancelled,
            )
        except _MkvExtractFailedError as exc:
            logger.warning(
                "mkvextract subtitle fast-path failed for %s (%s); falling back to FFmpeg",
                media_path.name,
                exc,
            )
            if on_log is not None:
                on_log(
                    f"mkvextract fast-path failed ({exc}); falling back to single-pass FFmpeg extraction."
                )
            if on_progress is not None:
                on_progress(0, None)

    return await _extract_embedded_subtitles_via_ffmpeg(
        media_path,
        specs,
        duration_us=duration_us,
        nice_increment=nice_increment,
        use_ionice_idle=use_ionice_idle,
        timeout_sec=timeout_sec,
        on_progress=on_progress,
        on_log=on_log,
        on_process_started=on_process_started,
        check_cancelled=check_cancelled,
    )


def find_conflicting_media_replace_job(
    job_repo: JobRepository,
    rel_filepath: str,
    *,
    exclude_job_id: str | None = None,
) -> dict[str, Any] | None:
    """Return an active `media`-lane `replace` job for `rel_filepath`, if any.

    Guardrail #2: prevents `io`-lane `export_subtitles` from racing against a
    concurrent `media`-lane job that will atomically replace or delete the source file.
    """
    candidates = [*job_repo.list_active(), *job_repo.list_queued()]
    for row in candidates:
        if exclude_job_id and str(row["id"]) == exclude_job_id:
            continue
        if str(row["filepath"]) != rel_filepath:
            continue
        if str(row.get("lane") or AppConstants.JOB_LANE_MEDIA) != AppConstants.JOB_LANE_MEDIA:
            continue
        try:
            cfg = json.loads(str(row.get("config_json") or "{}"))
        except json.JSONDecodeError:
            cfg = {}
        operation = str(cfg.get("operation") or AppConstants.JOB_OP_REMUX)
        output_mode = str(cfg.get("output_mode") or AppConstants.OUTPUT_MODE_REPLACE)
        delete_original = bool(cfg.get("delete_original", False))
        if operation == AppConstants.JOB_OP_REMUX and (
            output_mode == AppConstants.OUTPUT_MODE_REPLACE or delete_original
        ):
            return row
    return None


def resolve_exportable_subtitle_tracks(
    raw_json_str: str,
    track_ids: Sequence[int],
) -> list[ParsedTrackInfo]:
    """Validate and return probed text subtitle tracks matching `track_ids` in order."""
    from app.services.probe_parser import parse_mkvmerge_json

    try:
        parsed_raw = json.loads(raw_json_str) if raw_json_str else {}
    except json.JSONDecodeError:
        parsed_raw = {}
    probe = parse_mkvmerge_json(parsed_raw if isinstance(parsed_raw, dict) else {})
    tracks_by_id = {track.id: track for track in probe.tracks}

    resolved: list[ParsedTrackInfo] = []
    for tid in track_ids:
        track = tracks_by_id.get(tid)
        if track is None:
            raise SubtitleConversionError(f"Subtitle track #{tid} was not found in file")
        if track.type != "subtitles":
            raise SubtitleConversionError(
                f"Track #{tid} is a {track.type} track, not a subtitle track"
            )
        if track.subtitle_index is None:
            raise SubtitleConversionError(
                f"Subtitle track #{tid} does not have a valid stream index"
            )
        if not is_text_subtitle_kind(track.subtitle_format_kind):
            raise SubtitleConversionError(
                f"Track #{tid} ({track.codec}) is a bitmap/image subtitle and requires OCR; "
                "cannot export to .srt"
            )
        resolved.append(track)
    return resolved


def _place_sidecar_without_overwrite_sync(
    temp_path: Path,
    media_path: Path,
    *,
    language: str | None,
    language_ietf: str | None,
    forced: bool,
    hearing_impaired: bool,
) -> Path:
    """Atomically place sidecar `.srt` without ever overwriting an existing file.

    Uses `os.link` + `unlink` so concurrent writers (e.g., Bazarr or user edits
    during a long NAS scan) trigger a safe auto-increment retry rather than data loss.
    """
    tried: set[Path] = set()
    for _ in range(AppConstants.SUBTITLE_MAX_COLLISIONS + 1):
        target = build_sidecar_srt_path(
            media_path,
            language=language,
            language_ietf=language_ietf,
            forced=forced,
            hearing_impaired=hearing_impaired,
            reserved_paths=tried,
        )
        tried.add(target)
        try:
            os.link(temp_path, target)
            temp_path.unlink(missing_ok=True)
            return target
        except FileExistsError:
            continue
        except OSError as exc:
            if exc.errno not in (errno.EPERM, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EXDEV):
                raise
            if target.exists():
                continue
            os.replace(temp_path, target)
            return target

    raise SubtitleConversionError(
        f"Too many colliding sidecar subtitle files for {media_path.name}"
    )


async def execute_subtitle_export(
    source_path: Path,
    *,
    rel_filepath: str,
    track_ids: Sequence[int],
    storage_root: Path,
    media_repo: MediaFileRepository,
    job_repo: JobRepository,
    job_id: str,
    folder_cache: FolderReconcileCache | None = None,
    library_broker: LibraryEventBroker | None = None,
    duration_us: int = 0,
    nice_increment: int = 0,
    use_ionice_idle: bool = False,
    on_stage: Callable[[str, str], None] | None = None,
    on_progress: Callable[[int, str | None], None] | None = None,
    on_log: Callable[[str], None] | None = None,
    on_process_started: Callable[[asyncio.subprocess.Process], None] | None = None,
    check_cancelled: Callable[[], None] | None = None,
) -> SubtitleExportResult:
    """Export 1..N embedded text subtitle tracks to sidecar `.srt` files in one FFmpeg pass."""
    if not source_path.exists():
        raise SubtitleConversionError(f"Source file not found on disk: {source_path.name}")

    # Guardrail #2 (TOCTOU check): abort if a conflicting replace job became active
    conflict = await asyncio.to_thread(
        find_conflicting_media_replace_job,
        job_repo,
        rel_filepath,
        exclude_job_id=job_id,
    )
    if conflict is not None:
        raise SubtitleConflictError(
            f"Cannot export subtitles for {source_path.name}: conflicting replace job "
            f"{conflict['id']} is active on the media lane."
        )

    media_row = await asyncio.to_thread(media_repo.get_by_filepath, rel_filepath)
    if media_row is None:
        raise SubtitleConversionError(f"Media row not found for {rel_filepath}")

    tracks = resolve_exportable_subtitle_tracks(
        str(media_row.get("raw_json") or "{}"),
        track_ids,
    )

    if on_stage is not None:
        count = len(tracks)
        label = (
            f"Exporting {count} subtitle track{'s' if count != 1 else ''} to .srt"
        )
        on_stage(AppConstants.JOB_STAGE_SUBTITLE_EXPORT, label)

    reserved_targets: set[Path] = set()
    specs: list[SubtitleExtractSpec] = []
    target_map: dict[int, Path] = {}

    for track in tracks:
        target_path = await asyncio.to_thread(
            build_sidecar_srt_path,
            source_path,
            language=track.language,
            language_ietf=track.language_ietf,
            forced=track.forced_track,
            hearing_impaired=track.flag_hearing_impaired,
            reserved_paths=reserved_targets,
        )
        reserved_targets.add(target_path)
        temp_path = (
            source_path.parent
            / f"{target_path.stem}.{track.id}{AppConstants.SUBTITLE_TEMP_SUFFIX}"
        )
        target_map[track.id] = target_path
        specs.append(
            SubtitleExtractSpec(
                track_id=track.id,
                subtitle_index=int(track.subtitle_index or 0),
                temp_output_path=temp_path,
                label=f"Track #{track.id} ({target_path.name})",
                codec_id=track.codec_id,
            )
        )

    if on_log is not None:
        names = ", ".join(target_map[t.id].name for t in tracks)
        on_log(
            f"Starting single-pass subtitle export for {source_path.name} → {names}"
        )

    try:
        await extract_embedded_subtitles_to_srt(
            source_path,
            specs,
            duration_us=duration_us,
            nice_increment=nice_increment,
            use_ionice_idle=use_ionice_idle,
            on_progress=on_progress,
            on_log=on_log,
            on_process_started=on_process_started,
            check_cancelled=check_cancelled,
        )

        # Final TOCTOU check before atomic sidecar placement
        if check_cancelled is not None:
            check_cancelled()

        exported_rel_paths: list[str] = []
        tracks_by_id = {t.id: t for t in tracks}
        for spec in specs:
            tr = tracks_by_id[spec.track_id]
            final_path = await asyncio.to_thread(
                _place_sidecar_without_overwrite_sync,
                spec.temp_output_path,
                source_path,
                language=tr.language,
                language_ietf=tr.language_ietf,
                forced=tr.forced_track,
                hearing_impaired=tr.flag_hearing_impaired,
            )
            rel_out = (
                final_path.resolve(strict=False)
                .relative_to(storage_root.resolve(strict=False))
                .as_posix()
            )
            exported_rel_paths.append(rel_out)
            if on_log is not None:
                on_log(f"Saved sidecar subtitle: {final_path.name}")
    except BaseException:
        for spec in specs:
            await asyncio.to_thread(_safe_unlink, spec.temp_output_path)
        raise

    if folder_cache is not None:
        folder_cache.invalidate_for_filepath(rel_filepath)
    if library_broker is not None and exported_rel_paths:
        library_broker.record_change(
            action=AppConstants.LIBRARY_EVENT_ACTION_METADATA,
            filepath=exported_rel_paths[0],
            file_id=None,
        )

    return SubtitleExportResult(
        output_rel_filepath=exported_rel_paths[0] if exported_rel_paths else None,
        exported_rel_filepaths=exported_rel_paths,
        warnings=[],
    )


def discover_sidecar_subtitles_sync(
    media_path: Path,
    storage_root: Path,
) -> list[dict[str, Any]]:
    """Scan `media_path.parent` for sidecar subtitle files matching `media_path.stem`.

    Matches Jellyfin/Plex naming (`<stem>.<ext>` or `<stem>.<tags>.<ext>`) for
    allowlisted subtitle extensions (`.srt`, `.ass`, `.ssa`, `.vtt`, `.sup`),
    strictly ignoring hidden dotfiles and `.mkvforge.` temp files.
    """
    parent_dir = media_path.parent
    if not parent_dir.is_dir():
        return []

    resolved_root = storage_root.resolve(strict=False)
    media_stem_lower = media_path.stem.lower()
    prefix_dot = f"{media_stem_lower}."
    results: list[dict[str, Any]] = []

    try:
        with os.scandir(parent_dir) as entries:
            for entry in entries:
                name = entry.name
                lower_name = name.lower()
                if (
                    not name
                    or name.startswith(".")
                    or lower_name.startswith(AppConstants.MACOS_APPLEDOUBLE_PREFIX)
                    or AppConstants.TEMP_MARKER in lower_name
                ):
                    continue
                entry_path = Path(entry.path)
                ext = entry_path.suffix.lower()
                if ext not in AppConstants.EXTERNAL_SUBTITLE_EXTENSIONS:
                    continue
                stem_lower = entry_path.stem.lower()
                if stem_lower != media_stem_lower and not stem_lower.startswith(prefix_dot):
                    continue
                try:
                    if not entry.is_file(follow_symlinks=True):
                        continue
                    resolved = entry_path.resolve(strict=False)
                    if not resolved.is_relative_to(resolved_root):
                        continue
                    st = entry.stat(follow_symlinks=True)
                    rel_path = resolved.relative_to(resolved_root).as_posix()
                except OSError:
                    continue

                # Parse optional Jellyfin/Plex dot-separated tags after `<stem>.`
                lang_hint: str | None = None
                forced = False
                hearing_impaired = False
                if stem_lower.startswith(prefix_dot):
                    raw_tags = entry_path.stem[len(media_path.stem) + 1 :].split(".")
                    for raw_tag in raw_tags:
                        t_low = raw_tag.strip().lower()
                        if not t_low or t_low.isdigit():
                            continue
                        if t_low == "forced":
                            forced = True
                        elif t_low in ("sdh", "cc") or (
                            t_low == "hi" and lang_hint is not None
                        ):
                            hearing_impaired = True
                        elif lang_hint is None and _SAFE_LANG_TAG_RE.match(t_low):
                            lang_hint = raw_tag.strip()

                results.append(
                    {
                        "name": name,
                        "filepath": rel_path,
                        "ext": ext,
                        "size_bytes": int(st.st_size),
                        "language_hint": lang_hint,
                        "forced": forced,
                        "hearing_impaired": hearing_impaired,
                    }
                )
    except OSError:
        return []

    results.sort(key=lambda item: str(item["name"]).lower())
    return results
