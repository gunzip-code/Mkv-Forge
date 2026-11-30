"""Pure parser for `ffprobe` stream, format, and frame side-data JSON payloads.

Single responsibility: translate raw `ffprobe -show_format -show_streams` and
optional 1-frame `side_data_list` JSON into a compact, versioned `ffprobe_deep`
dictionary that captures Dolby Vision profiles, HDR10+, Dolby Atmos / DTS:X,
H.264/HEVC/AV1 profile & level, bit depth, chroma subsampling, and VFR signals.
"""

from __future__ import annotations

import math
import re
from typing import Any

from app.config import AppConstants

_PIX_FMT_DEPTH_RE = re.compile(r"p(10|12|14|16)(?:le|be)?$", re.IGNORECASE)
_CHROMA_PATTERNS: tuple[tuple[str, str], ...] = (
    ("420", "4:2:0"),
    ("p010", "4:2:0"),
    ("p012", "4:2:0"),
    ("p016", "4:2:0"),
    ("nv12", "4:2:0"),
    ("nv21", "4:2:0"),
    ("422", "4:2:2"),
    ("444", "4:4:4"),
    ("gbr", "RGB"),
    ("rgb", "RGB"),
    ("bgr", "RGB"),
)
_PQ_TRANSFER_MARKERS: frozenset[str] = frozenset({"smpte2084", "pq"})
_HDR10_PLUS_MARKERS: tuple[str, ...] = ("2094-40", "hdr10+")
_DV_SIDE_DATA_MARKERS: tuple[str, ...] = ("dovi", "dolby vision")
_ATTACHED_PIC_CODECS: frozenset[str] = frozenset({"mjpeg", "png", "bmp", "webp", "gif"})


def _safe_int(value: Any) -> int | None:
    """Coerce numeric JSON values to int, returning None for booleans or invalid input."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _clean_str(value: Any) -> str | None:
    """Return a stripped non-empty string or None."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text if text else None


def parse_rational_fps(value: Any) -> float | None:
    """Parse an FFprobe rational framerate string such as `'24000/1001'` into float fps."""
    raw = _clean_str(value)
    if not raw:
        return None
    if "/" in raw:
        num_str, den_str = raw.split("/", 1)
        try:
            num = float(num_str)
            den = float(den_str)
        except ValueError:
            return None
        if not math.isfinite(num) or not math.isfinite(den) or den <= 0.0 or num <= 0.0:
            return None
        return num / den
    try:
        parsed = float(raw)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) and parsed > 0.0 else None


def _is_standard_cfr(fps: float) -> bool:
    """Return True if `fps` matches a well-known constant broadcast/cinema frame rate."""
    for target in AppConstants.FFPROBE_STANDARD_CFR_RATES:
        if abs(fps - target) / target <= AppConstants.FFPROBE_STANDARD_CFR_TOLERANCE:
            return True
    return False


def detect_is_vfr(r_frame_rate: Any, avg_frame_rate: Any) -> bool:
    """Detect variable frame rate from FFprobe `r_frame_rate` vs `avg_frame_rate`.

    Guards against the classic Matroska timebase quirk where `r_frame_rate` is
    `1000/1` while `avg_frame_rate` is a standard cinema/broadcast CFR rate.
    """
    r_fps = parse_rational_fps(r_frame_rate)
    avg_fps = parse_rational_fps(avg_frame_rate)
    if r_fps is None or avg_fps is None:
        return False

    if r_fps > AppConstants.FFPROBE_VFR_MAX_SANE_NOMINAL_FPS:
        return not _is_standard_cfr(avg_fps)

    ceiling = max(r_fps, avg_fps)
    divergence = abs(r_fps - avg_fps) / ceiling
    return divergence > AppConstants.FFPROBE_VFR_RATIO_THRESHOLD


def format_video_level(codec_name: str | None, raw_level: Any) -> str | None:
    """Format FFprobe numeric codec level into human-readable `'L5.1'` / `'L4.1'` text."""
    level = _safe_int(raw_level)
    if level is None or level <= 0:
        return None
    codec = (codec_name or "").strip().lower()
    if codec in ("hevc", "h265"):
        major = level // AppConstants.FFPROBE_HEVC_LEVEL_DIVISOR
        minor = (
            level % AppConstants.FFPROBE_HEVC_LEVEL_DIVISOR
        ) // AppConstants.FFPROBE_HEVC_LEVEL_SUBDIVISOR
        if major <= 0:
            return None
        return f"L{major}.{minor}"
    if codec in ("h264", "avc"):
        major = level // AppConstants.FFPROBE_AVC_LEVEL_DIVISOR
        minor = level % AppConstants.FFPROBE_AVC_LEVEL_DIVISOR
        if major <= 0:
            return None
        return f"L{major}.{minor}"
    if codec == "av1":
        if level > AppConstants.FFPROBE_AV1_MAX_LEVEL_IDX:
            return None
        major = AppConstants.FFPROBE_AV1_LEVEL_BASE_MAJOR + (
            level >> AppConstants.FFPROBE_AV1_LEVEL_SHIFT
        )
        minor = level & AppConstants.FFPROBE_AV1_LEVEL_MINOR_MASK
        return f"L{major}.{minor}"
    return None


def parse_pix_fmt_info(
    pix_fmt: str | None,
    bits_per_raw_sample: Any = None,
) -> tuple[int | None, str | None]:
    """Infer `(bit_depth, chroma_subsampling)` from FFprobe `pix_fmt` and sample bits."""
    raw_bits = _safe_int(bits_per_raw_sample)
    bit_depth: int | None = raw_bits if raw_bits is not None and raw_bits > 0 else None
    chroma: str | None = None

    cleaned = _clean_str(pix_fmt)
    if cleaned:
        lower = cleaned.lower()
        for token, label in _CHROMA_PATTERNS:
            if token in lower:
                chroma = label
                break

        if bit_depth is None:
            depth_match = _PIX_FMT_DEPTH_RE.search(lower)
            if depth_match:
                bit_depth = int(depth_match.group(1))
            elif lower.startswith("p010"):
                bit_depth = 10
            elif lower.startswith("p012"):
                bit_depth = 12
            elif lower.startswith("p016"):
                bit_depth = 16
            elif lower in (
                "yuv420p",
                "yuvj420p",
                "yuv422p",
                "yuvj422p",
                "yuv444p",
                "yuvj444p",
                "nv12",
                "nv21",
                "gbrp",
                "rgb24",
                "bgr24",
            ):
                bit_depth = 8

    return bit_depth, chroma


def format_dv_label(
    dv_profile: int | None,
    dv_compat_id: int | None = None,
) -> str | None:
    """Build a compact Dolby Vision profile label such as `'P5'`, `'P7'`, or `'P8.1'`."""
    if dv_profile is None or dv_profile < 0:
        return None
    if (
        dv_profile == AppConstants.DV_PROFILE_CROSS_COMPATIBLE
        and dv_compat_id in AppConstants.DV_SUBPROFILE_COMPAT_IDS
    ):
        return f"P{dv_profile}.{dv_compat_id}"
    return f"P{dv_profile}"


def format_dv_detail_label(
    dv_profile: int | None,
    dv_compat_id: int | None = None,
    dv_el_present: bool = False,
) -> str | None:
    """Build a descriptive Dolby Vision label for the File Info modal."""
    compact = format_dv_label(dv_profile, dv_compat_id)
    if not compact:
        return None
    profile_text = f"Dolby Vision Profile {compact[1:]}"
    if dv_profile == AppConstants.DV_PROFILE_NO_FALLBACK:
        return f"{profile_text} (No HDR10 fallback)"
    if dv_profile == AppConstants.DV_PROFILE_BLURAY_DUAL_LAYER:
        suffix = "Dual-layer EL" if dv_el_present else "Blu-ray"
        return f"{profile_text} ({suffix})"
    if dv_compat_id is not None and dv_compat_id in AppConstants.DV_COMPAT_LABELS:
        compat_name = AppConstants.DV_COMPAT_LABELS[dv_compat_id]
        return f"{profile_text} ({compat_name} compatible)"
    return profile_text


def _extract_side_data_signals(
    side_data_entries: list[dict[str, Any]],
) -> tuple[int | None, int | None, bool, bool]:
    """Scan FFprobe `side_data_list` entries for Dolby Vision & HDR10+ metadata.

    Returns `(dv_profile, dv_compat_id, dv_el_present, hdr10_plus)`.
    """
    dv_profile: int | None = None
    dv_compat_id: int | None = None
    dv_el_present = False
    hdr10_plus = False

    for entry in side_data_entries:
        if not isinstance(entry, dict):
            continue
        sd_type = str(entry.get("side_data_type") or "").strip().lower()

        if any(marker in sd_type for marker in _HDR10_PLUS_MARKERS):
            hdr10_plus = True

        if (
            any(marker in sd_type for marker in _DV_SIDE_DATA_MARKERS)
            or entry.get("dv_profile") is not None
        ):
            parsed_prof = _safe_int(entry.get("dv_profile"))
            if parsed_prof is not None:
                dv_profile = parsed_prof
            parsed_compat = _safe_int(entry.get("dv_bl_signal_compatibility_id"))
            if parsed_compat is not None:
                dv_compat_id = parsed_compat
            el_flag = _safe_int(entry.get("el_present_flag"))
            if el_flag is not None and el_flag > 0:
                dv_el_present = True

    return dv_profile, dv_compat_id, dv_el_present, hdr10_plus


def detect_object_audio(
    profile: str | None,
    side_data_entries: list[dict[str, Any]] | None = None,
) -> str | None:
    """Detect Dolby Atmos or DTS:X strictly from FFprobe audio bitstream metadata."""
    prof_lower = (profile or "").strip().lower()
    if "atmos" in prof_lower:
        return AppConstants.OBJECT_AUDIO_ATMOS
    if "dts:x" in prof_lower or "dts-x" in prof_lower:
        return AppConstants.OBJECT_AUDIO_DTS_X

    if side_data_entries:
        for entry in side_data_entries:
            if not isinstance(entry, dict):
                continue
            sd_type = str(entry.get("side_data_type") or "").strip().lower()
            if "atmos" in sd_type:
                return AppConstants.OBJECT_AUDIO_ATMOS
            if "dts:x" in sd_type:
                return AppConstants.OBJECT_AUDIO_DTS_X

    return None


def _is_attached_picture_stream(stream: dict[str, Any]) -> bool:
    """Return True if an FFprobe video stream is actually embedded cover art."""
    disposition = stream.get("disposition")
    if isinstance(disposition, dict) and _safe_int(disposition.get("attached_pic")) == 1:
        return True
    codec = (str(stream.get("codec_name") or "")).strip().lower()
    if codec in _ATTACHED_PIC_CODECS:
        r_fps = parse_rational_fps(stream.get("r_frame_rate"))
        avg_fps = parse_rational_fps(stream.get("avg_frame_rate"))
        if avg_fps is None and (r_fps is None or r_fps >= AppConstants.FFPROBE_VFR_MAX_SANE_NOMINAL_FPS):
            return True
    return False


def _extract_first_frame_side_data(
    frame_data: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Collect `side_data_list` dictionaries from FFprobe `-show_frames` JSON."""
    if not isinstance(frame_data, dict):
        return []
    frames = frame_data.get("frames")
    if not isinstance(frames, list):
        return []
    collected: list[dict[str, Any]] = []
    for frame in frames:
        if not isinstance(frame, dict):
            continue
        sd_list = frame.get("side_data_list")
        if isinstance(sd_list, list):
            collected.extend(entry for entry in sd_list if isinstance(entry, dict))
    return collected


def _extract_container_tags(stream_data: dict[str, Any]) -> dict[str, str]:
    """Extract stripped container `format.tags` key-value pairs from FFprobe output."""
    fmt = stream_data.get("format")
    if not isinstance(fmt, dict):
        return {}
    raw_tags = fmt.get("tags")
    if not isinstance(raw_tags, dict):
        return {}
    return {
        str(k).strip(): str(v).strip()
        for k, v in raw_tags.items()
        if str(k).strip() and v is not None and str(v).strip()
    }


def find_primary_pq_video_stream_index(stream_data: dict[str, Any]) -> int | None:
    """Return FFprobe's absolute stream index for the primary video stream if it uses PQ.

    Skips embedded cover-art streams (`attached_pic == 1`) so Step 2 frame probing
    targets the actual video stream even when cover art precedes video in the container.
    Returns `None` for SDR, HLG, or missing video streams.
    """
    streams = stream_data.get("streams")
    if not isinstance(streams, list):
        return None
    for pos, stream in enumerate(streams):
        if not isinstance(stream, dict):
            continue
        if str(stream.get("codec_type") or "").strip().lower() != "video":
            continue
        if _is_attached_picture_stream(stream):
            continue
        transfer = str(stream.get("color_transfer") or "").strip().lower()
        if transfer in _PQ_TRANSFER_MARKERS:
            stream_idx = _safe_int(stream.get("index"))
            return stream_idx if stream_idx is not None and stream_idx >= 0 else pos
        return None
    return None


def is_stream_pq_candidate(stream_data: dict[str, Any]) -> bool:
    """Return True if the primary video stream uses PQ (SMPTE 2084) transfer."""
    return find_primary_pq_video_stream_index(stream_data) is not None


def parse_ffprobe_deep_payload(
    stream_data: dict[str, Any],
    *,
    frame_data: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Parse raw `ffprobe` stream/format/frame JSON into a compact cached dict."""
    streams = stream_data.get("streams")
    if not isinstance(streams, list):
        streams = []

    frame_side_data = _extract_first_frame_side_data(frame_data)
    video_entries: list[dict[str, Any]] = []
    audio_entries: list[dict[str, Any]] = []
    video_idx = 0
    audio_idx = 0

    for stream in streams:
        if not isinstance(stream, dict):
            continue
        codec_type = str(stream.get("codec_type") or "").strip().lower()

        if codec_type == "video":
            if _is_attached_picture_stream(stream):
                continue

            raw_sd = stream.get("side_data_list")
            sd_list = [e for e in raw_sd if isinstance(e, dict)] if isinstance(raw_sd, list) else []
            # Merge 1-frame side data into primary video track (video_idx == 0)
            combined_sd = [*sd_list, *frame_side_data] if video_idx == 0 else sd_list
            dv_profile, dv_compat_id, dv_el_present, hdr10_plus = _extract_side_data_signals(
                combined_sd
            )

            codec_name = _clean_str(stream.get("codec_name"))
            profile = _clean_str(stream.get("profile"))
            level_label = format_video_level(codec_name, stream.get("level"))
            pix_fmt = _clean_str(stream.get("pix_fmt"))
            bit_depth, chroma = parse_pix_fmt_info(
                pix_fmt, stream.get("bits_per_raw_sample")
            )
            r_rate = _clean_str(stream.get("r_frame_rate"))
            avg_rate = _clean_str(stream.get("avg_frame_rate"))
            is_vfr = detect_is_vfr(r_rate, avg_rate)
            color_transfer = _clean_str(stream.get("color_transfer"))
            color_primaries = _clean_str(stream.get("color_primaries"))
            color_space = _clean_str(stream.get("color_space"))

            video_entries.append(
                {
                    "video_index": video_idx,
                    "codec_name": codec_name,
                    "profile": profile,
                    "level_label": level_label,
                    "pix_fmt": pix_fmt,
                    "bit_depth": bit_depth,
                    "chroma_subsampling": chroma,
                    "r_frame_rate": r_rate,
                    "avg_frame_rate": avg_rate,
                    "is_vfr": is_vfr,
                    "dv_profile": dv_profile,
                    "dv_compat_id": dv_compat_id,
                    "dv_el_present": dv_el_present,
                    "dv_label": format_dv_label(dv_profile, dv_compat_id),
                    "hdr10_plus": hdr10_plus,
                    "color_transfer": color_transfer,
                    "color_primaries": color_primaries,
                    "color_space": color_space,
                    "is_pq": (color_transfer or "").lower() in _PQ_TRANSFER_MARKERS,
                }
            )
            video_idx += 1

        elif codec_type == "audio":
            raw_sd = stream.get("side_data_list")
            sd_list = [e for e in raw_sd if isinstance(e, dict)] if isinstance(raw_sd, list) else []
            profile = _clean_str(stream.get("profile"))
            object_audio = detect_object_audio(profile, sd_list)
            raw_bitrate = _safe_int(stream.get("bit_rate"))
            raw_bits = _safe_int(stream.get("bits_per_raw_sample"))

            audio_entries.append(
                {
                    "audio_index": audio_idx,
                    "codec_name": _clean_str(stream.get("codec_name")),
                    "profile": profile,
                    "object_audio": object_audio,
                    "bit_rate": raw_bitrate if raw_bitrate and raw_bitrate > 0 else None,
                    "bits_per_raw_sample": raw_bits if raw_bits and raw_bits > 0 else None,
                    "channel_layout": _clean_str(stream.get("channel_layout")),
                }
            )
            audio_idx += 1

    return {
        "version": AppConstants.FFPROBE_DEEP_SCHEMA_VERSION,
        "container_tags": _extract_container_tags(stream_data),
        "video": video_entries,
        "audio": audio_entries,
    }


def has_current_ffprobe_deep(payload: dict[str, Any] | None) -> bool:
    """Return True if a cached `raw_json` dict already holds current `ffprobe_deep` data."""
    if not isinstance(payload, dict):
        return False
    deep = payload.get(AppConstants.FFPROBE_DEEP_PAYLOAD_KEY)
    if not isinstance(deep, dict):
        return False
    return _safe_int(deep.get("version")) == AppConstants.FFPROBE_DEEP_SCHEMA_VERSION


def extract_deep_video_entry(
    payload: dict[str, Any] | None,
    video_index: int,
) -> dict[str, Any] | None:
    """Look up the correlated `ffprobe_deep.video` entry by 0-based `video_index`."""
    if not isinstance(payload, dict) or video_index < 0:
        return None
    deep = payload.get(AppConstants.FFPROBE_DEEP_PAYLOAD_KEY)
    if not isinstance(deep, dict):
        return None
    videos = deep.get("video")
    if not isinstance(videos, list):
        return None
    for entry in videos:
        if isinstance(entry, dict) and _safe_int(entry.get("video_index")) == video_index:
            return entry
    return None


def extract_deep_audio_entry(
    payload: dict[str, Any] | None,
    audio_index: int,
) -> dict[str, Any] | None:
    """Look up the correlated `ffprobe_deep.audio` entry by 0-based `audio_index`."""
    if not isinstance(payload, dict) or audio_index < 0:
        return None
    deep = payload.get(AppConstants.FFPROBE_DEEP_PAYLOAD_KEY)
    if not isinstance(deep, dict):
        return None
    audios = deep.get("audio")
    if not isinstance(audios, list):
        return None
    for entry in audios:
        if isinstance(entry, dict) and _safe_int(entry.get("audio_index")) == audio_index:
            return entry
    return None
