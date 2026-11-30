"""Pure extractor building comprehensive read-only MediaInfo views from cached mkvmerge -J JSON."""

from __future__ import annotations

from typing import Any

from app.config import AppConstants
from app.models.schemas import (
    AttachmentInfo,
    ContainerInfoSummary,
    DetailedTrackInfo,
    MediaFileInfoResponse,
)
from app.services.ffprobe_parser import (
    extract_deep_audio_entry,
    extract_deep_video_entry,
    format_dv_detail_label,
    parse_rational_fps,
)
from app.services.probe_parser import (
    _classify_video_dynamic_range,
    _convert_duration_ns_to_us,
    _convert_min_timestamp_ns_to_ms,
    _format_channel_layout,
    _safe_int,
    extract_track_size_bytes,
    parse_mkvmerge_json,
)
from app.services.subtitle_service import classify_subtitle_track

_NS_PER_SEC: float = 1_000_000_000.0
_US_PER_SEC: float = 1_000_000.0
_BITS_PER_BYTE: int = 8

_COLOR_PRIMARIES_MAP: dict[int, str] = {
    1: "BT.709",
    4: "BT.470M",
    5: "BT.470BG",
    6: "SMPTE 170M",
    7: "SMPTE 240M",
    8: "Film",
    9: "BT.2020",
    11: "DCI-P3",
    12: "Display P3",
}

_COLOR_TRANSFER_MAP: dict[int, str] = {
    1: "BT.709",
    4: "Gamma 2.2",
    5: "Gamma 2.8",
    6: "SMPTE 170M",
    8: "Linear",
    13: "sRGB",
    14: "BT.2020 (10-bit)",
    15: "BT.2020 (12-bit)",
    16: "SMPTE ST 2084 (PQ)",
    18: "ARIB STD-B67 (HLG)",
}

_COLOR_MATRIX_MAP: dict[int, str] = {
    0: "RGB",
    1: "BT.709",
    5: "BT.470BG",
    6: "SMPTE 170M",
    9: "BT.2020 NCL",
    10: "BT.2020 CL",
}


def _clean_str(value: Any) -> str | None:
    """Return stripped non-empty string or None."""
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text if text else None


def _format_fps_float(fps: float | None) -> str | None:
    """Format a positive float frame rate into readable `'24 fps'` or `'23.976 fps'` text."""
    if fps is None or fps <= 0.0:
        return None
    if abs(fps - round(fps)) < 0.005:
        return f"{round(fps)} fps"
    return f"{fps:.3f} fps"


def _format_frame_rate(
    default_duration_ns: Any,
    *,
    deep_video: dict[str, Any] | None = None,
) -> str | None:
    """Convert mkvmerge `default_duration` (ns/frame) or ffprobe FPS fallback to readable fps."""
    dur_ns = _safe_int(default_duration_ns)
    if dur_ns is not None and dur_ns > 0:
        return _format_fps_float(_NS_PER_SEC / float(dur_ns))
    if isinstance(deep_video, dict):
        fallback_fps = parse_rational_fps(
            deep_video.get("avg_frame_rate")
        ) or parse_rational_fps(deep_video.get("r_frame_rate"))
        return _format_fps_float(fallback_fps)
    return None


def _compute_overall_bitrate_bps(size_bytes: int, duration_us: int) -> int | None:
    """Compute overall container bitrate in bits/sec when both size and duration are positive."""
    if size_bytes <= 0 or duration_us <= 0:
        return None
    duration_sec = duration_us / _US_PER_SEC
    if duration_sec <= 0:
        return None
    return int(round((size_bytes * _BITS_PER_BYTE) / duration_sec))


def _lookup_color_code(props: dict[str, Any], keys: tuple[str, ...], mapping: dict[int, str]) -> str | None:
    """Resolve an ITU-T H.273 integer color code into a readable label."""
    for key in keys:
        val = _safe_int(props.get(key))
        if val is not None:
            return mapping.get(val, f"Code {val}")
    return None


def _count_tag_entries(raw_tags: Any) -> int:
    """Sum `num_entries` across global_tags or track_tags arrays."""
    if not isinstance(raw_tags, list):
        return 0
    total = 0
    for item in raw_tags:
        if isinstance(item, dict):
            num = _safe_int(item.get("num_entries"))
            total += num if num is not None and num > 0 else 1
    return total


def _extract_attachments(payload: dict[str, Any]) -> list[AttachmentInfo]:
    """Extract embedded attachment entries (fonts, cover art, XML, etc.)."""
    raw_attachments = payload.get("attachments")
    if not isinstance(raw_attachments, list):
        return []
    result: list[AttachmentInfo] = []
    for idx, item in enumerate(raw_attachments):
        if not isinstance(item, dict):
            continue
        att_id = _safe_int(item.get("id"))
        result.append(
            AttachmentInfo(
                id=att_id if att_id is not None else idx + 1,
                file_name=str(item.get("file_name") or f"attachment_{idx + 1}").strip(),
                content_type=str(item.get("content_type") or "application/octet-stream").strip(),
                size_bytes=max(0, _safe_int(item.get("size")) or 0),
                description=str(item.get("description") or "").strip(),
            )
        )
    return result


def extract_media_file_info(
    row: dict[str, Any],
    raw_payload: dict[str, Any],
) -> MediaFileInfoResponse:
    """Build a complete MediaInfo-style payload from a SQLite row and parsed `mkvmerge -J` dict."""
    probe = parse_mkvmerge_json(raw_payload)

    container_dict = raw_payload.get("container")
    if not isinstance(container_dict, dict):
        container_dict = {}
    container_props = container_dict.get("properties")
    if not isinstance(container_props, dict):
        container_props = {}

    size_bytes = int(row.get("size_bytes") or 0)
    duration_us = int(row.get("duration_us") or probe.duration_us or _convert_duration_ns_to_us(container_props.get("duration")))
    attachments = _extract_attachments(raw_payload)

    container_summary = ContainerInfoSummary(
        container_type=str(container_dict.get("type") or "Unknown").strip(),
        title=probe.container_title,
        duration_us=duration_us,
        size_bytes=size_bytes,
        overall_bitrate_bps=_compute_overall_bitrate_bps(size_bytes, duration_us),
        muxing_application=_clean_str(container_props.get("muxing_application")),
        writing_application=_clean_str(container_props.get("writing_application")),
        date_utc=_clean_str(container_props.get("date_utc")),
        segment_uid=_clean_str(container_props.get("segment_uid")),
        chapters_count=probe.chapters_count,
        attachments_count=len(attachments),
        global_tags_count=_count_tag_entries(raw_payload.get("global_tags")),
        track_tags_count=_count_tag_entries(raw_payload.get("track_tags")),
    )

    video_tracks: list[DetailedTrackInfo] = []
    audio_tracks: list[DetailedTrackInfo] = []
    subtitle_tracks: list[DetailedTrackInfo] = []
    other_tracks: list[DetailedTrackInfo] = []

    raw_tracks = raw_payload.get("tracks")
    if not isinstance(raw_tracks, list):
        raw_tracks = []

    video_counter = 0
    audio_counter = 0
    for item in raw_tracks:
        if not isinstance(item, dict):
            continue
        track_id = _safe_int(item.get("id"))
        if track_id is None:
            continue
        track_type = str(item.get("type") or "").strip().lower()
        raw_codec = str(item.get("codec") or "").strip() or "Unknown"
        props = item.get("properties")
        if not isinstance(props, dict):
            props = {}

        codec_id = _clean_str(props.get("codec_id"))
        language = _clean_str(props.get("language")) or AppConstants.DEFAULT_LANGUAGE
        language_ietf = _clean_str(props.get("language_ietf"))
        track_name = str(props.get("track_name") or "").strip()
        uid = _clean_str(props.get("uid"))
        bitrate_bps = _safe_int(props.get("tag_bps"))
        frame_count = _safe_int(props.get("tag_number_of_frames"))
        sync_delay_ms = _convert_min_timestamp_ns_to_ms(props.get("minimum_timestamp"))

        common_kwargs: dict[str, Any] = {
            "id": track_id,
            "type": track_type or "other",
            "codec": raw_codec,
            "codec_id": codec_id,
            "language": language,
            "language_ietf": language_ietf,
            "track_name": track_name,
            "uid": uid,
            "default_track": bool(props.get("default_track", False)),
            "forced_track": bool(props.get("forced_track", False)),
            "enabled_track": bool(props.get("enabled_track", True)),
            "flag_original": bool(props.get("flag_original", False)),
            "flag_commentary": bool(props.get("flag_commentary", False)),
            "flag_hearing_impaired": bool(props.get("flag_hearing_impaired", False)),
            "flag_visual_impaired": bool(props.get("flag_visual_impaired", False)),
            "bitrate_bps": bitrate_bps if bitrate_bps and bitrate_bps > 0 else None,
            "frame_count": frame_count if frame_count and frame_count > 0 else None,
            "sync_delay_ms": sync_delay_ms,
            "size_bytes": extract_track_size_bytes(props),
        }

        if track_type == "video":
            deep_video = extract_deep_video_entry(raw_payload, video_counter)
            video_counter += 1
            mkv_bit_depth = _safe_int(
                props.get("color_bits_per_channel")
                if props.get("color_bits_per_channel") is not None
                else props.get("colour_bits_per_channel")
            )
            deep_bit_depth = (
                _safe_int(deep_video.get("bit_depth"))
                if isinstance(deep_video, dict)
                else None
            )
            dv_profile = (
                _safe_int(deep_video.get("dv_profile"))
                if isinstance(deep_video, dict)
                else None
            )
            dv_compat_id = (
                _safe_int(deep_video.get("dv_compat_id"))
                if isinstance(deep_video, dict)
                else None
            )
            dv_el_present = (
                bool(deep_video.get("dv_el_present"))
                if isinstance(deep_video, dict)
                else False
            )
            dv_label = (
                _clean_str(deep_video.get("dv_label"))
                if isinstance(deep_video, dict)
                else None
            )
            dv_detail = format_dv_detail_label(
                dv_profile, dv_compat_id, dv_el_present
            )
            video_tracks.append(
                DetailedTrackInfo(
                    **common_kwargs,
                    pixel_dimensions=_clean_str(props.get("pixel_dimensions")),
                    display_dimensions=_clean_str(props.get("display_dimensions")),
                    frame_rate=_format_frame_rate(
                        props.get("default_duration"), deep_video=deep_video
                    ),
                    dynamic_range=_classify_video_dynamic_range(
                        raw_codec, codec_id, props, deep_video=deep_video
                    ),
                    color_primaries=_lookup_color_code(
                        props, ("color_primaries", "colour_primaries"), _COLOR_PRIMARIES_MAP
                    ),
                    color_transfer=_lookup_color_code(
                        props,
                        ("color_transfer_characteristics", "colour_transfer_characteristics"),
                        _COLOR_TRANSFER_MAP,
                    ),
                    color_matrix=_lookup_color_code(
                        props,
                        ("color_matrix_coefficients", "colour_matrix_coefficients"),
                        _COLOR_MATRIX_MAP,
                    ),
                    bit_depth=mkv_bit_depth if mkv_bit_depth is not None else deep_bit_depth,
                    video_profile=(
                        _clean_str(deep_video.get("profile"))
                        if isinstance(deep_video, dict)
                        else None
                    ),
                    video_level=(
                        _clean_str(deep_video.get("level_label"))
                        if isinstance(deep_video, dict)
                        else None
                    ),
                    chroma_subsampling=(
                        _clean_str(deep_video.get("chroma_subsampling"))
                        if isinstance(deep_video, dict)
                        else None
                    ),
                    is_vfr=(
                        bool(deep_video.get("is_vfr"))
                        if isinstance(deep_video, dict)
                        else False
                    ),
                    dv_profile=dv_profile,
                    dv_compat_id=dv_compat_id,
                    dv_el_present=dv_el_present,
                    dv_label=dv_label,
                    dv_detail=dv_detail,
                    hdr10_plus=(
                        bool(deep_video.get("hdr10_plus"))
                        if isinstance(deep_video, dict)
                        else False
                    ),
                )
            )
        elif track_type == "audio":
            deep_audio = extract_deep_audio_entry(raw_payload, audio_counter)
            channels = _safe_int(props.get("audio_channels"))
            audio_kwargs = dict(common_kwargs)
            if audio_kwargs.get("bitrate_bps") is None and isinstance(deep_audio, dict):
                deep_br = _safe_int(deep_audio.get("bit_rate"))
                if deep_br and deep_br > 0:
                    audio_kwargs["bitrate_bps"] = deep_br
            mkv_bits = _safe_int(props.get("audio_bits_per_sample"))
            deep_bits = (
                _safe_int(deep_audio.get("bits_per_raw_sample"))
                if isinstance(deep_audio, dict)
                else None
            )
            audio_tracks.append(
                DetailedTrackInfo(
                    **audio_kwargs,
                    audio_index=audio_counter,
                    audio_channels=channels,
                    channel_layout=_format_channel_layout(channels),
                    audio_sampling_frequency=_safe_int(props.get("audio_sampling_frequency")),
                    audio_bits_per_sample=mkv_bits if mkv_bits is not None else deep_bits,
                    audio_profile=(
                        _clean_str(deep_audio.get("profile"))
                        if isinstance(deep_audio, dict)
                        else None
                    ),
                    object_audio=(
                        _clean_str(deep_audio.get("object_audio"))
                        if isinstance(deep_audio, dict)
                        else None
                    ),
                )
            )
            audio_counter += 1
        elif track_type == "subtitles":
            raw_text_subs = props.get("text_subtitles")
            text_subs_bool = (
                bool(raw_text_subs) if isinstance(raw_text_subs, bool) else None
            )
            sub_idx = len(subtitle_tracks)
            subtitle_tracks.append(
                DetailedTrackInfo(
                    **common_kwargs,
                    subtitle_index=sub_idx,
                    subtitle_format_kind=classify_subtitle_track(
                        raw_codec, codec_id, text_subs_bool
                    ),  # type: ignore[arg-type]
                    text_subtitles=text_subs_bool,
                    encoding=_clean_str(props.get("encoding")),
                )
            )
        else:
            other_tracks.append(DetailedTrackInfo(**common_kwargs))

    raw_warnings = raw_payload.get("warnings")
    warnings = [str(w).strip() for w in raw_warnings if str(w).strip()] if isinstance(raw_warnings, list) else []

    return MediaFileInfoResponse(
        id=int(row["id"]),
        filepath=str(row["filepath"]),
        folder=str(row["folder"]),
        filename=str(row["filename"]),
        scanned_at=str(row["scanned_at"]),
        resolution=row.get("resolution") or probe.resolution,
        video_codec=row.get("video_codec") or probe.video_codec,
        video_dynamic_range=probe.video_dynamic_range or row.get("video_dynamic_range"),
        video_dv_profile=probe.video_dv_profile or row.get("video_dv_profile"),
        verify_status=row.get("verify_status"),
        verify_mode=row.get("verify_mode"),
        verify_error_count=row.get("verify_error_count"),
        verified_at=row.get("verified_at"),
        container=container_summary,
        video_tracks=video_tracks,
        audio_tracks=audio_tracks,
        subtitle_tracks=subtitle_tracks,
        other_tracks=other_tracks,
        attachments=list(probe.attachments),
        tag_entries=list(probe.tag_entries),
        warnings=warnings,
    )
