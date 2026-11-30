"""Pure file compatibility & metadata cleanup diagnostics for File Info."""

from __future__ import annotations

from app.config import AppConstants
from app.models.schemas import (
    DetailedTrackInfo,
    MediaDiagnosticItem,
    MediaFileInfoResponse,
)
from app.services.playback_profile import (
    PlaybackProfileSpec,
    classify_track_codec_key,
    evaluate_file_needs_conversion,
    is_track_compatible,
)


def format_channels_display(channels: int | None) -> str:
    """Format an integer channel count into a compact speaker layout label."""
    if channels is None or channels <= 0:
        return ""
    if channels == AppConstants.CHANNELS_71:
        return "7.1"
    if channels == AppConstants.CHANNELS_61:
        return "6.1"
    if channels == AppConstants.CHANNELS_51:
        return "5.1"
    if channels == AppConstants.CHANNELS_50:
        return "5.0"
    if channels == AppConstants.CHANNELS_40:
        return "4.0"
    if channels == AppConstants.CHANNELS_30:
        return "3.0"
    if channels == AppConstants.CHANNELS_STEREO:
        return "2.0"
    if channels == AppConstants.CHANNELS_MONO:
        return "1.0"
    return f"{channels}ch"


def _describe_audio_incompatibility(
    track: DetailedTrackInfo,
    profile: PlaybackProfileSpec,
) -> str:
    """Return a clear, user-facing reason why `track` fails `profile`."""
    codec_key = classify_track_codec_key(track.codec, track.audio_channels)
    codec_unsupported = (
        codec_key is None or codec_key not in profile.supported_codecs
    )
    channels_exceeded = (
        track.audio_channels is not None
        and track.audio_channels > profile.max_channels
    )
    max_ch_label = format_channels_display(profile.max_channels)

    if codec_unsupported and channels_exceeded:
        ch_label = format_channels_display(track.audio_channels)
        return (
            f"Codec and {ch_label} channel layout exceed your "
            f"{profile.label} playback profile (max {max_ch_label})."
        )
    if channels_exceeded:
        ch_label = format_channels_display(track.audio_channels)
        return (
            f"{ch_label} audio exceeds your {profile.label} "
            f"channel limit (max {max_ch_label})."
        )
    return f"Not natively supported by your {profile.label} playback profile."


def _build_audio_suggestion(
    track: DetailedTrackInfo,
    profile: PlaybackProfileSpec,
) -> str:
    """Build an actionable conversion suggestion matching `profile`."""
    target_key = profile.preferred_target_codec
    target_label = AppConstants.DIAG_TARGET_CODEC_LABELS.get(
        target_key, target_key.upper()
    )
    codec_max_ch = AppConstants.AUDIO_CODEC_MAX_CHANNELS.get(
        target_key, profile.max_channels
    )
    effective_cap = min(profile.max_channels, codec_max_ch)
    if track.audio_channels is not None and track.audio_channels > 0:
        target_ch = min(track.audio_channels, effective_cap)
        ch_suffix = f" {format_channels_display(target_ch)}"
    else:
        ch_suffix = ""
    return f"Convert to {target_label}{ch_suffix} in the Editor."


def apply_file_diagnostics(
    info: MediaFileInfoResponse,
    profile: PlaybackProfileSpec | None,
) -> MediaFileInfoResponse:
    """Enrich `MediaFileInfoResponse` with per-track compatibility and suggested fixes."""
    diagnostics: list[MediaDiagnosticItem] = []
    profile_configured = bool(profile is not None and profile.configured)
    profile_label = profile.label if (profile is not None and profile_configured) else None

    updated_audio_tracks: list[DetailedTrackInfo] = []
    needs_fix = False

    # Persistent corruption diagnostic from integrity verification (top priority)
    if info.verify_status == AppConstants.VERIFY_STATUS_CORRUPT:
        err_count = int(info.verify_error_count or 0)
        mode_label = (
            "Deep Decode"
            if info.verify_mode == AppConstants.VERIFY_MODE_DEEP
            else "Quick Check"
        )
        err_phrase = (
            f"{err_count} {'error' if err_count == 1 else 'errors'} detected"
            if err_count > 0
            else "stream errors detected"
        )
        diagnostics.append(
            MediaDiagnosticItem(
                severity=AppConstants.DIAG_SEVERITY_ERROR,  # type: ignore[arg-type]
                category=AppConstants.DIAG_CATEGORY_CONTAINER,  # type: ignore[arg-type]
                badge="Corrupt",
                title=f"Integrity check failed ({mode_label})",
                detail=f"Last verification reported {err_phrase} while reading this media file.",
                suggestion="Inspect the Verify job log in Jobs History or replace the file from a healthy source.",
            )
        )

    if profile is not None and profile_configured:
        needs_fix = evaluate_file_needs_conversion(info.audio_tracks, profile)
        for track in info.audio_tracks:
            compat = is_track_compatible(track.codec, track.audio_channels, profile)
            updated_audio_tracks.append(track.model_copy(update={"compatible": compat}))

        if needs_fix:
            multichannel_incompat = [
                tr
                for tr in updated_audio_tracks
                if tr.compatible is False
                and tr.audio_channels is not None
                and tr.audio_channels > AppConstants.CHANNELS_STEREO
            ]
            flagged_tracks = (
                multichannel_incompat
                if (
                    profile.max_channels > AppConstants.CHANNELS_STEREO
                    and multichannel_incompat
                )
                else [tr for tr in updated_audio_tracks if tr.compatible is False]
            )
            for tr in flagged_tracks:
                layout_part = (
                    f" {format_channels_display(tr.audio_channels)}"
                    if tr.audio_channels
                    else ""
                )
                lang = (tr.language_ietf or tr.language or "").strip()
                lang_part = (
                    f" ({lang})"
                    if lang and lang.lower() != AppConstants.DEFAULT_LANGUAGE
                    else ""
                )
                diagnostics.append(
                    MediaDiagnosticItem(
                        severity=AppConstants.DIAG_SEVERITY_FIX,  # type: ignore[arg-type]
                        category=AppConstants.DIAG_CATEGORY_AUDIO,  # type: ignore[arg-type]
                        badge="Needs Fix",
                        title=f"Audio Track #{tr.id} — {tr.codec}{layout_part}{lang_part}",
                        detail=_describe_audio_incompatibility(tr, profile),
                        suggestion=_build_audio_suggestion(tr, profile),
                        track_id=tr.id,
                    )
                )
    else:
        updated_audio_tracks = list(info.audio_tracks)

    # Embedded release metadata diagnostics (matches the Library "Metadata" badge)
    has_title = bool((info.container.title or "").strip())
    global_tags = int(info.container.global_tags_count or 0)
    track_tags = int(info.container.track_tags_count or 0)
    if has_title or global_tags > 0 or track_tags > 0:
        meta_parts: list[str] = []
        if has_title:
            meta_parts.append("container title")
        if global_tags > 0:
            meta_parts.append(
                f"{global_tags} global {'tag' if global_tags == 1 else 'tags'}"
            )
        if track_tags > 0:
            meta_parts.append(
                f"{track_tags} track {'tag' if track_tags == 1 else 'tags'}"
            )
        summary_text = ", ".join(meta_parts)
        diagnostics.append(
            MediaDiagnosticItem(
                severity=AppConstants.DIAG_SEVERITY_CLEANUP,  # type: ignore[arg-type]
                category=AppConstants.DIAG_CATEGORY_METADATA,  # type: ignore[arg-type]
                badge="Metadata",
                title="Embedded release metadata detected",
                detail=f"Container includes {summary_text}.",
                suggestion="Clear container title and strip tags in the Editor.",
            )
        )

    # Video bitstream compatibility advisories (informational — never triggers audio Needs Fix)
    for vtr in info.video_tracks:
        if vtr.dv_profile == AppConstants.DV_PROFILE_NO_FALLBACK:
            diagnostics.append(
                MediaDiagnosticItem(
                    severity=AppConstants.DIAG_SEVERITY_INFO,  # type: ignore[arg-type]
                    category=AppConstants.DIAG_CATEGORY_VIDEO,  # type: ignore[arg-type]
                    badge="DV P5",
                    title=f"Video Track #{vtr.id} — Dolby Vision Profile 5",
                    detail=(
                        "Profile 5 has no HDR10 base layer — non-Dolby Vision displays "
                        "or unsupported players may show purple or green colors."
                    ),
                    suggestion="Play on a Dolby Vision-capable client or use a Profile 8.1 / HDR10 release.",
                    track_id=vtr.id,
                )
            )
        elif vtr.dv_profile == AppConstants.DV_PROFILE_BLURAY_DUAL_LAYER:
            diagnostics.append(
                MediaDiagnosticItem(
                    severity=AppConstants.DIAG_SEVERITY_INFO,  # type: ignore[arg-type]
                    category=AppConstants.DIAG_CATEGORY_VIDEO,  # type: ignore[arg-type]
                    badge="DV P7",
                    title=f"Video Track #{vtr.id} — Dolby Vision Profile 7",
                    detail=(
                        "UHD Blu-ray dual-layer Dolby Vision — many streaming devices "
                        "drop the enhancement layer or fall back to base HDR10."
                    ),
                    suggestion="For broad streaming compatibility, ensure your playback device supports Profile 7 or HDR10 fallback.",
                    track_id=vtr.id,
                )
            )
        if vtr.is_vfr:
            diagnostics.append(
                MediaDiagnosticItem(
                    severity=AppConstants.DIAG_SEVERITY_INFO,  # type: ignore[arg-type]
                    category=AppConstants.DIAG_CATEGORY_VIDEO,  # type: ignore[arg-type]
                    badge="VFR",
                    title=f"Video Track #{vtr.id} — Variable Frame Rate detected",
                    detail=(
                        "Frame timing varies across the video stream, which can cause "
                        "audio or subtitle sync drift on some players."
                    ),
                    suggestion="Verify sync on your target playback client before editing or remuxing.",
                    track_id=vtr.id,
                )
            )

    # MP4 container informational diagnostic
    if info.filename.lower().endswith(AppConstants.EXT_MP4):
        diagnostics.append(
            MediaDiagnosticItem(
                severity=AppConstants.DIAG_SEVERITY_INFO,  # type: ignore[arg-type]
                category=AppConstants.DIAG_CATEGORY_CONTAINER,  # type: ignore[arg-type]
                badge="MP4",
                title="MP4 source container",
                detail="Processing remuxes streams losslessly into an MKV container.",
                suggestion="Open in the Editor to remux to MKV without re-encoding video.",
            )
        )

    return info.model_copy(
        update={
            "audio_tracks": updated_audio_tracks,
            "needs_fix": needs_fix,
            "playback_profile_label": profile_label,
            "diagnostics": diagnostics,
        }
    )
