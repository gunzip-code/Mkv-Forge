"""Read-only CLI command preview builder mirroring exact backend execution commands."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Sequence

from app.config import AppConstants
from app.models.schemas import (
    AddAttachmentConfig,
    AttachmentInfo,
    CliPreviewStage,
    ExternalTrackConfig,
    JobCommandPreviewResponse,
    JobConfig,
    ParsedTrackInfo,
    TrackEditConfig,
)
from app.services.ffmpeg_runner import build_ffmpeg_command
from app.services.mkv_builder import build_mkvmerge_command
from app.services.mkvpropedit_runner import (
    build_mkvpropedit_command,
    can_use_instant_header_edit,
    has_mkvpropedit_operations,
    is_instant_save_as_move,
)
from app.services.subtitle_service import (
    SubtitleExtractSpec,
    build_external_subtitle_convert_command,
    build_mkvextract_tracks_command,
    build_multi_subtitle_extract_command,
    can_use_mkvextract_for_subtitles,
)
from app.utils.paths import (
    build_temp_audio_path,
    build_temp_remux_path,
    resolve_keep_both_path,
    resolve_save_as_target,
)


def _symbolic_chapters_path(source_path: Path) -> Path:
    return source_path.parent / f"{source_path.stem}.mkvforge.chapters.xml"


def _resolve_preview_output_paths(
    source_path: Path,
    config: JobConfig,
    storage_root: Path | None,
) -> tuple[Path, Path]:
    """Mirror `mkv_runner.py` temp remux path and atomic final destination without touching disk."""
    if config.output_mode == AppConstants.OUTPUT_MODE_SAVE_AS:
        if not config.output_path:
            raise ValueError("Save As output path is required.")
        if storage_root is not None:
            final_path = resolve_save_as_target(
                config.output_path,
                storage_root,
                source_path=source_path,
            )
        else:
            final_path = source_path.parent / Path(config.output_path.strip().lstrip("/")).name
        return build_temp_remux_path(final_path), final_path

    if config.output_mode == AppConstants.OUTPUT_MODE_KEEP_BOTH:
        return build_temp_remux_path(source_path), resolve_keep_both_path(source_path)

    is_mp4 = source_path.suffix.lower() == AppConstants.EXT_MP4
    final_path = source_path.with_suffix(AppConstants.EXT_MKV) if is_mp4 else source_path
    return build_temp_remux_path(source_path), final_path


def _build_finalize_preview_stage(
    source_path: Path,
    output_tmp_path: Path,
    final_output_path: Path,
    config: JobConfig,
) -> CliPreviewStage:
    """Build a read-only preview stage depicting MKV Forge's atomic post-mux rename/cleanup."""
    is_mp4 = source_path.suffix.lower() == AppConstants.EXT_MP4
    if config.output_mode == AppConstants.OUTPUT_MODE_SAVE_AS:
        mv_argv = [AppConstants.TOOL_MV, "-n", str(output_tmp_path), str(final_output_path)]
        if config.delete_original:
            rm_argv = [AppConstants.TOOL_RM, "-f", str(source_path)]
            return CliPreviewStage(
                label="Finalize Output (Atomic Rename — Save As + Delete Original)",
                tool=AppConstants.TOOL_MV,
                command=f"{shlex.join(mv_argv)} && {shlex.join(rm_argv)}",
                argv=mv_argv,
            )
        return CliPreviewStage(
            label="Finalize Output (Atomic Rename — Save As)",
            tool=AppConstants.TOOL_MV,
            command=shlex.join(mv_argv),
            argv=mv_argv,
        )

    if config.output_mode == AppConstants.OUTPUT_MODE_KEEP_BOTH:
        mv_argv = [AppConstants.TOOL_MV, "-n", str(output_tmp_path), str(final_output_path)]
        return CliPreviewStage(
            label="Finalize Output (Atomic Rename — Keep Both)",
            tool=AppConstants.TOOL_MV,
            command=shlex.join(mv_argv),
            argv=mv_argv,
        )

    if is_mp4:
        mv_argv = [AppConstants.TOOL_MV, "-n", str(output_tmp_path), str(final_output_path)]
        rm_argv = [AppConstants.TOOL_RM, "-f", str(source_path)]
        return CliPreviewStage(
            label="Finalize Output (Atomic Rename + Remove Source MP4)",
            tool=AppConstants.TOOL_MV,
            command=f"{shlex.join(mv_argv)} && {shlex.join(rm_argv)}",
            argv=mv_argv,
        )

    mv_argv = [AppConstants.TOOL_MV, "-f", str(output_tmp_path), str(final_output_path)]
    return CliPreviewStage(
        label="Finalize Output (Atomic Replace In Place)",
        tool=AppConstants.TOOL_MV,
        command=shlex.join(mv_argv),
        argv=mv_argv,
    )


def build_job_command_preview(
    source_path: Path,
    config: JobConfig,
    *,
    source_tracks: Sequence[ParsedTrackInfo] | None = None,
    source_attachments: Sequence[AttachmentInfo] | None = None,
    resolved_external_tracks: Sequence[tuple[ExternalTrackConfig, Path]] | None = None,
    resolved_add_attachments: Sequence[tuple[AddAttachmentConfig, Path]] | None = None,
    storage_root: Path | None = None,
    scratch_dir: Path | None = None,
    ffmpeg_threads: int | None = None,
    mkvpropedit_available: bool | None = None,
) -> JobCommandPreviewResponse:
    """Build exact shell-escaped command stage(s) without mutating disk or database state."""
    add_att_list = list(resolved_add_attachments or [])
    ext_list = list(resolved_external_tracks or [])

    instant_ok, instant_reason = can_use_instant_header_edit(
        source_path,
        config,
        source_tracks=source_tracks,
        source_attachments=source_attachments,
        binary_available=mkvpropedit_available,
    )

    symbolic_chapters = (
        _symbolic_chapters_path(source_path)
        if config.container.chapters_action == AppConstants.CHAPTER_ACTION_REPLACE
        else None
    )

    if instant_ok:
        instant_move = is_instant_save_as_move(config)
        final_move_path: Path | None = None
        if instant_move:
            _, final_move_path = _resolve_preview_output_paths(
                source_path,
                config,
                storage_root,
            )
        argv = build_mkvpropedit_command(
            source_path,
            config,
            source_tracks=source_tracks,
            source_attachments=source_attachments,
            resolved_add_attachments=add_att_list,
            chapters_xml_path=symbolic_chapters,
        )
        stages: list[CliPreviewStage] = []
        if (not instant_move) or has_mkvpropedit_operations(argv):
            stages.append(
                CliPreviewStage(
                    label="Instant Header Edit",
                    tool=AppConstants.TOOL_MKVPROPEDIT,
                    command=shlex.join(argv),
                    argv=argv,
                )
            )
        if instant_move and final_move_path is not None:
            mv_argv = [AppConstants.TOOL_MV, "-n", str(source_path), str(final_move_path)]
            stages.append(
                CliPreviewStage(
                    label="Move to Save As Destination (Atomic Rename)",
                    tool=AppConstants.TOOL_MV,
                    command=shlex.join(mv_argv),
                    argv=mv_argv,
                )
            )
        return JobCommandPreviewResponse(
            mode=AppConstants.CLI_PREVIEW_MODE_INSTANT,  # type: ignore[arg-type]
            instant_edit_eligible=True,
            instant_edit_skip_reason=None,
            stages=stages,
        )

    stages: list[CliPreviewStage] = []
    temp_dir = scratch_dir if scratch_dir is not None else source_path.parent

    # 1. Optional external subtitle conversions (.ass/.ssa/.vtt -> .srt)
    final_ext_tracks: list[tuple[ExternalTrackConfig, Path]] = []
    for ext_idx, (ext_cfg, ext_path) in enumerate(ext_list):
        if ext_cfg.convert_to_srt:
            out_srt = (
                temp_dir
                / f"{source_path.stem}.ext{ext_idx}{AppConstants.SUBTITLE_TEMP_SUFFIX}"
            )
            conv_argv = build_external_subtitle_convert_command(ext_path, out_srt)
            stages.append(
                CliPreviewStage(
                    label=f"Convert External Subtitle ({ext_path.name} → .srt)",
                    tool=AppConstants.TOOL_FFMPEG,
                    command=shlex.join(conv_argv),
                    argv=conv_argv,
                )
            )
            final_ext_tracks.append((ext_cfg, out_srt))
        else:
            final_ext_tracks.append((ext_cfg, ext_path))

    # 2. Optional embedded subtitle conversions -> .srt
    converted_subtitle_tracks: list[tuple[TrackEditConfig, Path]] = []
    embedded_sub_convs = [
        track for track in config.tracks if track.enabled and track.convert_to_srt
    ]
    if embedded_sub_convs:
        probed_by_id = {t.id: t for t in (source_tracks or [])}
        fallback_subs = [t for t in config.tracks if t.type == "subtitles"]
        fallback_idx = {t.id: idx for idx, t in enumerate(fallback_subs)}
        extract_specs: list[SubtitleExtractSpec] = []
        for track_cfg in embedded_sub_convs:
            probed = probed_by_id.get(track_cfg.id)
            sub_idx = (
                probed.subtitle_index
                if probed is not None and probed.subtitle_index is not None
                else fallback_idx.get(track_cfg.id, 0)
            )
            temp_sub = (
                temp_dir
                / f"{source_path.stem}.track{track_cfg.id}{AppConstants.SUBTITLE_TEMP_SUFFIX}"
            )
            converted_subtitle_tracks.append((track_cfg, temp_sub))
            extract_specs.append(
                SubtitleExtractSpec(
                    track_id=track_cfg.id,
                    subtitle_index=int(sub_idx),
                    temp_output_path=temp_sub,
                    label=f"Track #{track_cfg.id}",
                    codec_id=probed.codec_id if probed is not None else None,
                )
            )
        if can_use_mkvextract_for_subtitles(source_path, extract_specs):
            raw_pairs: list[tuple[int, Path]] = []
            for spec in extract_specs:
                raw_ext = AppConstants.SUBTITLE_MKVEXTRACT_EXT_BY_CODEC_ID[
                    (spec.codec_id or "").strip().lower()
                ]
                raw_path = (
                    spec.temp_output_path.parent
                    / f"{spec.temp_output_path.stem}{AppConstants.SUBTITLE_TEMP_RAW_EXTRACT_SUFFIX}{raw_ext}"
                )
                raw_pairs.append((spec.track_id, raw_path))
            ext_argv = build_mkvextract_tracks_command(source_path, raw_pairs)
            stages.append(
                CliPreviewStage(
                    label="Extract Embedded Subtitles (Fast Single-Pass)",
                    tool=AppConstants.TOOL_MKVEXTRACT,
                    command=shlex.join(ext_argv),
                    argv=ext_argv,
                )
            )
        else:
            sub_argv = build_multi_subtitle_extract_command(source_path, extract_specs)
            stages.append(
                CliPreviewStage(
                    label="Convert Embedded Subtitles → .srt",
                    tool=AppConstants.TOOL_FFMPEG,
                    command=shlex.join(sub_argv),
                    argv=sub_argv,
                )
            )

    # 3. Optional Stage 1 Audio Transcode
    temp_audio_path: Path | None = None
    if config.audio_conversion.enabled:
        audio_cfg = config.audio_conversion
        temp_ext = AppConstants.TEMP_AUDIO_EXT_MAP[audio_cfg.target_codec]
        temp_audio_path = build_temp_audio_path(
            source_path,
            temp_ext,
            scratch_dir=scratch_dir,
        )
        source_ch = int(audio_cfg.source_channels or AppConstants.MAX_DOLBY_CHANNELS)
        ff_argv = build_ffmpeg_command(
            source_path,
            temp_audio_path,
            audio_index=audio_cfg.source_audio_index,
            target_codec=audio_cfg.target_codec,
            bitrate=audio_cfg.bitrate,
            channels=source_ch,
            requested_channels=audio_cfg.target_channels,
            source_codec=audio_cfg.source_codec,
            audio_dynamics=audio_cfg.audio_dynamics,
            threads=ffmpeg_threads,
        )
        stages.append(
            CliPreviewStage(
                label=f"Stage 1: Convert Audio ({audio_cfg.target_codec.upper()})",
                tool=AppConstants.TOOL_FFMPEG,
                command=shlex.join(ff_argv),
                argv=ff_argv,
            )
        )

    # 4. Stage 2 Remux (mkvmerge) + Atomic Finalize
    has_pre_remux_stages = bool(stages)
    output_tmp_path, final_output_path = _resolve_preview_output_paths(
        source_path,
        config,
        storage_root,
    )
    mkv_argv = build_mkvmerge_command(
        source_path,
        output_tmp_path,
        config,
        temp_audio_path=temp_audio_path,
        converted_subtitle_tracks=converted_subtitle_tracks,
        resolved_external_tracks=final_ext_tracks,
        resolved_add_attachments=add_att_list,
        chapters_xml_path=symbolic_chapters,
    )
    remux_label = "Stage 2: Remux MKV" if has_pre_remux_stages else "Remux MKV"
    stages.append(
        CliPreviewStage(
            label=remux_label,
            tool=AppConstants.TOOL_MKVMERGE,
            command=shlex.join(mkv_argv),
            argv=mkv_argv,
        )
    )
    stages.append(
        _build_finalize_preview_stage(
            source_path,
            output_tmp_path,
            final_output_path,
            config,
        )
    )

    mode = (
        AppConstants.CLI_PREVIEW_MODE_TWO_STAGE
        if has_pre_remux_stages
        else AppConstants.CLI_PREVIEW_MODE_REMUX
    )
    return JobCommandPreviewResponse(
        mode=mode,  # type: ignore[arg-type]
        instant_edit_eligible=False,
        instant_edit_skip_reason=instant_reason,
        stages=stages,
    )
