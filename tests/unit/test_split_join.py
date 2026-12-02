"""Exhaustive unit tests for lossless MKV Split / Trim and Join / Append.

Covers:
- Pydantic schema validation (positive & negative/edge cases)
- Pure `mkvmerge` argv builders (chapters, timestamps, open outer bounds `parts:`,
  merged `+` parts, `size:<N>M`, and zsh-safe `+` Join syntax without `[` or `]`)
- Strict Join compatibility preflight (all blocking mismatches vs benign warnings)
- `.mkvforge_split_*` staging directory isolation across paths, watcher, scanner,
  and startup orphan sweeper
- `execute_split_job` atomic staging, strict output-count mismatch abort, collision
  protection, and `delete_original` safety
- `execute_join_job` atomic commit, collision protection, failure temp cleanup,
  and `delete_originals` safety
- Job history summary chips for split & join
- Node VM tests for `split_join_engine.js` & `split_join_controller.js`
- Real `mkvmerge` + `ffmpeg` Split + Join round-trip (skipped if binaries absent)
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from app.config import AppConstants
from app.db.repositories import MediaFileRepository, MediaFileUpsert, utc_now_iso
from app.models.schemas import (
    JobConfig,
    JoinJobConfig,
    JoinPreviewRequest,
    SplitJobConfig,
    SplitSegmentSpec,
)
from app.services.job_summary import summarize_job_changes
from app.services.job_worker import sweep_orphaned_temp_files
from app.services.preflight import TargetFileCollisionError
from app.services.scanner import LibraryScanner
from app.services.split_join_service import (
    SplitJoinError,
    analyze_join_compatibility,
    build_mkvmerge_join_command,
    build_mkvmerge_split_command,
    compute_split_all_expected_outputs,
    compute_split_planned_outputs,
    execute_join_job,
    execute_split_job,
    format_mkvmerge_timestamp_ms,
)
from watchfiles import Change

from app.services.watcher import (
    is_temp_or_partial_rel_path,
    is_watchable_media_path,
    should_watch_fs_event,
)
from app.utils.paths import is_mkvforge_staging_path, is_supported_media_file

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_JS_DIR = _PROJECT_ROOT / "app" / "static" / "js"


def _make_media_row(
    *,
    file_id: int = 1,
    filename: str = "Movie - Part 1.mkv",
    filepath: str | None = None,
    size_bytes: int = 1_000_000,
    duration_us: int = 600_000_000,
    resolution: str = "1080p",
    video_codec: str = "HEVC",
    video_dynamic_range: str | None = "SDR",
    video_dv_profile: str | None = None,
    pixel_dimensions: str = "1920x1080",
    video_bit_depth: int = 10,
    video_tracks_count: int = 1,
    audio_tracks: list[dict[str, Any]] | None = None,
    subtitle_count: int = 0,
    chapters_count: int = 0,
    audio_before_video: bool = False,
) -> dict[str, Any]:
    """Construct a realistic `media_files` row + `raw_json` for compatibility tests."""
    if audio_tracks is None:
        audio_tracks = [
            {
                "codec": "E-AC-3",
                "channels": 6,
                "sample_rate": 48000,
                "language": "eng",
            }
        ]

    raw_tracks: list[dict[str, Any]] = []
    tid = 0

    def _append_videos() -> None:
        nonlocal tid
        for _ in range(video_tracks_count):
            raw_tracks.append(
                {
                    "id": tid,
                    "type": "video",
                    "codec": video_codec,
                    "properties": {
                        "pixel_dimensions": pixel_dimensions,
                        "bits_per_sample": video_bit_depth,
                    },
                }
            )
            tid += 1

    def _append_audios() -> None:
        nonlocal tid
        for a in audio_tracks:
            raw_tracks.append(
                {
                    "id": tid,
                    "type": "audio",
                    "codec": a["codec"],
                    "properties": {
                        "audio_channels": a.get("channels", 2),
                        "audio_sampling_frequency": a.get("sample_rate", 48000),
                        "language": a.get("language", "eng"),
                    },
                }
            )
            tid += 1

    if audio_before_video:
        _append_audios()
        _append_videos()
    else:
        _append_videos()
        _append_audios()

    for _ in range(subtitle_count):
        raw_tracks.append(
            {
                "id": tid,
                "type": "subtitles",
                "codec": "SubRip/SRT",
                "properties": {"language": "eng"},
            }
        )
        tid += 1

    raw_payload: dict[str, Any] = {
        "container": {"properties": {"duration": duration_us * 1000}},
        "tracks": raw_tracks,
        "chapters": [{"num_entries": chapters_count}] if chapters_count > 0 else [],
        "ffprobe_deep": {
            "video": [{"bit_depth": video_bit_depth} for _ in range(video_tracks_count)],
            "audio": [{"sample_rate": a.get("sample_rate", 48000)} for a in audio_tracks],
        },
    }
    return {
        "id": file_id,
        "filepath": filepath or filename,
        "filename": filename,
        "folder": "/",
        "size_bytes": size_bytes,
        "duration_us": duration_us,
        "resolution": resolution,
        "video_codec": video_codec,
        "video_dynamic_range": video_dynamic_range,
        "video_dv_profile": video_dv_profile,
        "raw_json": json.dumps(raw_payload),
    }


# ---------------------------------------------------------------------------
# 1. Schema Validation (Positive & Negative / Edge Cases)
# ---------------------------------------------------------------------------
class TestSplitJoinSchemas:
    def test_valid_timeline_split_config(self) -> None:
        cfg = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[120_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=120_000, keep=True, filename="A.mkv"),
                SplitSegmentSpec(start_ms=120_000, end_ms=None, keep=True, filename="B.mkv"),
            ],
        )
        assert cfg.mode == "timeline"
        assert len(cfg.segments) == 2

    def test_valid_size_split_config(self) -> None:
        cfg = SplitJobConfig(mode="size", max_size_mb=4096, base_filename="Movie")
        assert cfg.max_size_mb == 4096

    @pytest.mark.parametrize(
        "kwargs",
        [
            # Missing cuts
            {"mode": "timeline", "cut_points_ms": [], "segments": []},
            # Unsorted cuts
            {
                "mode": "timeline",
                "cut_points_ms": [200_000, 100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=100_000, keep=True, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=200_000, keep=True, filename="2.mkv"),
                    SplitSegmentSpec(start_ms=200_000, end_ms=None, keep=True, filename="3.mkv"),
                ],
            },
            # Zero kept segments
            {
                "mode": "timeline",
                "cut_points_ms": [100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=100_000, keep=False, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=None, keep=False, filename="2.mkv"),
                ],
            },
            # Duplicate kept output filenames (case-insensitive)
            {
                "mode": "timeline",
                "cut_points_ms": [100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=100_000, keep=True, filename="Same.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=None, keep=True, filename="same.mkv"),
                ],
            },
            # Merge enabled without merged_output_filename
            {
                "mode": "timeline",
                "cut_points_ms": [100_000, 200_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=100_000, keep=True, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=200_000, keep=False, filename="2.mkv"),
                    SplitSegmentSpec(start_ms=200_000, end_ms=None, keep=True, filename="3.mkv"),
                ],
                "merge_kept_segments": True,
                "merged_output_filename": None,
            },
            # Size below minimum (< 10 MB)
            {"mode": "size", "max_size_mb": 5, "base_filename": "Movie"},
            # Size mode missing base_filename
            {"mode": "size", "max_size_mb": 500, "base_filename": "   "},
            # Non-contiguous segment bounds (segment #1 start != 0)
            {
                "mode": "timeline",
                "cut_points_ms": [100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=5_000, end_ms=100_000, keep=True, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=None, keep=True, filename="2.mkv"),
                ],
            },
            # Non-contiguous segment bounds (gap at cut point)
            {
                "mode": "timeline",
                "cut_points_ms": [100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=90_000, keep=True, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=None, keep=True, filename="2.mkv"),
                ],
            },
            # Non-contiguous segment bounds (final segment has closed end_ms)
            {
                "mode": "timeline",
                "cut_points_ms": [100_000],
                "segments": [
                    SplitSegmentSpec(start_ms=0, end_ms=100_000, keep=True, filename="1.mkv"),
                    SplitSegmentSpec(start_ms=100_000, end_ms=200_000, keep=True, filename="2.mkv"),
                ],
            },
        ],
    )
    def test_invalid_split_config_rejected(self, kwargs: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            SplitJobConfig(**kwargs)

    @pytest.mark.parametrize("bad_name", ["../escape.mkv", "sub/file.mkv", "not_mkv.mp4", ".hidden.mkv", ""])
    def test_unsafe_segment_filename_rejected(self, bad_name: str) -> None:
        with pytest.raises(ValidationError):
            SplitSegmentSpec(start_ms=0, end_ms=10_000, keep=True, filename=bad_name)

    def test_join_schema_validation_rejects_fewer_than_two_or_duplicates(self) -> None:
        with pytest.raises(ValidationError):
            JoinPreviewRequest(file_ids=[1], output_filename="Out.mkv")
        with pytest.raises(ValidationError):
            JoinPreviewRequest(file_ids=[1, 1], output_filename="Out.mkv")
        with pytest.raises(ValidationError):
            JoinJobConfig(part_filepaths=["a.mkv"], output_filename="Out.mkv")

    def test_job_config_enforces_split_and_join_payloads(self) -> None:
        with pytest.raises(ValidationError):
            JobConfig(operation="split")
        with pytest.raises(ValidationError):
            JobConfig(operation="join")


# ---------------------------------------------------------------------------
# 2. Pure mkvmerge Command Builders (Guardrails #2 & #4)
# ---------------------------------------------------------------------------
class TestMkvmergeSplitJoinCommands:
    def test_format_mkvmerge_timestamp_ms(self) -> None:
        assert format_mkvmerge_timestamp_ms(0) == "00:00:00.000"
        assert format_mkvmerge_timestamp_ms(135_250) == "00:02:15.250"
        assert format_mkvmerge_timestamp_ms(3_723_005) == "01:02:03.005"

    def test_split_all_chapters_command(self) -> None:
        cfg = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[60_000, 180_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=True, filename="P1.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=180_000, keep=True, filename="P2.mkv"),
                SplitSegmentSpec(start_ms=180_000, end_ms=None, keep=True, filename="P3.mkv"),
            ],
            split_all_chapters=True,
        )
        argv = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg)
        assert argv == [
            "mkvmerge",
            "--gui-mode",
            "-o",
            "/m/out-%03d.mkv",
            "--split",
            "chapters:all",
            "/m/In.mkv",
        ]

    def test_split_specific_chapters_command(self) -> None:
        cfg = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[60_000, 180_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=True, filename="P1.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=180_000, keep=True, filename="P2.mkv"),
                SplitSegmentSpec(start_ms=180_000, end_ms=None, keep=True, filename="P3.mkv"),
            ],
            chapter_split_numbers=[4, 8],
        )
        argv = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg)
        assert "--split" in argv
        assert argv[argv.index("--split") + 1] == "chapters:4,8"

    def test_split_all_kept_timestamps_command(self) -> None:
        cfg = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[90_000, 180_500],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=90_000, keep=True, filename="P1.mkv"),
                SplitSegmentSpec(start_ms=90_000, end_ms=180_500, keep=True, filename="P2.mkv"),
                SplitSegmentSpec(start_ms=180_500, end_ms=None, keep=True, filename="P3.mkv"),
            ],
        )
        argv = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg)
        assert argv[argv.index("--split") + 1] == "timestamps:00:01:30.000,00:03:00.500"

    def test_trim_parts_uses_open_outer_bounds_guardrail_2(self) -> None:
        """Guardrail #2: leading segment omits 00:00:00 (`-END`), trailing omits duration (`START-`)."""
        # Case A: Keep leading + trailing, drop middle, separate files
        cfg_separate = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[135_000, 6_120_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=135_000, keep=True, filename="Start.mkv"),
                SplitSegmentSpec(start_ms=135_000, end_ms=6_120_000, keep=False, filename="Drop.mkv"),
                SplitSegmentSpec(start_ms=6_120_000, end_ms=None, keep=True, filename="End.mkv"),
            ],
        )
        argv_sep = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg_separate)
        assert argv_sep[argv_sep.index("--split") + 1] == "parts:-00:02:15.000,01:42:00.000-"

        # Case B: Same segments merged into 1 file (`+` prefix on 2nd kept range)
        cfg_merged = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[135_000, 6_120_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=135_000, keep=True, filename="Start.mkv"),
                SplitSegmentSpec(start_ms=135_000, end_ms=6_120_000, keep=False, filename="Drop.mkv"),
                SplitSegmentSpec(start_ms=6_120_000, end_ms=None, keep=True, filename="End.mkv"),
            ],
            merge_kept_segments=True,
            merged_output_filename="Trimmed.mkv",
        )
        argv_m = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg_merged)
        assert argv_m[argv_m.index("--split") + 1] == "parts:-00:02:15.000,+01:42:00.000-"

        # Case C: Keep only middle segment (closed bounds both sides)
        cfg_mid = SplitJobConfig(
            mode="timeline",
            cut_points_ms=[60_000, 120_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=False, filename="Intro.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=120_000, keep=True, filename="Body.mkv"),
                SplitSegmentSpec(start_ms=120_000, end_ms=None, keep=False, filename="Outro.mkv"),
            ],
        )
        argv_mid = build_mkvmerge_split_command(Path("/m/In.mkv"), Path("/m/out-%03d.mkv"), cfg_mid)
        assert argv_mid[argv_mid.index("--split") + 1] == "parts:00:01:00.000-00:02:00.000"

    def test_size_split_command_and_planned_outputs(self) -> None:
        cfg = SplitJobConfig(mode="size", max_size_mb=4096, base_filename="BigMovie")
        argv = build_mkvmerge_split_command(Path("/m/BigMovie.mkv"), Path("/m/p-%03d.mkv"), cfg)
        assert argv[argv.index("--split") + 1] == "size:4096M"

        names, est = compute_split_planned_outputs(
            cfg, source_size_bytes=10 * 1024 * 1024 * 1024
        )
        assert est == 3
        assert names == [
            "BigMovie - Part 01.mkv",
            "BigMovie - Part 02.mkv",
            "BigMovie - Part 03.mkv",
        ]

        # Fix #4: >10 parts -> preview truncates to 10 + ellipsis, but all_expected returns all 15
        cfg15 = SplitJobConfig(mode="size", max_size_mb=100, base_filename="Series")
        all_names, est15 = compute_split_all_expected_outputs(
            cfg15, source_size_bytes=15 * 100 * 1024 * 1024
        )
        preview_names, _ = compute_split_planned_outputs(
            cfg15, source_size_bytes=15 * 100 * 1024 * 1024
        )
        assert est15 == 15
        assert len(all_names) == 15
        assert "Series - Part 12.mkv" in all_names
        assert len(preview_names) == 11
        assert preview_names[-1].startswith("…")

    def test_join_command_uses_plus_syntax_never_brackets_guardrail_4(self) -> None:
        """Guardrail #4: emit `+` syntax rather than `[ ... ]` so copied CLI is zsh-safe."""
        parts = [Path("/m/Disc1.mkv"), Path("/m/Disc2.mkv"), Path("/m/Disc3.mkv")]
        argv = build_mkvmerge_join_command(parts, Path("/m/Full.mkv"), generate_boundary_chapters=True)
        assert "[" not in argv
        assert "]" not in argv
        assert argv == [
            "mkvmerge",
            "--gui-mode",
            "-o",
            "/m/Full.mkv",
            "--generate-chapters",
            "when-appending",
            "/m/Disc1.mkv",
            "+",
            "/m/Disc2.mkv",
            "+",
            "/m/Disc3.mkv",
        ]

        argv_no_ch = build_mkvmerge_join_command(parts[:2], Path("/m/Full.mkv"), generate_boundary_chapters=False)
        assert "--generate-chapters" not in argv_no_ch
        assert argv_no_ch[-3:] == ["/m/Disc1.mkv", "+", "/m/Disc2.mkv"]


# ---------------------------------------------------------------------------
# 3. Strict Join Compatibility Preflight (Guardrail #3)
# ---------------------------------------------------------------------------
class TestStrictJoinCompatibilityPreflight:
    def test_identical_streams_are_compatible(self) -> None:
        r1 = _make_media_row(file_id=1, filename="Part 1.mkv")
        r2 = _make_media_row(file_id=2, filename="Part 2.mkv")
        rep = analyze_join_compatibility([r1, r2])
        assert rep.status == AppConstants.JOIN_COMPAT_COMPATIBLE
        assert rep.can_join is True
        assert rep.issues == []
        assert rep.total_size_bytes == 2_000_000
        assert rep.total_duration_us == 1_200_000_000

    @pytest.mark.parametrize(
        ("override_kwargs", "expected_snippet"),
        [
            ({"video_tracks_count": 2}, "video track(s)"),
            ({"video_codec": "AVC/H.264/MPEG-4p10"}, "codec"),
            ({"pixel_dimensions": "3840x2160", "resolution": "4K"}, "dimensions"),
            ({"video_bit_depth": 8}, "bit depth"),
            ({"video_dynamic_range": "HDR10"}, "HDR/dynamic range"),
            ({"video_dynamic_range": "DV", "video_dv_profile": "Profile 8.1"}, "HDR/dynamic range"),
            (
                {
                    "audio_tracks": [
                        {"codec": "E-AC-3", "channels": 6, "sample_rate": 48000, "language": "eng"},
                        {"codec": "AAC", "channels": 2, "sample_rate": 48000, "language": "hin"},
                    ]
                },
                "audio track(s)",
            ),
            (
                {"audio_tracks": [{"codec": "AC-3", "channels": 6, "sample_rate": 48000, "language": "eng"}]},
                "audio #1 codec",
            ),
            (
                {"audio_tracks": [{"codec": "E-AC-3", "channels": 2, "sample_rate": 48000, "language": "eng"}]},
                "channels",
            ),
            (
                {"audio_tracks": [{"codec": "E-AC-3", "channels": 6, "sample_rate": 44100, "language": "eng"}]},
                "sample rate",
            ),
            ({"audio_before_video": True}, "audio/video track order"),
        ],
    )
    def test_strict_stream_mismatches_block_join(
        self, override_kwargs: dict[str, Any], expected_snippet: str
    ) -> None:
        r1 = _make_media_row(file_id=1, filename="Part 1.mkv")
        r2 = _make_media_row(file_id=2, filename="Part 2.mkv", **override_kwargs)
        rep = analyze_join_compatibility([r1, r2])
        assert rep.status == AppConstants.JOIN_COMPAT_INCOMPATIBLE
        assert rep.can_join is False
        assert any(
            i.severity == "error" and expected_snippet.lower() in i.message.lower()
            for i in rep.issues
        ), f"Expected error mentioning {expected_snippet!r}, got {rep.issues}"

    def test_benign_differences_emit_warning_and_allow_join(self) -> None:
        r1 = _make_media_row(file_id=1, filename="Part 1.mkv", subtitle_count=2, chapters_count=5)
        r2 = _make_media_row(
            file_id=2,
            filename="Part 2.mkv",
            audio_tracks=[{"codec": "E-AC-3", "channels": 6, "sample_rate": 48000, "language": "hin"}],
            subtitle_count=0,
            chapters_count=0,
        )
        rep = analyze_join_compatibility([r1, r2])
        assert rep.status == AppConstants.JOIN_COMPAT_WARNING
        assert rep.can_join is True
        assert all(i.severity == "warning" for i in rep.issues)
        assert len(rep.issues) == 3  # language tag + subtitle count + chapters count


# ---------------------------------------------------------------------------
# 4. Staging Directory Isolation & Orphan Sweeper (Guardrail #5)
# ---------------------------------------------------------------------------
class TestSplitStagingIsolationGuardrail5:
    def test_paths_and_watcher_ignore_split_staging_dirs(self, tmp_path: Path) -> None:
        staging_file = tmp_path / "movies" / ".mkvforge_split_job123" / "part-001.mkv"
        staging_file.parent.mkdir(parents=True, exist_ok=True)
        staging_file.write_bytes(b"chunk")

        assert is_mkvforge_staging_path(staging_file) is True
        assert is_mkvforge_staging_path(Path("movies/.mkvforge_split_abc/part-001.mkv")) is True
        assert is_supported_media_file(staging_file) is False

        assert should_watch_fs_event(Change.added, str(staging_file)) is False
        assert should_watch_fs_event(Change.modified, str(staging_file)) is False
        assert is_watchable_media_path(staging_file) is False
        assert is_temp_or_partial_rel_path("movies/.mkvforge_split_job123/part-001.mkv") is True

    def test_scanner_skips_split_staging_dir(self, tmp_path: Path) -> None:
        from app.services.scanner import _discover_media_files

        storage = tmp_path / "media"
        staging = storage / ".mkvforge_split_abc99"
        staging.mkdir(parents=True)
        (staging / "part-001.mkv").write_bytes(b"staging-chunk")
        nested_staging = storage / "movies" / ".mkvforge_split_job42"
        nested_staging.mkdir(parents=True)
        (nested_staging / "part-002.mkv").write_bytes(b"nested-staging-chunk")
        real_movie = storage / "movies" / "RealMovie.mkv"
        real_movie.write_bytes(b"real-movie")

        discovered, stat_errors = _discover_media_files(storage)
        assert stat_errors == 0
        assert [d.rel_filepath for d in discovered] == ["movies/RealMovie.mkv"]

    def test_orphan_sweeper_removes_abandoned_split_staging_dirs(self, tmp_path: Path) -> None:
        storage = tmp_path / "media"
        staging = storage / "shows" / ".mkvforge_split_deadbeef"
        staging.mkdir(parents=True)
        (staging / "part-001.mkv").write_bytes(b"stale")
        real_mkv = storage / "shows" / "RealEpisode.mkv"
        real_mkv.write_bytes(b"keep-me")

        removed = sweep_orphaned_temp_files(storage)
        assert removed >= 1
        assert not staging.exists()
        assert real_mkv.is_file()

    def test_watcher_active_job_ownership_covers_split_and_join_targets(self) -> None:
        from app.services.watcher import _extract_job_target_paths

        split_row = {
            "filepath": "movies/Film.mkv",
            "config_json": json.dumps(
                {
                    "operation": "split",
                    "split_config": {
                        "mode": "timeline",
                        "destination_folder": "/out",
                        "segments": [
                            {"start_ms": 0, "end_ms": 60_000, "keep": True, "filename": "P1.mkv"},
                            {"start_ms": 60_000, "end_ms": None, "keep": False, "filename": "P2.mkv"},
                        ],
                    },
                }
            ),
        }
        split_owned = _extract_job_target_paths(split_row)
        assert "movies/Film.mkv" in split_owned
        assert "out/P1.mkv" in split_owned
        assert "out/P2.mkv" not in split_owned

        join_row = {
            "filepath": "discs/D1.mkv",
            "config_json": json.dumps(
                {
                    "operation": "join",
                    "join_config": {
                        "part_filepaths": ["discs/D1.mkv", "discs/D2.mkv"],
                        "destination_folder": "/merged",
                        "output_filename": "Full.mkv",
                    },
                }
            ),
        }
        join_owned = _extract_job_target_paths(join_row)
        assert {"discs/D1.mkv", "discs/D2.mkv", "merged/Full.mkv"}.issubset(join_owned)

    def test_job_repo_locks_secondary_join_parts_and_folders(self, tmp_path: Path) -> None:
        """Fix #1: JobRepository.get_active_job_for_filepath & get_active_job_in_folder protect Part #2..#N."""
        from app.db.connection import DatabaseManager
        from app.db.repositories import JobRepository

        db = DatabaseManager(tmp_path / "lock_test.db")
        db.initialize()
        job_repo = JobRepository(db)
        job_repo.create_job(
            job_id="join-lock-1",
            filepath="folderA/Disc1.mkv",
            config_json=json.dumps(
                {
                    "operation": "join",
                    "join_config": {
                        "part_filepaths": ["folderA/Disc1.mkv", "folderB/Disc2.mkv"],
                        "destination_folder": "/out",
                        "output_filename": "Full.mkv",
                    },
                }
            ),
        )
        hit_part2 = job_repo.get_active_job_for_filepath("folderB/Disc2.mkv")
        assert hit_part2 is not None and hit_part2["id"] == "join-lock-1"
        hit_folder_b = job_repo.get_active_job_in_folder("/folderB")
        assert hit_folder_b is not None and hit_folder_b["id"] == "join-lock-1"
        assert job_repo.get_active_job_for_filepath("folderC/Other.mkv") is None
        assert job_repo.get_active_job_in_folder("/folderC") is None


# ---------------------------------------------------------------------------
# 5. Execute Split & Join Jobs (Strict Output Count Guard, Rollback, Delete Safety)
# ---------------------------------------------------------------------------
class TestExecuteSplitAndJoinJobs:
    async def test_execute_split_job_commits_exact_match_and_optionally_deletes_original(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "media"
        storage.mkdir()
        src = storage / "Film.mkv"
        src.write_bytes(b"original-movie-bytes")

        split_cfg = SplitJobConfig(
            mode="timeline",
            destination_folder="/",
            delete_original=True,
            cut_points_ms=[60_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=True, filename="Film - Part 01.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=None, keep=True, filename="Film - Part 02.mkv"),
            ],
        )

        async def _fake_mkvmerge(argv: list[str], **_kwargs: Any) -> tuple[int, list[str]]:
            out_pattern = Path(argv[argv.index("-o") + 1])
            (out_pattern.parent / "part-001.mkv").write_bytes(b"part-one")
            (out_pattern.parent / "part-002.mkv").write_bytes(b"part-two")
            return 0, []

        from app.services.folder_sync import FolderReconcileCache
        from app.services.library_events import LibraryEventBroker

        broker = LibraryEventBroker(coalesce_sec=0)
        folder_cache = FolderReconcileCache()
        fake_scanner = AsyncMock()
        fake_scanner.probe_single_file = AsyncMock(
            side_effect=[{"id": 101}, {"id": 102}]
        )

        with patch(
            "app.services.split_join_service._run_mkvmerge_with_progress",
            side_effect=_fake_mkvmerge,
        ):
            res = await execute_split_job(
                src,
                split_cfg,
                job_id="split-ok-1",
                storage_root=storage,
                scanner=fake_scanner,
                folder_cache=folder_cache,
                library_broker=broker,
            )

        assert (storage / "Film - Part 01.mkv").read_bytes() == b"part-one"
        assert (storage / "Film - Part 02.mkv").read_bytes() == b"part-two"
        assert not src.exists()
        assert res.replaced_mp4_deleted is True
        assert fake_scanner.probe_single_file.await_count == 2
        broker.close()
        # Staging dir cleaned up
        assert not list(storage.glob(".mkvforge_split_*"))

    async def test_execute_split_job_aborts_on_output_count_mismatch_and_preserves_original_guardrail_2(
        self, tmp_path: Path
    ) -> None:
        """Guardrail #2: if mkvmerge produces fewer/more files than expected, abort and NEVER delete original."""
        storage = tmp_path / "media"
        storage.mkdir()
        src = storage / "Film.mkv"
        src.write_bytes(b"precious-original")

        split_cfg = SplitJobConfig(
            mode="timeline",
            destination_folder="/",
            delete_original=True,  # Must NOT delete original on mismatch!
            cut_points_ms=[60_000, 120_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=True, filename="P1.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=120_000, keep=True, filename="P2.mkv"),
                SplitSegmentSpec(start_ms=120_000, end_ms=None, keep=True, filename="P3.mkv"),
            ],
        )

        async def _fake_mkvmerge_short(argv: list[str], **_kwargs: Any) -> tuple[int, list[str]]:
            out_pattern = Path(argv[argv.index("-o") + 1])
            # Only produced 2 files instead of 3!
            (out_pattern.parent / "part-001.mkv").write_bytes(b"p1")
            (out_pattern.parent / "part-002.mkv").write_bytes(b"p2")
            return 0, []

        with patch(
            "app.services.split_join_service._run_mkvmerge_with_progress",
            side_effect=_fake_mkvmerge_short,
        ):
            with pytest.raises(SplitJoinError, match="Expected 3 output file"):
                await execute_split_job(
                    src,
                    split_cfg,
                    job_id="split-mismatch",
                    storage_root=storage,
                )

        # Original untouched, zero outputs committed, staging dir cleaned
        assert src.read_bytes() == b"precious-original"
        assert not (storage / "P1.mkv").exists()
        assert not (storage / "P2.mkv").exists()
        assert not (storage / "P3.mkv").exists()
        assert not list(storage.glob(".mkvforge_split_*"))

    async def test_execute_split_job_refuses_destination_collision(self, tmp_path: Path) -> None:
        storage = tmp_path / "media"
        storage.mkdir()
        src = storage / "Film.mkv"
        src.write_bytes(b"src")
        existing = storage / "P1.mkv"
        existing.write_bytes(b"do-not-overwrite")

        split_cfg = SplitJobConfig(
            mode="timeline",
            destination_folder="/",
            cut_points_ms=[60_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=60_000, keep=True, filename="P1.mkv"),
                SplitSegmentSpec(start_ms=60_000, end_ms=None, keep=True, filename="P2.mkv"),
            ],
        )

        with pytest.raises(TargetFileCollisionError):
            await execute_split_job(
                src,
                split_cfg,
                job_id="split-collide",
                storage_root=storage,
            )
        assert existing.read_bytes() == b"do-not-overwrite"
        assert src.read_bytes() == b"src"

    async def test_execute_join_job_commits_atomically_and_cleans_up_on_failure(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "media"
        storage.mkdir()
        p1 = storage / "Disc1.mkv"
        p2 = storage / "Disc2.mkv"
        p1.write_bytes(b"disc-1")
        p2.write_bytes(b"disc-2")

        join_cfg = JoinJobConfig(
            part_filepaths=["Disc1.mkv", "Disc2.mkv"],
            destination_folder="/",
            output_filename="FullMovie.mkv",
            generate_boundary_chapters=True,
            delete_originals=True,
        )

        # 1. Failure cleans up temp file and preserves originals
        async def _fake_fail(argv: list[str], **_kwargs: Any) -> tuple[int, list[str]]:
            Path(argv[argv.index("-o") + 1]).write_bytes(b"partial-garbage")
            raise SplitJoinError("simulated failure")

        with patch(
            "app.services.split_join_service._run_mkvmerge_with_progress",
            side_effect=_fake_fail,
        ):
            with pytest.raises(SplitJoinError):
                await execute_join_job(join_cfg, storage_root=storage)

        assert p1.is_file() and p2.is_file()
        assert not (storage / "FullMovie.mkv").exists()
        assert not list(storage.glob("*.mkvforge.tmp"))

        # 2. Success commits joined output and deletes originals
        async def _fake_ok(argv: list[str], **_kwargs: Any) -> tuple[int, list[str]]:
            Path(argv[argv.index("-o") + 1]).write_bytes(b"joined-complete")
            return 0, []

        from app.services.folder_sync import FolderReconcileCache
        from app.services.library_events import LibraryEventBroker

        broker = LibraryEventBroker(coalesce_sec=0)
        folder_cache = FolderReconcileCache()
        fake_scanner = AsyncMock()
        fake_scanner.probe_single_file = AsyncMock(return_value={"id": 201})

        with patch(
            "app.services.split_join_service._run_mkvmerge_with_progress",
            side_effect=_fake_ok,
        ):
            res = await execute_join_job(
                join_cfg,
                storage_root=storage,
                scanner=fake_scanner,
                folder_cache=folder_cache,
                library_broker=broker,
            )

        assert res.output_rel_filepath == "FullMovie.mkv"
        assert (storage / "FullMovie.mkv").read_bytes() == b"joined-complete"
        assert not p1.exists() and not p2.exists()
        fake_scanner.probe_single_file.assert_awaited_once_with("FullMovie.mkv")
        broker.close()


# ---------------------------------------------------------------------------
# 6. Job History Summary Chips
# ---------------------------------------------------------------------------
class TestSplitJoinJobSummaries:
    def test_split_and_join_job_summary_chips(self) -> None:
        split_cfg = {
            "operation": "split",
            "split_config": {
                "mode": "timeline",
                "destination_folder": "/out",
                "delete_original": True,
                "cut_points_ms": [60_000, 120_000],
                "segments": [
                    {"start_ms": 0, "end_ms": 60_000, "keep": True, "filename": "A.mkv"},
                    {"start_ms": 60_000, "end_ms": 120_000, "keep": False, "filename": "B.mkv"},
                    {"start_ms": 120_000, "end_ms": None, "keep": True, "filename": "C.mkv"},
                ],
                "merge_kept_segments": True,
                "merged_output_filename": "Trimmed.mkv",
            },
        }
        op_mode, s_chips = summarize_job_changes(
            json.dumps(split_cfg),
            filepath="Movie.mkv",
            output_filepath="out/Trimmed.mkv",
        )
        assert op_mode == AppConstants.JOB_OP_SPLIT
        labels = [c.label for c in s_chips]
        assert any("Trim & merge 2 segments" in lbl for lbl in labels)
        assert any("Original deleted" in lbl for lbl in labels)

        join_cfg = {
            "operation": "join",
            "join_config": {
                "part_filepaths": ["D1.mkv", "D2.mkv", "D3.mkv"],
                "destination_folder": "/",
                "output_filename": "Joined.mkv",
                "generate_boundary_chapters": True,
                "delete_originals": False,
            },
        }
        j_mode, j_chips = summarize_job_changes(
            json.dumps(join_cfg),
            filepath="D1.mkv",
            output_filepath="Joined.mkv",
        )
        assert j_mode == AppConstants.JOB_OP_JOIN
        j_labels = [c.label for c in j_chips]
        assert any("Joined 3 parts" in lbl for lbl in j_labels)
        assert any("Boundary chapters" in lbl for lbl in j_labels)


# ---------------------------------------------------------------------------
# 7. Real mkvmerge + ffmpeg End-to-End Round-Trip (Lossless Split -> Join)
# ---------------------------------------------------------------------------
@pytest.mark.skipif(
    not (shutil.which("mkvmerge") and shutil.which("ffmpeg")),
    reason="mkvmerge and ffmpeg required for real lossless round-trip test",
)
class TestRealMkvmergeSplitJoinRoundTrip:
    async def test_real_lossless_split_and_rejoin_round_trip(self, tmp_path: Path) -> None:
        storage = tmp_path / "media"
        storage.mkdir()
        src = storage / "Sample.mkv"

        # Generate a 6-second synthetic MKV with keyframes every 1 second
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc=duration=6:size=320x240:rate=24",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=6:sample_rate=48000",
                "-c:v",
                "libx264",
                "-g",
                "24",
                "-keyint_min",
                "24",
                "-sc_threshold",
                "0",
                "-c:a",
                "aac",
                str(src),
            ],
            check=True,
            capture_output=True,
        )

        # Split at 3s into 2 parts
        split_cfg = SplitJobConfig(
            mode="timeline",
            destination_folder="/",
            delete_original=False,
            cut_points_ms=[3_000],
            segments=[
                SplitSegmentSpec(start_ms=0, end_ms=3_000, keep=True, filename="Sample - Part 01.mkv"),
                SplitSegmentSpec(start_ms=3_000, end_ms=None, keep=True, filename="Sample - Part 02.mkv"),
            ],
        )
        await execute_split_job(src, split_cfg, job_id="real-split", storage_root=storage)

        p1 = storage / "Sample - Part 01.mkv"
        p2 = storage / "Sample - Part 02.mkv"
        assert p1.is_file() and p1.stat().st_size > 0
        assert p2.is_file() and p2.stat().st_size > 0

        # Re-join the 2 parts with boundary chapters using `+` syntax
        join_cfg = JoinJobConfig(
            part_filepaths=["Sample - Part 01.mkv", "Sample - Part 02.mkv"],
            destination_folder="/",
            output_filename="Sample - Rejoined.mkv",
            generate_boundary_chapters=True,
            delete_originals=False,
        )
        res = await execute_join_job(join_cfg, storage_root=storage)
        rejoined = storage / "Sample - Rejoined.mkv"
        assert res.output_rel_filepath == "Sample - Rejoined.mkv"
        assert rejoined.is_file() and rejoined.stat().st_size > 0


# ---------------------------------------------------------------------------
# 8. Frontend Engine & Controller Node VM Tests (Guardrail #1 + Full Lifecycle)
# ---------------------------------------------------------------------------
class TestSplitJoinFrontendJs:
    def test_engine_and_controller_node_vm_lifecycle(self) -> None:
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const apiCalls = [];
        const toasts = [];

        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL: {{ createObjectURL: () => "blob:mock", revokeObjectURL: () => {{}} }},
          URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://localhost" }},
          history: {{ replaceState: () => {{}} }},
          document: {{ visibilityState: "visible", readyState: "loading", addEventListener: () => {{}} }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async (url, opts = {{}}) => {{
            const method = (opts.method || "GET").toUpperCase();
            const body = opts.body ? JSON.parse(opts.body) : null;
            apiCalls.push({{ method, url, body }});
            if (url.includes("/chapters")) {{
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  chapters: [
                    {{ start_ms: 0, title: "Intro" }},
                    {{ start_ms: 60000, title: "Act I" }},
                    {{ start_ms: 180000, title: "Finale" }},
                  ],
                }}),
              }};
            }}
            if (url.endsWith("/split/preview")) {{
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  mode: body.split_config.mode,
                  destination_folder: "/",
                  planned_outputs: body.split_config.mode === "size"
                    ? ["Movie - Part 01.mkv", "Movie - Part 02.mkv"]
                    : body.split_config.segments.filter((s) => s.keep).map((s) => s.filename),
                  estimated_parts_count: 2,
                  collisions: [],
                  disk_space_ok: true,
                  command: "mkvmerge --gui-mode -o out.mkv --split parts:-00:01:00.000 Movie.mkv",
                  argv: ["mkvmerge"],
                }}),
              }};
            }}
            if (url.endsWith("/join/preview")) {{
              const hasBad = body.file_ids.includes(99);
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  status: hasBad ? "incompatible" : "compatible",
                  can_join: !hasBad,
                  parts: [],
                  issues: hasBad ? [{{ severity: "error", message: "Video codec mismatch" }}] : [],
                  destination_folder: "/",
                  output_rel_filepath: body.output_filename,
                  collision_exists: false,
                  total_size_bytes: 2000,
                  total_duration_us: 600000000,
                  disk_space_ok: true,
                  command: "mkvmerge --gui-mode -o Out.mkv Part1.mkv + Part2.mkv",
                  argv: ["mkvmerge"],
                }}),
              }};
            }}
            return {{ ok: true, status: 200, json: async () => ({{ jobs: [], active_jobs: [], items: [] }}) }};
          }},
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of [
          "constants.js", "formatters.js", "api.js", "folder_tree.js",
          "chapters.js", "editor.js", "chapters_controller.js",
          "split_join_engine.js", "split_join_controller.js",
          "toast_stack.js", "batch.js", "job_lanes.js", "app.js"
        ]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(_JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}

        const SJ = ctx.MKVForgeSplitJoin;
        const C = ctx.MKVForgeConstants;
        const app = ctx.mkvForgeApp();
        app.showToast = (msg, kind) => toasts.push({{ msg, kind }});
        app.loadJobs = async () => {{}};
        app.openJobsDrawer = () => {{}};

        (async () => {{
          // 1. Pure Engine checks
          const sorted = SJ.naturalSortJoinFiles([
            {{ filename: "LOTR - Part 10.mkv" }},
            {{ filename: "LOTR - Part 2.mkv" }},
            {{ filename: "LOTR - Part 1.mkv" }},
          ]);
          const suggested = SJ.suggestJoinedFilename(sorted);
          const estParts = SJ.estimateSizeSplitCount(10 * 1024 * 1024 * 1024, 4096);

          // 2. Open Split Modal (works with container nested shape from Info modal too)
          await app.openSplitModal({{
            id: 7, filepath: "Movie.mkv", filename: "Movie.mkv", folder: "/",
            container: {{ size_bytes: 9_000_000_000, duration_us: 300_000_000 }},
          }});
          const initialMode = app.splitModal.mode;
          const loadedChapters = app.splitModal.chapters.length;

          // Apply chapters -> builds 3 segments
          app.applySplitAllChapters();
          const segCountAfterChapters = app.splitModal.segments.length;
          // Uncheck middle segment -> enables Merge Kept toggle
          app.toggleSplitSegmentKeep(1);
          const showMergeToggle = app.splitShowMergeToggle();
          const keptCount = app.splitKeptCount();

          // Guardrail #1: Switch to separate By Size mode & verify payload switches cleanly
          app.switchSplitToSizeMode(4096);
          const sizeMode = app.splitModal.mode;
          const sizePayload = SJ.buildSplitPayload(app.splitModal);
          // Undo restores timeline mode + kept state
          app.undoSplitEdit();
          const modeAfterUndo = app.splitModal.mode;

          // 3. Join Modal: compatible vs incompatible blocking
          app.files = [
            {{ id: 10, filepath: "Film Part 2.mkv", filename: "Film Part 2.mkv", folder: "/", size_bytes: 1000, duration_us: 300_000_000 }},
            {{ id: 11, filepath: "Film Part 1.mkv", filename: "Film Part 1.mkv", folder: "/", size_bytes: 1000, duration_us: 300_000_000 }},
            {{ id: 99, filepath: "Bad.mkv", filename: "Bad.mkv", folder: "/", size_bytes: 1000, duration_us: 300_000_000 }},
          ];
          app.openJoinModal([10, 11]);
          await new Promise((r) => setTimeout(r, 20));
          const joinFirstOrder = app.joinModal.parts.map((p) => p.filename);
          const joinCompatCanSubmit = app.joinCanSubmit();
          app.moveJoinPart(0, 1);
          const joinReordered = app.joinModal.parts.map((p) => p.filename);

          app.openJoinModal([10, 99]);
          await new Promise((r) => setTimeout(r, 20));
          const joinIncompatCanSubmit = app.joinCanSubmit();

          console.log(JSON.stringify({{
            sorted: sorted.map((f) => f.filename),
            suggested,
            estParts,
            initialMode,
            loadedChapters,
            segCountAfterChapters,
            showMergeToggle,
            keptCount,
            sizeMode,
            sizePayloadMode: sizePayload.mode,
            sizePayloadMb: sizePayload.max_size_mb,
            modeAfterUndo,
            joinFirstOrder,
            joinCompatCanSubmit,
            joinReordered,
            joinIncompatCanSubmit,
          }}));
        }})();
        """
        proc = subprocess.run(
            ["node", "-e", script],
            check=True,
            capture_output=True,
            text=True,
        )
        out = json.loads(proc.stdout.strip())
        assert out["sorted"] == ["LOTR - Part 1.mkv", "LOTR - Part 2.mkv", "LOTR - Part 10.mkv"]
        assert out["suggested"] == "LOTR.mkv"
        assert out["estParts"] == 3
        assert out["initialMode"] == "timeline"
        assert out["loadedChapters"] == 3
        assert out["segCountAfterChapters"] == 3
        assert out["showMergeToggle"] is True
        assert out["keptCount"] == 2
        assert out["sizeMode"] == "size"
        assert out["sizePayloadMode"] == "size"
        assert out["sizePayloadMb"] == 4096
        assert out["modeAfterUndo"] == "timeline"
        assert out["joinFirstOrder"] == ["Film Part 1.mkv", "Film Part 2.mkv"]
        assert out["joinCompatCanSubmit"] is True
        assert out["joinReordered"] == ["Film Part 2.mkv", "Film Part 1.mkv"]
        assert out["joinIncompatCanSubmit"] is False

    def test_scan_scenes_density_switch_abort_and_204_retry(self) -> None:
        """Regression test: switching density aborts prior run, retries transient 204, and never fakes 24/24 on abort."""
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const fetchLog = [];
        let seen204Once = false;
        let abortCount = 0;

        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL: {{ createObjectURL: () => "blob:frame-" + Math.random(), revokeObjectURL: () => {{}} }},
          URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://localhost" }},
          history: {{ replaceState: () => {{}} }},
          document: {{ visibilityState: "visible", readyState: "loading", addEventListener: () => {{}} }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async (url, opts = {{}}) => {{
            if (url.includes("/chapters")) {{
              return {{ ok: true, status: 200, json: async () => ({{ chapters: [] }}) }};
            }}
            if (url.includes("/frame")) {{
              fetchLog.push({{ url, cache: opts.cache }});
              if (opts.signal) {{
                opts.signal.addEventListener("abort", () => {{ abortCount += 1; }});
              }}
              if (opts.signal && opts.signal.aborted) {{
                const e = new Error("Aborted");
                e.name = "AbortError";
                throw e;
              }}
              // Simulate one transient 204 No Content on the very first tile, then succeed on retry
              if (!seen204Once) {{
                seen204Once = true;
                return {{ ok: true, status: 204 }};
              }}
              return {{ ok: true, status: 200, blob: async () => ({{ size: 128 }}) }};
            }}
            return {{ ok: true, status: 200, json: async () => ({{}}) }};
          }},
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of [
          "constants.js", "formatters.js", "api.js", "folder_tree.js",
          "chapters.js", "editor.js", "chapters_controller.js",
          "split_join_engine.js", "split_join_controller.js",
          "toast_stack.js", "batch.js", "job_lanes.js", "app.js"
        ]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(_JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}

        const app = ctx.mkvForgeApp();
        (async () => {{
          await app.openSplitModal({{
            id: 42, filepath: "Bunny.mkv", filename: "Bunny.mkv", folder: "/",
            size_bytes: 50000000, duration_us: 600_000_000,
          }});
          // 1. Start Detailed 40, then immediately switch to Compact 12 -> prior controller aborted, all 12 load (even with 204 retry)
          app.splitModal.scanOpen = true;
          const p40 = app.selectSplitScanDensity(40);
          app.selectSplitScanDensity(12);
          await p40;
          await new Promise((r) => setTimeout(r, 250));
          const afterSwitchLoaded = app.splitModal.scanLoadedCount;
          const afterSwitchTotal = app.splitModal.scanTotalCount;
          const afterSwitchUrls = app.splitModal.scanTiles.filter((t) => Boolean(t.url)).length;
          const usedDefaultCache = fetchLog.every((e) => e.cache === "default");

          // 2. Abort mid-scan via stopSplitScanScenesGrid -> loaded count MUST NOT falsely reach 24/24
          const p24 = app.selectSplitScanDensity(24);
          app.stopSplitScanScenesGrid();
          await p24;
          const afterStopLoaded = app.splitModal.scanLoadedCount;
          const afterStopTotal = app.splitModal.scanTotalCount;

          console.log(JSON.stringify({{
            abortCount,
            afterSwitchLoaded,
            afterSwitchTotal,
            afterSwitchUrls,
            usedDefaultCache,
            afterStopLoaded,
            afterStopTotal,
          }}));
        }})();
        """
        proc = subprocess.run(
            ["node", "-e", script],
            check=True,
            capture_output=True,
            text=True,
        )
        out = json.loads(proc.stdout.strip())
        assert out["abortCount"] >= 1
        assert out["afterSwitchLoaded"] == 12
        assert out["afterSwitchTotal"] == 12
        assert out["afterSwitchUrls"] == 12
        assert out["usedDefaultCache"] is True
        assert out["afterStopLoaded"] < out["afterStopTotal"]

    def test_ux_upgrades_and_engineering_fixes_node_vm(self) -> None:
        """Verify Fix #3/#5/#6 and UX #1..#9 in split_join_engine.js & split_join_controller.js."""
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const apiCalls = [];

        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL: {{ createObjectURL: () => "blob:mock", revokeObjectURL: () => {{}} }},
          URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://localhost" }},
          history: {{ replaceState: () => {{}} }},
          document: {{ visibilityState: "visible", readyState: "loading", addEventListener: () => {{}} }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async (url, opts = {{}}) => {{
            const method = (opts.method || "GET").toUpperCase();
            const body = opts.body ? JSON.parse(opts.body) : null;
            apiCalls.push({{ method, url, body }});
            if (url === "/api/files/88") {{
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  id: 88, filepath: "Film Part 2.mkv", filename: "Film Part 2.mkv", folder: "/",
                  container: {{ size_bytes: 2000, duration_us: 300_000_000 }},
                  resolution: "1080p", video_codec: "HEVC",
                }}),
              }};
            }}
            if (url.includes("/chapters")) {{
              return {{ ok: true, status: 200, json: async () => ({{ chapters: [] }}) }};
            }}
            if (url.endsWith("/split/preview")) {{
              const firstName = body.split_config.mode === "size"
                ? `${{body.split_config.base_filename}} - Part 01.mkv`
                : body.split_config.segments.filter((s) => s.keep)[0].filename;
              const collides = firstName === "Movie - Part 01.mkv";
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  mode: body.split_config.mode,
                  destination_folder: "/",
                  planned_outputs: [firstName],
                  estimated_parts_count: 2,
                  collisions: collides ? [firstName] : [],
                  disk_space_ok: true,
                  command: "mkvmerge ...",
                  argv: ["mkvmerge"],
                }}),
              }};
            }}
            if (url.endsWith("/split")) {{
              return {{
                ok: true, status: 202,
                json: async () => ({{ job: {{ id: "s1", status: "queued" }}, planned_outputs: ["A.mkv"] }}),
              }};
            }}
            if (url.endsWith("/join/preview")) {{
              const collides = body.output_filename === "Film.mkv";
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  status: "compatible",
                  can_join: !collides,
                  parts: [
                    {{ file_id: 10, video_bit_depth: 10, video_dynamic_range: "HDR10", audio_summary: "EAC3 6ch eng", subtitle_count: 1 }},
                    {{ file_id: 88, video_bit_depth: 10, video_dynamic_range: "HDR10", audio_summary: "EAC3 6ch eng", subtitle_count: 0 }},
                  ],
                  issues: [],
                  destination_folder: "/",
                  output_rel_filepath: body.output_filename,
                  collision_exists: collides,
                  total_size_bytes: 4000,
                  total_duration_us: 600_000_000,
                  disk_space_ok: true,
                  command: "mkvmerge --gui-mode -o Out.mkv A.mkv + B.mkv",
                  argv: ["mkvmerge"],
                }}),
              }};
            }}
            return {{ ok: true, status: 200, json: async () => ({{ jobs: [], active_jobs: [], items: [] }}) }};
          }},
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of [
          "constants.js", "formatters.js", "api.js", "folder_tree.js",
          "chapters.js", "editor.js", "chapters_controller.js",
          "split_join_engine.js", "split_join_controller.js",
          "toast_stack.js", "batch.js", "job_lanes.js", "app.js"
        ]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(_JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}

        const SJ = ctx.MKVForgeSplitJoin;
        const app = ctx.mkvForgeApp();
        app.userSettings = {{ confirm_delete_file: true }};
        app.showToast = () => {{}};
        app.loadJobs = async () => {{}};
        app.openJobsDrawer = () => {{}};

        (async () => {{
          // Engine collision suffix & small-file check
          const suf1 = SJ.appendCollisionSuffix("Movie - Part 01.mkv");
          const suf2 = SJ.appendCollisionSuffix(suf1);
          const exceeds = SJ.isSizeTargetExceedingFile(1500 * 1024 * 1024, 4096);

          // Split modal: hover timeline, keyboard nudge + Enter cut, dynamic CTA, Fix #3 loading lock, Auto-Rename, Clear Cuts + Undo, Fix #5 styled confirm modal
          await app.openSplitModal({{
            id: 5, filepath: "Movie.mkv", filename: "Movie.mkv", folder: "/",
            size_bytes: 1500 * 1024 * 1024, duration_us: 300_000_000,
          }});
          app.onSplitTimelineMove({{ currentTarget: {{ getBoundingClientRect: () => ({{ left: 0, width: 100 }}) }}, clientX: 50 }});
          const hoverMs = app.splitModal.hoverTimelineMs;
          app.onSplitTimelineLeave();
          const hoverAfterLeave = app.splitModal.hoverTimelineMs;

          // Draft peek + keyboard shortcuts
          app.splitModal.draftPeek = {{ tsMs: 100000, timeText: "00:01:40", loading: false, frames: [] }};
          let prevented = 0;
          app.handleSplitKeydown({{ key: "Enter", target: {{ tagName: "DIV" }}, preventDefault: () => {{ prevented += 1; }} }});
          const cutsAfterEnter = app.splitModal.cutPointsMs.length;
          const labelTwoFiles = app.splitSubmitLabel();
          // Fix #3: immediately after cut, previewLoading is true -> splitCanSubmit MUST be false
          const canSubmitWhileLoading = app.splitCanSubmit();
          await app.refreshSplitPreview();
          // Collision detected -> Auto-Rename resolves it
          app.autoRenameSplitCollisions();
          const renamedFirst = app.splitModal.segments[0].filename;
          await app.refreshSplitPreview();
          const canSubmitAfterRename = app.splitCanSubmit();

          // Fix #5: Delete original opens styled splitJoinConfirmModal instead of window.confirm
          app.splitModal.deleteOriginal = true;
          await app.submitSplitJob();
          const confirmOpened = Boolean(app.splitJoinConfirmModal && app.splitJoinConfirmModal.kind === "split");
          await app.confirmSplitJoinDelete();
          const enqueuedSplit = apiCalls.some((c) => c.method === "POST" && c.url.endsWith("/split"));

          // Clear Cuts + Undo + By Size small-file warning
          await app.openSplitModal({{
            id: 5, filepath: "Movie.mkv", filename: "Movie.mkv", folder: "/",
            size_bytes: 1500 * 1024 * 1024, duration_us: 300_000_000,
          }});
          app._applyCutPoints([60000, 120000]);
          app.clearAllSplitCuts();
          const cutsAfterClear = app.splitModal.cutPointsMs.length;
          app.undoSplitEdit();
          const cutsAfterUndoClear = app.splitModal.cutPointsMs.length;
          app.switchSplitToSizeMode(4096);
          const sizeWarningActive = app.splitSizeExceedsFile();

          // Fix #6 + UX #7/#8/#9: Join off-page fetch (ID 88), rich part preview info, drag-drop, reverse, auto-rename
          app.files = [
            {{ id: 10, filepath: "Film Part 1.mkv", filename: "Film Part 1.mkv", folder: "/", size_bytes: 2000, duration_us: 300_000_000 }},
          ];
          await app.openJoinModal([10, 88]);
          await new Promise((r) => setTimeout(r, 20));
          const joinPartIds = app.joinModal.parts.map((p) => p.id);
          const richInfo = app.joinPartPreviewInfo(88);
          app.reverseJoinParts();
          const reversedIds = app.joinModal.parts.map((p) => p.id);
          app.onJoinPartDragStart(0, {{}});
          app.onJoinPartDrop(1, {{ preventDefault: () => {{}} }});
          const afterDropIds = app.joinModal.parts.map((p) => p.id);
          app.autoRenameJoinCollision();
          const renamedJoinOut = app.joinModal.outputFilename;

          console.log(JSON.stringify({{
            suf1, suf2, exceeds, hoverMs, hoverAfterLeave, prevented,
            cutsAfterEnter, labelTwoFiles, canSubmitWhileLoading, renamedFirst,
            canSubmitAfterRename, confirmOpened, enqueuedSplit,
            cutsAfterClear, cutsAfterUndoClear, sizeWarningActive,
            joinPartIds, richAudio: richInfo && richInfo.audio_summary,
            reversedIds, afterDropIds, renamedJoinOut,
          }}));
        }})();
        """
        proc = subprocess.run(
            ["node", "-e", script],
            check=True,
            capture_output=True,
            text=True,
        )
        out = json.loads(proc.stdout.strip())
        assert out["suf1"] == "Movie - Part 01 (2).mkv"
        assert out["suf2"] == "Movie - Part 01 (3).mkv"
        assert out["exceeds"] is True
        assert out["hoverMs"] == 150000
        assert out["hoverAfterLeave"] is None
        assert out["prevented"] == 1
        assert out["cutsAfterEnter"] == 1
        assert out["labelTwoFiles"] == "Split into 2 Files"
        assert out["canSubmitWhileLoading"] is False
        assert out["renamedFirst"] == "Movie - Part 01 (2).mkv"
        assert out["canSubmitAfterRename"] is True
        assert out["confirmOpened"] is True
        assert out["enqueuedSplit"] is True
        assert out["cutsAfterClear"] == 0
        assert out["cutsAfterUndoClear"] == 2
        assert out["sizeWarningActive"] is True
        assert out["joinPartIds"] == [10, 88]
        assert out["richAudio"] == "EAC3 6ch eng"
        assert out["reversedIds"] == [88, 10]
        assert out["afterDropIds"] == [10, 88]
        assert out["renamedJoinOut"] == "Film (2).mkv"

    def test_timeline_autofills_manual_cut_and_http_lan_clipboard_fallback(self) -> None:
        """Verify tapping timeline auto-fills manualCutInput and Copy works over non-HTTPS LAN via execCommand."""
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const toasts = [];
        let copiedViaExecCommand = null;

        const mockBody = {{
          children: [],
          appendChild(el) {{ this.children.push(el); }},
          removeChild(el) {{ this.children = this.children.filter((c) => c !== el); }},
        }};
        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL: {{ createObjectURL: () => "blob:mock", revokeObjectURL: () => {{}} }},
          URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://192.168.1.50:8000" }},
          history: {{ replaceState: () => {{}} }},
          // Simulate non-HTTPS LAN browser where navigator.clipboard is undefined
          navigator: {{}},
          document: {{
            visibilityState: "visible",
            readyState: "loading",
            addEventListener: () => {{}},
            body: mockBody,
            createElement(tag) {{
              return {{
                tagName: tag.toUpperCase(),
                value: "",
                style: {{}},
                setAttribute() {{}},
                focus() {{}},
                select() {{}},
                setSelectionRange() {{}},
              }};
            }},
            execCommand(cmd) {{
              if (cmd === "copy" && mockBody.children.length > 0) {{
                copiedViaExecCommand = mockBody.children[mockBody.children.length - 1].value;
                return true;
              }}
              return false;
            }},
          }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async (url) => {{
            if (url.includes("/chapters")) {{
              return {{ ok: true, status: 200, json: async () => ({{ chapters: [] }}) }};
            }}
            return {{ ok: true, status: 200, blob: async () => ({{ size: 64 }}), json: async () => ({{}}) }};
          }},
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of [
          "constants.js", "formatters.js", "api.js", "folder_tree.js",
          "chapters.js", "editor.js", "chapters_controller.js",
          "split_join_engine.js", "split_join_controller.js",
          "toast_stack.js", "batch.js", "job_lanes.js", "app.js"
        ]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(_JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}

        const app = ctx.mkvForgeApp();
        app.showToast = (msg, kind) => toasts.push({{ msg, kind }});

        (async () => {{
          await app.openSplitModal({{
            id: 9, filepath: "Bunny.mkv", filename: "Bunny.mkv", folder: "/",
            size_bytes: 50000000, duration_us: 600_000_000,
          }});
          // 1. Clicking at 50% on 10:00 timeline auto-fills manualCutInput = "00:05:00"
          app.onSplitTimelineClick({{
            currentTarget: {{ getBoundingClientRect: () => ({{ left: 0, width: 200 }}) }},
            clientX: 100,
          }});
          const filledAfterClick = app.splitModal.manualCutInput;
          // 2. Clicking + Cut uses that auto-filled input cleanly and resets it
          app.addManualSplitCut();
          const cutsAfterManualBtn = [...app.splitModal.cutPointsMs];
          const inputAfterCut = app.splitModal.manualCutInput;

          // 2b. Single tap on scissors inspects cut; rapid double-tap removes cut cleanly (with Undo)
          app.onSplitScissorTap(300000);
          const peekAfterSingleTap = app.splitModal.draftPeek && app.splitModal.draftPeek.tsMs;
          const cutsAfterSingleTap = app.splitModal.cutPointsMs.length;
          app.onSplitScissorTap(300000);
          const cutsAfterDoubleTap = app.splitModal.cutPointsMs.length;
          const peekAfterDoubleTap = app.splitModal.draftPeek;
          app.undoSplitEdit();
          const cutsAfterUndoDoubleTap = app.splitModal.cutPointsMs.length;

          // 3. Copy CLI command works over non-HTTPS LAN without navigator.clipboard
          app.splitModal.preview = {{ command: "mkvmerge --gui-mode -o out.mkv --split timestamps:00:05:00.000 Bunny.mkv" }};
          await app.copySplitCliCommand();

          console.log(JSON.stringify({{
            filledAfterClick,
            cutsAfterManualBtn,
            inputAfterCut,
            peekAfterSingleTap,
            cutsAfterSingleTap,
            cutsAfterDoubleTap,
            peekAfterDoubleTap,
            cutsAfterUndoDoubleTap,
            copiedViaExecCommand,
            bodyLeftoverChildren: mockBody.children.length,
            lastToast: toasts[toasts.length - 1],
          }}));
        }})();
        """
        proc = subprocess.run(
            ["node", "-e", script],
            check=True,
            capture_output=True,
            text=True,
        )
        out = json.loads(proc.stdout.strip())
        assert out["filledAfterClick"] == "00:05:00"
        assert out["cutsAfterManualBtn"] == [300000]
        assert out["inputAfterCut"] == ""
        assert out["peekAfterSingleTap"] == 300000
        assert out["cutsAfterSingleTap"] == 1
        assert out["cutsAfterDoubleTap"] == 0
        assert out["peekAfterDoubleTap"] is None
        assert out["cutsAfterUndoDoubleTap"] == 1
        assert out["copiedViaExecCommand"] == "mkvmerge --gui-mode -o out.mkv --split timestamps:00:05:00.000 Bunny.mkv"
        assert out["bodyLeftoverChildren"] == 0
        assert out["lastToast"]["kind"] == "success"
