"""Exhaustive unit & integration tests for deep FFprobe bitstream / HDR / Atmos detection."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    JobRepository,
    MediaFileRepository,
    MediaFileUpsert,
    utc_now_iso,
)
from app.main import create_app
from app.services.deep_probe_service import (
    _default_exec_probe,
    build_ffprobe_hdr10_plus_frame_argv,
    build_ffprobe_streams_argv,
    merge_deep_probe_into_payload,
    probe_file_deep,
)
from app.services.ffprobe_parser import (
    _extract_side_data_signals,
    detect_is_vfr,
    detect_object_audio,
    extract_deep_audio_entry,
    extract_deep_video_entry,
    find_primary_pq_video_stream_index,
    format_dv_detail_label,
    format_dv_label,
    format_video_level,
    has_current_ffprobe_deep,
    is_stream_pq_candidate,
    parse_ffprobe_deep_payload,
    parse_pix_fmt_info,
    parse_rational_fps,
)
from app.services.file_diagnostics import apply_file_diagnostics
from app.services.media_info_extractor import extract_media_file_info
from app.services.playback_profile import resolve_playback_profile
from app.services.probe_parser import parse_mkvmerge_json
from app.services.scanner import enrich_probe_payload_with_deep_ffprobe

FORMATTERS_JS_PATH = (
    Path(__file__).resolve().parents[2] / "app" / "static" / "js" / "formatters.js"
)
CONSTANTS_JS_PATH = (
    Path(__file__).resolve().parents[2] / "app" / "static" / "js" / "constants.js"
)


def _sample_mkvmerge_payload(
    *,
    video_props: dict | None = None,
    audio_tracks: list[dict] | None = None,
    global_tags: list[dict] | None = None,
) -> dict:
    tracks: list[dict] = [
        {
            "id": 0,
            "type": "video",
            "codec": "HEVC/H.265/MPEG-H",
            "properties": {
                "codec_id": "V_MPEGH/ISO/HEVC",
                "pixel_dimensions": "3840x2160",
                "default_duration": 41708333,
                "default_track": True,
                **(video_props or {}),
            },
        }
    ]
    if audio_tracks is None:
        tracks.append(
            {
                "id": 1,
                "type": "audio",
                "codec": "E-AC-3",
                "properties": {
                    "codec_id": "A_EAC3",
                    "audio_channels": 6,
                    "audio_sampling_frequency": 48000,
                    "language": "eng",
                    "default_track": True,
                },
            }
        )
    else:
        tracks.extend(audio_tracks)

    return {
        "container": {
            "type": "Matroska",
            "properties": {"duration": 5_400_000_000_000},
        },
        "global_tags": global_tags or [],
        "track_tags": [],
        "attachments": [],
        "chapters": [],
        "tracks": tracks,
    }


def _sample_ffprobe_uhd_stream_data(
    *,
    dv_profile: int | None = 8,
    dv_compat_id: int | None = 1,
    el_present_flag: int = 0,
    color_transfer: str = "smpte2084",
    r_frame_rate: str = "24000/1001",
    avg_frame_rate: str = "24000/1001",
    include_cover_art: bool = True,
    audio_profile: str = "Dolby Digital Plus + Dolby Atmos",
) -> dict:
    streams: list[dict] = []
    if include_cover_art:
        streams.append(
            {
                "index": 0,
                "codec_type": "video",
                "codec_name": "mjpeg",
                "r_frame_rate": "90000/1",
                "avg_frame_rate": "0/0",
                "disposition": {"attached_pic": 1},
            }
        )

    side_data_list: list[dict] = []
    if dv_profile is not None:
        dv_entry: dict = {
            "side_data_type": "DOVI configuration record",
            "dv_profile": dv_profile,
            "el_present_flag": el_present_flag,
        }
        if dv_compat_id is not None:
            dv_entry["dv_bl_signal_compatibility_id"] = dv_compat_id
        side_data_list.append(dv_entry)

    streams.append(
        {
            "index": len(streams),
            "codec_type": "video",
            "codec_name": "hevc",
            "profile": "Main 10",
            "level": 153,
            "pix_fmt": "yuv420p10le",
            "r_frame_rate": r_frame_rate,
            "avg_frame_rate": avg_frame_rate,
            "color_transfer": color_transfer,
            "color_primaries": "bt2020",
            "color_space": "bt2020nc",
            "side_data_list": side_data_list,
        }
    )
    streams.append(
        {
            "index": len(streams),
            "codec_type": "audio",
            "codec_name": "eac3",
            "profile": audio_profile,
            "bit_rate": "768000",
            "channel_layout": "5.1(side)",
        }
    )
    return {
        "streams": streams,
        "format": {"tags": {"ENCODER": "mkvmerge", "TITLE": "Release Title"}},
    }


class TestFfprobePureParsers:
    """100% coverage of pure bitstream parsing helpers in `ffprobe_parser.py`."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("24000/1001", pytest.approx(23.976023976, rel=1e-5)),
            ("30/1", 30.0),
            ("25", 25.0),
            ("0/0", None),
            ("24/0", None),
            ("-24/1", None),
            ("abc/def", None),
            ("nan/1", None),
            ("inf", None),
            ("bad", None),
            ("", None),
            (None, None),
            (True, None),
        ],
    )
    def test_parse_rational_fps(self, raw, expected) -> None:
        assert parse_rational_fps(raw) == expected

    def test_detect_is_vfr_edges(self) -> None:
        # Exact CFR & small jitter -> False
        assert detect_is_vfr("24000/1001", "24000/1001") is False
        assert detect_is_vfr("24000/1001", "23.95") is False
        # Real VFR (>2% divergence) -> True
        assert detect_is_vfr("30/1", "24.5") is True
        # Matroska 1000/1 timebase quirk + standard CFR -> False
        assert detect_is_vfr("1000/1", "24000/1001") is False
        assert detect_is_vfr("1000/1", "60/1") is False
        # Matroska 1000/1 timebase + non-standard average -> True
        assert detect_is_vfr("1000/1", "27.35") is True
        # Missing/zero -> False
        assert detect_is_vfr("0/0", "24/1") is False
        assert detect_is_vfr("24/1", None) is False

    @pytest.mark.parametrize(
        ("codec", "level", "expected"),
        [
            ("hevc", 153, "L5.1"),
            ("h265", 150, "L5.0"),
            ("hevc", 123, "L4.1"),
            ("hevc", 10, None),
            ("h264", 41, "L4.1"),
            ("avc", 51, "L5.1"),
            ("h264", 5, None),
            ("av1", 8, "L4.0"),
            ("av1", 13, "L5.1"),
            ("av1", 32, None),
            ("vp9", 41, None),
            ("hevc", -99, None),
            ("hevc", None, None),
            ("hevc", True, None),
            ("hevc", "invalid", None),
        ],
    )
    def test_format_video_level(self, codec, level, expected) -> None:
        assert format_video_level(codec, level) == expected

    @pytest.mark.parametrize(
        ("pix_fmt", "raw_bits", "expected"),
        [
            ("yuv420p", None, (8, "4:2:0")),
            ("yuv420p10le", None, (10, "4:2:0")),
            ("yuv422p10le", None, (10, "4:2:2")),
            ("yuv444p12le", None, (12, "4:4:4")),
            ("p010le", None, (10, "4:2:0")),
            ("p012le", None, (12, "4:2:0")),
            ("p016le", None, (16, "4:2:0")),
            ("gbrp", None, (8, "RGB")),
            ("yuv420p10le", "12", (12, "4:2:0")),
            ("unknown_fmt", None, (None, None)),
            (None, None, (None, None)),
        ],
    )
    def test_parse_pix_fmt_info(self, pix_fmt, raw_bits, expected) -> None:
        assert parse_pix_fmt_info(pix_fmt, raw_bits) == expected

    def test_dv_labels_and_details(self) -> None:
        assert format_dv_label(5, 0) == "P5"
        assert format_dv_label(7, 6) == "P7"
        assert format_dv_label(8, 1) == "P8.1"
        assert format_dv_label(8, 4) == "P8.4"
        assert format_dv_label(8, 99) == "P8"
        assert format_dv_label(None, 1) is None
        assert format_dv_label(-1, 1) is None

        assert format_dv_detail_label(5, 0) == "Dolby Vision Profile 5 (No HDR10 fallback)"
        assert format_dv_detail_label(7, 6, dv_el_present=True) == "Dolby Vision Profile 7 (Dual-layer EL)"
        assert format_dv_detail_label(7, 6, dv_el_present=False) == "Dolby Vision Profile 7 (Blu-ray)"
        assert format_dv_detail_label(8, 1) == "Dolby Vision Profile 8.1 (HDR10 compatible)"
        assert format_dv_detail_label(8, 4) == "Dolby Vision Profile 8.4 (HLG compatible)"
        assert format_dv_detail_label(4, None) == "Dolby Vision Profile 4"
        assert format_dv_detail_label(None) is None
        assert _extract_side_data_signals(["not-a-dict", {"dv_profile": 5}]) == (5, None, False, False)

    def test_detect_object_audio(self) -> None:
        assert detect_object_audio("Dolby Digital Plus + Dolby Atmos") == "Atmos"
        assert detect_object_audio("Dolby TrueHD + Dolby Atmos") == "Atmos"
        assert detect_object_audio("DTS-HD MA + DTS:X") == "DTS:X"
        assert detect_object_audio("DTS-X") == "DTS:X"
        assert detect_object_audio(None, [{"side_data_type": "Dolby Atmos JOC"}]) == "Atmos"
        assert detect_object_audio(None, ["bad", {"side_data_type": "DTS:X metadata"}]) == "DTS:X"
        assert detect_object_audio("Dolby Digital Plus", []) is None

    def test_is_stream_pq_candidate_skips_attached_cover_art(self) -> None:
        pq_with_cover = _sample_ffprobe_uhd_stream_data(
            color_transfer="smpte2084", include_cover_art=True
        )
        assert is_stream_pq_candidate(pq_with_cover) is True

        sdr = _sample_ffprobe_uhd_stream_data(color_transfer="bt709", include_cover_art=False)
        assert is_stream_pq_candidate(sdr) is False

        # Implicit attached_pic codec heuristic (mjpeg without avg_frame_rate)
        implicit_cover = {
            "streams": [
                "not-a-dict",
                {"codec_type": "audio"},
                {"codec_type": "video", "codec_name": "png", "r_frame_rate": "90000/1", "avg_frame_rate": "0/0"},
                {"codec_type": "video", "codec_name": "hevc", "color_transfer": "smpte2084"},
            ]
        }
        assert is_stream_pq_candidate(implicit_cover) is True
        assert is_stream_pq_candidate({"streams": "bad"}) is False
        assert is_stream_pq_candidate({"streams": []}) is False

    def test_parse_ffprobe_deep_payload_correlates_tracks_and_hdr10_plus(self) -> None:
        stream_data = _sample_ffprobe_uhd_stream_data(
            dv_profile=8, dv_compat_id=1, include_cover_art=True
        )
        frame_data = {
            "frames": [
                "ignored",
                {
                    "side_data_list": [
                        "ignored",
                        {"side_data_type": "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"},
                    ]
                },
            ]
        }
        deep = parse_ffprobe_deep_payload(stream_data, frame_data=frame_data)

        assert deep["version"] == AppConstants.FFPROBE_DEEP_SCHEMA_VERSION
        assert deep["container_tags"] == {"ENCODER": "mkvmerge", "TITLE": "Release Title"}
        # Cover art excluded -> main HEVC video is video_index 0
        assert len(deep["video"]) == 1
        v0 = deep["video"][0]
        assert v0["video_index"] == 0
        assert v0["profile"] == "Main 10"
        assert v0["level_label"] == "L5.1"
        assert v0["bit_depth"] == 10
        assert v0["chroma_subsampling"] == "4:2:0"
        assert v0["dv_profile"] == 8
        assert v0["dv_compat_id"] == 1
        assert v0["dv_label"] == "P8.1"
        assert v0["hdr10_plus"] is True
        assert v0["is_vfr"] is False

        assert len(deep["audio"]) == 1
        a0 = deep["audio"][0]
        assert a0["audio_index"] == 0
        assert a0["object_audio"] == "Atmos"
        assert a0["bit_rate"] == 768000

    def test_parse_ffprobe_deep_payload_handles_malformed_inputs(self) -> None:
        deep = parse_ffprobe_deep_payload(
            {"streams": "invalid", "format": {"tags": "not-a-dict"}},
            frame_data={"frames": "invalid"},
        )
        assert deep["video"] == []
        assert deep["audio"] == []
        assert deep["container_tags"] == {}

        deep2 = parse_ffprobe_deep_payload(
            {"streams": ["bad", {"codec_type": "subtitle"}], "format": "bad"},
            frame_data=None,
        )
        assert deep2["video"] == []
        assert deep2["audio"] == []

    def test_lookup_helpers_positive_and_negative(self) -> None:
        payload = {
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: {
                "version": AppConstants.FFPROBE_DEEP_SCHEMA_VERSION,
                "video": [{"video_index": 0, "dv_label": "P8.1"}],
                "audio": [{"audio_index": 0, "object_audio": "Atmos"}],
            }
        }
        assert has_current_ffprobe_deep(payload) is True
        assert extract_deep_video_entry(payload, 0) == {"video_index": 0, "dv_label": "P8.1"}
        assert extract_deep_audio_entry(payload, 0) == {"audio_index": 0, "object_audio": "Atmos"}
        assert extract_deep_video_entry(payload, 1) is None
        assert extract_deep_video_entry(payload, -1) is None
        assert extract_deep_audio_entry(payload, 2) is None
        assert extract_deep_audio_entry(payload, -1) is None

        # Negative / malformed containers
        assert has_current_ffprobe_deep(None) is False
        assert has_current_ffprobe_deep({"ffprobe_deep": "bad"}) is False
        assert has_current_ffprobe_deep({"ffprobe_deep": {"version": 999}}) is False
        assert extract_deep_video_entry(None, 0) is None
        assert extract_deep_video_entry({"ffprobe_deep": "bad"}, 0) is None
        assert extract_deep_video_entry({"ffprobe_deep": {"video": "bad"}}, 0) is None
        assert extract_deep_audio_entry(None, 0) is None
        assert extract_deep_audio_entry({"ffprobe_deep": "bad"}, 0) is None
        assert extract_deep_audio_entry({"ffprobe_deep": {"audio": "bad"}}, 0) is None


class TestDeepProbeServiceAsync:
    """100% coverage of `deep_probe_service.py` two-step runner and fallback behavior."""

    async def test_sdr_runs_step1_only_skips_frame_probe(self, tmp_path: Path) -> None:
        sample = tmp_path / "sdr.mkv"
        sample.write_bytes(b"fake")
        calls: list[list[str]] = []
        sdr_json = json.dumps(
            _sample_ffprobe_uhd_stream_data(
                dv_profile=None, color_transfer="bt709", include_cover_art=False
            )
        ).encode()

        async def _fake_exec(argv, **_kwargs):
            calls.append(argv)
            return 0, sdr_json, b""

        result = await probe_file_deep(sample, exec_fn=_fake_exec)
        assert result is not None
        assert len(calls) == 1
        assert calls[0] == build_ffprobe_streams_argv(sample)
        assert result["video"][0]["hdr10_plus"] is False

    async def test_pq_runs_step1_and_step2_detects_hdr10_plus(self, tmp_path: Path) -> None:
        sample = tmp_path / "hdr10plus.mkv"
        sample.write_bytes(b"fake")
        calls: list[list[str]] = []
        pq_json = json.dumps(
            _sample_ffprobe_uhd_stream_data(dv_profile=None, color_transfer="smpte2084")
        ).encode()
        frame_json = json.dumps(
            {"frames": [{"side_data_list": [{"side_data_type": "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"}]}]}
        ).encode()

        async def _fake_exec(argv, **_kwargs):
            calls.append(argv)
            return (0, pq_json, b"") if len(calls) == 1 else (0, frame_json, b"")

        result = await probe_file_deep(sample, exec_fn=_fake_exec)
        assert result is not None
        assert len(calls) == 2
        # Cover art is stream index 0, so primary PQ HEVC video is stream index 1 (NOT v:0!)
        assert calls[1] == build_ffprobe_hdr10_plus_frame_argv(sample, stream_index=1)
        assert "-select_streams" in calls[1]
        assert calls[1][calls[1].index("-select_streams") + 1] == "1"
        assert result["video"][0]["hdr10_plus"] is True

    async def test_graceful_degradation_on_errors(self, tmp_path: Path) -> None:
        sample = tmp_path / "bad.mkv"

        async def _nonzero(_argv, **_kw):
            return 1, b"", b"error"

        async def _bad_json(_argv, **_kw):
            return 0, b"{not-json", b""

        async def _non_dict(_argv, **_kw):
            return 0, b"[]", b""

        async def _missing_streams(_argv, **_kw):
            return 0, b'{"tracks":[]}', b""

        async def _raises(_argv, **_kw):
            raise FileNotFoundError("ffprobe missing")

        assert await probe_file_deep(sample, exec_fn=_nonzero) is None
        assert await probe_file_deep(sample, exec_fn=_bad_json) is None
        assert await probe_file_deep(sample, exec_fn=_non_dict) is None
        assert await probe_file_deep(sample, exec_fn=_missing_streams) is None
        assert await probe_file_deep(sample, exec_fn=_raises) is None

    async def test_default_exec_probe_success_and_timeout(self, tmp_path: Path) -> None:
        sample = tmp_path / "f.mkv"
        ok_proc = SimpleNamespace(
            returncode=0,
            communicate=AsyncMock(return_value=(b'{"streams":[]}', b"")),
            kill=lambda: None,
            wait=AsyncMock(),
        )
        with patch("asyncio.create_subprocess_exec", return_value=ok_proc):
            rc, out, _err = await _default_exec_probe(
                ["ffprobe", str(sample)], timeout_sec=2.0, low_io_priority=False
            )
        assert rc == 0 and out == b'{"streams":[]}'

        killed = False

        def _kill():
            nonlocal killed
            killed = True

        async def _hang():
            await asyncio.sleep(5.0)
            return b"", b""

        hang_proc = SimpleNamespace(
            returncode=None,
            communicate=_hang,
            kill=_kill,
            wait=AsyncMock(),
        )
        with (
            patch("asyncio.create_subprocess_exec", return_value=hang_proc),
            pytest.raises(asyncio.TimeoutError),
        ):
            await _default_exec_probe(
                ["ffprobe", str(sample)], timeout_sec=0.01, low_io_priority=True
            )
        assert killed is True

        # Process already exited before kill() -> ProcessLookupError swallowed cleanly
        def _kill_gone():
            raise ProcessLookupError("already exited")

        gone_proc = SimpleNamespace(
            returncode=None,
            communicate=_hang,
            kill=_kill_gone,
            wait=AsyncMock(),
        )
        with (
            patch("asyncio.create_subprocess_exec", return_value=gone_proc),
            pytest.raises(asyncio.TimeoutError),
        ):
            await _default_exec_probe(
                ["ffprobe", str(sample)], timeout_sec=0.01, low_io_priority=False
            )

    def test_merge_deep_probe_into_payload(self) -> None:
        base = _sample_mkvmerge_payload(global_tags=[{"num_entries": 1}])
        unchanged, flag = merge_deep_probe_into_payload(base, None)
        assert unchanged is base and flag is False

        deep = {"version": 1, "container_tags": {"TITLE": "Demo"}, "video": [], "audio": []}
        merged, changed = merge_deep_probe_into_payload(base, deep)
        assert changed is True
        assert merged[AppConstants.FFPROBE_DEEP_PAYLOAD_KEY] == deep
        assert merged["container_tags"] == {"TITLE": "Demo"}

        # Does not overwrite already-present container_tags
        existing_tags = {**base, "container_tags": {"TITLE": "Existing"}}
        merged2, _ = merge_deep_probe_into_payload(existing_tags, deep)
        assert merged2["container_tags"] == {"TITLE": "Existing"}

    async def test_scanner_enrich_helper_success_and_fallback(self, tmp_path: Path) -> None:
        sample = tmp_path / "movie.mkv"
        base = _sample_mkvmerge_payload()
        raw = json.dumps(base)
        deep = {"version": 1, "container_tags": {}, "video": [], "audio": []}

        with patch("app.services.scanner.probe_file_deep", AsyncMock(return_value=deep)):
            updated_dict, updated_raw = await enrich_probe_payload_with_deep_ffprobe(
                sample, base, raw, low_io_priority=True
            )
        assert updated_dict[AppConstants.FFPROBE_DEEP_PAYLOAD_KEY] == deep
        assert json.loads(updated_raw)[AppConstants.FFPROBE_DEEP_PAYLOAD_KEY] == deep

        with patch("app.services.scanner.probe_file_deep", AsyncMock(return_value=None)):
            same_dict, same_raw = await enrich_probe_payload_with_deep_ffprobe(
                sample, base, raw
            )
        assert same_dict is base and same_raw == raw


class TestDeepBitstreamIntegrationAndDiagnostics:
    """End-to-end verification across parser, extractor, diagnostics, DB migration, and API."""

    def test_dv_p5_p7_hdr10plus_atmos_vfr_extraction_and_diagnostics(self) -> None:
        # 1. DV Profile 5 + VFR + EAC3 Atmos 5.1 (compatible with dolby_arc!)
        p5_stream = _sample_ffprobe_uhd_stream_data(
            dv_profile=5,
            dv_compat_id=0,
            color_transfer="smpte2084",
            r_frame_rate="30/1",
            avg_frame_rate="24.3",
            audio_profile="Dolby Digital Plus + Dolby Atmos",
        )
        raw_p5 = {
            **_sample_mkvmerge_payload(),
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: parse_ffprobe_deep_payload(p5_stream),
        }
        probe_p5 = parse_mkvmerge_json(raw_p5)
        assert probe_p5.video_dynamic_range == AppConstants.DYNAMIC_RANGE_DV
        assert probe_p5.video_dv_profile == "P5"
        assert probe_p5.audio_summary[0].object_audio == "Atmos"

        row_stub = {
            "id": 1,
            "filepath": "movies/P5.mkv",
            "folder": "/movies",
            "filename": "P5.mkv",
            "size_bytes": 10_000_000,
            "duration_us": 5_400_000_000,
            "scanned_at": utc_now_iso(),
            "resolution": "2160p",
            "video_codec": "HEVC",
            "video_dynamic_range": probe_p5.video_dynamic_range,
            "video_dv_profile": probe_p5.video_dv_profile,
        }
        info = extract_media_file_info(row_stub, raw_p5)
        assert info.video_dv_profile == "P5"
        assert info.video_tracks[0].video_profile == "Main 10"
        assert info.video_tracks[0].video_level == "L5.1"
        assert info.video_tracks[0].chroma_subsampling == "4:2:0"
        assert info.video_tracks[0].is_vfr is True
        assert info.video_tracks[0].dv_detail == "Dolby Vision Profile 5 (No HDR10 fallback)"
        assert info.audio_tracks[0].object_audio == "Atmos"
        assert info.audio_tracks[0].audio_profile == "Dolby Digital Plus + Dolby Atmos"

        profile = resolve_playback_profile(preset=AppConstants.PLAYBACK_PRESET_DOLBY_ARC)
        diag_info = apply_file_diagnostics(info, profile)
        # Atmos EAC3 5.1 is compatible with dolby_arc; DV P5 & VFR must NOT set needs_fix=True!
        assert diag_info.needs_fix is False
        assert diag_info.audio_tracks[0].compatible is True
        badges = [d.badge for d in diag_info.diagnostics]
        assert "DV P5" in badges
        assert "VFR" in badges
        assert all(d.severity == "info" for d in diag_info.diagnostics if d.category == "video")

        # 2. DV Profile 7 Dual-Layer EL
        p7_stream = _sample_ffprobe_uhd_stream_data(
            dv_profile=7, dv_compat_id=6, el_present_flag=1
        )
        raw_p7 = {
            **_sample_mkvmerge_payload(),
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: parse_ffprobe_deep_payload(p7_stream),
        }
        probe_p7 = parse_mkvmerge_json(raw_p7)
        assert probe_p7.video_dynamic_range == AppConstants.DYNAMIC_RANGE_DV_HDR
        assert probe_p7.video_dv_profile == "P7"
        diag_p7 = apply_file_diagnostics(extract_media_file_info(row_stub, raw_p7), None)
        assert any(d.badge == "DV P7" and d.severity == "info" for d in diag_p7.diagnostics)

        # 3. Pure HDR10+ (no DV) -> classified as HDR10+
        hdr10p_stream = _sample_ffprobe_uhd_stream_data(
            dv_profile=None, color_transfer="smpte2084"
        )
        hdr10p_frame = {
            "frames": [{"side_data_list": [{"side_data_type": "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"}]}]
        }
        raw_hdr10p = {
            **_sample_mkvmerge_payload(),
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: parse_ffprobe_deep_payload(
                hdr10p_stream, frame_data=hdr10p_frame
            ),
        }
        probe_hdr10p = parse_mkvmerge_json(raw_hdr10p)
        assert probe_hdr10p.video_dynamic_range == AppConstants.DYNAMIC_RANGE_HDR10_PLUS
        assert probe_hdr10p.video_dv_profile is None

    def test_sqlite_migration_adds_video_dv_profile_column(self, tmp_path: Path) -> None:
        db_path = tmp_path / "legacy.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            """
            CREATE TABLE media_files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                filepath TEXT NOT NULL UNIQUE,
                folder TEXT NOT NULL,
                filename TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                mtime REAL NOT NULL,
                duration_us INTEGER NOT NULL DEFAULT 0,
                resolution TEXT,
                video_codec TEXT,
                video_dynamic_range TEXT,
                audio_summary_json TEXT NOT NULL DEFAULT '[]',
                subtitle_count INTEGER NOT NULL DEFAULT 0,
                container_title TEXT NOT NULL DEFAULT '',
                has_global_tags INTEGER NOT NULL DEFAULT 0,
                has_aac_51 INTEGER NOT NULL DEFAULT 0,
                has_ac3_eac3 INTEGER NOT NULL DEFAULT 0,
                has_cover_art INTEGER NOT NULL DEFAULT 0,
                scan_status TEXT NOT NULL DEFAULT 'ready',
                raw_json TEXT NOT NULL,
                scanned_at TEXT NOT NULL
            )
            """
        )
        conn.commit()
        conn.close()

        manager = DatabaseManager(db_path)
        manager.initialize()
        with manager.connect() as c:
            cols = {row["name"] for row in c.execute("PRAGMA table_info(media_files)").fetchall()}
        assert "video_dv_profile" in cols

    def test_lazy_file_info_backfill_persists_to_sqlite_and_avoids_reprobe(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "storage"
        data_dir = tmp_path / "data"
        storage.mkdir()
        data_dir.mkdir()
        mkv_file = storage / "Dune.mkv"
        mkv_file.write_bytes(b"fake-mkv-content")

        settings = Settings(
            storage_dir=storage,
            data_dir=data_dir,
            static_dir=Path(__file__).resolve().parents[2] / "app" / "static",
            health_timeout_sec=5.0,
            scan_timeout_sec=5.0,
            log_level="WARNING",
            watch_mode=AppConstants.WATCH_MODE_OFF,
        )
        app = create_app(settings)

        deep_payload = parse_ffprobe_deep_payload(
            _sample_ffprobe_uhd_stream_data(
                dv_profile=8,
                dv_compat_id=1,
                audio_profile="Dolby TrueHD + Dolby Atmos",
            )
        )
        mock_probe = AsyncMock(return_value=deep_payload)

        with TestClient(app) as client:
            repo: MediaFileRepository = app.state.media_repo
            legacy_raw = _sample_mkvmerge_payload(
                audio_tracks=[
                    {
                        "id": 1,
                        "type": "audio",
                        "codec": "TrueHD",
                        "properties": {
                            "codec_id": "A_TRUEHD",
                            "audio_channels": 8,
                            "audio_sampling_frequency": 48000,
                            "language": "eng",
                            "default_track": True,
                        },
                    }
                ]
            )
            file_id = repo.upsert(
                MediaFileUpsert(
                    filepath="Dune.mkv",
                    folder="/",
                    filename="Dune.mkv",
                    size_bytes=1024,
                    mtime=1000.0,
                    duration_us=5_400_000_000,
                    resolution="2160p",
                    video_codec="HEVC",
                    video_dynamic_range="HDR10",
                    video_dv_profile=None,
                    audio_summary_json=json.dumps(
                        [{"codec": "TrueHD", "channels": 8, "channel_layout": "7.1", "language": "eng"}]
                    ),
                    subtitle_count=0,
                    container_title="",
                    has_global_tags=False,
                    has_aac_51=False,
                    has_ac3_eac3=False,
                    raw_json=json.dumps(legacy_raw),
                    scanned_at=utc_now_iso(),
                )
            )

            with patch("app.api.files.probe_file_deep", mock_probe):
                # First open triggers lazy ffprobe backfill and persists to SQLite
                resp1 = client.get(f"/api/files/{file_id}/info")
                assert resp1.status_code == 200
                body1 = resp1.json()
                assert mock_probe.await_count == 1
                assert body1["video_dynamic_range"] == "DV HDR"
                assert body1["video_dv_profile"] == "P8.1"
                assert body1["video_tracks"][0]["video_profile"] == "Main 10"
                assert body1["video_tracks"][0]["video_level"] == "L5.1"
                assert body1["audio_tracks"][0]["object_audio"] == "Atmos"

                # Second open hits SQLite cache directly -> ZERO extra ffprobe calls
                resp2 = client.get(f"/api/files/{file_id}/info")
                assert resp2.status_code == 200
                assert mock_probe.await_count == 1

            # List endpoint now exposes persisted video_dv_profile & Atmos object_audio
            list_resp = client.get("/api/files")
            assert list_resp.status_code == 200
            item = list_resp.json()["items"][0]
            assert item["video_dynamic_range"] == "DV HDR"
            assert item["video_dv_profile"] == "P8.1"
            assert item["audio_summary"][0]["object_audio"] == "Atmos"

    def test_frontend_formatters_js_deep_badge_helpers(self) -> None:
        script = f"""
        const fs = require('fs');
        const vm = require('vm');
        const ctx = {{ window: {{}}, Date, Number, String, Math, Object, Array }};
        ctx.window = ctx;
        vm.runInNewContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS_PATH))}, 'utf8'), ctx);
        vm.runInNewContext(fs.readFileSync({json.dumps(str(FORMATTERS_JS_PATH))}, 'utf8'), ctx);
        const Fmt = ctx.MKVForgeFormatters;
        const out = {{
          atmos: Fmt.formatAudioTrackBadge({{ codec: 'TrueHD', object_audio: 'Atmos', channel_layout: '7.1', language: 'eng' }}),
          plain: Fmt.formatAudioTrackBadge({{ codec: 'EAC3', channel_layout: '5.1', language: 'und' }}),
          dvP81: Fmt.formatDynamicRangeBadge('DV HDR', 'P8.1'),
          dvP5: Fmt.formatDynamicRangeBadge('DV', 'P5'),
          hdr10p: Fmt.formatDynamicRangeBadge('HDR10+', null),
          profLevel: Fmt.formatVideoProfileLevel('Main 10', 'L5.1'),
          profOnly: Fmt.formatVideoProfileLevel('High', null),
          levelOnly: Fmt.formatVideoProfileLevel(null, 'L4.1'),
          empty: Fmt.formatVideoProfileLevel('', ''),
        }};
        console.log(JSON.stringify(out));
        """
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=True,
        )
        data = json.loads(proc.stdout)
        assert data == {
            "atmos": "TrueHD Atmos 7.1 eng",
            "plain": "EAC3 5.1",
            "dvP81": "DV P8.1",
            "dvP5": "DV P5",
            "hdr10p": "HDR10+",
            "profLevel": "Main 10@L5.1",
            "profOnly": "High",
            "levelOnly": "L4.1",
            "empty": "",
        }


class TestArchitectReviewRegressionGuards:
    """Dedicated regression tests preventing all 5 architect-review defects in production."""

    def test_cover_art_first_pq_stream_index_and_default_argv(self, tmp_path: Path) -> None:
        # Cover art at stream index 0, PQ HEVC video at stream index 1 -> MUST return 1
        pq_with_cover = _sample_ffprobe_uhd_stream_data(
            color_transfer="smpte2084", include_cover_art=True
        )
        assert find_primary_pq_video_stream_index(pq_with_cover) == 1

        # No cover art -> PQ HEVC at stream index 0
        pq_no_cover = _sample_ffprobe_uhd_stream_data(
            color_transfer="smpte2084", include_cover_art=False
        )
        assert find_primary_pq_video_stream_index(pq_no_cover) == 0

        # Fallback to positional index when stream lacks explicit "index" field
        no_idx_payload = {
            "streams": [
                {"codec_type": "video", "codec_name": "mjpeg", "disposition": {"attached_pic": 1}},
                {"codec_type": "video", "codec_name": "hevc", "color_transfer": "smpte2084"},
            ]
        }
        assert find_primary_pq_video_stream_index(no_idx_payload) == 1

        # Default argv without stream_index still falls back to v:0
        sample = tmp_path / "hdr.mkv"
        default_argv = build_ffprobe_hdr10_plus_frame_argv(sample)
        assert default_argv[default_argv.index("-select_streams") + 1] == "v:0"

    def test_dv_profile_82_sdr_base_not_misclassified_as_dv_hdr(self) -> None:
        # DV Profile 8.2 (compat_id=2 -> SDR base layer, bt709 transfer) -> DV, NOT DV HDR
        p82_stream = _sample_ffprobe_uhd_stream_data(
            dv_profile=8, dv_compat_id=2, color_transfer="bt709", include_cover_art=False
        )
        raw_p82 = {
            **_sample_mkvmerge_payload(),
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: parse_ffprobe_deep_payload(p82_stream),
        }
        probe_p82 = parse_mkvmerge_json(raw_p82)
        assert probe_p82.video_dynamic_range == AppConstants.DYNAMIC_RANGE_DV
        assert probe_p82.video_dv_profile == "P8.2"
        assert format_dv_detail_label(8, 2) == "Dolby Vision Profile 8.2 (SDR compatible)"

        # Contrast: DV Profile 8.4 (compat_id=4 -> HLG HDR base) -> DV HDR
        p84_stream = _sample_ffprobe_uhd_stream_data(
            dv_profile=8, dv_compat_id=4, color_transfer="arib-std-b67", include_cover_art=False
        )
        raw_p84 = {
            **_sample_mkvmerge_payload(),
            AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: parse_ffprobe_deep_payload(p84_stream),
        }
        probe_p84 = parse_mkvmerge_json(raw_p84)
        assert probe_p84.video_dynamic_range == AppConstants.DYNAMIC_RANGE_DV_HDR
        assert probe_p84.video_dv_profile == "P8.4"

    def test_frame_rate_falls_back_to_ffprobe_when_mkvmerge_omits_default_duration(
        self,
    ) -> None:
        payload_no_dur = _sample_mkvmerge_payload()
        payload_no_dur["tracks"][0]["properties"].pop("default_duration", None)
        deep = parse_ffprobe_deep_payload(
            _sample_ffprobe_uhd_stream_data(
                r_frame_rate="24000/1001", avg_frame_rate="24000/1001"
            )
        )
        raw = {**payload_no_dur, AppConstants.FFPROBE_DEEP_PAYLOAD_KEY: deep}
        row = {
            "id": 9,
            "filepath": "clip.mp4",
            "folder": "/",
            "filename": "clip.mp4",
            "size_bytes": 1024,
            "duration_us": 10_000_000,
            "scanned_at": utc_now_iso(),
        }
        info = extract_media_file_info(row, raw)
        assert info.video_tracks[0].frame_rate == "23.976 fps"

        # When avg_frame_rate is 0/0, falls back to r_frame_rate
        deep["video"][0]["avg_frame_rate"] = "0/0"
        deep["video"][0]["r_frame_rate"] = "30/1"
        info2 = extract_media_file_info(row, raw)
        assert info2.video_tracks[0].frame_rate == "30 fps"

    def test_lazy_backfill_skips_editor_scanning_placeholder_active_job_and_stale_row(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "storage"
        data_dir = tmp_path / "data"
        storage.mkdir()
        data_dir.mkdir()
        (storage / "Movie.mkv").write_bytes(b"movie-bytes")
        (storage / "Scanning.mkv").write_bytes(b"scan-bytes")

        settings = Settings(
            storage_dir=storage,
            data_dir=data_dir,
            static_dir=Path(__file__).resolve().parents[2] / "app" / "static",
            health_timeout_sec=5.0,
            scan_timeout_sec=5.0,
            log_level="WARNING",
            watch_mode=AppConstants.WATCH_MODE_OFF,
        )
        app = create_app(settings)

        deep_payload = parse_ffprobe_deep_payload(_sample_ffprobe_uhd_stream_data())
        mock_probe = AsyncMock(return_value=deep_payload)

        with TestClient(app) as client:
            media_repo: MediaFileRepository = app.state.media_repo
            job_repo: JobRepository = app.state.job_repo

            # Row 1: pre-upgrade ready row
            movie_id = media_repo.upsert(
                MediaFileUpsert(
                    filepath="Movie.mkv",
                    folder="/",
                    filename="Movie.mkv",
                    size_bytes=5000,
                    mtime=2000.0,
                    duration_us=5_400_000_000,
                    resolution="2160p",
                    video_codec="HEVC",
                    video_dynamic_range="HDR10",
                    audio_summary_json="[]",
                    subtitle_count=0,
                    container_title="",
                    has_global_tags=False,
                    has_aac_51=False,
                    has_ac3_eac3=True,
                    raw_json=json.dumps(_sample_mkvmerge_payload()),
                    scanned_at=utc_now_iso(),
                )
            )
            # Row 2: scanning placeholder (raw_json='{}')
            scanning_id, _ = media_repo.upsert_scanning_placeholder(
                filepath="Scanning.mkv",
                folder="/",
                filename="Scanning.mkv",
                size_bytes=100,
                mtime=2001.0,
            )

            with patch("app.api.files.probe_file_deep", mock_probe):
                # 1. Opening Single File Editor (GET /api/files/{id}) MUST NOT trigger deep ffprobe
                ed_resp = client.get(f"/api/files/{movie_id}")
                assert ed_resp.status_code == 200
                assert mock_probe.await_count == 0

                # 2. Opening File Info on 'scanning' placeholder MUST NOT probe or overwrite raw_json
                scan_info_resp = client.get(f"/api/files/{scanning_id}/info")
                assert scan_info_resp.status_code == 200
                assert mock_probe.await_count == 0
                scanning_row = media_repo.get_by_id(scanning_id)
                assert scanning_row is not None
                assert scanning_row["raw_json"] == "{}"

                # 3. Active running job on Movie.mkv -> File Info MUST NOT run lazy ffprobe
                job_repo.create_job(
                    job_id="active-remux-1",
                    filepath="Movie.mkv",
                    config_json=json.dumps({"output_mode": "replace"}),
                )
                job_repo.claim_next_queued_job()
                busy_info_resp = client.get(f"/api/files/{movie_id}/info")
                assert busy_info_resp.status_code == 200
                assert mock_probe.await_count == 0

            # 4. Optimistic concurrency lock rejects stale mtime/size_bytes writes
            stale_mtime_ok = media_repo.update_deep_probe_metadata(
                movie_id,
                raw_json='{"stale":true}',
                video_dynamic_range="SDR",
                video_dv_profile=None,
                audio_summary_json="[]",
                expected_mtime=9999.0,
                expected_size_bytes=5000,
            )
            assert stale_mtime_ok is False

            stale_size_ok = media_repo.update_deep_probe_metadata(
                movie_id,
                raw_json='{"stale":true}',
                video_dynamic_range="SDR",
                video_dv_profile=None,
                audio_summary_json="[]",
                expected_mtime=2000.0,
                expected_size_bytes=1234,
            )
            assert stale_size_ok is False

            row_after = media_repo.get_by_id(movie_id)
            assert row_after is not None
            assert row_after["video_dynamic_range"] == "HDR10"

    def test_scanner_exports_public_exec_probe_subprocess(self) -> None:
        import app.api.files as files_api
        import app.services.scanner as scanner_mod

        assert scanner_mod.exec_probe_subprocess is scanner_mod._exec_probe_subprocess
        assert files_api.exec_probe_subprocess is scanner_mod.exec_probe_subprocess

