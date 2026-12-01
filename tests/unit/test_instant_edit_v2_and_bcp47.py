"""Exhaustive tests for Instant Edit v2 (tag/attachment removal via mkvpropedit) and Regional BCP-47 Languages."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.config import AppConstants
from app.models.schemas import (
    AttachmentInfo,
    AudioConversionConfig,
    BatchContainerRule,
    BatchRuleSpec,
    BatchTrackFilterRule,
    ContainerMetadataConfig,
    ExternalTrackConfig,
    JobConfig,
    ParsedTrackInfo,
    TrackEditConfig,
)
from app.services.batch_compiler import compile_batch_rule_for_file
from app.services.mkv_builder import build_mkvmerge_command
from app.services.mkv_runner import (
    MkvMergeError,
    execute_two_stage_pipeline,
    run_mkvmerge_remux,
)
from app.services.mkvpropedit_runner import (
    MkvPropEditError,
    MkvPropEditResult,
    build_mkvpropedit_command,
    can_use_instant_header_edit,
    run_mkvpropedit_edit,
)
from app.services.probe_parser import parse_mkvmerge_json
from app.services.subtitle_service import (
    build_sidecar_srt_path,
    discover_sidecar_subtitles_sync,
    format_sidecar_language_tag,
)
from app.utils.language_tags import (
    extract_base_iso639_2,
    extract_mkvtoolnix_language_error,
    is_valid_bcp47_language_tag,
    normalize_bcp47_language_tag,
    resolve_effective_track_language,
    resolve_language_display_name,
)

ROOT_DIR = Path(__file__).resolve().parents[2]
JS_DIR = ROOT_DIR / "app" / "static" / "js"
INDEX_HTML_PATH = ROOT_DIR / "app" / "static" / "index.html"


def _sample_tracks() -> list[ParsedTrackInfo]:
    return [
        ParsedTrackInfo(
            id=0,
            type="video",
            codec="HEVC",
            codec_id="V_MPEGH/ISO/HEVC",
            language="und",
            language_ietf="und",
            default_track=True,
        ),
        ParsedTrackInfo(
            id=1,
            type="audio",
            codec="E-AC-3",
            codec_id="A_EAC3",
            language="spa",
            language_ietf="es-419",
            audio_channels=6,
            audio_index=0,
            default_track=True,
        ),
        ParsedTrackInfo(
            id=2,
            type="subtitles",
            codec="SubRip/SRT",
            codec_id="S_TEXT/UTF8",
            language="eng",
            language_ietf="en",
            subtitle_index=0,
            subtitle_format_kind="srt",
            default_track=False,
        ),
    ]


def _sample_attachments() -> list[AttachmentInfo]:
    return [
        AttachmentInfo(
            id=1,
            file_name="cover.jpg",
            content_type="image/jpeg",
            size_bytes=120_000,
            uid="1000001",
        ),
        AttachmentInfo(
            id=2,
            file_name="font_a.ttf",
            content_type="application/x-truetype-font",
            size_bytes=64_000,
            uid="1000002",
        ),
        AttachmentInfo(
            id=3,
            file_name="font_b.ttf",
            content_type="application/x-truetype-font",
            size_bytes=48_000,
            uid=None,
        ),
        AttachmentInfo(
            id=4,
            file_name="notes.txt",
            content_type="text/plain",
            size_bytes=512,
            uid=None,
        ),
    ]


def _base_config(**overrides) -> JobConfig:
    data = dict(
        container=ContainerMetadataConfig(),
        tracks=[
            TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
            TrackEditConfig(id=1, type="audio", enabled=True, language="es-419", default_track=True),
            TrackEditConfig(id=2, type="subtitles", enabled=True, language="eng", default_track=False),
        ],
        output_mode="replace",
    )
    data.update(overrides)
    return JobConfig(**data)


class TestBcp47LanguageValidationAndSchemas:
    """Positive and negative coverage for BCP-47 validation, canonicalization, and schemas."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("eng", "eng"),
            ("ENG", "eng"),
            ("es-419", "es-419"),
            ("ES-419", "es-419"),
            ("pt-br", "pt-BR"),
            ("zh-hans", "zh-Hans"),
            ("zh-hant-hk", "zh-Hant-HK"),
            ("sr-latn", "sr-Latn"),
            ("en-gb", "en-GB"),
            ("fr-ca", "fr-CA"),
            ("yue", "yue"),
        ],
    )
    def test_valid_bcp47_tags_canonicalize_cleanly(self, raw: str, expected: str) -> None:
        assert is_valid_bcp47_language_tag(raw) is True
        assert normalize_bcp47_language_tag(raw) == expected

    @pytest.mark.parametrize(
        "bad",
        [
            "",
            "   ",
            "a",
            "english",
            "es_419",
            "eng;rm -rf /",
            "../en",
            "en-12",
            "en-1",
            "en--US",
            "-en",
            "en-",
            "en-123456789",
            "en-" + "a" * 40,
        ],
    )
    def test_invalid_or_unsafe_language_tags_rejected_by_utility_and_schemas(self, bad: str) -> None:
        assert is_valid_bcp47_language_tag(bad) is False
        with pytest.raises(ValueError):
            normalize_bcp47_language_tag(bad)

        if bad.strip():
            with pytest.raises(ValidationError):
                TrackEditConfig(id=1, type="audio", language=bad)
            with pytest.raises(ValidationError):
                ExternalTrackConfig(
                    id="ext-1",
                    kind="subtitles",
                    source="storage",
                    path="subs/test.srt",
                    language=bad,
                )
            with pytest.raises(ValidationError):
                AudioConversionConfig(enabled=False, language=bad)
            with pytest.raises(ValidationError):
                BatchTrackFilterRule(retag_und_target_language=bad)

    def test_effective_track_language_base_mapping_and_display_names(self) -> None:
        # Regional language_ietf wins; plain 2-letter language_ietf keeps familiar 3-letter legacy code
        assert resolve_effective_track_language("spa", "es-419") == "es-419"
        assert resolve_effective_track_language("por", "pt-br") == "pt-BR"
        assert resolve_effective_track_language("zho", "zh-hans") == "zh-Hans"
        assert resolve_effective_track_language("eng", "en") == "eng"
        assert resolve_effective_track_language("hin", "hi") == "hin"
        assert resolve_effective_track_language(None, None) == "und"

        # Base ISO-639-2 extraction for Batch filtering
        assert extract_base_iso639_2("es-419") == "spa"
        assert extract_base_iso639_2("pt-BR") == "por"
        assert extract_base_iso639_2("zh-Hans") == "zho"
        assert extract_base_iso639_2("fr-CA") == "fra"
        assert extract_base_iso639_2("en-GB") == "eng"
        assert extract_base_iso639_2("") == "und"

        # Display names for Smart-Fill
        assert resolve_language_display_name("es-419") == "Spanish (Latin America)"
        assert resolve_language_display_name("pt-BR") == "Portuguese (Brazil)"
        assert resolve_language_display_name("zh-Hans") == "Chinese (Simplified)"
        assert resolve_language_display_name("fr-CH") == "French (CH)"
        assert resolve_language_display_name("eng") == "English"
        assert resolve_language_display_name("und") == ""


class TestInstantInPlaceTagAndAttachmentRemoval:
    """Verify mkvpropedit eligibility, tag flags, UID/descending attachment deletion, and BCP-47 diffing."""

    def test_tag_stripping_combinations_emit_exact_fast_flags(self, tmp_path: Path) -> None:
        mkv = tmp_path / "Movie.mkv"
        tracks = _sample_tracks()

        # Global + Track -> --tags all: (no --add-track-statistics-tags!)
        cfg_both = _base_config(
            container=ContainerMetadataConfig(strip_global_tags=True, strip_track_tags=True)
        )
        assert can_use_instant_header_edit(mkv, cfg_both, source_tracks=tracks, binary_available=True) == (True, None)
        argv_both = build_mkvpropedit_command(mkv, cfg_both, source_tracks=tracks)
        assert argv_both == [AppConstants.TOOL_MKVPROPEDIT, str(mkv), "--tags", "all:"]
        assert "--add-track-statistics-tags" not in argv_both

        # Global only -> --tags global:
        cfg_global = _base_config(
            container=ContainerMetadataConfig(strip_global_tags=True, strip_track_tags=False)
        )
        argv_global = build_mkvpropedit_command(mkv, cfg_global, source_tracks=tracks)
        assert argv_global == [AppConstants.TOOL_MKVPROPEDIT, str(mkv), "--tags", "global:"]

        # Track only -> per-track --tags track:<sel>:
        cfg_track = _base_config(
            container=ContainerMetadataConfig(strip_global_tags=False, strip_track_tags=True)
        )
        argv_track = build_mkvpropedit_command(mkv, cfg_track, source_tracks=tracks)
        assert argv_track == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--tags",
            "track:v1:",
            "--tags",
            "track:a1:",
            "--tags",
            "track:s1:",
        ]

    def test_selective_and_full_attachment_deletion_uses_descending_ids_and_uids(self, tmp_path: Path) -> None:
        mkv = tmp_path / "Movie.mkv"
        tracks = _sample_tracks()
        atts = _sample_attachments()

        # Keep #1 (cover) -> delete #2 (uid=1000002), #3 (no uid), #4 (no uid)
        # Expect descending numeric IDs FIRST (4, 3), then UID selector (=1000002)
        cfg_partial = _base_config(container=ContainerMetadataConfig(keep_attachment_ids=[1]))
        assert can_use_instant_header_edit(
            mkv, cfg_partial, source_tracks=tracks, source_attachments=atts, binary_available=True
        ) == (True, None)
        argv_partial = build_mkvpropedit_command(
            mkv, cfg_partial, source_tracks=tracks, source_attachments=atts
        )
        assert argv_partial == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--delete-attachment",
            "4",
            "--delete-attachment",
            "3",
            "--delete-attachment",
            "=1000002",
        ]

        # Full strip_attachments=True deletes all 4 safely
        cfg_all = _base_config(container=ContainerMetadataConfig(strip_attachments=True))
        argv_all = build_mkvpropedit_command(
            mkv, cfg_all, source_tracks=tracks, source_attachments=atts
        )
        assert argv_all == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--delete-attachment",
            "4",
            "--delete-attachment",
            "3",
            "--delete-attachment",
            "=1000001",
            "--delete-attachment",
            "=1000002",
        ]

        # 0 attachments on disk -> emits ZERO --delete-attachment flags (no spurious error)
        argv_empty = build_mkvpropedit_command(
            mkv, cfg_all, source_tracks=tracks, source_attachments=[]
        )
        assert argv_empty == [AppConstants.TOOL_MKVPROPEDIT, str(mkv)]

        # Missing attachment manifest -> safely falls back to full remux
        ok_missing, reason_missing = can_use_instant_header_edit(
            mkv, cfg_all, source_tracks=tracks, source_attachments=None, binary_available=True
        )
        assert ok_missing is False
        assert reason_missing and "attachment manifest" in reason_missing

    def test_bcp47_language_diffing_preserves_untouched_and_updates_changed(self, tmp_path: Path) -> None:
        mkv = tmp_path / "Movie.mkv"
        tracks = _sample_tracks()  # Track 1 has language="spa", language_ietf="es-419"

        # Untouched es-419 -> ZERO edits emitted!
        argv_noop = build_mkvpropedit_command(mkv, _base_config(), source_tracks=tracks)
        assert argv_noop == [AppConstants.TOOL_MKVPROPEDIT, str(mkv)]

        # es-419 -> es-ES
        cfg_es = _base_config(
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="es-ES", default_track=True),
                TrackEditConfig(id=2, type="subtitles", enabled=True, language="eng", default_track=False),
            ]
        )
        assert build_mkvpropedit_command(mkv, cfg_es, source_tracks=tracks) == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--edit",
            "track:a1",
            "--set",
            "language=es-ES",
        ]

        # es-419 -> spa (clears regional subtag back to plain Spanish)
        cfg_spa = _base_config(
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="spa", default_track=True),
                TrackEditConfig(id=2, type="subtitles", enabled=True, language="eng", default_track=False),
            ]
        )
        assert build_mkvpropedit_command(mkv, cfg_spa, source_tracks=tracks) == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--edit",
            "track:a1",
            "--set",
            "language=spa",
        ]

        # Plain eng -> en-GB
        cfg_gb = _base_config(
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="es-419", default_track=True),
                TrackEditConfig(id=2, type="subtitles", enabled=True, language="en-GB", default_track=False),
            ]
        )
        assert build_mkvpropedit_command(mkv, cfg_gb, source_tracks=tracks) == [
            AppConstants.TOOL_MKVPROPEDIT,
            str(mkv),
            "--edit",
            "track:s1",
            "--set",
            "language=en-GB",
        ]

    async def test_pipeline_routes_tag_and_attachment_strip_to_mkvpropedit(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        storage = tmp_path / "storage"
        storage.mkdir()
        mkv = storage / "Movie.mkv"
        mkv.write_bytes(b"fake-mkv-payload")

        called_propedit = AsyncMock(
            return_value=MkvPropEditResult(target_path=mkv, exit_code=0)
        )
        called_remux = AsyncMock()
        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvpropedit_edit", called_propedit)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvmerge_remux", called_remux)

        cfg = _base_config(
            container=ContainerMetadataConfig(
                strip_global_tags=True,
                keep_attachment_ids=[1],
            )
        )
        res = await execute_two_stage_pipeline(
            mkv,
            cfg,
            storage_root=storage,
            source_tracks=_sample_tracks(),
            source_attachments=_sample_attachments(),
        )
        assert res.output_rel_filepath == "Movie.mkv"
        assert called_propedit.await_count == 1
        assert called_remux.await_count == 0
        assert called_propedit.await_args.kwargs["source_attachments"] == _sample_attachments()


class TestGuardrail3IanaRegistryRejectionErrors:
    """Guardrail #3: MKVToolNix IANA language registry rejections produce clear user-facing errors."""

    def test_extract_mkvtoolnix_language_error_matches_propedit_and_mkvmerge_messages(self) -> None:
        msg1 = extract_mkvtoolnix_language_error(
            ["Error: The value 'xx-ZZ' is not a valid IETF BCP 47 language tag."]
        )
        assert msg1 is not None
        assert "IANA registry" in msg1
        assert "xx-ZZ" in msg1
        assert "es-419" in msg1

        msg2 = extract_mkvtoolnix_language_error(
            ["Error: 'qqq' is not a valid ISO 639-2 language code."]
        )
        assert msg2 is not None
        assert "IANA registry" in msg2

        assert extract_mkvtoolnix_language_error(["Error: Out of disk space"]) is None

    async def test_run_mkvpropedit_and_mkvmerge_surface_clear_iana_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        mkv = tmp_path / "Movie.mkv"
        mkv.write_bytes(b"mkv")

        class _FakeProc:
            returncode = 2

            def __init__(self, err_line: bytes) -> None:
                self._err = err_line
                self.stdout = asyncio.StreamReader()
                self.stderr = asyncio.StreamReader()
                self.stdout.feed_eof()
                self.stderr.feed_data(err_line)
                self.stderr.feed_eof()

            async def communicate(self) -> tuple[bytes, bytes]:
                return b"", self._err

            async def wait(self) -> int:
                return self.returncode

        err_bytes = b"Error: The value 'xx-ZZ' is not a valid IETF BCP 47 language tag.\n"
        monkeypatch.setattr(
            asyncio,
            "create_subprocess_exec",
            AsyncMock(side_effect=lambda *a, **kw: _FakeProc(err_bytes)),
        )

        cfg = _base_config(
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="xx-ZZ", default_track=True),
                TrackEditConfig(id=2, type="subtitles", enabled=True, language="eng", default_track=False),
            ]
        )
        with pytest.raises(MkvPropEditError, match="IANA registry"):
            await run_mkvpropedit_edit(mkv, cfg, source_tracks=_sample_tracks())

        with pytest.raises(MkvMergeError, match="IANA registry"):
            await run_mkvmerge_remux(mkv, tmp_path / "out.mkv", cfg)


class TestGuardrail2SidecarSrtBcp47Compatibility:
    """Guardrail #2: Regional BCP-47 tags produce clean Jellyfin/Plex sidecar .srt filenames."""

    def test_sidecar_paths_and_discovery_preserve_regional_bcp47_tags(self, tmp_path: Path) -> None:
        storage = tmp_path / "storage"
        movies = storage / "movies"
        movies.mkdir(parents=True)
        media = movies / "Dune.mkv"
        media.write_bytes(b"mkv")

        assert format_sidecar_language_tag("spa", "es-419") == "es-419"
        assert format_sidecar_language_tag("por", "pt-br") == "pt-BR"
        assert format_sidecar_language_tag("zho", "zh-hans") == "zh-Hans"
        assert format_sidecar_language_tag("pt-BR", None) == "pt-BR"
        assert format_sidecar_language_tag("es-419", None) == "es-419"
        assert format_sidecar_language_tag("eng", "en") == "en"
        assert format_sidecar_language_tag("und", None) is None

        p_es = build_sidecar_srt_path(media, language="spa", language_ietf="es-419")
        p_pt = build_sidecar_srt_path(
            media, language="por", language_ietf="pt-BR", forced=True
        )
        p_zh = build_sidecar_srt_path(
            media, language="zho", language_ietf="zh-Hans", hearing_impaired=True
        )
        assert p_es.name == "Dune.es-419.srt"
        assert p_pt.name == "Dune.pt-BR.forced.srt"
        assert p_zh.name == "Dune.zh-Hans.sdh.srt"

        # Discovery reads regional tags back cleanly
        p_es.write_text("1\n00:00:00,000 --> 00:00:01,000\nHola\n", encoding="utf-8")
        p_pt.write_text("1\n00:00:00,000 --> 00:00:01,000\nOla\n", encoding="utf-8")
        discovered = {s["name"]: s for s in discover_sidecar_subtitles_sync(media, storage)}
        assert discovered["Dune.es-419.srt"]["language_hint"] == "es-419"
        assert discovered["Dune.pt-BR.forced.srt"]["language_hint"] == "pt-BR"
        assert discovered["Dune.pt-BR.forced.srt"]["forced"] is True


class TestBatchCompilerAndMkvBuilderBcp47:
    """Verify Batch compilation and mkvmerge argv preserve and emit regional BCP-47 tags."""

    def test_batch_preserves_es419_matches_spa_filter_and_supports_regional_retag(self) -> None:
        raw_probe = {
            "container": {"properties": {"duration": 60_000_000_000, "title": "Release Title"}},
            "tracks": [
                {"id": 0, "type": "video", "codec": "HEVC", "properties": {"language": "und", "default_track": True}},
                {
                    "id": 1,
                    "type": "audio",
                    "codec": "E-AC-3",
                    "properties": {
                        "language": "spa",
                        "language_ietf": "es-419",
                        "audio_channels": 6,
                        "default_track": True,
                    },
                },
                {
                    "id": 2,
                    "type": "subtitles",
                    "codec": "SubRip/SRT",
                    "properties": {
                        "language": "por",
                        "language_ietf": "pt-BR",
                        "codec_id": "S_TEXT/UTF8",
                        "text_subtitles": True,
                    },
                },
            ],
        }
        row = {
            "id": 1,
            "filepath": "movies/Demo.mkv",
            "filename": "Demo.mkv",
            "folder": "/movies",
            "size_bytes": 1_000_000,
            "scan_status": "ready",
            "container_title": "Release Title",
            "has_global_tags": 0,
            "raw_json": json.dumps(raw_probe),
        }

        # 1. Keeping "spa" audio keeps es-419 track AND preserves "es-419" & "pt-BR" in JobConfig!
        rule_keep = BatchRuleSpec(
            container=BatchContainerRule(
                clear_title=True,
                strip_global_tags=False,
                strip_track_tags=False,
                smart_fill_track_names=True,
            ),
            track_filter=BatchTrackFilterRule(
                keep_audio_mode="preferred_only",
                keep_audio_languages=["spa"],
            ),
            output_mode="replace",
        )
        plan = compile_batch_rule_for_file(row, rule_keep)
        assert plan.job_config is not None
        by_id = {t.id: t for t in plan.job_config.tracks}
        assert by_id[1].enabled is True
        assert by_id[1].language == "es-419"
        assert "es-419" in (by_id[1].track_name or "")
        assert by_id[2].language == "pt-BR"

        # Smart-fill `lang_codec` format renders regional display name ("Spanish (Latin America)")
        plan_lang_codec = compile_batch_rule_for_file(
            row, rule_keep, smart_fill_track_format="lang_codec"
        )
        assert plan_lang_codec.job_config is not None
        by_id_lc = {t.id: t for t in plan_lang_codec.job_config.tracks}
        assert "Spanish (Latin America)" in (by_id_lc[1].track_name or "")

        # 2. Regional retag target (es-419 -> es-ES) works cleanly
        rule_retag = BatchRuleSpec(
            container=BatchContainerRule(
                clear_title=False,
                strip_global_tags=False,
                strip_track_tags=False,
                smart_fill_track_names=False,
            ),
            track_filter=BatchTrackFilterRule(
                retag_und_audio_to_preferred=True,
                retag_und_target_language="es-ES",
            ),
            output_mode="replace",
        )
        plan_retag = compile_batch_rule_for_file(row, rule_retag)
        assert plan_retag.job_config is not None
        assert {t.id: t.language for t in plan_retag.job_config.tracks}[1] == "es-ES"

    def test_mkv_builder_emits_bcp47_for_embedded_external_and_stage1_audio(self, tmp_path: Path) -> None:
        src = tmp_path / "Movie.mkv"
        out = tmp_path / "out.mkv"
        tmp_audio = tmp_path / "audio.eac3"
        ext_sub = tmp_path / "sub.srt"
        cfg = JobConfig(
            audio_conversion=AudioConversionConfig(
                enabled=True,
                source_track_id=1,
                target_codec="eac3",
                bitrate="640k",
                language="pt-BR",
                track_title="Portuguese (Brazil) EAC3",
            ),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="es-419", default_track=False),
            ],
            external_tracks=[
                ExternalTrackConfig(
                    id="ext-1",
                    kind="subtitles",
                    source="storage",
                    path="sub.srt",
                    language="zh-Hans",
                )
            ],
            output_mode="keep_both",
        )
        argv = build_mkvmerge_command(
            src,
            out,
            cfg,
            temp_audio_path=tmp_audio,
            resolved_external_tracks=[(cfg.external_tracks[0], ext_sub)],
        )
        assert "0:pt-BR" in argv
        assert "1:es-419" in argv
        assert "0:zh-Hans" in argv


class TestGuardrail1RealMkvPropEditRoundTrip:
    """Guardrail #1: Real mkvpropedit + mkvmerge -J round-trip on a synthetic MKV."""

    @pytest.mark.skipif(
        not (
            shutil.which("mkvpropedit")
            and shutil.which("mkvmerge")
            and shutil.which("ffmpeg")
        ),
        reason="mkvpropedit, mkvmerge, and ffmpeg are required for real container round-trip test",
    )
    async def test_real_mkvpropedit_tags_selective_attachment_and_bcp47_round_trip(
        self, tmp_path: Path
    ) -> None:
        raw_mkv = tmp_path / "raw.mkv"
        sample_mkv = tmp_path / "sample.mkv"
        att1 = tmp_path / "cover.jpg"
        att2 = tmp_path / "font.ttf"
        att1.write_bytes(b"\xff\xd8\xff\xe0" + b"0" * 64)
        att2.write_bytes(b"\x00\x01\x00\x00" + b"1" * 64)

        # Build a tiny 0.2s synthetic MKV with video + audio + global tag + 2 attachments
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "color=c=black:s=64x64:d=0.2",
                "-f",
                "lavfi",
                "-i",
                "anullsrc=r=48000:cl=stereo",
                "-t",
                "0.2",
                "-c:v",
                "libx264",
                "-c:a",
                "aac",
                "-metadata",
                "title=Dirty Release Title",
                "-metadata",
                "comment=Junk Global Tag",
                str(raw_mkv),
            ],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [
                "mkvmerge",
                "-o",
                str(sample_mkv),
                "--language",
                "1:spa",
                "--attachment-mime-type",
                "image/jpeg",
                "--attach-file",
                str(att1),
                "--attachment-mime-type",
                "application/x-truetype-font",
                "--attach-file",
                str(att2),
                str(raw_mkv),
            ],
            check=True,
            capture_output=True,
        )

        def _probe() -> dict:
            out = subprocess.run(
                ["mkvmerge", "-J", str(sample_mkv)],
                check=True,
                capture_output=True,
                text=True,
            )
            return json.loads(out.stdout)

        before = parse_mkvmerge_json(_probe())
        assert len(before.attachments) == 2
        assert before.has_global_tags is True

        # Pass 1: Strip global tags, keep only attachment #1 (delete #2 by =<uid>), change spa -> es-419
        cfg1 = JobConfig(
            container=ContainerMetadataConfig(
                title="",
                strip_global_tags=True,
                strip_track_tags=False,
                keep_attachment_ids=[before.attachments[0].id],
            ),
            tracks=[
                TrackEditConfig(
                    id=t.id,
                    type=t.type,  # type: ignore[arg-type]
                    enabled=True,
                    language="es-419" if t.type == "audio" else (t.language or "und"),
                    default_track=t.default_track,
                    forced_track=t.forced_track,
                )
                for t in before.tracks
            ],
            output_mode="replace",
        )
        res1 = await run_mkvpropedit_edit(
            sample_mkv,
            cfg1,
            source_tracks=before.tracks,
            source_attachments=before.attachments,
        )
        assert res1.exit_code in (0, 1)

        after1 = parse_mkvmerge_json(_probe())
        assert after1.container_title == ""
        assert after1.has_global_tags is False
        assert len(after1.attachments) == 1
        assert after1.attachments[0].file_name == "cover.jpg"
        audio1 = next(t for t in after1.tracks if t.type == "audio")
        assert audio1.language == "spa"
        assert audio1.language_ietf == "es-419"

        # Pass 2: Revert es-419 -> spa in place
        cfg2 = JobConfig(
            container=ContainerMetadataConfig(),
            tracks=[
                TrackEditConfig(
                    id=t.id,
                    type=t.type,  # type: ignore[arg-type]
                    enabled=True,
                    language="spa" if t.type == "audio" else (t.language or "und"),
                    default_track=t.default_track,
                    forced_track=t.forced_track,
                )
                for t in after1.tracks
            ],
            output_mode="replace",
        )
        res2 = await run_mkvpropedit_edit(
            sample_mkv,
            cfg2,
            source_tracks=after1.tracks,
            source_attachments=after1.attachments,
        )
        assert res2.exit_code in (0, 1)

        after2 = parse_mkvmerge_json(_probe())
        audio2 = next(t for t in after2.tracks if t.type == "audio")
        assert audio2.language == "spa"
        assert audio2.language_ietf in ("es", None)


class TestFrontendInstantEditV2AndBcp47:
    """Verify Editor/Batch/App JS logic and index.html optgroups + custom BCP-47 input."""

    def test_frontend_bcp47_and_instant_edit_parity_in_node_vm(self) -> None:
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL, URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://localhost" }},
          history: {{ replaceState: () => {{}} }},
          document: {{ visibilityState: "visible", readyState: "loading", addEventListener: () => {{}} }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async () => ({{ ok: true, status: 200, json: async () => ({{}}) }}),
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of ["constants.js", "formatters.js", "api.js", "folder_tree.js", "chapters.js", "editor.js", "toast_stack.js", "batch.js", "job_lanes.js", "app.js"]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}
        const Ed = ctx.MKVForgeEditor;
        const Batch = ctx.MKVForgeBatch;
        const app = ctx.mkvForgeApp();

        const file = {{
          id: 10,
          filepath: "movies/Latam.mkv",
          filename: "Latam.mkv",
          folder: "/movies",
          container_title: "",
          has_global_tags: true,
          global_tags_count: 2,
          has_track_tags: true,
          track_tags_count: 3,
          attachments_count: 2,
          attachments: [
            {{ id: 1, file_name: "cover.jpg", content_type: "image/jpeg", size_bytes: 1000, uid: "11" }},
            {{ id: 2, file_name: "font.ttf", content_type: "font/ttf", size_bytes: 2000, uid: "22" }},
          ],
          tracks: [
            {{ id: 0, type: "video", codec: "HEVC", language: "und", language_ietf: "und", default_track: true }},
            {{ id: 1, type: "audio", codec: "E-AC-3", language: "spa", language_ietf: "es-419", audio_channels: 6, default_track: true }},
            {{ id: 2, type: "subtitles", codec: "SubRip/SRT", language: "eng", language_ietf: "en", default_track: false }},
          ],
        }};

        const state = Ed.createEditorState(file, {{
          default_output_mode: "replace",
          default_remove_all_metadata: false,
        }});

        // 1. Track language preserves es-419 from language_ietf while keeping eng for en/eng
        if (state.tracks[1].language !== "es-419") throw new Error("Expected es-419, got " + state.tracks[1].language);
        if (state.tracks[2].language !== "eng") throw new Error("Expected eng, got " + state.tracks[2].language);
        if (Ed.hasPendingChanges(state, file)) throw new Error("Expected 0 pending changes on untouched regional track");

        // 2. Stripping global tags, track tags, or attachments IS now instant-edit eligible!
        state.stripGlobalTags = true;
        if (!Ed.isInstantHeaderEditEligible(state, file)) throw new Error("Expected stripGlobalTags to be instant-eligible");
        if (Ed.willInstantEditDeleteAttachments(state, file)) throw new Error("Should not flag attachment delete when attachments untouched");

        state.attachments[1].enabled = false;
        if (!Ed.isInstantHeaderEditEligible(state, file)) throw new Error("Expected selective attachment removal to be instant-eligible");
        if (!Ed.willInstantEditDeleteAttachments(state, file)) throw new Error("Expected attachment Void-padding hint flag to be true");

        state.rebuildContainer = true;
        if (Ed.isInstantHeaderEditEligible(state, file)) throw new Error("Rebuild Container must disable instant edit");
        state.rebuildContainer = false;

        // 3. BCP-47 helpers & display name
        if (Ed.resolveLanguageDisplayName("es-419") !== "Spanish (Latin America)") {{
          throw new Error("Bad es-419 display name: " + Ed.resolveLanguageDisplayName("es-419"));
        }}
        if (Ed.normalizeBcp47Tag("zh-hans-sg") !== "zh-Hans-SG") {{
          throw new Error("Bad BCP-47 canonicalization: " + Ed.normalizeBcp47Tag("zh-hans-sg"));
        }}
        if (Ed.isValidBcp47Tag("bad;tag")) throw new Error("Invalid tag accepted");

        // 4. Custom BCP-47 input handler on app
        state.tracks[2].customLangInput = "bad tag!";
        app.applyCustomTrackLanguage(state.tracks[2]);
        if (!state.tracks[2].customLangError) throw new Error("Expected inline error for invalid custom tag");
        if (state.tracks[2].language !== "eng") throw new Error("Invalid custom tag must not mutate track.language");

        state.tracks[2].customLangInput = "en-in";
        app.applyCustomTrackLanguage(state.tracks[2]);
        if (state.tracks[2].customLangError !== null) throw new Error("Expected error cleared on valid custom tag");
        if (state.tracks[2].language !== "en-IN") throw new Error("Expected canonical en-IN, got " + state.tracks[2].language);

        // 5. Batch retag options include regional BCP-47 with canonical casing
        const batchOpts = Batch.buildRetagLanguageOptions(["es-419"], "pt-BR");
        if (!batchOpts.some((o) => o.code === "es-419") || !batchOpts.some((o) => o.code === "pt-BR")) {{
          throw new Error("Batch retag options missing regional BCP-47 codes");
        }}

        console.log("INSTANT_V2_BCP47_VM_OK");
        """
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True)
        assert proc.returncode == 0, f"Node VM test failed:\n{proc.stderr}"
        assert "INSTANT_V2_BCP47_VM_OK" in proc.stdout

        html = INDEX_HTML_PATH.read_text(encoding="utf-8")
        assert '<optgroup label="Regional (BCP-47)">' in html
        assert "applyCustomTrackLanguage(row.track)" in html
        assert "editorInstantEditDeletesAttachments" in html
        assert "editor.originalContainerTitle && editor.containerTitle === ''" in html
        assert "Will be cleared" in html
        assert "row.track.original_track_name && !row.track.track_name" in html
