"""Exhaustive tests for (#4) Raw CLI Command Preview and (#5) Instant Add/Replace Attachments + Previews."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import ValidationError

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    JobRepository,
    MediaFileRepository,
    MediaFileUpsert,
    utc_now_iso,
)
from app.models.schemas import (
    AddAttachmentConfig,
    AttachmentInfo,
    AudioConversionConfig,
    ContainerMetadataConfig,
    JobConfig,
    ParsedTrackInfo,
    TrackEditConfig,
)
from app.services.command_preview import build_job_command_preview
from app.services.job_summary import summarize_job_changes
from app.services.mkv_builder import build_mkvmerge_command
from app.services.mkv_runner import execute_two_stage_pipeline
from app.services.mkvpropedit_runner import (
    MkvPropEditResult,
    build_mkvpropedit_command,
    can_use_instant_header_edit,
    run_mkvpropedit_edit,
)
from app.services.probe_parser import parse_mkvmerge_json
from app.services.thumbnail_service import (
    get_thumbnail_cache_path,
    invalidate_thumbnail_cache_for_file,
)
from app.services.upload_service import (
    UploadNotFoundError,
    UploadService,
    UploadTooLargeError,
    UploadValidationError,
    extract_upload_ids_from_job_config,
    validate_attachment_magic_bytes,
)

ROOT_DIR = Path(__file__).resolve().parents[2]
JS_DIR = ROOT_DIR / "app" / "static" / "js"
INDEX_HTML_PATH = ROOT_DIR / "app" / "static" / "index.html"

JPEG_SAMPLE = b"\xff\xd8\xff\xe0\x00\x10JFIF" + b"\x00" * 64
PNG_SAMPLE = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
WEBP_SAMPLE = b"RIFF\x24\x00\x00\x00WEBP" + b"\x00" * 64
TTF_SAMPLE = b"\x00\x01\x00\x00\x00\x0a" + b"\x00" * 64
OTF_SAMPLE = b"OTTO\x00\x0a" + b"\x00" * 64
WOFF2_SAMPLE = b"wOF2\x00\x01" + b"\x00" * 64


def _seed_media_file(
    media_repo: MediaFileRepository,
    storage_dir: Path,
    *,
    rel_filepath: str = "movies/Sample.mkv",
    attachments: list[dict] | None = None,
) -> int:
    abs_path = storage_dir / rel_filepath
    abs_path.parent.mkdir(parents=True, exist_ok=True)
    abs_path.write_bytes(b"fake-mkv-content")
    raw_probe = {
        "container": {"properties": {"duration": 60_000_000_000}},
        "tracks": [
            {
                "id": 0,
                "type": "video",
                "codec": "HEVC",
                "properties": {"codec_id": "V_MPEGH/ISO/HEVC", "language": "und", "default_track": True},
            },
            {
                "id": 1,
                "type": "audio",
                "codec": "AAC",
                "properties": {
                    "codec_id": "A_AAC",
                    "language": "eng",
                    "audio_channels": 6,
                    "default_track": True,
                },
            },
        ],
        "attachments": attachments if attachments is not None else [],
    }
    return media_repo.upsert(
        MediaFileUpsert(
            filepath=rel_filepath,
            folder=f"/{Path(rel_filepath).parent.as_posix()}",
            filename=Path(rel_filepath).name,
            size_bytes=abs_path.stat().st_size,
            mtime=abs_path.stat().st_mtime,
            duration_us=60_000_000,
            resolution="1080p",
            video_codec="HEVC",
            audio_summary_json="[]",
            subtitle_count=0,
            container_title="",
            has_global_tags=False,
            has_aac_51=True,
            has_ac3_eac3=False,
            raw_json=json.dumps(raw_probe),
            scanned_at=utc_now_iso(),
        )
    )


def _sample_tracks() -> list[ParsedTrackInfo]:
    return [
        ParsedTrackInfo(id=0, type="video", codec="HEVC", language="und", default_track=True),
        ParsedTrackInfo(
            id=1, type="audio", codec="AAC", language="eng", audio_channels=6, audio_index=0, default_track=True
        ),
    ]


def _sample_attachments() -> list[AttachmentInfo]:
    return [
        AttachmentInfo(id=1, file_name="cover.jpg", content_type="image/jpeg", size_bytes=1200, uid="555001"),
        AttachmentInfo(id=2, file_name="font.ttf", content_type="application/x-truetype-font", size_bytes=800, uid="555002"),
    ]


class TestAttachmentValidationAndUploadService:
    """Guardrail #1: Full validation (path safety, size cap, allowlist, magic bytes) on uploads & /storage."""

    @pytest.mark.parametrize(
        ("ext", "payload"),
        [
            (".jpg", JPEG_SAMPLE),
            (".jpeg", JPEG_SAMPLE),
            (".png", PNG_SAMPLE),
            (".webp", WEBP_SAMPLE),
            (".ttf", TTF_SAMPLE),
            (".otf", OTF_SAMPLE),
            (".woff2", WOFF2_SAMPLE),
        ],
    )
    def test_valid_attachment_magic_bytes_pass(self, ext: str, payload: bytes) -> None:
        validate_attachment_magic_bytes(payload, ext)

    @pytest.mark.parametrize(
        ("ext", "bad_payload"),
        [
            (".jpg", b"not-a-jpeg-file"),
            (".jpg", PNG_SAMPLE),
            (".png", JPEG_SAMPLE),
            (".webp", b"RIFF0000WAVE"),
            (".ttf", b"#!/bin/sh\necho hi"),
            (".woff2", b"wOFF\x00\x01"),
            (".exe", b"MZ\x90\x00"),
        ],
    )
    def test_spoofed_or_invalid_magic_bytes_fail(self, ext: str, bad_payload: bytes) -> None:
        with pytest.raises(UploadValidationError):
            validate_attachment_magic_bytes(bad_payload, ext)

    def test_schema_rejects_unsafe_attachment_names_mimes_and_missing_locators(self) -> None:
        with pytest.raises(ValidationError):
            AddAttachmentConfig(
                id="a1", source="storage", path="cover.jpg", attachment_name="../evil.jpg", mime_type="image/jpeg"
            )
        with pytest.raises(ValidationError):
            AddAttachmentConfig(
                id="a1", source="storage", path="cover.jpg", attachment_name=".hidden.jpg", mime_type="image/jpeg"
            )
        with pytest.raises(ValidationError):
            AddAttachmentConfig(
                id="a1", source="storage", path="cover.jpg", attachment_name="cover.jpg", mime_type="application/x-sh"
            )
        with pytest.raises(ValidationError):
            AddAttachmentConfig(
                id="a1", source="upload", upload_id=None, attachment_name="cover.jpg", mime_type="image/jpeg"
            )

    def test_storage_attachment_enforces_path_safety_size_cap_and_magic_bytes(
        self, test_settings: Settings, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        service = UploadService(test_settings)
        storage = test_settings.storage_dir
        art_dir = storage / "art"
        art_dir.mkdir(parents=True)

        good_cover = art_dir / "cover.jpg"
        good_cover.write_bytes(JPEG_SAMPLE)
        fake_cover = art_dir / "spoofed.jpg"
        fake_cover.write_bytes(b"definitely not a jpeg")
        empty_cover = art_dir / "empty.png"
        empty_cover.write_bytes(b"")
        outside = storage.parent / "secret.jpg"
        outside.write_bytes(JPEG_SAMPLE)

        # Valid /storage image resolves cleanly
        valid_cfg = AddAttachmentConfig(
            id="att-1",
            source="storage",
            path="art/cover.jpg",
            attachment_name="cover.jpg",
            mime_type="image/jpeg",
        )
        resolved = service.resolve_add_attachments([valid_cfg])
        assert len(resolved) == 1
        assert resolved[0][1] == good_cover.resolve()

        # Spoofed magic bytes in /storage MUST fail
        with pytest.raises(UploadValidationError, match="valid JPEG header"):
            service.resolve_add_attachments([valid_cfg.model_copy(update={"path": "art/spoofed.jpg"})])

        # 0-byte file in /storage MUST fail
        with pytest.raises(UploadValidationError, match="empty"):
            service.resolve_add_attachments(
                [valid_cfg.model_copy(update={"path": "art/empty.png", "mime_type": "image/png"})]
            )

        # Path traversal outside storage_root MUST fail
        with pytest.raises(UploadValidationError):
            service.resolve_add_attachments([valid_cfg.model_copy(update={"path": "../secret.jpg"})])

        # Missing file MUST raise UploadNotFoundError
        with pytest.raises(UploadNotFoundError):
            service.resolve_add_attachments([valid_cfg.model_copy(update={"path": "art/missing.jpg"})])

        # Over-limit size cap on /storage MUST raise UploadTooLargeError
        monkeypatch.setattr(AppConstants, "MAX_ATTACHMENT_UPLOAD_MB", 0)
        with pytest.raises(UploadTooLargeError):
            service.resolve_add_attachments([valid_cfg])

    async def test_upload_attachment_endpoint_and_storage_folder_browser(
        self, api_client: httpx.AsyncClient, test_settings: Settings
    ) -> None:
        # 1. Valid JPEG upload succeeds
        r_ok = await api_client.post(
            "/api/uploads/track",
            params={"kind": "attachment", "filename": "poster.jpg"},
            content=JPEG_SAMPLE,
        )
        assert r_ok.status_code == 201
        body = r_ok.json()
        assert body["kind"] == "attachment"
        assert body["upload_id"].endswith(".jpg")

        # 2. Spoofed JPEG upload is rejected (400) and unlinked
        r_bad = await api_client.post(
            "/api/uploads/track",
            params={"kind": "attachment", "filename": "fake.jpg"},
            content=b"plain text disguised as jpeg",
        )
        assert r_bad.status_code == 400
        assert "valid JPEG header" in r_bad.json()["detail"]

        # 3. GET /api/folders?include_files=true&kind=attachment lists only images & fonts
        assets = test_settings.storage_dir / "assets"
        assets.mkdir(parents=True)
        (assets / "cover.png").write_bytes(PNG_SAMPLE)
        (assets / "anime.ttf").write_bytes(TTF_SAMPLE)
        (assets / "movie.mkv").write_bytes(b"video")
        (assets / "notes.txt").write_text("hi", encoding="utf-8")

        r_browse = await api_client.get(
            "/api/folders",
            params={"path": "/assets", "include_files": "true", "kind": "attachment"},
        )
        assert r_browse.status_code == 200
        names = [f["name"] for f in r_browse.json()["files"]]
        assert sorted(names) == ["anime.ttf", "cover.png"]


class TestAttachmentBuildersRunnerAndThumbnailInvalidation:
    """Guardrails #2 & #3: Command ordering (--delete-attachment before --add-attachment), thumbnail cache eviction, and upload cleanup."""

    def test_mkvpropedit_emits_delete_before_add_and_mkvmerge_emits_attach_file(
        self, tmp_path: Path
    ) -> None:
        mkv = tmp_path / "Movie.mkv"
        new_cover = tmp_path / "new_cover.jpg"
        new_cover.write_bytes(JPEG_SAMPLE)
        add_cfg = AddAttachmentConfig(
            id="att-1",
            source="upload",
            upload_id="a" * 32 + ".jpg",
            attachment_name="cover.jpg",
            mime_type="image/jpeg",
            description="Movie Poster",
        )
        cfg = JobConfig(
            container=ContainerMetadataConfig(
                keep_attachment_ids=[2],
                add_attachments=[add_cfg],
            ),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="replace",
        )

        # 1. mkvpropedit: eligible for instant edit, --delete-attachment STRICTLY precedes --add-attachment
        assert can_use_instant_header_edit(
            mkv,
            cfg,
            source_tracks=_sample_tracks(),
            source_attachments=_sample_attachments(),
            binary_available=True,
        ) == (True, None)
        argv_prop = build_mkvpropedit_command(
            mkv,
            cfg,
            source_tracks=_sample_tracks(),
            source_attachments=_sample_attachments(),
            resolved_add_attachments=[(add_cfg, new_cover)],
        )
        assert argv_prop.index("--delete-attachment") < argv_prop.index("--attachment-name")
        assert argv_prop.index("--attachment-name") < argv_prop.index("--attachment-mime-type")
        assert argv_prop.index("--attachment-mime-type") < argv_prop.index("--attachment-description")
        assert argv_prop.index("--attachment-description") < argv_prop.index("--add-attachment")
        assert "=555001" in argv_prop
        assert str(new_cover) in argv_prop

        # 2. mkvmerge: emits --attachment-name / --attachment-mime-type / --attachment-description / --attach-file
        argv_merge = build_mkvmerge_command(
            mkv,
            tmp_path / "out.mkv",
            cfg.model_copy(update={"output_mode": "keep_both"}),
            resolved_add_attachments=[(add_cfg, new_cover)],
        )
        idx_name = argv_merge.index("--attachment-name")
        assert argv_merge[idx_name : idx_name + 8] == [
            "--attachment-name",
            "cover.jpg",
            "--attachment-mime-type",
            "image/jpeg",
            "--attachment-description",
            "Movie Poster",
            "--attach-file",
            str(new_cover),
        ]

        # 3. extract_upload_ids_from_job_config & job summary include added attachments
        assert extract_upload_ids_from_job_config(cfg) == ["a" * 32 + ".jpg"]
        _, chips = summarize_job_changes(cfg.model_dump_json(), filepath="Movie.mkv")
        assert any(c.kind == "added" and "+ 1 attachment" in c.label for c in chips)

    async def test_instant_edit_add_attachment_invalidates_thumbnail_cache_and_cleans_upload(
        self,
        tmp_path: Path,
        test_settings: Settings,
        db_manager: DatabaseManager,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        media_repo = MediaFileRepository(db_manager)
        upload_service = UploadService(test_settings)
        file_id = _seed_media_file(media_repo, test_settings.storage_dir, rel_filepath="movies/PosterTest.mkv")
        mkv = test_settings.storage_dir / "movies" / "PosterTest.mkv"

        # Seed a stale cached thumbnail for this file_id!
        stale_thumb = get_thumbnail_cache_path(test_settings.data_dir, file_id, mkv.stat().st_mtime)
        stale_thumb.write_bytes(JPEG_SAMPLE)
        assert stale_thumb.is_file()

        # Stage a real JPEG upload
        async def _chunks():
            yield JPEG_SAMPLE

        staged = await upload_service.stage_upload_stream(
            kind="attachment", filename="cover.jpg", chunks=_chunks()
        )
        assert staged.staged_path.is_file()

        add_cfg = AddAttachmentConfig(
            id="att-1",
            source="upload",
            upload_id=staged.upload_id,
            attachment_name="cover.jpg",
            mime_type="image/jpeg",
        )
        cfg = JobConfig(
            container=ContainerMetadataConfig(add_attachments=[add_cfg]),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="replace",
        )

        called_propedit = AsyncMock(return_value=MkvPropEditResult(target_path=mkv, exit_code=0))
        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvpropedit_edit", called_propedit)

        await execute_two_stage_pipeline(
            mkv,
            cfg,
            storage_root=test_settings.storage_dir,
            data_dir=test_settings.data_dir,
            media_repo=media_repo,
            upload_service=upload_service,
            source_tracks=_sample_tracks(),
            source_attachments=[],
        )

        # Guardrail #2: Stale cached thumbnail was evicted!
        assert not stale_thumb.exists()
        # Staged upload file was cleaned up in finally!
        assert not staged.staged_path.exists()
        assert called_propedit.await_count == 1
        assert invalidate_thumbnail_cache_for_file(test_settings.data_dir, file_id) == 0

    @pytest.mark.skipif(
        not (shutil.which("mkvpropedit") and shutil.which("mkvmerge") and shutil.which("ffmpeg")),
        reason="mkvpropedit, mkvmerge, and ffmpeg are required for real attachment replace round-trip",
    )
    async def test_real_mkvpropedit_add_and_replace_attachment_round_trip(
        self, tmp_path: Path
    ) -> None:
        raw_mkv = tmp_path / "raw.mkv"
        sample_mkv = tmp_path / "sample.mkv"
        cover_v1 = tmp_path / "cover_v1.jpg"
        cover_v2 = tmp_path / "cover_v2.png"
        cover_v1.write_bytes(JPEG_SAMPLE)
        cover_v2.write_bytes(PNG_SAMPLE)

        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "color=c=black:s=64x64:d=0.2",
                "-t",
                "0.2",
                "-c:v",
                "libx264",
                str(raw_mkv),
            ],
            check=True,
            capture_output=True,
        )
        subprocess.run(["mkvmerge", "-o", str(sample_mkv), str(raw_mkv)], check=True, capture_output=True)

        def _probe():
            out = subprocess.run(["mkvmerge", "-J", str(sample_mkv)], check=True, capture_output=True, text=True)
            return parse_mkvmerge_json(json.loads(out.stdout))

        before = _probe()
        assert len(before.attachments) == 0

        # 1. Add cover.jpg in place
        add_v1 = AddAttachmentConfig(
            id="att-1",
            source="storage",
            path="cover_v1.jpg",
            attachment_name="cover.jpg",
            mime_type="image/jpeg",
            description="Initial Cover",
        )
        cfg_add = JobConfig(
            container=ContainerMetadataConfig(add_attachments=[add_v1]),
            tracks=[TrackEditConfig(id=t.id, type=t.type, enabled=True, default_track=t.default_track) for t in before.tracks],  # type: ignore[arg-type]
            output_mode="replace",
        )
        res1 = await run_mkvpropedit_edit(
            sample_mkv,
            cfg_add,
            source_tracks=before.tracks,
            source_attachments=before.attachments,
            resolved_add_attachments=[(add_v1, cover_v1)],
        )
        assert res1.exit_code in (0, 1)
        mid = _probe()
        assert len(mid.attachments) == 1
        assert mid.attachments[0].file_name == "cover.jpg"

        # 2. Replace cover.jpg with cover.png (combined --delete-attachment before --add-attachment)
        add_v2 = AddAttachmentConfig(
            id="att-2",
            source="storage",
            path="cover_v2.png",
            attachment_name="cover.png",
            mime_type="image/png",
            description="Updated Cover",
        )
        cfg_replace = JobConfig(
            container=ContainerMetadataConfig(strip_attachments=True, add_attachments=[add_v2]),
            tracks=[TrackEditConfig(id=t.id, type=t.type, enabled=True, default_track=t.default_track) for t in mid.tracks],  # type: ignore[arg-type]
            output_mode="replace",
        )
        res2 = await run_mkvpropedit_edit(
            sample_mkv,
            cfg_replace,
            source_tracks=mid.tracks,
            source_attachments=mid.attachments,
            resolved_add_attachments=[(add_v2, cover_v2)],
        )
        assert res2.exit_code in (0, 1)
        after = _probe()
        assert len(after.attachments) == 1
        assert after.attachments[0].file_name == "cover.png"
        assert after.attachments[0].content_type == "image/png"


class TestEmbeddedAttachmentPreviewEndpoint:
    """Verify GET /api/files/{id}/attachments/{att_id}/preview security, caching, conflict guard, and zero disk cache."""

    async def test_embedded_attachment_preview_image_font_missing_and_conflict(
        self,
        api_app,
        api_client: httpx.AsyncClient,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        media_repo: MediaFileRepository = api_app.state.media_repo
        job_repo: JobRepository = api_app.state.job_repo
        file_id = _seed_media_file(
            media_repo,
            test_settings.storage_dir,
            rel_filepath="movies/ArtMovie.mkv",
            attachments=[
                {"id": 1, "file_name": "cover.jpg", "content_type": "image/jpeg", "size": len(JPEG_SAMPLE), "properties": {"uid": 101}},
                {"id": 2, "file_name": "roboto.ttf", "content_type": "application/x-truetype-font", "size": len(TTF_SAMPLE), "properties": {"uid": 102}},
            ],
        )

        monkeypatch.setattr(
            "app.api.files.extract_attachment_preview_bytes",
            AsyncMock(return_value=(JPEG_SAMPLE, "image/jpeg")),
        )

        # 1. Image attachment returns 200 with private cache headers & zero persistent disk cache
        r_img = await api_client.get(f"/api/files/{file_id}/attachments/1/preview")
        assert r_img.status_code == 200
        assert r_img.content == JPEG_SAMPLE
        assert r_img.headers["content-type"].startswith("image/jpeg")
        assert r_img.headers["cache-control"] == AppConstants.ATTACHMENT_PREVIEW_CACHE_CONTROL
        assert r_img.headers["x-content-type-options"] == "nosniff"
        thumbs_dir = test_settings.data_dir / AppConstants.THUMBNAILS_SUBDIR_NAME
        assert not thumbs_dir.exists() or list(thumbs_dir.iterdir()) == []

        # 2. Font attachment is strictly rejected (400)
        r_font = await api_client.get(f"/api/files/{file_id}/attachments/2/preview")
        assert r_font.status_code == 400
        assert "not an image attachment" in r_font.json()["detail"]

        # 3. Missing attachment ID returns 404
        r_missing = await api_client.get(f"/api/files/{file_id}/attachments/99/preview")
        assert r_missing.status_code == 404

        # 4. Active replace job returns 409 Conflict
        replace_cfg = JobConfig(
            tracks=[TrackEditConfig(id=0, type="video", enabled=True)],
            output_mode="replace",
        )
        job_repo.create_job(
            job_id="active-rep-1",
            filepath="movies/ArtMovie.mkv",
            config_json=replace_cfg.model_dump_json(),
            lane=AppConstants.JOB_LANE_MEDIA,
        )
        r_conflict = await api_client.get(f"/api/files/{file_id}/attachments/1/preview")
        assert r_conflict.status_code == 409


class TestRawCliCommandPreviewEndpointAndService:
    """Verify POST /api/jobs/preview-command returns exact shell-escaped commands with zero side effects."""

    async def test_preview_command_instant_remux_two_stage_and_zero_side_effects(
        self,
        api_app,
        api_client: httpx.AsyncClient,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        media_repo: MediaFileRepository = api_app.state.media_repo
        job_repo: JobRepository = api_app.state.job_repo
        file_id = _seed_media_file(
            media_repo, test_settings.storage_dir, rel_filepath="movies/CliMovie.mkv"
        )
        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)

        # 1. Instant Edit preview
        r_inst = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {"title": "", "strip_global_tags": True},
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "es-419", "default_track": True},
                    ],
                    "output_mode": "replace",
                },
            },
        )
        assert r_inst.status_code == 200
        d_inst = r_inst.json()
        assert d_inst["mode"] == "instant_edit"
        assert d_inst["instant_edit_eligible"] is True
        assert len(d_inst["stages"]) == 1
        assert d_inst["stages"][0]["tool"] == "mkvpropedit"
        assert "--tags global:" in d_inst["stages"][0]["command"]
        assert "language=es-419" in d_inst["stages"][0]["command"]

        # 2. Two-Stage (FFmpeg audio conversion + mkvmerge remux) preview
        r_two = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {"title": ""},
                    "audio_conversion": {
                        "enabled": True,
                        "source_track_id": 1,
                        "source_audio_index": 0,
                        "source_channels": 6,
                        "source_codec": "AAC",
                        "target_codec": "eac3",
                        "bitrate": "640k",
                        "language": "eng",
                    },
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "eng", "default_track": True},
                    ],
                    "output_mode": "keep_both",
                },
            },
        )
        assert r_two.status_code == 200
        d_two = r_two.json()
        assert d_two["mode"] == "two_stage"
        assert d_two["instant_edit_eligible"] is False
        assert [s["tool"] for s in d_two["stages"]] == ["ffmpeg", "mkvmerge", "mv"]
        assert "CliMovie.remux.mkv" in d_two["stages"][2]["command"]

        # 3. Save As with different folder & filename (+ optional delete_original)
        r_save_as = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {"title": "Renamed Movie"},
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "eng", "default_track": True},
                    ],
                    "output_mode": "save_as",
                    "output_path": "exports/CustomName.mkv",
                    "delete_original": False,
                },
            },
        )
        assert r_save_as.status_code == 200
        d_save_as = r_save_as.json()
        assert d_save_as["mode"] == "remux"
        assert d_save_as["instant_edit_eligible"] is False
        assert [s["tool"] for s in d_save_as["stages"]] == ["mkvmerge", "mv"]
        assert f"exports/CustomName.mkv{AppConstants.TEMP_REMUX_SUFFIX}" in d_save_as["stages"][0]["command"]
        assert "exports/CustomName.mkv" in d_save_as["stages"][1]["command"]
        assert "rm -f" not in d_save_as["stages"][1]["command"]

        # 4. Save As with delete_original=True + header edits uses Instant Edit (mkvpropedit + mv -n)
        r_save_as_del = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {"title": "Renamed Movie"},
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "eng", "default_track": True},
                    ],
                    "output_mode": "save_as",
                    "output_path": "exports/CustomName.mkv",
                    "delete_original": True,
                },
            },
        )
        assert r_save_as_del.status_code == 200
        d_save_as_del = r_save_as_del.json()
        assert d_save_as_del["mode"] == "instant_edit"
        assert d_save_as_del["instant_edit_eligible"] is True
        assert [s["tool"] for s in d_save_as_del["stages"]] == ["mkvpropedit", "mv"]
        assert "'title=Renamed Movie'" in d_save_as_del["stages"][0]["command"]
        assert "mv -n" in d_save_as_del["stages"][1]["command"]
        assert "movies/CliMovie.mkv" in d_save_as_del["stages"][1]["command"]
        assert "exports/CustomName.mkv" in d_save_as_del["stages"][1]["command"]

        # 4b. Save As with delete_original=True + ZERO header edits skips mkvpropedit and shows pure atomic mv
        r_save_as_pure_move = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {},
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "eng", "default_track": True},
                    ],
                    "output_mode": "save_as",
                    "output_path": "exports/MovedOnly.mkv",
                    "delete_original": True,
                },
            },
        )
        assert r_save_as_pure_move.status_code == 200
        d_pure_move = r_save_as_pure_move.json()
        assert d_pure_move["mode"] == "instant_edit"
        assert [s["tool"] for s in d_pure_move["stages"]] == ["mv"]
        assert "exports/MovedOnly.mkv" in d_pure_move["stages"][0]["command"]

        # 4c. Save As with delete_original=True + Rebuild Container forces full remux + mv && rm -f
        r_save_as_remux_del = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "container": {"title": "Renamed Movie"},
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True, "language": "und", "default_track": True},
                        {"id": 1, "type": "audio", "enabled": True, "language": "eng", "default_track": True},
                    ],
                    "output_mode": "save_as",
                    "output_path": "exports/CustomName.mkv",
                    "delete_original": True,
                    "prefer_instant_edit": False,
                },
            },
        )
        assert r_save_as_remux_del.status_code == 200
        d_remux_del = r_save_as_remux_del.json()
        assert d_remux_del["mode"] == "remux"
        assert [s["tool"] for s in d_remux_del["stages"]] == ["mkvmerge", "mv"]
        assert "mv -n" in d_remux_del["stages"][1]["command"]
        assert "rm -f" in d_remux_del["stages"][1]["command"]
        assert "movies/CliMovie.mkv" in d_remux_del["stages"][1]["command"]

        # 5. Save As invalid traversal path fails cleanly with 400
        r_save_bad = await api_client.post(
            "/api/jobs/preview-command",
            json={
                "file_id": file_id,
                "config": {
                    "tracks": [
                        {"id": 0, "type": "video", "enabled": True},
                        {"id": 1, "type": "audio", "enabled": True},
                    ],
                    "output_mode": "save_as",
                    "output_path": "../escape.mkv",
                },
            },
        )
        assert r_save_bad.status_code == 400

        # Zero DB jobs queued and zero temp files/folders written to storage!
        assert job_repo.list_active() == []
        assert job_repo.list_queued() == []
        assert [p.name for p in (test_settings.storage_dir / "movies").iterdir()] == ["CliMovie.mkv"]
        assert not (test_settings.storage_dir / "exports").exists()

        # Unit direct check for remux-only mode (Rebuild Container) + MP4 replace finalize
        remux_preview = build_job_command_preview(
            test_settings.storage_dir / "movies" / "CliMovie.mkv",
            JobConfig(
                tracks=[
                    TrackEditConfig(id=0, type="video", enabled=True),
                    TrackEditConfig(id=1, type="audio", enabled=True),
                ],
                output_mode="replace",
                prefer_instant_edit=False,
            ),
            source_tracks=_sample_tracks(),
            storage_root=test_settings.storage_dir,
            mkvpropedit_available=True,
        )
        assert remux_preview.mode == "remux"
        assert remux_preview.instant_edit_skip_reason == "instant edit disabled by config"
        assert [s.tool for s in remux_preview.stages] == ["mkvmerge", "mv"]
        assert "mv -f" in remux_preview.stages[1].command

        mp4_preview = build_job_command_preview(
            test_settings.storage_dir / "movies" / "Clip.mp4",
            JobConfig(
                tracks=[
                    TrackEditConfig(id=0, type="video", enabled=True),
                    TrackEditConfig(id=1, type="audio", enabled=True),
                ],
                output_mode="replace",
            ),
            source_tracks=_sample_tracks(),
            storage_root=test_settings.storage_dir,
            mkvpropedit_available=True,
        )
        assert [s.tool for s in mp4_preview.stages] == ["mkvmerge", "mv"]
        assert "Clip.mkv" in mp4_preview.stages[1].command
        assert "rm -f" in mp4_preview.stages[1].command
        assert "Clip.mp4" in mp4_preview.stages[1].command


class TestFrontendAttachmentsAndCliPreview:
    """Verify Editor/App JS attachment modal, Cover/Replace naming, object URL revocation, and CLI preview drawer."""

    def test_frontend_attachments_object_url_lifecycle_and_cli_preview_in_node_vm(self) -> None:
        script = f"""
        const fs = require("fs");
        const vm = require("vm");
        const createdUrls = [];
        const revokedUrls = [];
        const deletedUploads = [];
        let previewCalls = 0;

        class FakeURL extends URL {{
          static createObjectURL(file) {{
            const u = "blob:fake-" + (createdUrls.length + 1);
            createdUrls.push(u);
            return u;
          }}
          static revokeObjectURL(u) {{
            revokedUrls.push(u);
          }}
        }}

        const ctx = {{
          console, setTimeout, clearTimeout,
          setInterval: () => 1, clearInterval: () => {{}},
          URL: FakeURL, URLSearchParams, AbortController,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          localStorage: {{ getItem: () => null, setItem: () => {{}} }},
          location: {{ hash: "#/library", origin: "http://localhost" }},
          history: {{ replaceState: () => {{}} }},
          document: {{ visibilityState: "visible", readyState: "loading", addEventListener: () => {{}} }},
          addEventListener: () => {{}},
          innerWidth: 1440, innerHeight: 900,
          fetch: async (url, opts) => {{
            if (url === "/api/jobs/preview-command") {{
              previewCalls += 1;
              return {{
                ok: true, status: 200,
                json: async () => ({{
                  mode: "instant_edit",
                  instant_edit_eligible: true,
                  instant_edit_skip_reason: null,
                  stages: [{{ label: "Instant Header Edit", tool: "mkvpropedit", command: "mkvpropedit /storage/movies/Demo.mkv --add-attachment /tmp/a.jpg", argv: [] }}],
                }}),
              }};
            }}
            if (url.startsWith("/api/uploads/") && opts && opts.method === "DELETE") {{
              deletedUploads.push(url);
              return {{ ok: true, status: 200, json: async () => ({{ deleted: true }}) }};
            }}
            return {{ ok: true, status: 200, json: async () => ({{}}) }};
          }},
        }};
        ctx.window = ctx;
        vm.createContext(ctx);
        for (const f of ["constants.js", "formatters.js", "api.js", "folder_tree.js", "chapters.js", "editor.js", "toast_stack.js", "batch.js", "job_lanes.js", "app.js"]) {{
          vm.runInContext(fs.readFileSync({json.dumps(str(JS_DIR))} + "/" + f, "utf8"), ctx, {{ filename: f }});
        }}
        const Ed = ctx.MKVForgeEditor;
        const app = ctx.mkvForgeApp();
        app.showToast = () => {{}};

        const file = {{
          id: 42,
          filepath: "movies/Demo.mkv",
          filename: "Demo.mkv",
          folder: "/movies",
          mtime: 1700000000,
          container_title: "",
          attachments: [
            {{ id: 1, file_name: "fanart.jpg", content_type: "image/jpeg", size_bytes: 5000, uid: "999" }},
          ],
          tracks: [
            {{ id: 0, type: "video", codec: "HEVC", language: "und", default_track: true }},
            {{ id: 1, type: "audio", codec: "AAC", language: "eng", audio_channels: 6, default_track: true }},
          ],
        }};
        app.editorFile = file;
        app.editor = Ed.createEditorState(file, {{ default_output_mode: "replace", default_remove_all_metadata: false }});

        (async () => {{
          // 1. Default New Image -> useCoverPreset = true -> names as cover.jpg
          app.openAddAttachmentModal();
          if (!app.addAttachmentModal.useCoverPreset) throw new Error("Expected useCoverPreset=true for new attachment");
          app.selectStorageAttachmentFile({{ name: "my_poster.jpeg", path: "/movies/my_poster.jpeg", size_bytes: 1200 }});
          if (app.addAttachmentModal.attachmentName !== "cover.jpg") {{
            throw new Error("Expected cover.jpg, got " + app.addAttachmentModal.attachmentName);
          }}
          if (!app.addAttachmentModal.previewStorageUrl || !app.addAttachmentModal.previewStorageUrl.includes("/api/files/other/thumbnail")) {{
            throw new Error("Expected /storage preview URL");
          }}
          app.closeAddAttachmentModal();

          // 2. Replace fanart.jpg -> useCoverPreset = false & preserves fanart.<newExt>
          app.openAddAttachmentModal(app.editor.attachments[0]);
          if (app.addAttachmentModal.useCoverPreset) throw new Error("Replace on fanart.jpg must NOT force cover preset");
          app.addAttachmentModal.source = "upload";
          app.addAttachmentModal.uploadId = "a".repeat(32) + ".png";
          app.addAttachmentModal.originalFilename = "new_art.png";
          app.addAttachmentModal.mimeType = "image/png";
          app.addAttachmentModal.previewObjectUrl = FakeURL.createObjectURL({{}});
          app._applyAttachmentNamingDefaults(app.addAttachmentModal, "new_art.png");
          if (app.addAttachmentModal.attachmentName !== "fanart.png") {{
            throw new Error("Expected fanart.png replacement name, got " + app.addAttachmentModal.attachmentName);
          }}
          app.commitAddAttachmentModal();

          // Old fanart.jpg is now unchecked & new fanart.png is queued, STILL instant-edit eligible!
          if (app.editor.attachments[0].enabled !== false) throw new Error("Expected replaced attachment disabled");
          if (app.editor.addedAttachments.length !== 1) throw new Error("Expected 1 queued added attachment");
          if (!Ed.isInstantHeaderEditEligible(app.editor, file)) throw new Error("Add/Replace attachment on MKV Replace must be instant-eligible");
          const payload = Ed.buildJobRequestPayload(app.editor, file);
          if (payload.config.container.add_attachments.length !== 1 || payload.config.container.add_attachments[0].attachment_name !== "fanart.png") {{
            throw new Error("Missing add_attachments in payload");
          }}

          // 3. Inspect CLI panel lives inside Advanced and live-updates reactively via fingerprint + debounced refresh
          if (app.cliPreviewFingerprint !== "") {{
            throw new Error("Expected empty cliPreviewFingerprint while Advanced/CLI closed");
          }}
          app.editor.advancedOpen = true;
          app.toggleCliPreviewPanel();
          await new Promise((r) => setTimeout(r, 25));
          if (!app.cliPreview.open || previewCalls !== 1) {{
            throw new Error("CLI preview did not open or fetch");
          }}
          const fpBeforeAudio = app.cliPreviewFingerprint;
          if (!fpBeforeAudio) throw new Error("Expected non-empty fingerprint while CLI preview open");

          // Adding audio changes fingerprint immediately and debounced refresh updates preview
          app.editor.audioFix.enabled = true;
          app.editor.audioFix.sourceTrackId = 1;
          app.editor.audioFix.targetCodec = "eac3";
          const fpAfterAudio = app.cliPreviewFingerprint;
          if (fpAfterAudio === fpBeforeAudio) {{
            throw new Error("Expected cliPreviewFingerprint to change when audio conversion is added");
          }}
          app._scheduleCliPreviewRefresh();
          await new Promise((r) => setTimeout(r, 230));
          if (previewCalls !== 2) {{
            throw new Error("Expected debounced live refresh after audio change, got calls=" + previewCalls);
          }}

          // Changing outputMode to save_as with custom filename changes fingerprint too
          app.editor.audioFix.enabled = false;
          app.editor.outputMode = "save_as";
          app.editor.saveAs.filename = "Renamed.mkv";
          app.editor.saveAs.deleteOriginal = false;
          if (Ed.isInstantHeaderEditEligible(app.editor, file)) {{
            throw new Error("Save As with deleteOriginal=false must NOT be instant-edit eligible");
          }}
          app.editor.saveAs.deleteOriginal = true;
          if (!Ed.isInstantHeaderEditEligible(app.editor, file)) {{
            throw new Error("Save As with deleteOriginal=true and valid destination MUST be instant-edit eligible");
          }}
          app.editor.saveAs.filename = file.filename; // same path as source -> invalid
          if (Ed.isInstantHeaderEditEligible(app.editor, file)) {{
            throw new Error("Save As with invalid/same destination must NOT be instant-edit eligible");
          }}
          app.editor.saveAs.filename = "Renamed.mkv";
          const fpAfterSaveAs = app.cliPreviewFingerprint;
          if (fpAfterSaveAs === fpAfterAudio) {{
            throw new Error("Expected cliPreviewFingerprint to change on Save As filename edit");
          }}

          // Collapsing CLI preview stops fingerprint tracking
          app.toggleCliPreviewPanel();
          if (app.cliPreviewFingerprint !== "") {{
            throw new Error("Expected empty cliPreviewFingerprint after collapsing CLI preview");
          }}

          // 4. Removing queued attachment revokes object URL and deletes staged upload
          const queuedId = app.editor.addedAttachments[0].id;
          app.removeAddedAttachment(queuedId);
          if (revokedUrls.length !== 1 || deletedUploads.length !== 1) {{
            throw new Error("Expected object URL revoked & upload deleted");
          }}

          // 5. Embedded attachment preview URL helper on Alpine component scope (Editor + File Info modal)
          const existingPreviewUrl = app.attachmentPreviewUrl(app.editor.attachments[0]);
          if (existingPreviewUrl !== "/api/files/42/attachments/1/preview?v=1700000000") {{
            throw new Error("Unexpected embedded attachment preview URL: " + existingPreviewUrl);
          }}
          const infoPreviewUrl = app.attachmentPreviewUrl(
            {{ id: 2, file_name: "Logo.png", content_type: "image/png" }},
            {{ id: 77, filename: "Info.mkv", scanned_at: "2026-12-01T12:00:00Z" }}
          );
          if (infoPreviewUrl !== "/api/files/77/attachments/2/preview?v=2026-12-01T12%3A00%3A00Z") {{
            throw new Error("Unexpected info modal attachment preview URL: " + infoPreviewUrl);
          }}
          if (app.attachmentPreviewUrl(null) !== "") {{
            throw new Error("Expected empty preview URL for null attachment");
          }}

          console.log("CLI_AND_ATTACHMENTS_VM_OK");
        }})().catch((e) => {{ console.error(e); process.exit(1); }});
        """
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True)
        assert proc.returncode == 0, f"Node VM test failed:\n{proc.stderr}"
        assert "CLI_AND_ATTACHMENTS_VM_OK" in proc.stdout

        html = INDEX_HTML_PATH.read_text(encoding="utf-8")
        assert "+ Add Cover / Font" in html
        assert "Inspect CLI Command" in html
        assert "toggleCliPreviewPanel()" in html
        assert "openInspectCliPanel" not in html
        assert ':src="attachmentPreviewUrl(att)"' in html
        assert "Api." not in html
        assert "Name as Jellyfin/Plex cover" in html


class TestInstantEditSaveAsMovePipeline:
    """Verify Instant Edit execution for Save As + Delete original (edit+move, pure move, collision guard, EXDEV)."""

    async def test_instant_edit_save_as_move_edits_moves_and_updates_db_and_caches(
        self,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from app.services.folder_sync import FolderReconcileCache

        db = DatabaseManager(test_settings.db_path)
        db.initialize()
        media_repo = MediaFileRepository(db)
        file_id = _seed_media_file(
            media_repo, test_settings.storage_dir, rel_filepath="downloads/Incoming.mkv"
        )
        src_path = test_settings.storage_dir / "downloads" / "Incoming.mkv"
        row = media_repo.get_by_id(file_id)
        assert row is not None

        # Pre-seed thumbnail cache for old file_id so we verify eviction on attachment change
        cached_thumb = get_thumbnail_cache_path(test_settings.data_dir, file_id, float(row["mtime"]))
        cached_thumb.write_bytes(JPEG_SAMPLE)
        assert cached_thumb.is_file()

        propedit_calls: list[Path] = []

        async def _fake_propedit(path: Path, *args, **kwargs):
            propedit_calls.append(path)
            return MkvPropEditResult(target_path=path, exit_code=0, warnings=[], log_lines=[])

        probed_paths: list[str] = []

        class _FakeScanner:
            async def probe_single_file(self, rel: str):
                probed_paths.append(rel)

        invalidated_folders: list[str] = []

        class _FakeFolderCache(FolderReconcileCache):
            def invalidate_folder(self, folder: str, *, include_parent: bool = False) -> None:
                invalidated_folders.append(folder)

        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvpropedit_edit", _fake_propedit)

        cfg = JobConfig(
            container=ContainerMetadataConfig(title="", strip_global_tags=True, strip_attachments=True),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="save_as",
            output_path="movies/Cleaned.mkv",
            delete_original=True,
        )
        result = await execute_two_stage_pipeline(
            src_path,
            cfg,
            storage_root=test_settings.storage_dir,
            data_dir=test_settings.data_dir,
            media_repo=media_repo,
            scanner=_FakeScanner(),  # type: ignore[arg-type]
            folder_cache=_FakeFolderCache(),
            source_tracks=_sample_tracks(),
            source_attachments=_sample_attachments(),
        )

        dest_path = test_settings.storage_dir / "movies" / "Cleaned.mkv"
        assert propedit_calls == [src_path]
        assert not src_path.exists()
        assert dest_path.is_file()
        assert result.output_path == dest_path
        assert result.output_rel_filepath == "movies/Cleaned.mkv"
        assert result.replaced_mp4_deleted is True
        assert media_repo.get_by_filepath("downloads/Incoming.mkv") is None
        assert probed_paths == ["movies/Cleaned.mkv"]
        assert not cached_thumb.exists()
        assert "/downloads" in invalidated_folders
        assert "/movies" in invalidated_folders

    async def test_instant_save_as_pure_move_skips_mkvpropedit(
        self,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        src_path = test_settings.storage_dir / "downloads" / "OnlyMove.mkv"
        src_path.parent.mkdir(parents=True, exist_ok=True)
        src_path.write_bytes(b"pure-move-bytes")

        propedit_called = False

        async def _unexpected_propedit(*args, **kwargs):
            nonlocal propedit_called
            propedit_called = True
            return MkvPropEditResult(exit_code=0, warnings=[], log_lines=[])

        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvpropedit_edit", _unexpected_propedit)

        cfg = JobConfig(
            container=ContainerMetadataConfig(),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="save_as",
            output_path="movies/OnlyMove.mkv",
            delete_original=True,
        )
        result = await execute_two_stage_pipeline(
            src_path,
            cfg,
            storage_root=test_settings.storage_dir,
            source_tracks=_sample_tracks(),
        )
        assert propedit_called is False
        assert not src_path.exists()
        assert (test_settings.storage_dir / "movies" / "OnlyMove.mkv").read_bytes() == b"pure-move-bytes"
        assert result.output_rel_filepath == "movies/OnlyMove.mkv"

    async def test_instant_save_as_collision_aborts_before_mutating_source(
        self,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        from app.services.preflight import TargetFileCollisionError

        src_path = test_settings.storage_dir / "downloads" / "Safe.mkv"
        src_path.parent.mkdir(parents=True, exist_ok=True)
        src_path.write_bytes(b"untouched-source")
        existing = test_settings.storage_dir / "movies" / "Existing.mkv"
        existing.parent.mkdir(parents=True, exist_ok=True)
        existing.write_bytes(b"do-not-overwrite")

        propedit_called = False

        async def _unexpected_propedit(*args, **kwargs):
            nonlocal propedit_called
            propedit_called = True
            return MkvPropEditResult(exit_code=0, warnings=[], log_lines=[])

        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner.run_mkvpropedit_edit", _unexpected_propedit)

        cfg = JobConfig(
            container=ContainerMetadataConfig(title="Should Not Apply"),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="save_as",
            output_path="movies/Existing.mkv",
            delete_original=True,
        )
        with pytest.raises(TargetFileCollisionError):
            await execute_two_stage_pipeline(
                src_path,
                cfg,
                storage_root=test_settings.storage_dir,
                source_tracks=_sample_tracks(),
            )
        assert propedit_called is False
        assert src_path.read_bytes() == b"untouched-source"
        assert existing.read_bytes() == b"do-not-overwrite"

    async def test_instant_save_as_exdev_cross_mount_fallback_moves_atomically(
        self,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import errno
        from app.services import mkv_runner

        src_path = test_settings.storage_dir / "downloads" / "CrossMount.mkv"
        src_path.parent.mkdir(parents=True, exist_ok=True)
        src_path.write_bytes(b"cross-mount-payload")

        real_move = mkv_runner._move_without_overwrite
        call_count = 0

        def _fake_move_exdev_once(src: Path, dst: Path) -> None:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise OSError(errno.EXDEV, "Invalid cross-device link")
            real_move(src, dst)

        monkeypatch.setattr("app.services.mkvpropedit_runner.is_mkvpropedit_available", lambda: True)
        monkeypatch.setattr("app.services.mkv_runner._move_without_overwrite", _fake_move_exdev_once)

        cfg = JobConfig(
            container=ContainerMetadataConfig(),
            tracks=[
                TrackEditConfig(id=0, type="video", enabled=True, language="und", default_track=True),
                TrackEditConfig(id=1, type="audio", enabled=True, language="eng", default_track=True),
            ],
            output_mode="save_as",
            output_path="movies/CrossMount.mkv",
            delete_original=True,
        )
        result = await execute_two_stage_pipeline(
            src_path,
            cfg,
            storage_root=test_settings.storage_dir,
            source_tracks=_sample_tracks(),
        )
        dest_path = test_settings.storage_dir / "movies" / "CrossMount.mkv"
        assert call_count == 2
        assert not src_path.exists()
        assert dest_path.read_bytes() == b"cross-mount-payload"
        assert [p.name for p in dest_path.parent.iterdir()] == ["CrossMount.mkv"]
        assert result.output_rel_filepath == "movies/CrossMount.mkv"
