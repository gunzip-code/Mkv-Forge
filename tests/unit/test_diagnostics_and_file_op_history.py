"""Exhaustive unit & integration tests for File Info Suggested Fixes and File-Op Job History."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

from app.config import AppConstants, Settings
from app.db.repositories import MediaFileUpsert, utc_now_iso
from app.main import create_app
from app.models.schemas import (
    ContainerInfoSummary,
    DetailedTrackInfo,
    MediaFileInfoResponse,
)
from app.services.file_diagnostics import (
    apply_file_diagnostics,
    format_channels_display,
)
from app.services.file_op_audit import extract_request_actor, record_file_op_history
from app.services.job_summary import summarize_job_changes
from app.services.playback_profile import resolve_playback_profile

REPO_ROOT = Path(__file__).resolve().parents[2]
INDEX_HTML_PATH = REPO_ROOT / "app" / "static" / "index.html"


def _make_info(
    *,
    filename: str = "Movie.mkv",
    title: str = "",
    global_tags_count: int = 0,
    track_tags_count: int = 0,
    audio_tracks: list[DetailedTrackInfo] | None = None,
) -> MediaFileInfoResponse:
    return MediaFileInfoResponse(
        id=1,
        filepath=f"Movies/{filename}",
        folder="/Movies",
        filename=filename,
        scanned_at=utc_now_iso(),
        resolution="1080p",
        video_codec="HEVC",
        video_dynamic_range="SDR",
        container=ContainerInfoSummary(
            container_type="Matroska" if filename.endswith(".mkv") else "MP4",
            size_bytes=1_000_000,
            duration_us=3_600_000_000,
            title=title,
            global_tags_count=global_tags_count,
            track_tags_count=track_tags_count,
        ),
        audio_tracks=audio_tracks or [],
    )


def _seed_media(
    app,
    storage: Path,
    rel_path: str,
    *,
    audio_codec: str = "DTS",
    audio_channels: int = 6,
    container_title: str = "",
    has_global_tags: bool = False,
) -> int:
    full = storage / rel_path
    full.parent.mkdir(parents=True, exist_ok=True)
    full.write_bytes(b"media-bytes")
    st = full.stat()
    p = Path(rel_path)
    folder = f"/{p.parent.as_posix()}" if p.parent.as_posix() != "." else "/"
    raw_probe = {
        "container": {
            "type": "Matroska",
            "properties": {"title": container_title} if container_title else {},
        },
        "global_tags": [{"num_entries": 2}] if has_global_tags else [],
        "tracks": [
            {
                "id": 0,
                "type": "video",
                "codec": "HEVC",
                "properties": {"pixel_dimensions": "1920x1080", "default_track": True},
            },
            {
                "id": 1,
                "type": "audio",
                "codec": audio_codec,
                "properties": {
                    "audio_channels": audio_channels,
                    "language": "eng",
                    "default_track": True,
                },
            },
        ],
    }
    return app.state.media_repo.upsert(
        MediaFileUpsert(
            filepath=rel_path,
            folder=folder,
            filename=p.name,
            size_bytes=int(st.st_size),
            mtime=float(st.st_mtime),
            duration_us=3_600_000_000,
            resolution="1080p",
            video_codec="HEVC",
            audio_summary_json=json.dumps(
                [{"codec": audio_codec, "channels": audio_channels, "language": "eng"}]
            ),
            subtitle_count=0,
            container_title=container_title,
            has_global_tags=has_global_tags,
            has_aac_51=False,
            has_ac3_eac3=audio_codec.upper() in ("AC-3", "E-AC-3"),
            raw_json=json.dumps(raw_probe),
            scanned_at=utc_now_iso(),
        )
    )


class TestFileDiagnosticsUnit:
    """100% coverage unit tests for app/services/file_diagnostics.py."""

    def test_format_channels_display_all_tiers_and_edge_cases(self) -> None:
        assert format_channels_display(None) == ""
        assert format_channels_display(0) == ""
        assert format_channels_display(-2) == ""
        assert format_channels_display(1) == "1.0"
        assert format_channels_display(2) == "2.0"
        assert format_channels_display(3) == "3.0"
        assert format_channels_display(4) == "4.0"
        assert format_channels_display(5) == "5.0"
        assert format_channels_display(6) == "5.1"
        assert format_channels_display(7) == "6.1"
        assert format_channels_display(8) == "7.1"
        assert format_channels_display(10) == "10ch"

    def test_unconfigured_profile_leaves_track_compat_none_and_reports_metadata_and_mp4(self) -> None:
        info = _make_info(
            filename="Clip.mp4",
            title="Release.2024",
            global_tags_count=1,
            track_tags_count=2,
            audio_tracks=[
                DetailedTrackInfo(id=1, type="audio", codec="DTS", audio_channels=6, language="eng")
            ],
        )
        neutral = resolve_playback_profile(preset=AppConstants.PLAYBACK_PRESET_NEUTRAL)
        enriched = apply_file_diagnostics(info, neutral)
        assert enriched.needs_fix is False
        assert enriched.playback_profile_label is None
        assert enriched.audio_tracks[0].compatible is None
        badges = [d.badge for d in enriched.diagnostics]
        assert badges == ["Metadata", "MP4"]
        assert "container title, 1 global tag, 2 track tags" in enriched.diagnostics[0].detail

        # None profile behaves identically
        enriched_none = apply_file_diagnostics(info, None)
        assert enriched_none.needs_fix is False
        assert enriched_none.audio_tracks[0].compatible is None

    def test_configured_profile_flags_codec_channel_and_both_with_exact_suggestions(self) -> None:
        arc = resolve_playback_profile(preset=AppConstants.PLAYBACK_PRESET_DOLBY_ARC)

        # 1. Unsupported codec only (DTS 5.1) + compatible stereo commentary (anti-stereo-commentary rule!)
        dts_and_commentary = _make_info(
            audio_tracks=[
                DetailedTrackInfo(
                    id=1, type="audio", codec="DTS", audio_channels=6, language="eng"
                ),
                DetailedTrackInfo(
                    id=2, type="audio", codec="AAC", audio_channels=2, language="eng"
                ),
            ]
        )
        res1 = apply_file_diagnostics(dts_and_commentary, arc)
        assert res1.needs_fix is True
        assert res1.playback_profile_label == "HDMI ARC (5.1)"
        assert res1.audio_tracks[0].compatible is False
        assert res1.audio_tracks[1].compatible is True
        assert len(res1.diagnostics) == 1
        d1 = res1.diagnostics[0]
        assert d1.severity == "fix"
        assert d1.badge == "Needs Fix"
        assert d1.track_id == 1
        assert "DTS 5.1 (eng)" in d1.title
        assert "Not natively supported by your HDMI ARC (5.1)" in d1.detail
        assert d1.suggestion == "Convert to E-AC-3 5.1 in the Editor."

        # 2. Both unsupported codec AND channels exceeded (TrueHD 7.1 on 5.1 ARC)
        truehd_71 = _make_info(
            audio_tracks=[
                DetailedTrackInfo(
                    id=1, type="audio", codec="TrueHD", audio_channels=8, language="und"
                )
            ]
        )
        res2 = apply_file_diagnostics(truehd_71, arc)
        assert res2.needs_fix is True
        assert "Codec and 7.1 channel layout exceed" in res2.diagnostics[0].detail
        assert "(und)" not in res2.diagnostics[0].title
        assert res2.diagnostics[0].suggestion == "Convert to E-AC-3 5.1 in the Editor."

        # 3. Supported codec but channel count exceeds max (EAC3 7.1 on 5.1 ARC)
        eac3_71 = _make_info(
            audio_tracks=[
                DetailedTrackInfo(
                    id=1, type="audio", codec="E-AC-3", audio_channels=8, language="eng"
                )
            ]
        )
        res3 = apply_file_diagnostics(eac3_71, arc)
        assert res3.needs_fix is True
        assert "7.1 audio exceeds your HDMI ARC (5.1) channel limit (max 5.1)." in res3.diagnostics[0].detail

        # 4. Stereo-only incompatible track with unknown channels (audio_channels=None)
        opus_unknown = _make_info(
            audio_tracks=[
                DetailedTrackInfo(
                    id=1, type="audio", codec="Opus", audio_channels=None, language="eng"
                )
            ]
        )
        res4 = apply_file_diagnostics(opus_unknown, arc)
        assert res4.needs_fix is True
        assert res4.diagnostics[0].suggestion == "Convert to E-AC-3 in the Editor."

        # 5. Clean compatible MKV produces zero diagnostics and compatible=True
        clean_mkv = _make_info(
            audio_tracks=[
                DetailedTrackInfo(
                    id=1, type="audio", codec="E-AC-3", audio_channels=6, language="eng"
                )
            ]
        )
        res5 = apply_file_diagnostics(clean_mkv, arc)
        assert res5.needs_fix is False
        assert res5.diagnostics == []
        assert res5.audio_tracks[0].compatible is True


class TestFileOpAuditAndJobSummaryUnit:
    """100% coverage unit tests for app/services/file_op_audit.py and job_summary file ops."""

    @pytest.mark.asyncio
    async def test_extract_actor_and_audit_edge_cases(self) -> None:
        # 1. Anonymous / missing user
        req_anon = SimpleNamespace(state=SimpleNamespace(), app=SimpleNamespace(state=SimpleNamespace()))
        assert extract_request_actor(req_anon) == (None, AppConstants.AUTH_ANONYMOUS_DISPLAY_NAME)

        # 2. Authenticated user
        req_auth = SimpleNamespace(
            state=SimpleNamespace(
                current_user=SimpleNamespace(id=7, is_anonymous=False, display_name="Manoj")
            ),
            app=SimpleNamespace(state=SimpleNamespace()),
        )
        assert extract_request_actor(req_auth) == (7, "Manoj")

        # 3. Missing job_repo -> None
        assert (
            await record_file_op_history(
                req_auth, operation=AppConstants.JOB_OP_DELETE, filepath="Movies/A.mkv"
            )
            is None
        )

        # 4. Blank filepath or unknown operation -> None
        mock_repo = MagicMock()
        req_with_repo = SimpleNamespace(
            state=req_auth.state,
            app=SimpleNamespace(state=SimpleNamespace(job_repo=mock_repo)),
        )
        assert (
            await record_file_op_history(
                req_with_repo, operation=AppConstants.JOB_OP_DELETE, filepath="   "
            )
            is None
        )
        assert (
            await record_file_op_history(
                req_with_repo, operation="unknown_op", filepath="Movies/A.mkv"
            )
            is None
        )

        # 5. DB error is swallowed non-fatally and returns None
        mock_repo.record_completed_file_op.side_effect = RuntimeError("db locked")
        assert (
            await record_file_op_history(
                req_with_repo,
                operation=AppConstants.JOB_OP_DELETE,
                filepath="Movies/A.mkv",
            )
            is None
        )

    def test_job_summary_for_delete_move_and_rename_operations(self) -> None:
        mode, ch = summarize_job_changes(
            json.dumps({"operation": "delete", "is_folder": False}),
            filepath="Movies/Old.mkv",
        )
        assert mode == "delete" and ch[0].label == "Deleted file" and ch[0].kind == "removed"

        _, ch_dir0 = summarize_job_changes(
            json.dumps({"operation": "delete", "is_folder": True, "affected_files": 0}),
            filepath="EmptyDir",
        )
        assert ch_dir0[0].label == "Deleted folder"

        _, ch_dir1 = summarize_job_changes(
            json.dumps({"operation": "delete", "is_folder": True, "affected_files": 1}),
            filepath="SingleDir",
        )
        assert ch_dir1[0].label == "Deleted folder (1 file)"

        _, ch_dir3 = summarize_job_changes(
            json.dumps({"operation": "delete", "is_folder": True, "affected_files": 3}),
            filepath="MultiDir",
        )
        assert ch_dir3[0].label == "Deleted folder (3 files)"

        mode_m, ch_m = summarize_job_changes(
            json.dumps({"operation": "move", "destination_folder": "/Archive"}),
            filepath="Movies/A.mkv",
            output_filepath="Archive/A.mkv",
        )
        assert mode_m == "move" and ch_m[0].label == "Moved → /Archive/A.mkv"

        _, ch_mf = summarize_job_changes(
            json.dumps({"operation": "move", "is_folder": True, "destination_folder": "/"}),
            filepath="Movies/Sub",
            output_filepath=None,
        )
        assert ch_mf[0].label == "Moved folder → /"

        mode_r, ch_r = summarize_job_changes(
            json.dumps({"operation": "rename", "new_name": "New.mkv"}),
            filepath="Movies/Old.mkv",
            output_filepath="Movies/New.mkv",
        )
        assert mode_r == "rename" and ch_r[0].label == "Renamed → New.mkv"

        _, ch_rf = summarize_job_changes(
            json.dumps({"operation": "rename", "is_folder": True}),
            filepath="Movies/OldDir",
            output_filepath=None,
        )
        assert ch_rf[0].label == "Renamed folder"


class TestDiagnosticsAndFileOpHistoryIntegration:
    """End-to-end API tests for File Info diagnostics and Jobs History audit entries."""

    @pytest.fixture()
    async def api_env(self, tmp_path: Path):
        storage = tmp_path / "storage"
        data = tmp_path / "data"
        (storage / "Movies").mkdir(parents=True)
        (storage / "Archive").mkdir(parents=True)
        data.mkdir(parents=True)
        settings = Settings(
            storage_dir=storage,
            data_dir=data,
            static_dir=REPO_ROOT / "app" / "static",
            health_timeout_sec=2.0,
            scan_timeout_sec=5.0,
            log_level="WARNING",
            watch_mode="off",
        )
        app = create_app(settings)
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://testserver"
            ) as client:
                yield app, storage, client

    @pytest.mark.asyncio
    async def test_info_endpoint_returns_suggested_fixes_and_per_track_compatibility(
        self, api_env
    ) -> None:
        app, storage, client = api_env
        fid = _seed_media(
            app,
            storage,
            "Movies/DtsFilm.mkv",
            audio_codec="DTS",
            audio_channels=6,
            container_title="DtsFilm.1080p.WEB-DL",
            has_global_tags=True,
        )

        # Configure HDMI ARC (5.1) profile where DTS 5.1 needs conversion
        set1 = await client.patch(
            "/api/settings",
            json={"playback_profile_preset": AppConstants.PLAYBACK_PRESET_DOLBY_ARC},
        )
        assert set1.status_code == 200
        info_resp = await client.get(f"/api/files/{fid}/info")
        assert info_resp.status_code == 200
        info = info_resp.json()
        assert info["needs_fix"] is True
        assert info["playback_profile_label"] == "HDMI ARC (5.1)"
        assert info["audio_tracks"][0]["compatible"] is False
        assert [d["badge"] for d in info["diagnostics"]] == ["Needs Fix", "Metadata"]
        assert "Convert to E-AC-3 5.1" in info["diagnostics"][0]["suggestion"]

        # Switch to eARC AVR (7.1) where DTS 5.1 is natively compatible
        set2 = await client.patch(
            "/api/settings",
            json={"playback_profile_preset": AppConstants.PLAYBACK_PRESET_EARC_AVR},
        )
        assert set2.status_code == 200
        info_resp2 = await client.get(f"/api/files/{fid}/info")
        info2 = info_resp2.json()
        assert info2["needs_fix"] is False
        assert info2["audio_tracks"][0]["compatible"] is True
        assert [d["badge"] for d in info2["diagnostics"]] == ["Metadata"]

    @pytest.mark.asyncio
    async def test_delete_move_rename_files_other_files_and_folders_appear_in_jobs_history(
        self, api_env
    ) -> None:
        app, storage, client = api_env
        fid1 = _seed_media(app, storage, "Movies/Alpha.mkv")
        fid2 = _seed_media(app, storage, "Movies/Beta.mkv")

        # 1. Media rename
        r_ren = await client.post(
            f"/api/files/{fid1}/rename", json={"new_name": "AlphaRenamed.mkv"}
        )
        assert r_ren.status_code == 200

        # 2. Media bulk move (2 files -> shared batch_id)
        r_mov = await client.post(
            "/api/files/move",
            json={"file_ids": [fid1, fid2], "destination_folder": "/Archive"},
        )
        assert r_mov.status_code == 200

        # 3. Media bulk delete (2 files -> shared batch_id)
        r_del = await client.post("/api/files/delete", json={"file_ids": [fid1, fid2]})
        assert r_del.status_code == 200

        # 4. Non-indexed ("other") file rename -> move -> delete
        note = storage / "Movies" / "notes.txt"
        note.write_text("hello", encoding="utf-8")
        assert (
            await client.post(
                "/api/files/other/rename",
                json={"filepath": "Movies/notes.txt", "new_name": "notes2.txt"},
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/files/other/move",
                json={"filepath": "Movies/notes2.txt", "destination_folder": "/Archive"},
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/files/other/delete", json={"filepath": "Archive/notes2.txt"}
            )
        ).status_code == 200

        # 5. Folder rename -> move -> delete
        sub = storage / "Movies" / "SubA"
        sub.mkdir()
        assert (
            await client.post(
                "/api/folders/rename", json={"path": "/Movies/SubA", "new_name": "SubB"}
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/folders/move",
                json={"path": "/Movies/SubB", "destination_folder": "/Archive"},
            )
        ).status_code == 200
        assert (
            await client.post(
                "/api/folders/delete", json={"path": "/Archive/SubB", "recursive": False}
            )
        ).status_code == 200

        # Verify all instant audit entries appear in GET /api/jobs history (and never in active/queued)
        jobs_resp = await client.get("/api/jobs")
        assert jobs_resp.status_code == 200
        body = jobs_resp.json()
        assert body["active"] is None
        assert body["queued"] == []
        history = body["history"]
        assert len(history) == 11
        assert all(j["status"] == AppConstants.JOB_STATUS_COMPLETED and j["progress"] == 100 for j in history)
        labels = [j["changes"][0]["label"] for j in history]
        assert "Renamed → AlphaRenamed.mkv" in labels
        assert "Moved → /Archive/AlphaRenamed.mkv" in labels
        assert "Deleted file" in labels
        assert "Renamed → notes2.txt" in labels
        assert "Moved → /Archive/notes2.txt" in labels
        assert "Renamed folder → SubB" in labels
        assert "Moved folder → /Archive/SubB" in labels
        assert "Deleted folder" in labels

    def test_info_modal_html_renders_suggested_fixes_and_per_track_compatibility(self) -> None:
        html = INDEX_HTML_PATH.read_text(encoding="utf-8")
        info_start = html.index("<!-- File Info / Full Media Metadata Modal")
        info_end = html.index("Open in Editor →", info_start)
        info_html = html[info_start:info_end]

        assert "Suggested Fixes (" in info_html
        assert "infoModal.data.diagnostics" in info_html
        assert "Ready · ${infoModal.data.playback_profile_label}" in info_html
        assert "tr.compatible === false" in info_html
        assert "tr.compatible === true" in info_html
        # Suggested Fixes sits ABOVE Container & File so users see it immediately without scrolling
        assert info_html.index("Suggested Fixes (") < info_html.index("Container &amp; File")
