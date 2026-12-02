"""Integration tests for Split / Trim and Join / Append FastAPI endpoints.

Verifies:
- POST /api/files/{id}/split/preview (timeline cuts, open outer bounds trim, by-size,
  collision detection, zero disk side effects, 404/400 error handling)
- POST /api/files/{id}/split (202 enqueue, 409 collision, 409 active job conflict)
- POST /api/files/join/preview (compatible, warning, strict incompatible blocking,
  `+` syntax without `[`/`]`, collision detection)
- POST /api/files/join (202 compatible/warning, 400 blocked on incompatible,
  409 cross-part active-job conflict on secondary part, 409 output collision)
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.config import AppConstants
from app.db.repositories import MediaFileUpsert, utc_now_iso


def _seed_media_file(
    api_app,
    *,
    rel_filepath: str,
    size_bytes: int = 200_000_000,
    duration_us: int = 300_000_000,
    resolution: str = "1080p",
    video_codec: str = "HEVC",
    dynamic_range: str = "SDR",
    bit_depth: int = 10,
    audio_codec: str = "E-AC-3",
    audio_channels: int = 6,
    audio_sample_rate: int = 48000,
    audio_lang: str = "eng",
    subtitle_count: int = 0,
    create_on_disk: bool = True,
) -> int:
    storage: Path = api_app.state.settings.storage_dir
    abs_path = storage / rel_filepath
    if create_on_disk:
        abs_path.parent.mkdir(parents=True, exist_ok=True)
        abs_path.write_bytes(b"fake-mkv-payload")

    parts = rel_filepath.split("/")
    filename = parts[-1]
    folder = "/" if len(parts) == 1 else "/" + "/".join(parts[:-1])
    raw_tracks: list[dict[str, Any]] = [
        {
            "id": 0,
            "type": "video",
            "codec": video_codec,
            "properties": {
                "pixel_dimensions": "3840x2160" if resolution == "4K" else "1920x1080",
                "bits_per_sample": bit_depth,
            },
        },
        {
            "id": 1,
            "type": "audio",
            "codec": audio_codec,
            "properties": {
                "audio_channels": audio_channels,
                "audio_sampling_frequency": audio_sample_rate,
                "language": audio_lang,
            },
        },
    ]
    for s_idx in range(subtitle_count):
        raw_tracks.append(
            {
                "id": 2 + s_idx,
                "type": "subtitles",
                "codec": "SubRip/SRT",
                "properties": {"language": "eng"},
            }
        )

    raw_json = json.dumps(
        {
            "container": {"properties": {"duration": duration_us * 1000}},
            "tracks": raw_tracks,
            "ffprobe_deep": {
                "video": [{"bit_depth": bit_depth}],
                "audio": [{"sample_rate": audio_sample_rate}],
            },
        }
    )
    file_id = api_app.state.media_repo.upsert(
        MediaFileUpsert(
            filepath=rel_filepath,
            folder=folder,
            filename=filename,
            size_bytes=size_bytes,
            mtime=1700000000.0,
            duration_us=duration_us,
            resolution=resolution,
            video_codec=video_codec,
            audio_summary_json="[]",
            subtitle_count=subtitle_count,
            container_title="",
            has_global_tags=False,
            has_aac_51=False,
            has_ac3_eac3=True,
            raw_json=raw_json,
            scanned_at=utc_now_iso(),
            video_dynamic_range=dynamic_range,
        )
    )
    return int(file_id)


class TestSplitApiEndpoints:
    async def test_split_preview_timeline_trim_and_size_zero_side_effects(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        fid = _seed_media_file(api_app, rel_filepath="movies/Feature.mkv", size_bytes=9 * 1024 * 1024 * 1024)
        storage: Path = api_app.state.settings.storage_dir
        before_files = sorted(p.relative_to(storage).as_posix() for p in storage.rglob("*"))

        # 1. Timeline Trim (keep leading + trailing -> open outer bounds `-END,START-`)
        resp = await api_client.post(
            f"/api/files/{fid}/split/preview",
            json={
                "split_config": {
                    "mode": "timeline",
                    "destination_folder": "/movies",
                    "cut_points_ms": [60_000, 240_000],
                    "segments": [
                        {"start_ms": 0, "end_ms": 60_000, "keep": True, "filename": "Feature - Opening.mkv"},
                        {"start_ms": 60_000, "end_ms": 240_000, "keep": False, "filename": "Feature - Mid.mkv"},
                        {"start_ms": 240_000, "end_ms": None, "keep": True, "filename": "Feature - Ending.mkv"},
                    ],
                }
            },
        )
        assert resp.status_code == AppConstants.HTTP_OK
        data = resp.json()
        assert data["mode"] == "timeline"
        assert data["planned_outputs"] == ["Feature - Opening.mkv", "Feature - Ending.mkv"]
        assert data["collisions"] == []
        assert "parts:-00:01:00.000,00:04:00.000-" in data["command"]

        # 2. By Size preview
        resp_size = await api_client.post(
            f"/api/files/{fid}/split/preview",
            json={
                "split_config": {
                    "mode": "size",
                    "destination_folder": "/movies",
                    "max_size_mb": 4096,
                    "base_filename": "Feature",
                }
            },
        )
        assert resp_size.status_code == AppConstants.HTTP_OK
        sdata = resp_size.json()
        assert sdata["mode"] == "size"
        assert sdata["estimated_parts_count"] == 3
        assert "size:4096M" in sdata["command"]

        # Zero side effects on disk
        after_files = sorted(p.relative_to(storage).as_posix() for p in storage.rglob("*"))
        assert after_files == before_files

    async def test_split_enqueue_202_collision_409_and_active_conflict_409(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        fid = _seed_media_file(api_app, rel_filepath="SplitMe.mkv")
        storage: Path = api_app.state.settings.storage_dir
        (storage / "Existing.mkv").write_bytes(b"already-here")

        # 1. Collision rejected with 409
        r_col = await api_client.post(
            f"/api/files/{fid}/split",
            json={
                "split_config": {
                    "mode": "timeline",
                    "destination_folder": "/",
                    "cut_points_ms": [60_000],
                    "segments": [
                        {"start_ms": 0, "end_ms": 60_000, "keep": True, "filename": "Existing.mkv"},
                        {"start_ms": 60_000, "end_ms": None, "keep": True, "filename": "Part2.mkv"},
                    ],
                }
            },
        )
        assert r_col.status_code == AppConstants.HTTP_CONFLICT

        # 2. Clean split enqueues with 202
        valid_body = {
            "split_config": {
                "mode": "timeline",
                "destination_folder": "/",
                "cut_points_ms": [60_000],
                "segments": [
                    {"start_ms": 0, "end_ms": 60_000, "keep": True, "filename": "Clean1.mkv"},
                    {"start_ms": 60_000, "end_ms": None, "keep": True, "filename": "Clean2.mkv"},
                ],
            }
        }
        r_ok = await api_client.post(f"/api/files/{fid}/split", json=valid_body)
        assert r_ok.status_code == AppConstants.HTTP_ACCEPTED
        jdata = r_ok.json()
        assert jdata["planned_outputs"] == ["Clean1.mkv", "Clean2.mkv"]
        assert jdata["job"]["status"] in ("queued", "running")

        # 3. Duplicate active/queued job on same file rejected with 409
        r_dup = await api_client.post(f"/api/files/{fid}/split", json=valid_body)
        assert r_dup.status_code == AppConstants.HTTP_CONFLICT

    async def test_split_missing_file_returns_404(self, api_client: httpx.AsyncClient) -> None:
        r = await api_client.post(
            "/api/files/99999/split/preview",
            json={
                "split_config": {
                    "mode": "size",
                    "max_size_mb": 1000,
                    "base_filename": "Missing",
                }
            },
        )
        assert r.status_code == AppConstants.HTTP_NOT_FOUND


class TestJoinApiEndpoints:
    async def test_join_preview_strict_compatibility_and_plus_cli_syntax(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        id1 = _seed_media_file(api_app, rel_filepath="LOTR Part 1.mkv")
        id2 = _seed_media_file(api_app, rel_filepath="LOTR Part 2.mkv")
        id_warn = _seed_media_file(api_app, rel_filepath="LOTR Part 3.mkv", subtitle_count=2)
        id_bad_hdr = _seed_media_file(api_app, rel_filepath="LOTR HDR.mkv", dynamic_range="HDR10")
        id_bad_audio = _seed_media_file(api_app, rel_filepath="LOTR Stereo.mkv", audio_channels=2)

        # 1. Compatible
        r_ok = await api_client.post(
            "/api/files/join/preview",
            json={
                "file_ids": [id1, id2],
                "destination_folder": "/",
                "output_filename": "LOTR Full.mkv",
                "generate_boundary_chapters": True,
            },
        )
        assert r_ok.status_code == AppConstants.HTTP_OK
        d_ok = r_ok.json()
        assert d_ok["status"] == "compatible"
        assert d_ok["can_join"] is True
        assert "+" in d_ok["argv"]
        assert "[" not in d_ok["argv"] and "]" not in d_ok["argv"]
        assert "--generate-chapters" in d_ok["argv"]

        # 2. Warning (extra subtitles) -> allowed
        r_warn = await api_client.post(
            "/api/files/join/preview",
            json={"file_ids": [id1, id_warn], "output_filename": "LOTR Warn.mkv"},
        )
        assert r_warn.status_code == AppConstants.HTTP_OK
        assert r_warn.json()["status"] == "warning"
        assert r_warn.json()["can_join"] is True

        # 3. Strict incompatible (HDR vs SDR, Stereo vs 5.1) -> blocked
        for bad_id in (id_bad_hdr, id_bad_audio):
            r_bad = await api_client.post(
                "/api/files/join/preview",
                json={"file_ids": [id1, bad_id], "output_filename": "LOTR Bad.mkv"},
            )
            assert r_bad.status_code == AppConstants.HTTP_OK
            dbad = r_bad.json()
            assert dbad["status"] == "incompatible"
            assert dbad["can_join"] is False

    async def test_join_enqueue_blocks_incompatible_and_enforces_cross_part_locks(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        id1 = _seed_media_file(api_app, rel_filepath="Disc1.mkv")
        id2 = _seed_media_file(api_app, rel_filepath="Disc2.mkv")
        id3 = _seed_media_file(api_app, rel_filepath="Disc3.mkv")
        id_bad = _seed_media_file(api_app, rel_filepath="BadCodec.mkv", video_codec="AV1")

        # 1. Incompatible streams rejected with 400
        r_bad = await api_client.post(
            "/api/files/join",
            json={"file_ids": [id1, id_bad], "output_filename": "ShouldFail.mkv"},
        )
        assert r_bad.status_code == AppConstants.HTTP_BAD_REQUEST

        # 2. Valid join enqueues with 202 (locks Disc1.mkv AND Disc2.mkv)
        r_ok = await api_client.post(
            "/api/files/join",
            json={"file_ids": [id1, id2], "output_filename": "Combined12.mkv"},
        )
        assert r_ok.status_code == AppConstants.HTTP_ACCEPTED
        assert r_ok.json()["part_count"] == 2
        assert r_ok.json()["output_rel_filepath"] == "Combined12.mkv"

        # 3. Cross-part conflict: trying to split Disc2.mkv while Join [Disc1, Disc2] is active/queued -> 409
        r_conflict_split = await api_client.post(
            f"/api/files/{id2}/split",
            json={
                "split_config": {
                    "mode": "size",
                    "max_size_mb": 100,
                    "base_filename": "Disc2Split",
                }
            },
        )
        assert r_conflict_split.status_code == AppConstants.HTTP_CONFLICT

        # 4. Cross-part conflict: another join touching Disc2.mkv -> 409
        r_conflict_join = await api_client.post(
            "/api/files/join",
            json={"file_ids": [id3, id2], "output_filename": "Combined32.mkv"},
        )
        assert r_conflict_join.status_code == AppConstants.HTTP_CONFLICT

    async def test_scanning_placeholder_rejected_with_409_on_split_and_join(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        id_ready = _seed_media_file(api_app, rel_filepath="Ready.mkv")
        storage: Path = api_app.state.settings.storage_dir
        scanning_file = storage / "IndexingNow.mkv"
        scanning_file.write_bytes(b"indexing")
        st = scanning_file.stat()
        scanning_id, _ = api_app.state.media_repo.upsert_scanning_placeholder(
            filepath="IndexingNow.mkv",
            folder="/",
            filename="IndexingNow.mkv",
            size_bytes=int(st.st_size),
            mtime=float(st.st_mtime),
        )

        r_split = await api_client.post(
            f"/api/files/{scanning_id}/split",
            json={"split_config": {"mode": "size", "max_size_mb": 100, "base_filename": "Out"}},
        )
        assert r_split.status_code == AppConstants.HTTP_CONFLICT

        r_join = await api_client.post(
            "/api/files/join",
            json={"file_ids": [id_ready, scanning_id], "output_filename": "OutJoin.mkv"},
        )
        assert r_join.status_code == AppConstants.HTTP_CONFLICT

    async def test_join_locks_secondary_part_against_delete_rename_and_folder_ops(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        """Fix #1: Deleting, renaming, or moving Part #2 (or renaming its folder) is blocked with 409 while Join is queued."""
        id1 = _seed_media_file(api_app, rel_filepath="folderA/Disc1.mkv")
        id2 = _seed_media_file(api_app, rel_filepath="folderB/Disc2.mkv")

        r_join = await api_client.post(
            "/api/files/join",
            json={
                "file_ids": [id1, id2],
                "destination_folder": "/",
                "output_filename": "JoinedAB.mkv",
            },
        )
        assert r_join.status_code == AppConstants.HTTP_ACCEPTED

        r_del = await api_client.post("/api/files/delete", json={"file_ids": [id2]})
        assert r_del.status_code == AppConstants.HTTP_CONFLICT

        r_ren = await api_client.post(
            f"/api/files/{id2}/rename", json={"new_name": "Disc2Renamed.mkv"}
        )
        assert r_ren.status_code == AppConstants.HTTP_CONFLICT

        r_fren = await api_client.post(
            "/api/folders/rename",
            json={"path": "/folderB", "new_name": "folderB2"},
        )
        assert r_fren.status_code == AppConstants.HTTP_CONFLICT

    async def test_by_size_collision_beyond_part_10_detected_in_preview_and_enqueue(
        self, api_app, api_client: httpx.AsyncClient
    ) -> None:
        """Fix #4: Collisions on Part 12 of a 15-part By Size split are caught before starting mkvmerge."""
        fid = _seed_media_file(
            api_app,
            rel_filepath="BigSeries.mkv",
            size_bytes=15 * 100 * 1024 * 1024,
        )
        storage: Path = api_app.state.settings.storage_dir
        (storage / "BigSeries - Part 12.mkv").write_bytes(b"existing-part-12")

        body = {
            "split_config": {
                "mode": "size",
                "destination_folder": "/",
                "max_size_mb": 100,
                "base_filename": "BigSeries",
            }
        }
        r_prev = await api_client.post(f"/api/files/{fid}/split/preview", json=body)
        assert r_prev.status_code == AppConstants.HTTP_OK
        pdata = r_prev.json()
        assert "BigSeries - Part 12.mkv" in pdata["collisions"]

        r_enq = await api_client.post(f"/api/files/{fid}/split", json=body)
        assert r_enq.status_code == AppConstants.HTTP_CONFLICT
