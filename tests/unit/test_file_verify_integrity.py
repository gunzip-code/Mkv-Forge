"""Exhaustive unit & integration tests for Quick/Deep file integrity verification."""

from __future__ import annotations

import asyncio
import json
import shutil
import sqlite3
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    AppStateRepository,
    JobRepository,
    MediaFileRepository,
    MediaFileUpsert,
    utc_now_iso,
)
from app.main import create_app
from app.models.schemas import JobConfig
from app.services.file_diagnostics import apply_file_diagnostics
from app.services.job_summary import summarize_job_changes
from app.services.job_worker import JobWorker
from app.services.library_events import LibraryEventBroker
from app.services.media_info_extractor import extract_media_file_info
from app.services.mkv_runner import JobCancelledError
from app.services.processing_policy import ProcessingRuntimePolicy
from app.services.scanner import LibraryScanner
from app.services.sse_broker import JobSSEBroker
from app.services.verify_runner import (
    VerifyRunnerError,
    build_verify_ffmpeg_command,
    execute_file_verify,
    format_verify_corrupt_header,
    normalize_verify_mode,
)

INDEX_HTML_PATH = Path(__file__).resolve().parents[2] / "app" / "static" / "index.html"


class _FakeAsyncStream:
    """Minimal asyncio.StreamReader stand-in yielding pre-baked lines."""

    def __init__(self, lines: list[bytes]) -> None:
        self._lines = list(lines)

    async def readline(self) -> bytes:
        if not self._lines:
            return b""
        return self._lines.pop(0)


class _FakeProcess:
    """Minimal asyncio.subprocess.Process stand-in for verify runner tests."""

    def __init__(
        self,
        *,
        returncode: int = 0,
        stdout_lines: list[bytes] | None = None,
        stderr_lines: list[bytes] | None = None,
    ) -> None:
        self.returncode = returncode
        self.stdout = _FakeAsyncStream(stdout_lines or [])
        self.stderr = _FakeAsyncStream(stderr_lines or [])
        self.terminated = False

    def terminate(self) -> None:
        self.terminated = True

    async def wait(self) -> int:
        return self.returncode


def _sample_upsert(
    filepath: str = "movies/Sample.mkv",
    *,
    mtime: float = 1700000000.0,
    size_bytes: int = 4096,
) -> MediaFileUpsert:
    raw = {
        "container": {"type": "Matroska", "properties": {"duration": 10_000_000_000}},
        "global_tags": [],
        "track_tags": [],
        "attachments": [],
        "chapters": [],
        "tracks": [
            {
                "id": 0,
                "type": "video",
                "codec": "HEVC/H.265/MPEG-H",
                "properties": {"codec_id": "V_MPEGH/ISO/HEVC", "pixel_dimensions": "1920x1080"},
            },
            {
                "id": 1,
                "type": "audio",
                "codec": "E-AC-3",
                "properties": {"codec_id": "A_EAC3", "audio_channels": 6, "language": "eng"},
            },
        ],
    }
    return MediaFileUpsert(
        filepath=filepath,
        folder="/" if "/" not in filepath else f"/{filepath.rsplit('/', 1)[0]}",
        filename=Path(filepath).name,
        size_bytes=size_bytes,
        mtime=mtime,
        duration_us=10_000_000,
        resolution="1080p",
        video_codec="HEVC",
        video_dynamic_range="SDR",
        audio_summary_json=json.dumps(
            [{"codec": "EAC3", "channels": 6, "channel_layout": "5.1", "language": "eng"}]
        ),
        subtitle_count=0,
        container_title="",
        has_global_tags=False,
        has_aac_51=False,
        has_ac3_eac3=True,
        raw_json=json.dumps(raw),
        scanned_at=utc_now_iso(),
    )


class TestVerifyCommandGuardrails:
    """Guardrail 1: safe stream mapping, Quick vs Deep flags, and input validation."""

    def test_quick_mode_command_maps_safely_and_copies_streams(self, tmp_path: Path) -> None:
        src = tmp_path / "movie.mkv"
        argv = build_verify_ffmpeg_command(src, mode=AppConstants.VERIFY_MODE_QUICK)

        assert argv[0] == AppConstants.TOOL_FFMPEG
        assert "-v" in argv and argv[argv.index("-v") + 1] == "error"
        assert "-progress" in argv and argv[argv.index("-progress") + 1] == "pipe:1"
        assert "-err_detect" in argv
        assert argv[argv.index("-err_detect") + 1] == AppConstants.VERIFY_FFMPEG_ERR_DETECT
        # Guardrail 1: uppercase V skips attached_pic cover art; never uses raw `-map 0`
        assert ["-map", "0:V?", "-map", "0:a?", "-map", "0:s?"] == [
            argv[i] for i in range(argv.index("-map"), argv.index("-map") + 6)
        ]
        assert "-c" in argv and argv[argv.index("-c") + 1] == "copy"
        assert argv[-3:] == ["-f", "null", "-"]

    def test_deep_mode_decodes_video_audio_and_packet_copies_subtitles(
        self, tmp_path: Path
    ) -> None:
        src = tmp_path / "movie.mkv"
        argv = build_verify_ffmpeg_command(
            src, mode=AppConstants.VERIFY_MODE_DEEP, threads=4
        )

        assert "-threads" in argv and argv[argv.index("-threads") + 1] == "4"
        assert "-err_detect" not in argv
        assert "-c" not in argv  # Full decode for video + audio!
        assert "-c:s" in argv and argv[argv.index("-c:s") + 1] == "copy"
        assert "0:V?" in argv and "0:a?" in argv and "0:s?" in argv
        assert argv[-3:] == ["-f", "null", "-"]

    def test_mode_validation_and_header_formatting(self, tmp_path: Path) -> None:
        assert normalize_verify_mode(None) == "quick"
        assert normalize_verify_mode("DEEP") == "deep"
        with pytest.raises(ValueError, match="Unsupported verify mode"):
            build_verify_ffmpeg_command(tmp_path / "x.mkv", mode="turbo")

        assert format_verify_corrupt_header(1, "quick") == "Corrupt (1 error · Quick)"
        assert format_verify_corrupt_header(14, "deep") == "Corrupt (14 errors · Deep)"
        assert format_verify_corrupt_header(0, "quick") == "Corrupt (Quick check failed)"


class TestVerifyRunnerExecutionAndGuardrails:
    """Guardrails 2 & 3: exit-code-0 stderr detection, stderr cap, runner errors, cancellation."""

    async def test_healthy_file_returns_ok_and_persists_status(self, tmp_path: Path) -> None:
        src = tmp_path / "clean.mkv"
        src.write_bytes(b"clean-data")
        st = src.stat()

        db = DatabaseManager(tmp_path / "test.db")
        db.initialize()
        repo = MediaFileRepository(db)
        file_id = repo.upsert(
            _sample_upsert("clean.mkv", mtime=float(st.st_mtime), size_bytes=int(st.st_size))
        )
        row = repo.get_by_id(file_id)

        progress_updates: list[tuple[int, str | None]] = []
        logs: list[str] = []
        fake_proc = _FakeProcess(
            returncode=0,
            stdout_lines=[
                b"speed=12.5x\n",
                b"out_time_us=2500000\n",
                b"out_time_us=5000000\n",
                b"out_time_us=5100000\n",
                b"out_time_us=8000000\n",
            ],
            stderr_lines=[],
        )

        with patch("asyncio.create_subprocess_exec", AsyncMock(return_value=fake_proc)):
            res = await execute_file_verify(
                src,
                rel_filepath="clean.mkv",
                mode="quick",
                duration_us=10_000_000,
                media_repo=repo,
                media_row=row,
                on_progress=lambda p, s: progress_updates.append((p, s)),
                on_log=logs.append,
            )

        assert res.verify_status == AppConstants.VERIFY_STATUS_OK
        assert res.error_count == 0
        assert res.warnings == []
        assert res.output_rel_filepath is None
        assert any(p == 50 for p, _ in progress_updates)
        assert progress_updates[-1][0] == 100
        # Verify milestone logs emitted once each in order (25%, 50%, 75%)
        milestone_lines = [line for line in logs if line.startswith("Progress ")]
        assert milestone_lines == [
            "Progress 25% · 0 errors so far · 12.5x",
            "Progress 50% · 0 errors so far · 12.5x",
            "Progress 75% · 0 errors so far · 12.5x",
        ]
        assert any("errors-only mode" in line for line in logs)

        updated_row = repo.get_by_id(file_id)
        assert updated_row is not None
        assert updated_row["verify_status"] == "ok"
        assert updated_row["verify_mode"] == "quick"
        assert updated_row["verify_error_count"] == 0
        assert updated_row["verified_at"] is not None

    async def test_guardrail2_exit_zero_with_stderr_flags_corrupt_and_caps_lines(
        self, tmp_path: Path
    ) -> None:
        src = tmp_path / "damaged.mkv"
        src.write_bytes(b"corrupt-data")
        st = src.stat()

        db = DatabaseManager(tmp_path / "test.db")
        db.initialize()
        repo = MediaFileRepository(db)
        file_id = repo.upsert(
            _sample_upsert("damaged.mkv", mtime=float(st.st_mtime), size_bytes=int(st.st_size))
        )
        row = repo.get_by_id(file_id)

        # Simulate FFmpeg exiting 0 while emitting 120 corrupt-frame error lines!
        stderr_flood = [
            f"[hevc @ 0x1] Could not find ref with POC {i}\n".encode()
            for i in range(120)
        ]
        fake_proc = _FakeProcess(returncode=0, stdout_lines=[], stderr_lines=stderr_flood)

        with patch("asyncio.create_subprocess_exec", AsyncMock(return_value=fake_proc)):
            res = await execute_file_verify(
                src,
                rel_filepath="damaged.mkv",
                mode="deep",
                duration_us=10_000_000,
                media_repo=repo,
                media_row=row,
                processing_policy=ProcessingRuntimePolicy(ffmpeg_threads=2),
            )

        assert res.verify_status == AppConstants.VERIFY_STATUS_CORRUPT
        assert res.error_count == 120
        assert res.warnings[0] == "Corrupt (120 errors · Deep)"
        # Strictly bounded to VERIFY_MAX_WARNING_LINES (1 header + 23 excerpts + 1 omitted footer = 25)
        assert len(res.warnings) == AppConstants.VERIFY_MAX_WARNING_LINES
        assert res.warnings[-1] == "… and 97 additional error(s) omitted"

        updated = repo.get_by_id(file_id)
        assert updated is not None
        assert updated["verify_status"] == "corrupt"
        assert updated["verify_mode"] == "deep"
        assert updated["verify_error_count"] == 120

    async def test_guardrail2_nonzero_exit_without_stderr_still_flags_corrupt(
        self, tmp_path: Path
    ) -> None:
        src = tmp_path / "truncated.mkv"
        src.write_bytes(b"trunc")
        fake_proc = _FakeProcess(returncode=1, stdout_lines=[], stderr_lines=[])

        with patch("asyncio.create_subprocess_exec", AsyncMock(return_value=fake_proc)):
            res = await execute_file_verify(
                src, rel_filepath="truncated.mkv", mode="quick"
            )

        assert res.verify_status == AppConstants.VERIFY_STATUS_CORRUPT
        assert res.error_count == 1
        assert res.warnings[0] == "Corrupt (1 error · Quick)"
        assert "exited with code 1" in res.warnings[1]

    async def test_runner_errors_raise_verify_runner_error_not_corrupt(
        self, tmp_path: Path
    ) -> None:
        # Missing source file -> VerifyRunnerError (job should be 'failed', not 'completed')
        with pytest.raises(VerifyRunnerError, match="not found"):
            await execute_file_verify(tmp_path / "missing.mkv", rel_filepath="missing.mkv")

        existing = tmp_path / "ok.mkv"
        existing.write_bytes(b"data")

        with (
            patch("asyncio.create_subprocess_exec", side_effect=FileNotFoundError("no ffmpeg")),
            pytest.raises(VerifyRunnerError, match="ffmpeg executable not found"),
        ):
            await execute_file_verify(existing, rel_filepath="ok.mkv")

        with (
            patch("asyncio.create_subprocess_exec", side_effect=OSError("spawn failed")),
            pytest.raises(VerifyRunnerError, match="Failed to launch ffmpeg"),
        ):
            await execute_file_verify(existing, rel_filepath="ok.mkv")

    async def test_cancel_aborts_without_persisting_status(self, tmp_path: Path) -> None:
        src = tmp_path / "cancel.mkv"
        src.write_bytes(b"data")
        cancelled = False

        def _check_cancel() -> None:
            if cancelled:
                raise JobCancelledError("Cancelled")

        fake_proc = _FakeProcess(returncode=0)

        def _on_started(_proc) -> None:
            nonlocal cancelled
            cancelled = True

        with (
            patch("asyncio.create_subprocess_exec", AsyncMock(return_value=fake_proc)),
            pytest.raises(JobCancelledError),
        ):
            await execute_file_verify(
                src,
                rel_filepath="cancel.mkv",
                on_process_started=_on_started,
                check_cancelled=_check_cancel,
            )

    @pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="ffmpeg not installed")
    async def test_real_ffmpeg_quick_and_deep_on_mkv_with_subtitles(
        self, tmp_path: Path
    ) -> None:
        mkv_path = tmp_path / "real_with_subs.mkv"
        srt_path = tmp_path / "subs.srt"
        srt_path.write_text("1\n00:00:00,000 --> 00:00:00,600\nHello World\n", encoding="utf-8")
        subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=duration=1:size=160x90:rate=24",
                "-f",
                "lavfi",
                "-i",
                "sine=duration=1",
                "-i",
                str(srt_path),
                "-c:v",
                "libx264",
                "-c:a",
                "aac",
                "-c:s",
                "srt",
                "-y",
                str(mkv_path),
            ],
            check=True,
        )

        quick_res = await execute_file_verify(
            mkv_path, rel_filepath="real_with_subs.mkv", mode="quick", duration_us=1_000_000
        )
        assert quick_res.verify_status == AppConstants.VERIFY_STATUS_OK
        assert quick_res.error_count == 0

        deep_res = await execute_file_verify(
            mkv_path, rel_filepath="real_with_subs.mkv", mode="deep", duration_us=1_000_000
        )
        assert deep_res.verify_status == AppConstants.VERIFY_STATUS_OK
        assert deep_res.error_count == 0


class TestVerifyPersistenceAutoClearAndDiagnostics:
    """Persistent verify_status, auto-clear on mtime/size change, migration, and diagnostics."""

    def test_verify_status_auto_clears_on_mtime_or_size_change_but_persists_on_unchanged_rescan(
        self, tmp_path: Path
    ) -> None:
        db = DatabaseManager(tmp_path / "verify.db")
        db.initialize()
        repo = MediaFileRepository(db)

        file_id = repo.upsert(_sample_upsert("movies/Test.mkv", mtime=1000.0, size_bytes=5000))
        ok = repo.update_verify_status(
            file_id,
            verify_status="corrupt",
            verify_mode="deep",
            verify_error_count=7,
            verified_at="2026-11-29T20:00:00Z",
            expected_mtime=1000.0,
            expected_size_bytes=5000,
        )
        assert ok is True

        # 1. Re-upsert with SAME mtime & size -> preserves verify_status
        repo.upsert(_sample_upsert("movies/Test.mkv", mtime=1000.0, size_bytes=5000))
        row = repo.get_by_id(file_id)
        assert row is not None
        assert row["verify_status"] == "corrupt"
        assert row["verify_mode"] == "deep"
        assert row["verify_error_count"] == 7

        # 2. Re-upsert with CHANGED mtime -> auto-clears verify_status
        repo.upsert(_sample_upsert("movies/Test.mkv", mtime=2000.0, size_bytes=5000))
        row2 = repo.get_by_id(file_id)
        assert row2 is not None
        assert row2["verify_status"] is None
        assert row2["verify_mode"] is None
        assert row2["verify_error_count"] is None
        assert row2["verified_at"] is None

        # Set ok, then change size_bytes -> auto-clears!
        assert repo.update_verify_status(
            file_id,
            verify_status="ok",
            verify_mode="quick",
            verify_error_count=0,
            verified_at="2026-11-29T20:05:00Z",
            expected_mtime=2000.0,
            expected_size_bytes=5000,
        )
        repo.upsert(_sample_upsert("movies/Test.mkv", mtime=2000.0, size_bytes=5120))
        row3 = repo.get_by_id(file_id)
        assert row3 is not None
        assert row3["verify_status"] is None

        # Optimistic concurrency guard rejects stale mtime/size
        assert (
            repo.update_verify_status(
                file_id,
                verify_status="ok",
                verify_mode="quick",
                verify_error_count=0,
                verified_at="2026-11-29T20:06:00Z",
                expected_mtime=1000.0,
                expected_size_bytes=5120,
            )
            is False
        )
        with pytest.raises(ValueError, match="Unsupported verify_status"):
            repo.update_verify_status(
                file_id,
                verify_status="broken",
                verify_mode="quick",
                verify_error_count=1,
                verified_at=None,
            )

    def test_legacy_sqlite_migration_adds_verify_columns(self, tmp_path: Path) -> None:
        db_path = tmp_path / "old.db"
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
            cols = {r["name"] for r in c.execute("PRAGMA table_info(media_files)").fetchall()}
        assert {"verify_status", "verify_mode", "verify_error_count", "verified_at"} <= cols

    def test_job_summary_and_file_diagnostics_for_ok_vs_corrupt(self) -> None:
        cfg_quick = json.dumps({"operation": "verify", "verify_mode": "quick"})
        cfg_deep = json.dumps({"operation": "verify", "verify_mode": "deep"})

        assert summarize_job_changes(
            cfg_quick, filepath="a.mkv", status="queued", warnings=[]
        )[1][0].label == "Verify Integrity (Quick)"
        assert summarize_job_changes(
            cfg_quick, filepath="a.mkv", status="completed", warnings=[]
        )[1][0].label == "Verified OK (Quick · 0 errors)"
        mode, changes = summarize_job_changes(
            cfg_deep,
            filepath="a.mkv",
            status="completed",
            warnings=["Corrupt (5 errors · Deep)", "[hevc] error"],
        )
        assert mode == "verify"
        assert changes[0].kind == "removed"
        assert changes[0].label == "Corrupt (5 errors · Deep)"

        # Diagnostics: corrupt -> red severity='error' item; ok -> NO corrupt diagnostic
        base_row = {
            "id": 1,
            "filepath": "a.mkv",
            "folder": "/",
            "filename": "a.mkv",
            "size_bytes": 1000,
            "duration_us": 10_000_000,
            "scanned_at": utc_now_iso(),
            "verify_status": "corrupt",
            "verify_mode": "deep",
            "verify_error_count": 5,
            "verified_at": "2026-11-29T20:00:00Z",
        }
        raw = json.loads(_sample_upsert("a.mkv").raw_json)
        corrupt_info = apply_file_diagnostics(extract_media_file_info(base_row, raw), None)
        assert corrupt_info.verify_status == "corrupt"
        assert corrupt_info.diagnostics[0].severity == "error"
        assert corrupt_info.diagnostics[0].badge == "Corrupt"

        ok_row = {**base_row, "verify_status": "ok", "verify_error_count": 0}
        ok_info = apply_file_diagnostics(extract_media_file_info(ok_row, raw), None)
        assert ok_info.verify_status == "ok"
        assert not any(d.badge == "Corrupt" for d in ok_info.diagnostics)


class TestVerifyWorkerAndApiEndToEnd:
    """End-to-end verification of `POST /api/files/verify`, `JobWorker` media lane, and UI landmarks."""

    async def test_job_worker_completes_corrupt_verify_job_in_media_lane(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "storage"
        data_dir = tmp_path / "data"
        storage.mkdir()
        data_dir.mkdir()
        target = storage / "Damaged.mkv"
        target.write_bytes(b"damaged-payload")
        st = target.stat()

        settings = Settings(
            storage_dir=storage,
            data_dir=data_dir,
            static_dir=Path(__file__).resolve().parents[2] / "app" / "static",
            health_timeout_sec=5.0,
            scan_timeout_sec=5.0,
            log_level="WARNING",
            watch_mode="off",
        )
        db = DatabaseManager(settings.db_path)
        db.initialize()
        media_repo = MediaFileRepository(db)
        job_repo = JobRepository(db)
        state_repo = AppStateRepository(db)
        scanner = LibraryScanner(settings, media_repo, state_repo)
        broker = JobSSEBroker()
        library_broker = LibraryEventBroker(coalesce_sec=0.0)
        worker = JobWorker(
            settings=settings,
            media_repo=media_repo,
            job_repo=job_repo,
            scanner=scanner,
            broker=broker,
            library_broker=library_broker,
        )

        file_id = media_repo.upsert(
            _sample_upsert("Damaged.mkv", mtime=float(st.st_mtime), size_bytes=int(st.st_size))
        )
        fake_proc = _FakeProcess(
            returncode=0,
            stderr_lines=[b"[hevc] bad slice 1\n", b"[hevc] bad slice 2\n"],
        )

        emitted_events: list[object] = []

        async def _capture_events() -> None:
            async for ev in library_broker.subscribe():
                emitted_events.append(ev)
                break

        listener = asyncio.create_task(_capture_events())
        await asyncio.sleep(0)

        with patch("asyncio.create_subprocess_exec", AsyncMock(return_value=fake_proc)):
            worker.start()
            try:
                job_row = await worker.enqueue_job(
                    filepath="Damaged.mkv",
                    config=JobConfig(operation="verify", verify_mode="quick"),
                )
                assert job_row["lane"] == AppConstants.JOB_LANE_MEDIA

                for _ in range(100):
                    current = job_repo.get_by_id(job_row["id"])
                    if current and current["status"] == AppConstants.JOB_STATUS_COMPLETED:
                        break
                    await asyncio.sleep(0.02)
            finally:
                await worker.shutdown()
                broker.close()
                library_broker.close()
                await listener

        assert len(emitted_events) == 1
        assert emitted_events[0].action == AppConstants.LIBRARY_EVENT_ACTION_METADATA
        assert emitted_events[0].filepaths == ["Damaged.mkv"]
        assert emitted_events[0].file_ids == [file_id]

        final_job = job_repo.get_by_id(job_row["id"])
        assert final_job is not None
        # Guardrail 3: corrupt detection completes cleanly (NOT failed!)
        assert final_job["status"] == AppConstants.JOB_STATUS_COMPLETED
        assert final_job["output_filepath"] is None
        warnings = json.loads(final_job["warnings_json"])
        assert warnings[0] == "Corrupt (2 errors · Quick)"

        updated_media = media_repo.get_by_id(file_id)
        assert updated_media is not None
        assert updated_media["verify_status"] == "corrupt"
        assert updated_media["verify_error_count"] == 2

    def test_verify_api_endpoint_validation_batch_enqueue_and_ui_landmarks(
        self, tmp_path: Path
    ) -> None:
        storage = tmp_path / "storage"
        data_dir = tmp_path / "data"
        storage.mkdir()
        data_dir.mkdir()
        f1 = storage / "One.mkv"
        f2 = storage / "Two.mkv"
        f1.write_bytes(b"one")
        f2.write_bytes(b"two")

        settings = Settings(
            storage_dir=storage,
            data_dir=data_dir,
            static_dir=Path(__file__).resolve().parents[2] / "app" / "static",
            health_timeout_sec=5.0,
            scan_timeout_sec=5.0,
            log_level="WARNING",
            watch_mode="off",
        )
        app = create_app(settings)

        with (
            patch(
                "app.services.job_worker.execute_file_verify",
                AsyncMock(
                    return_value=type(
                        "Res", (), {"output_rel_filepath": None, "warnings": []}
                    )()
                ),
            ),
            TestClient(app) as client,
        ):
            repo: MediaFileRepository = app.state.media_repo
            id1 = repo.upsert(_sample_upsert("One.mkv", mtime=10.0, size_bytes=3))
            id2 = repo.upsert(_sample_upsert("Two.mkv", mtime=11.0, size_bytes=3))
            scan_id, _ = repo.upsert_scanning_placeholder(
                filepath="Scanning.mkv",
                folder="/",
                filename="Scanning.mkv",
                size_bytes=10,
                mtime=12.0,
            )

            # 404 on unknown file
            r404 = client.post("/api/files/verify", json={"file_ids": [99999], "mode": "quick"})
            assert r404.status_code == 404

            # 409 on scanning file
            r409 = client.post("/api/files/verify", json={"file_ids": [scan_id], "mode": "deep"})
            assert r409.status_code == 409

            # 202 multi-file batch enqueue in media lane
            r202 = client.post(
                "/api/files/verify",
                json={"file_ids": [id1, id2], "mode": "deep"},
            )
            assert r202.status_code == 202
            body = r202.json()
            assert body["enqueued"] == 2
            assert body["failed"] == 0
            assert body["batch_id"] is not None
            assert all(j["lane"] == AppConstants.JOB_LANE_MEDIA for j in body["jobs"])

        # Verify UI landmarks: red Corrupt badge ONLY on corrupt files, Verified OK inside File Info only
        html = INDEX_HTML_PATH.read_text(encoding="utf-8")
        assert "file.verify_status === 'corrupt'" in html
        assert "file.verify_status === 'ok'" not in html  # Healthy files stay badge-free in Library list!
        assert "infoModal.data.verify_status === 'ok'" in html
        assert "Verified OK" in html
        assert 'id="verify-modal-title"' in html
        assert "openVerifyFilesModal(" in html
        assert "runContextMenuAction('verify')" in html

    def test_verify_review_regression_guards_mobile_nav_grid_drawer_and_info_button(
        self,
    ) -> None:
        """Regression guard for all 4 architect-review fixes."""
        static_dir = INDEX_HTML_PATH.parent
        html = INDEX_HTML_PATH.read_text(encoding="utf-8")
        constants_js = (static_dir / "js" / "constants.js").read_text(encoding="utf-8")
        app_js = (static_dir / "js" / "app.js").read_text(encoding="utf-8")

        # 1. Mobile Back-button history registers verify_modal cleanly
        assert 'VERIFY_MODAL: "verify_modal"' in constants_js
        assert '"verify_modal"' in constants_js
        assert 'if (this.verifyModal) active.push(L.VERIFY_MODAL || "verify_modal");' in app_js
        assert 'case L.VERIFY_MODAL || "verify_modal":\n            this.closeVerifyFilesModal();' in app_js

        # 2. Grid View tile renders red Corrupt badge on corrupt files (all 3 layouts have parity)
        assert html.count("file.verify_status === 'corrupt'") == 3
        assert (
            "x-show=\"!isFileBusy(file) && !isFileScanning(file) && !isFileScanError(file) && file.verify_status === 'corrupt'\""
            in html
        )
        assert "file.verify_status === 'ok'" not in html

        # 3. Jobs Drawer never hardcodes "mkvmerge warning(s)" and surfaces verify header
        assert "mkvmerge warning(s)" not in html
        assert "job.output_mode === 'verify' ? job.warnings[0]" in html

        # 4. File Info footer Verify Integrity button disables while file is busy or scanning
        assert ':disabled="isFileBusy(infoModal.data) || isFileScanning(infoModal.data)"' in html

    def test_sse_reconnect_snapshot_clears_stale_rest_active_verify_job(self) -> None:
        """Reproduces stuck-at-57% bug: SSE reconnect snapshot with active_jobs=[] must clear stale REST active_jobs."""
        js_dir = INDEX_HTML_PATH.parent / "js"
        script = f"""
        const fs = require('fs');
        const vm = require('vm');
        const ctx = {{
          window: {{}},
          document: {{
            visibilityState: 'visible',
            readyState: 'loading',
            addEventListener: () => {{}},
            documentElement: {{ classList: {{ toggle: () => {{}}, add: () => {{}}, remove: () => {{}} }} }},
            body: {{ style: {{}} }},
          }},
          location: {{ hash: '#/jobs', origin: 'http://localhost', pathname: '/' }},
          history: {{ replaceState: () => {{}}, pushState: () => {{}} }},
          localStorage: {{ getItem: () => null, setItem: () => {{}}, removeItem: () => {{}} }},
          addEventListener: () => {{}},
          removeEventListener: () => {{}},
          setTimeout: () => 1,
          clearTimeout: () => {{}},
          setInterval: () => 1,
          clearInterval: () => {{}},
          URL, URLSearchParams, AbortController, Date, Number, String, Math, Object, Array, Set, Map, JSON,
          console,
          EventSource: function() {{ this.addEventListener = () => {{}}; this.close = () => {{}}; }},
          Alpine: {{ data: (_name, factory) => {{ ctx.__factory = factory; }} }},
        }};
        ctx.window = ctx;
        for (const name of [
          'constants.js', 'formatters.js', 'api.js', 'toast_stack.js', 'job_lanes.js',
          'editor.js', 'folder_tree.js', 'pull_refresh.js', 'playback_profile.js',
          'test_media.js', 'batch.js', 'chapters.js', 'chapters_controller.js',
          'nav_history.js', 'app.js'
        ]) {{
          vm.runInNewContext(fs.readFileSync({json.dumps(str(js_dir))} + '/' + name, 'utf8'), ctx);
        }}
        const app = ctx.mkvForgeApp();
        let forcedLoadJobsCount = 0;
        let refreshCount = 0;
        app.loadJobs = (opts) => {{ if (opts && opts.force) forcedLoadJobsCount += 1; }};
        app._scheduleLibraryAndDashboardRefresh = () => {{ refreshCount += 1; }};
        app.showToast = () => {{}};
        app.$nextTick = (fn) => fn();

        // Simulate stale REST active_jobs left over from before job terminated during SSE reconnect
        app.jobsState = {{
          active: {{ id: 'verify-1', filepath: '12th Fail 2023.mkv', stage: 'verifying', progress: 57, lane: 'media' }},
          active_jobs: [{{ id: 'verify-1', filepath: '12th Fail 2023.mkv', stage: 'verifying', progress: 57, lane: 'media' }}],
          queued: [],
          history: [],
        }};
        app.liveJobsById = {{}};

        // Server sends reconnect snapshot showing 0 active jobs
        app._handleJobEvent({{
          job_id: 'verify-1',
          filepath: '12th Fail 2023.mkv',
          status: 'completed',
          active_jobs: [],
          recent_logs: ['[21:50:30] Verified OK (Quick Check · 0 errors)'],
        }});

        const afterSnapshot = {{
          activeListLen: app.activeJobsList.length,
          restActiveLen: app.jobsState.active_jobs.length,
          forcedLoadJobsCount,
          refreshCount,
        }};

        // Also test non-snapshot terminal event for a job present only in REST jobsState.active_jobs
        app.jobsState = {{
          active: {{ id: 'verify-2', filepath: 'Other.mkv', stage: 'verifying', progress: 42, lane: 'media' }},
          active_jobs: [{{ id: 'verify-2', filepath: 'Other.mkv', stage: 'verifying', progress: 42, lane: 'media' }}],
          queued: [],
          history: [],
        }};
        app.liveJobsById = {{}};
        app._lastJobStatus = 'idle';
        app._handleJobEvent({{
          job_id: 'verify-2',
          filepath: 'Other.mkv',
          status: 'failed',
          error_message: 'runner error',
        }});

        const afterTerminal = {{
          activeListLen: app.activeJobsList.length,
          restActiveLen: app.jobsState.active_jobs.length,
          forcedLoadJobsCount,
        }};

        // Full real SSE lifecycle: running(0%) -> running(100%, 88x) -> completed(100%)
        // Previously, legacy `this.liveJob` resurrected itself when the last lane finished!
        app.jobsState = {{ active: null, active_jobs: [], queued: [], history: [] }};
        app.liveJobsById = {{}};
        app.liveJob = {{ status: 'idle', job_id: null }};
        app._lastJobStatus = 'idle';
        app._handleJobEvent({{
          job_id: 'verify-live-1',
          filepath: '12th Fail 2023.mkv',
          lane: 'media',
          stage: 'verifying',
          stage_label: 'Verifying integrity (Quick Check)',
          percent: 0,
          status: 'running',
        }});
        app._handleJobEvent({{
          job_id: 'verify-live-1',
          filepath: '12th Fail 2023.mkv',
          lane: 'media',
          stage: 'verifying',
          stage_label: 'Verifying integrity (Quick Check)',
          percent: 100,
          speed: '88x',
          status: 'running',
        }});
        const duringRun = {{
          isJobRunning: app.isJobRunning,
          activeListLen: app.activeJobsList.length,
          percent: app.activeJobsList[0] ? app.activeJobsList[0].percent : null,
        }};
        app._handleJobEvent({{
          job_id: 'verify-live-1',
          filepath: '12th Fail 2023.mkv',
          lane: 'media',
          stage: 'verifying',
          stage_label: 'Completed',
          percent: 100,
          status: 'completed',
          warnings: [],
        }});
        const afterLiveCompleted = {{
          isJobRunning: app.isJobRunning,
          activeListLen: app.activeJobsList.length,
          liveJobStatus: app.liveJob.status,
          forcedLoadJobsCount,
        }};

        // Verify DB-only 'metadata' refresh does NOT trigger Editor external-change warning,
        // while real 'updated' disk event STILL triggers it, and verify completion does NOT reload Editor.
        let editorReloadCount = 0;
        app.route = ctx.MKVForgeConstants.ROUTES.EDITOR;
        app.editorFile = {{ id: 42, filepath: '12th Fail 2023.mkv', filename: '12th Fail 2023.mkv' }};
        app.editorExternalChange = null;
        app.loadEditor = () => {{ editorReloadCount += 1; }};
        const refreshBeforeMeta = refreshCount;

        app._handleLibraryChangedEvent({{
          action: 'metadata',
          filepaths: ['12th Fail 2023.mkv'],
          file_ids: [42],
        }});
        const afterMetadataEvent = {{
          editorExternalChange: app.editorExternalChange,
          refreshedLibrary: refreshCount > refreshBeforeMeta,
        }};

        app._handleLibraryChangedEvent({{
          action: 'updated',
          filepaths: ['12th Fail 2023.mkv'],
          file_ids: [42],
        }});
        const afterRealUpdateEvent = {{
          editorExternalAction: app.editorExternalChange && app.editorExternalChange.action,
        }};

        app._handleJobEvent({{
          job_id: 'verify-editor-open',
          filepath: '12th Fail 2023.mkv',
          lane: 'media',
          stage: 'verifying',
          percent: 50,
          status: 'running',
        }});
        app._handleJobEvent({{
          job_id: 'verify-editor-open',
          filepath: '12th Fail 2023.mkv',
          lane: 'media',
          stage: 'verifying',
          percent: 100,
          status: 'completed',
        }});
        const editorReloadAfterVerify = editorReloadCount;

        console.log(JSON.stringify({{
          afterSnapshot,
          afterTerminal,
          duringRun,
          afterLiveCompleted,
          afterMetadataEvent,
          afterRealUpdateEvent,
          editorReloadAfterVerify,
        }}));
        """
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=True,
        )
        result = json.loads(proc.stdout)
        assert result["afterSnapshot"] == {
            "activeListLen": 0,
            "restActiveLen": 0,
            "forcedLoadJobsCount": 1,
            "refreshCount": 1,
        }
        assert result["afterTerminal"] == {
            "activeListLen": 0,
            "restActiveLen": 0,
            "forcedLoadJobsCount": 2,
        }
        assert result["duringRun"] == {
            "isJobRunning": True,
            "activeListLen": 1,
            "percent": 100,
        }
        assert result["afterLiveCompleted"] == {
            "isJobRunning": False,
            "activeListLen": 0,
            "liveJobStatus": "completed",
            "forcedLoadJobsCount": 3,
        }
        assert result["afterMetadataEvent"] == {
            "editorExternalChange": None,
            "refreshedLibrary": True,
        }
        assert result["afterRealUpdateEvent"] == {
            "editorExternalAction": "updated",
        }
        assert result["editorReloadAfterVerify"] == 0


