"""Exhaustive unit & behavioral tests for dual-lane job queues (`media` + `io`)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    AppStateRepository,
    JobRepository,
    MediaFileRepository,
)
from app.main import create_app
from app.models.schemas import AudioConversionConfig, JobConfig, TrackEditConfig
from app.services.job_worker import DuplicateJobError, JobWorker
from app.services.mkv_runner import PipelineExecutionResult
from app.services.scanner import LibraryScanner
from app.services.sse_broker import JobSSEBroker
from app.utils.job_lanes import (
    job_lane_sort_key,
    normalize_job_lane,
    resolve_job_lane,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CONSTANTS_JS = REPO_ROOT / "app" / "static" / "js" / "constants.js"
JOB_LANES_JS = REPO_ROOT / "app" / "static" / "js" / "job_lanes.js"
INDEX_HTML = REPO_ROOT / "app" / "static" / "index.html"


def _remux_config() -> JobConfig:
    return JobConfig(
        audio_conversion=AudioConversionConfig(
            enabled=False,
            source_track_id=1,
            source_audio_index=0,
            target_codec="eac3",
            bitrate="640k",
        ),
        tracks=[
            TrackEditConfig(id=0, type="video", enabled=True, default_track=True),
            TrackEditConfig(id=1, type="audio", enabled=True, default_track=True),
        ],
        output_mode="replace",
    )


def _copy_config(dest: str = "/dest") -> JobConfig:
    return JobConfig(
        operation=AppConstants.JOB_OP_COPY,
        copy_destination_folder=dest,
    )


def _make_worker(
    test_settings: Settings,
    db_manager: DatabaseManager,
    *,
    cancel_grace_sec: float = 0.25,
) -> tuple[JobWorker, JobRepository, JobSSEBroker]:
    media_repo = MediaFileRepository(db_manager)
    state_repo = AppStateRepository(db_manager)
    job_repo = JobRepository(db_manager)
    scanner = LibraryScanner(test_settings, media_repo, state_repo)
    broker = JobSSEBroker()
    worker = JobWorker(
        settings=test_settings,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        broker=broker,
        cancel_grace_sec=cancel_grace_sec,
    )
    return worker, job_repo, broker


class TestJobLaneHelpers:
    """Verify lane normalization, operation mapping, and deterministic sort priority."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("media", "media"),
            ("MEDIA", "media"),
            ("io", "io"),
            ("  IO  ", "io"),
            ("", "media"),
            (None, "media"),
            ("unknown-lane", "media"),
        ],
    )
    def test_normalize_job_lane(self, raw: str | None, expected: str) -> None:
        assert normalize_job_lane(raw) == expected

    @pytest.mark.parametrize(
        ("operation", "expected"),
        [
            (AppConstants.JOB_OP_REMUX, AppConstants.JOB_LANE_MEDIA),
            (AppConstants.JOB_OP_COPY, AppConstants.JOB_LANE_IO),
            (AppConstants.JOB_OP_DELETE, AppConstants.JOB_LANE_IO),
            (AppConstants.JOB_OP_MOVE, AppConstants.JOB_LANE_IO),
            (AppConstants.JOB_OP_RENAME, AppConstants.JOB_LANE_IO),
            ("  COPY ", AppConstants.JOB_LANE_IO),
            (None, AppConstants.JOB_LANE_MEDIA),
            ("unexpected", AppConstants.JOB_LANE_MEDIA),
        ],
    )
    def test_resolve_job_lane(self, operation: str | None, expected: str) -> None:
        assert resolve_job_lane(operation) == expected

    def test_job_lane_sort_key_orders_media_before_io(self) -> None:
        assert job_lane_sort_key("media") == 0
        assert job_lane_sort_key("io") == 1
        assert job_lane_sort_key(None) == 0


class TestDualLaneSchemaMigrationAndRepo:
    """Verify additive SQLite `lane` column migration, backfill, and lane-scoped claims."""

    def test_legacy_jobs_table_migrates_and_backfills_io_operations(
        self, tmp_path: Path
    ) -> None:
        db_path = tmp_path / "legacy.db"
        conn = sqlite3.connect(str(db_path))
        conn.executescript(
            """
            CREATE TABLE jobs (
                id TEXT PRIMARY KEY,
                filepath TEXT NOT NULL,
                output_filepath TEXT,
                status TEXT NOT NULL,
                config_json TEXT NOT NULL,
                stage TEXT,
                progress INTEGER NOT NULL DEFAULT 0,
                warnings_json TEXT,
                error_message TEXT,
                created_at TEXT NOT NULL,
                completed_at TEXT,
                created_by_user_id INTEGER,
                created_by_name TEXT NOT NULL DEFAULT 'Anonymous',
                batch_id TEXT
            );
            """
        )
        conn.execute(
            """
            INSERT INTO jobs (id, filepath, status, config_json, created_at)
            VALUES
                ('j-remux', 'movies/A.mkv', 'queued', '{"operation":"remux"}', '2026-01-01T00:00:00Z'),
                ('j-copy', 'movies/B.mkv', 'queued', '{"operation":"copy"}', '2026-01-01T00:00:01Z'),
                ('j-del', 'movies/C.mkv', 'completed', '{"operation":"delete"}', '2026-01-01T00:00:02Z'),
                ('j-bad', 'movies/D.mkv', 'completed', 'not-valid-json', '2026-01-01T00:00:03Z')
            """
        )
        conn.commit()
        conn.close()

        db_manager = DatabaseManager(db_path)
        db_manager.initialize()
        # Idempotent second run must not raise
        db_manager.initialize()

        repo = JobRepository(db_manager)
        assert repo.get_by_id("j-remux")["lane"] == AppConstants.JOB_LANE_MEDIA  # type: ignore[index]
        assert repo.get_by_id("j-copy")["lane"] == AppConstants.JOB_LANE_IO  # type: ignore[index]
        assert repo.get_by_id("j-del")["lane"] == AppConstants.JOB_LANE_IO  # type: ignore[index]
        assert repo.get_by_id("j-bad")["lane"] == AppConstants.JOB_LANE_MEDIA  # type: ignore[index]

        with db_manager.connect() as verify_conn:
            indexes = {
                str(r["name"])
                for r in verify_conn.execute("PRAGMA index_list(jobs)").fetchall()
            }
        assert "idx_jobs_status_lane_created" in indexes

    def test_lane_scoped_claim_and_list_active_ordering(
        self, db_manager: DatabaseManager
    ) -> None:
        repo = JobRepository(db_manager)
        repo.create_job(
            job_id="m-1",
            filepath="a.mkv",
            config_json="{}",
            lane=AppConstants.JOB_LANE_MEDIA,
        )
        repo.create_job(
            job_id="io-1",
            filepath="b.mkv",
            config_json="{}",
            lane=AppConstants.JOB_LANE_IO,
        )

        # Claim IO lane first even though media job was inserted earlier
        claimed_io = repo.claim_next_queued_job(lane=AppConstants.JOB_LANE_IO)
        assert claimed_io is not None
        assert claimed_io["id"] == "io-1"
        assert claimed_io["lane"] == AppConstants.JOB_LANE_IO

        # Claiming IO lane again returns None (media job stays queued!)
        assert repo.claim_next_queued_job(lane=AppConstants.JOB_LANE_IO) is None

        # Now claim media lane
        claimed_media = repo.claim_next_queued_job(lane=AppConstants.JOB_LANE_MEDIA)
        assert claimed_media is not None
        assert claimed_media["id"] == "m-1"

        # list_active returns BOTH running jobs with media ordered before io
        active_rows = repo.list_active()
        assert [row["id"] for row in active_rows] == ["m-1", "io-1"]
        assert repo.get_active()["id"] == "m-1"  # type: ignore[index]

        # Audit file op row defaults to IO lane
        audit = repo.record_completed_file_op(
            job_id="op-del-1",
            filepath="c.mkv",
            config_json='{"operation":"delete"}',
            stage=AppConstants.JOB_STAGE_DELETED,
        )
        assert audit["lane"] == AppConstants.JOB_LANE_IO


class TestMultiActiveSSEBroker:
    """Verify isolated per-job tracking, logs, bounded retention, and snapshots."""

    def test_concurrent_media_and_io_progress_logs_and_snapshot(self) -> None:
        broker = JobSSEBroker(max_log_lines=3, max_retained_log_jobs=2)
        broker.start_job(
            job_id="io-1",
            filepath="movies/Copy.mkv",
            stage="copying",
            stage_label="Copying file",
            lane=AppConstants.JOB_LANE_IO,
        )
        broker.start_job(
            job_id="media-1",
            filepath="movies/Mux.mkv",
            stage="transcode",
            stage_label="Encoding audio",
            lane=AppConstants.JOB_LANE_MEDIA,
        )
        broker.publish_progress(
            job_id="media-1",
            filepath="movies/Mux.mkv",
            stage="transcode",
            stage_label="Encoding audio",
            percent=42,
            speed="12.5x",
            eta="1m 20s",
        )
        broker.publish_progress(
            job_id="io-1",
            filepath="movies/Copy.mkv",
            stage="copying",
            stage_label="Copying file",
            percent=68,
            speed="180 MB/s",
            eta="4s",
        )
        broker.publish_log(job_id="media-1", filepath="movies/Mux.mkv", log_line="mux-1")
        broker.publish_log(job_id="io-1", filepath="movies/Copy.mkv", log_line="copy-1")

        # Unknown job logs return empty list safely
        assert broker.get_job_logs("does-not-exist") == []

        snap = broker.get_snapshot()
        assert snap.job_id == "media-1"
        assert snap.lane == AppConstants.JOB_LANE_MEDIA
        assert snap.percent == 42
        assert snap.active_jobs is not None
        assert [item.job_id for item in snap.active_jobs] == ["media-1", "io-1"]
        assert snap.active_jobs[0].percent == 42
        assert snap.active_jobs[1].percent == 68
        assert any("mux-1" in line for line in snap.active_jobs[0].recent_logs)
        assert any("copy-1" in line for line in snap.active_jobs[1].recent_logs)

        # Completing IO leaves media job active & primary in subsequent snapshots
        broker.publish_terminal(
            job_id="io-1",
            filepath="movies/Copy.mkv",
            status=AppConstants.JOB_STATUS_COMPLETED,
            stage="copying",
            stage_label="Completed",
            percent=100,
        )
        after_io = broker.get_snapshot()
        assert after_io.job_id == "media-1"
        assert after_io.status == AppConstants.JOB_STATUS_RUNNING
        assert after_io.active_jobs is not None
        assert [item.job_id for item in after_io.active_jobs] == ["media-1"]

        # Completing media transitions broker to terminal state with empty active_jobs
        broker.publish_terminal(
            job_id="media-1",
            filepath="movies/Mux.mkv",
            status=AppConstants.JOB_STATUS_COMPLETED,
            stage="remux",
            stage_label="Completed",
            percent=100,
        )
        final_snap = broker.get_snapshot()
        assert final_snap.status == AppConstants.JOB_STATUS_COMPLETED
        assert final_snap.active_jobs == []
        assert any("mux-1" in line for line in (final_snap.recent_logs or []))

    def test_log_retention_evicts_inactive_jobs_without_dropping_active_jobs(
        self,
    ) -> None:
        broker = JobSSEBroker(max_log_lines=4, max_retained_log_jobs=1)
        # Active job + 2 finished jobs -> inactive logs evicted, active kept
        broker.start_job(job_id="active-1", filepath="a.mkv", lane="media")
        broker.publish_log(job_id="active-1", filepath="a.mkv", log_line="keep-me")

        broker.start_job(job_id="active-2", filepath="b.mkv", lane="io")
        broker.publish_log(job_id="active-2", filepath="b.mkv", log_line="keep-me-2")
        # Both active -> neither evicted even though count (2) > max_retained_log_jobs (1)
        assert len(broker.get_job_logs("active-1")) == 1
        assert len(broker.get_job_logs("active-2")) == 1

        # Ad-hoc log for an inactive job triggers eviction of inactive buffer
        broker.publish_log(job_id="orphan-log", filepath="c.mkv", log_line="temp")
        broker.publish_terminal(
            job_id="active-2",
            filepath="b.mkv",
            status=AppConstants.JOB_STATUS_COMPLETED,
            percent=100,
        )
        assert len(broker.get_job_logs("active-1")) == 1

        broker.reset()
        assert broker.get_snapshot().status == AppConstants.JOB_STATUS_IDLE
        assert broker.get_snapshot().active_jobs == []
        assert broker.recent_logs == []

    async def test_subscriber_queue_full_drops_oldest_and_close_terminates(
        self,
    ) -> None:
        broker = JobSSEBroker(subscriber_queue_size=1)
        stream = broker.subscribe()
        snap = await anext(stream)
        assert snap.status == AppConstants.JOB_STATUS_IDLE
        assert broker.subscriber_count == 1

        broker.start_job(job_id="j1", filepath="a.mkv", lane="media")
        broker.publish_progress(
            job_id="j1",
            filepath="a.mkv",
            stage="remux",
            stage_label="Remuxing",
            percent=50,
            lane="media",
        )
        ev = await anext(stream)
        assert ev.percent == 50

        broker.publish_progress(
            job_id="j1",
            filepath="a.mkv",
            stage="remux",
            stage_label="Remuxing",
            percent=75,
            lane="media",
        )
        broker.close()
        tail = [item async for item in stream]
        assert tail == []
        assert broker.subscriber_count == 0

    def test_push_to_queue_handles_concurrent_empty_and_full_races(self) -> None:
        class _RacyQueue:
            def full(self) -> bool:
                return True

            def get_nowait(self) -> None:
                raise asyncio.QueueEmpty

            def put_nowait(self, _item: object) -> None:
                raise asyncio.QueueFull

        # Must swallow both QueueEmpty and QueueFull without raising
        JobSSEBroker._push_to_queue(_RacyQueue(), None)  # type: ignore[arg-type]


class TestDualLaneWorkerConcurrency:
    """Prove media + io lanes run in parallel while staying FIFO within each lane."""

    async def test_io_copy_runs_and_completes_while_media_remux_is_blocked(
        self, test_settings: Settings, db_manager: DatabaseManager
    ) -> None:
        media_file = test_settings.storage_dir / "movie.mkv"
        copy_file = test_settings.storage_dir / "episode.mkv"
        media_file.write_bytes(b"video-data")
        copy_file.write_bytes(b"copy-data")

        worker, job_repo, broker = _make_worker(test_settings, db_manager)
        media_started = asyncio.Event()
        release_media = asyncio.Event()
        io_started = asyncio.Event()
        observed_concurrent_active: dict[str, str] = {}

        async def _slow_media_pipeline(source_path: Path, _cfg, **kwargs):
            kwargs["on_stage"]("transcode", "Encoding audio")
            kwargs["on_progress"](25, "8.0x")
            kwargs["on_log"]("ffmpeg encoding...")
            media_started.set()
            await release_media.wait()
            kwargs["on_progress"](100, "8.0x")
            return PipelineExecutionResult(
                output_path=source_path,
                output_rel_filepath=source_path.name,
                mkvmerge_exit_code=0,
                warnings=[],
            )

        async def _fast_copy(source_path: Path, **kwargs):
            kwargs["on_stage"](AppConstants.JOB_STAGE_COPYING, "Copying file")
            kwargs["on_progress"](50, "200 MB/s", "2s")
            kwargs["on_log"]("copying chunk...")
            io_started.set()
            observed_concurrent_active.update(worker.active_job_ids)
            await asyncio.sleep(0.02)
            dest = test_settings.storage_dir / "dest" / source_path.name
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(source_path.read_bytes())
            return PipelineExecutionResult(
                output_path=dest,
                output_rel_filepath=f"dest/{source_path.name}",
                mkvmerge_exit_code=0,
                warnings=[],
            )

        with (
            patch(
                "app.services.job_worker.execute_two_stage_pipeline",
                side_effect=_slow_media_pipeline,
            ),
            patch(
                "app.services.job_worker.execute_file_copy",
                side_effect=_fast_copy,
            ),
        ):
            worker.start()
            media_job = await worker.enqueue_job(
                filepath="movie.mkv", config=_remux_config()
            )
            assert media_job["lane"] == AppConstants.JOB_LANE_MEDIA
            await asyncio.wait_for(media_started.wait(), timeout=2.0)

            # Enqueue IO copy while media remux is actively blocked
            copy_job = await worker.enqueue_job(
                filepath="episode.mkv", config=_copy_config("/dest")
            )
            assert copy_job["lane"] == AppConstants.JOB_LANE_IO
            await asyncio.wait_for(io_started.wait(), timeout=2.0)

            # Both lanes were running concurrently!
            assert observed_concurrent_active == {
                AppConstants.JOB_LANE_MEDIA: media_job["id"],
                AppConstants.JOB_LANE_IO: copy_job["id"],
            }

            # Wait for IO copy to COMPLETE and publish terminal SSE while media job is STILL running!
            for _ in range(100):
                row = job_repo.get_by_id(copy_job["id"])
                if (
                    row
                    and row["status"] == AppConstants.JOB_STATUS_COMPLETED
                    and AppConstants.JOB_LANE_IO not in worker.active_job_ids
                ):
                    break
                await asyncio.sleep(0.02)

            finished_copy = job_repo.get_by_id(copy_job["id"])
            still_running_media = job_repo.get_by_id(media_job["id"])
            assert finished_copy is not None
            assert finished_copy["status"] == AppConstants.JOB_STATUS_COMPLETED
            assert still_running_media is not None
            assert still_running_media["status"] == AppConstants.JOB_STATUS_RUNNING
            assert worker.active_job_id == media_job["id"]

            # Broker snapshot still reports media job active
            snap = broker.get_snapshot()
            assert snap.job_id == media_job["id"]
            assert snap.active_jobs is not None
            assert len(snap.active_jobs) == 1

            # Release media job and verify clean completion
            release_media.set()
            for _ in range(100):
                row = job_repo.get_by_id(media_job["id"])
                if row and row["status"] == AppConstants.JOB_STATUS_COMPLETED:
                    break
                await asyncio.sleep(0.02)

            assert job_repo.get_by_id(media_job["id"])["status"] == AppConstants.JOB_STATUS_COMPLETED  # type: ignore[index]
            await worker.shutdown()

    async def test_cross_lane_same_file_lock_raises_duplicate_error(
        self, test_settings: Settings, db_manager: DatabaseManager
    ) -> None:
        shared = test_settings.storage_dir / "shared.mkv"
        shared.write_bytes(b"data")
        worker, _, _ = _make_worker(test_settings, db_manager)

        # Queued media job blocks IO copy on the exact same file
        first = await worker.enqueue_job(filepath="shared.mkv", config=_remux_config())
        with pytest.raises(DuplicateJobError) as exc_info:
            await worker.enqueue_job(filepath="shared.mkv", config=_copy_config("/dest"))
        assert exc_info.value.existing_job_id == first["id"]

        # Cancel first, then verify IO copy blocks media remux on the exact same file
        await worker.cancel_job(first["id"])
        second = await worker.enqueue_job(
            filepath="shared.mkv", config=_copy_config("/dest")
        )
        with pytest.raises(DuplicateJobError) as exc_info2:
            await worker.enqueue_job(filepath="shared.mkv", config=_remux_config())
        assert exc_info2.value.existing_job_id == second["id"]

    async def test_intra_lane_io_serialization_is_strictly_fifo(
        self, test_settings: Settings, db_manager: DatabaseManager
    ) -> None:
        f1 = test_settings.storage_dir / "copy1.mkv"
        f2 = test_settings.storage_dir / "copy2.mkv"
        f1.write_bytes(b"111")
        f2.write_bytes(b"222")

        worker, job_repo, _ = _make_worker(test_settings, db_manager)
        order: list[str] = []
        active_io = 0
        max_io = 0

        async def _fake_copy(source_path: Path, **kwargs):
            nonlocal active_io, max_io
            active_io += 1
            max_io = max(max_io, active_io)
            order.append(source_path.name)
            await asyncio.sleep(0.03)
            active_io -= 1
            return PipelineExecutionResult(
                output_path=source_path,
                output_rel_filepath=f"dest/{source_path.name}",
                mkvmerge_exit_code=0,
                warnings=[],
            )

        with patch("app.services.job_worker.execute_file_copy", side_effect=_fake_copy):
            j1 = await worker.enqueue_job(
                filepath="copy1.mkv", config=_copy_config("/dest")
            )
            j2 = await worker.enqueue_job(
                filepath="copy2.mkv", config=_copy_config("/dest")
            )
            worker.start()

            for _ in range(100):
                r1 = job_repo.get_by_id(j1["id"])
                r2 = job_repo.get_by_id(j2["id"])
                if (
                    r1
                    and r2
                    and r1["status"] == AppConstants.JOB_STATUS_COMPLETED
                    and r2["status"] == AppConstants.JOB_STATUS_COMPLETED
                ):
                    break
                await asyncio.sleep(0.02)

            await worker.shutdown()

        assert max_io == 1
        assert order == ["copy1.mkv", "copy2.mkv"]

    async def test_cancel_io_job_does_not_interrupt_running_media_job(
        self, test_settings: Settings, db_manager: DatabaseManager
    ) -> None:
        f_media = test_settings.storage_dir / "mux.mkv"
        f_copy = test_settings.storage_dir / "bigcopy.mkv"
        f_media.write_bytes(b"mux")
        f_copy.write_bytes(b"copy")

        worker, job_repo, _ = _make_worker(test_settings, db_manager)
        media_started = asyncio.Event()
        release_media = asyncio.Event()
        io_started = asyncio.Event()

        async def _slow_media(source_path: Path, _cfg, **kwargs):
            media_started.set()
            await release_media.wait()
            kwargs["check_cancelled"]()
            return PipelineExecutionResult(
                output_path=source_path,
                output_rel_filepath=source_path.name,
                mkvmerge_exit_code=0,
                warnings=[],
            )

        async def _cancellable_copy(source_path: Path, **kwargs):
            io_started.set()
            is_cancelled = kwargs["is_cancelled"]
            for _ in range(100):
                if is_cancelled():
                    from app.services.mkv_runner import JobCancelledError

                    raise JobCancelledError(AppConstants.CANCELLED_BY_USER_MESSAGE)
                await asyncio.sleep(0.01)
            return PipelineExecutionResult(
                output_path=source_path,
                output_rel_filepath=f"dest/{source_path.name}",
                mkvmerge_exit_code=0,
                warnings=[],
            )

        with (
            patch(
                "app.services.job_worker.execute_two_stage_pipeline",
                side_effect=_slow_media,
            ),
            patch(
                "app.services.job_worker.execute_file_copy",
                side_effect=_cancellable_copy,
            ),
        ):
            worker.start()
            media_job = await worker.enqueue_job(
                filepath="mux.mkv", config=_remux_config()
            )
            io_job = await worker.enqueue_job(
                filepath="bigcopy.mkv", config=_copy_config("/dest")
            )
            await asyncio.wait_for(media_started.wait(), timeout=2.0)
            await asyncio.wait_for(io_started.wait(), timeout=2.0)

            # Cancel ONLY the IO job
            cancelled = await worker.cancel_job(io_job["id"])
            assert cancelled is not None
            assert cancelled["status"] == AppConstants.JOB_STATUS_CANCELLED

            # Media job is STILL running cleanly!
            assert worker.active_job_ids == {AppConstants.JOB_LANE_MEDIA: media_job["id"]}
            assert job_repo.get_by_id(media_job["id"])["status"] == AppConstants.JOB_STATUS_RUNNING  # type: ignore[index]

            # Finish media job cleanly
            release_media.set()
            for _ in range(100):
                if job_repo.get_by_id(media_job["id"])["status"] == AppConstants.JOB_STATUS_COMPLETED:  # type: ignore[index]
                    break
                await asyncio.sleep(0.02)

            assert job_repo.get_by_id(media_job["id"])["status"] == AppConstants.JOB_STATUS_COMPLETED  # type: ignore[index]
            await worker.shutdown()

    async def test_legacy_active_property_getters_and_setters_proxy_media_lane(
        self, test_settings: Settings, db_manager: DatabaseManager
    ) -> None:
        worker, _, _ = _make_worker(test_settings, db_manager)
        ev1 = asyncio.Event()
        ev2 = asyncio.Event()
        fake_proc = MagicMock()
        worker._active_job_id = "legacy-id"
        worker._active_cancel_event = ev1
        worker._active_done_event = ev2
        worker._active_proc = fake_proc

        assert worker._active_job_id == "legacy-id"
        assert worker._active_cancel_event is ev1
        assert worker._active_done_event is ev2
        assert worker._active_proc is fake_proc
        assert worker.active_job_id == "legacy-id"

    async def test_jobs_api_returns_both_active_jobs_across_lanes(
        self, test_settings: Settings
    ) -> None:
        app = create_app(test_settings)
        app.state.db.initialize()
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            repo: JobRepository = app.state.job_repo
            repo.create_job(
                job_id="api-media",
                filepath="movies/A.mkv",
                config_json=json.dumps({"operation": "remux"}),
                lane=AppConstants.JOB_LANE_MEDIA,
            )
            repo.create_job(
                job_id="api-io",
                filepath="movies/B.mkv",
                config_json=json.dumps(
                    {"operation": "copy", "copy_destination_folder": "/dest"}
                ),
                lane=AppConstants.JOB_LANE_IO,
            )
            repo.claim_next_queued_job(lane=AppConstants.JOB_LANE_MEDIA)
            repo.claim_next_queued_job(lane=AppConstants.JOB_LANE_IO)

            resp = await client.get("/api/jobs")
            assert resp.status_code == 200
            data = resp.json()
            assert data["active"]["id"] == "api-media"
            assert data["active"]["lane"] == AppConstants.JOB_LANE_MEDIA
            assert [j["id"] for j in data["active_jobs"]] == ["api-media", "api-io"]
            assert [j["lane"] for j in data["active_jobs"]] == [
                AppConstants.JOB_LANE_MEDIA,
                AppConstants.JOB_LANE_IO,
            ]


class TestFrontendJobLanesJS:
    """Exhaustive Node.js VM tests for `app/static/js/job_lanes.js` and HTML landmarks."""

    def test_index_html_renders_multi_active_lane_cards_and_badges(self) -> None:
        html = INDEX_HTML.read_text(encoding="utf-8")
        assert 'x-for="aj in activeJobsList"' in html
        assert 'x-text="activeJobsBadgeText"' in html
        assert 'x-text="globalPillTitle"' in html
        assert 'x-text="aj.lane_label"' in html
        assert '@click="toggleJobLogs(aj.job_id)"' in html
        assert 'job.lane === C.JOB_LANES.IO' in html

    def test_job_lanes_js_exhaustive_reducers_and_helpers(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const sandbox = {{ window: {{}} }};
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(JOB_LANES_JS))}, "utf8"), sandbox);

const JL = sandbox.window.MKVForgeJobLanes;
assert.ok(JL, "MKVForgeJobLanes should be exported");
const plain = (v) => JSON.parse(JSON.stringify(v));

// 1. normalizeLane, laneLabel, laneOrder, clampPercent
assert.strictEqual(JL.normalizeLane("io"), "io");
assert.strictEqual(JL.normalizeLane(" IO "), "io");
assert.strictEqual(JL.normalizeLane("media"), "media");
assert.strictEqual(JL.normalizeLane(null), "media");
assert.strictEqual(JL.normalizeLane("weird"), "media");
assert.strictEqual(JL.laneLabel("media"), "Processing");
assert.strictEqual(JL.laneLabel("io"), "File I/O");
assert.strictEqual(JL.laneOrder("media"), 0);
assert.strictEqual(JL.laneOrder("io"), 1);
assert.strictEqual(JL.clampPercent(NaN), 0);
assert.strictEqual(JL.clampPercent(-15), 0);
assert.strictEqual(JL.clampPercent(145), 100);
assert.strictEqual(JL.clampPercent(42.6), 43);

// 2. applySseEventToActiveMap: invalid/empty payloads
let res = JL.applySseEventToActiveMap(null, null);
assert.deepStrictEqual(plain(res.nextMap), {{}});
assert.strictEqual(res.startedNewJob, false);

res = JL.applySseEventToActiveMap({{}}, {{ status: "idle" }});
assert.deepStrictEqual(plain(res.nextMap), {{}});

// 3. Concurrent media + io SSE lifecycle
res = JL.applySseEventToActiveMap({{}}, {{
  job_id: "media-1",
  filepath: "movies/Dune.mkv",
  lane: "media",
  stage: "transcode",
  stage_label: "Encoding E-AC-3",
  percent: 30,
  speed: "12.0x",
  eta: "2m 10s",
  status: "running",
}});
assert.strictEqual(res.startedNewJob, true);
assert.strictEqual(Object.keys(res.nextMap).length, 1);

// Start IO job while media is running -> both tracked!
res = JL.applySseEventToActiveMap(res.nextMap, {{
  job_id: "io-1",
  filepath: "movies/Backup.mkv",
  lane: "io",
  stage: "copying",
  stage_label: "Copying file",
  percent: 55,
  speed: "180 MB/s",
  eta: "5s",
  status: "running",
}});
assert.strictEqual(res.startedNewJob, true);
assert.strictEqual(Object.keys(res.nextMap).length, 2);
assert.strictEqual(res.nextMap["media-1"].percent, 30);
assert.strictEqual(res.nextMap["io-1"].percent, 55);

// Update media progress -> does NOT clobber IO!
res = JL.applySseEventToActiveMap(res.nextMap, {{
  job_id: "media-1",
  filepath: "movies/Dune.mkv",
  percent: 45,
  status: "running",
}});
assert.strictEqual(res.startedNewJob, false);
assert.strictEqual(res.nextMap["media-1"].percent, 45);
assert.strictEqual(res.nextMap["media-1"].speed, "12.0x");
assert.strictEqual(res.nextMap["io-1"].percent, 55);

// Unknown non-running/non-terminal status for tracked id is a no-op
const noopRes = JL.applySseEventToActiveMap(res.nextMap, {{
  job_id: "media-1",
  status: "queued",
}});
assert.strictEqual(Object.keys(noopRes.nextMap).length, 2);

// 4. buildActiveJobsList ordering & fallback paths
const activeList = JL.buildActiveJobsList(res.nextMap, {{ active_jobs: [] }}, null);
assert.deepStrictEqual(plain(activeList.map((j) => j.job_id)), ["media-1", "io-1"]);

// Same-lane deterministic tie-breaker
const sameLane = JL.buildActiveJobsList(
  {{
    "m-b": {{ job_id: "m-b", filepath: "b.mkv", lane: "media", status: "running", percent: 10 }},
    "m-a": {{ job_id: "m-a", filepath: "a.mkv", lane: "media", status: "running", percent: 20 }},
    "skip": {{ job_id: "skip", filepath: "c.mkv", lane: "media", status: "completed", percent: 100 }},
    "bad": {{ status: "running" }},
  }},
  null,
  null
);
assert.deepStrictEqual(plain(sameLane.map((j) => j.job_id)), ["m-a", "m-b"]);

// Fallback to legacy jobsState.active (without active_jobs array)
const restSingle = JL.buildActiveJobsList(
  {{}},
  {{ active: {{ id: "r-1", filepath: "r.mkv", lane: "io", progress: 70 }} }},
  null
);
assert.strictEqual(restSingle.length, 1);
assert.strictEqual(restSingle[0].stage_label, "Copying file");

// Fallback to legacy liveJob when both maps empty
const legacyOnly = JL.buildActiveJobsList(
  {{}},
  {{ active: null, active_jobs: [] }},
  {{ job_id: "leg-1", filepath: "leg.mkv", status: "running", percent: 15 }}
);
assert.strictEqual(legacyOnly.length, 1);
assert.strictEqual(legacyOnly[0].job_id, "leg-1");
assert.strictEqual(legacyOnly[0].stage_label, "Processing job");

// REST active_jobs with invalid entry skipped cleanly
const restWithNull = JL.buildActiveJobsList(
  {{}},
  {{ active_jobs: [null, {{ id: "ok-1", filepath: "ok.mkv", lane: "media", progress: 12 }}] }},
  null
);
assert.strictEqual(restWithNull.length, 1);

// 5. resolveFileJobStatus locks & shows % for BOTH files concurrently!
const mediaStatus = JL.resolveFileJobStatus(
  {{ filepath: "movies/Dune.mkv" }},
  activeList,
  [{{ id: "q-1", filepath: "movies/Queued.mkv", lane: "io" }}]
);
const ioStatus = JL.resolveFileJobStatus(
  {{ filepath: "movies/Backup.mkv" }},
  activeList,
  [{{ id: "q-1", filepath: "movies/Queued.mkv", lane: "io" }}]
);
const queuedStatus = JL.resolveFileJobStatus(
  {{ filepath: "movies/Queued.mkv" }},
  activeList,
  [{{ id: "q-1", filepath: "movies/Queued.mkv", lane: "io" }}]
);
const freeStatus = JL.resolveFileJobStatus({{ filepath: "movies/Free.mkv" }}, activeList, []);
assert.strictEqual(mediaStatus.state, "running");
assert.strictEqual(mediaStatus.percent, 45);
assert.strictEqual(mediaStatus.lane, "media");
assert.strictEqual(ioStatus.state, "running");
assert.strictEqual(ioStatus.percent, 55);
assert.strictEqual(ioStatus.lane, "io");
assert.strictEqual(queuedStatus.state, "queued");
assert.strictEqual(queuedStatus.lane, "io");
assert.strictEqual(queuedStatus.queuePos, 1);
assert.strictEqual(freeStatus, null);
assert.strictEqual(JL.resolveFileJobStatus(null, activeList, []), null);
// Fallback when active entry has no stage_label/speed/eta
const bareActive = JL.resolveFileJobStatus(
  {{ filepath: "x.mkv" }},
  [{{ job_id: "b1", filepath: "x.mkv", lane: "media", percent: 5 }}],
  null
);
assert.strictEqual(bareActive.stageLabel, "Processing job");
assert.strictEqual(bareActive.speed, null);
assert.strictEqual(bareActive.eta, null);

// 6. Terminal event for IO leaves media running!
const termIo = JL.applySseEventToActiveMap(res.nextMap, {{
  job_id: "io-1",
  filepath: "movies/Backup.mkv",
  lane: "io",
  status: "completed",
  percent: 100,
}});
assert.strictEqual(termIo.terminalJob.job_id, "io-1");
assert.strictEqual(termIo.terminalJob.wasTracked, true);
assert.deepStrictEqual(plain(Object.keys(termIo.nextMap)), ["media-1"]);

// Terminal event for untracked job without filepath/lane uses safe defaults
const termUntracked = JL.applySseEventToActiveMap({{}}, {{
  job_id: "ghost-1",
  status: "failed",
  error_message: "boom",
}});
assert.strictEqual(termUntracked.terminalJob.wasTracked, false);
assert.strictEqual(termUntracked.terminalJob.filepath, "");
assert.strictEqual(termUntracked.terminalJob.error_message, "boom");

// 7. Reconnect snapshot hydration (multi-active + legacy single-job fallback)
const snapHydrated = JL.applySseEventToActiveMap({{}}, {{
  job_id: "m1",
  status: "running",
  active_jobs: [
    {{ job_id: "io1", filepath: "b.mkv", lane: "io", percent: 80 }},
    {{ job_id: "m1", filepath: "a.mkv", lane: "media", percent: 20, status: "running" }},
    {{ job_id: "done1", filepath: "c.mkv", lane: "media", status: "completed", percent: 100 }},
  ],
}});
assert.strictEqual(snapHydrated.isSnapshot, true);
assert.strictEqual(snapHydrated.startedNewJob, true);
assert.strictEqual(Object.keys(snapHydrated.nextMap).length, 2);

const legacySnap = JL.applySseEventToActiveMap({{}}, {{
  job_id: "leg-snap",
  filepath: "s.mkv",
  status: "running",
  percent: 33,
  active_jobs: [],
}});
assert.strictEqual(legacySnap.nextMap["leg-snap"].percent, 33);

// 8. syncActiveMapFromJobsState preserves live speed/eta and drops finished jobs
const synced = JL.syncActiveMapFromJobsState(res.nextMap, {{
  active_jobs: [
    null,
    {{ id: "media-1", filepath: "movies/Dune.mkv", lane: "media", progress: 40 }},
    {{ id: "io-2", filepath: "movies/NewCopy.mkv", lane: "io", progress: 10, stage: "copying" }},
  ],
}});
assert.strictEqual(synced["media-1"].speed, "12.0x");
assert.strictEqual(synced["io-1"], undefined);
assert.strictEqual(synced["io-2"].percent, 10);

const syncedLegacy = JL.syncActiveMapFromJobsState(null, {{
  active: {{ id: "only-1", filepath: "o.mkv", lane: "media", progress: 50 }},
}});
assert.strictEqual(syncedLegacy["only-1"].percent, 50);
assert.deepStrictEqual(plain(JL.syncActiveMapFromJobsState(res.nextMap, {{}})), {{}});

// 9. Badges, Global Pill & Meta Line formatting
assert.strictEqual(JL.formatActiveBadgeText(activeList, 2), "2 active");
assert.strictEqual(JL.formatActiveBadgeText([activeList[0]], 2), "45%");
assert.strictEqual(JL.formatActiveBadgeText([], 3), "3Q");
assert.strictEqual(JL.formatActiveBadgeText([], 0), "");
assert.strictEqual(JL.formatActiveBadgeText(null, "bad"), "");

assert.deepStrictEqual(plain(JL.formatGlobalPillSummary([])), {{ title: "", text: "", percent: 0 }});
const singlePill = JL.formatGlobalPillSummary([activeList[0]]);
assert.strictEqual(singlePill.title, "Active Job");
assert.strictEqual(singlePill.text, "Encoding E-AC-3 — 45% (12.0x)");
assert.strictEqual(singlePill.percent, 45);
const singlePillNoSpeed = JL.formatGlobalPillSummary([{{ job_id: "x", percent: 10 }}]);
assert.strictEqual(singlePillNoSpeed.text, "Processing job — 10%");
const multiPill = JL.formatGlobalPillSummary(activeList);
assert.strictEqual(multiPill.title, "2 Active Jobs");
assert.strictEqual(multiPill.text, "Processing 45% • File I/O 55%");
assert.strictEqual(multiPill.percent, 50);

assert.strictEqual(JL.formatJobMetaLine(null), "Running…");
assert.strictEqual(JL.formatJobMetaLine({{}}), "Running…");
assert.strictEqual(JL.formatJobMetaLine({{ speed: "10x", eta: "1m" }}), "10x • ETA 1m");

// 10. Per-job log ring buffer helper
assert.deepStrictEqual(plain(JL.appendJobLogLine(null, null, "x", 2)), {{}});
let logsMap = JL.appendJobLogLine(null, "j1", "line-1", 2);
logsMap = JL.appendJobLogLine(logsMap, "j1", "line-2", 2);
logsMap = JL.appendJobLogLine(logsMap, "j1", "line-3", 2);
logsMap = JL.appendJobLogLine(logsMap, "j2", "other-1");
assert.deepStrictEqual(plain(logsMap.j1), ["line-2", "line-3"]);
assert.deepStrictEqual(plain(logsMap.j2), ["other-1"]);

// 11. Exhaustive defensive fallback branches (100% V8 branch/range coverage)
// _normalizeActiveEntry: progress fallback, base.filepath / "" fallback, base.status / RUNNING fallback
const edgeBuild = JL.buildActiveJobsList(
  {{
    "e1": {{ job_id: "e1", status: "running", progress: 64 }},
    "e2": {{ job_id: "e2", status: "running" }},
  }},
  {{ active_jobs: [{{ id: "e1", filepath: "inherited.mkv", progress: 10 }}] }},
  null
);
const e1 = edgeBuild.find((x) => x.job_id === "e1");
const e2 = edgeBuild.find((x) => x.job_id === "e2");
assert.strictEqual(e1.filepath, "inherited.mkv");
assert.strictEqual(e1.percent, 64);
assert.strictEqual(e2.filepath, "");
assert.strictEqual(e2.percent, 0);

// Snapshot with entry missing status uses base.status or RUNNING default
const snapDefaultStatus = JL.applySseEventToActiveMap(
  {{ "s-base": {{ job_id: "s-base", filepath: "base.mkv", lane: "io", status: "running", percent: 10 }} }},
  {{
    active_jobs: [
      null,
      {{ job_id: "s-base", percent: 25 }},
      {{ job_id: "s-bare" }},
    ],
  }}
);
assert.strictEqual(snapDefaultStatus.nextMap["s-base"].filepath, "base.mkv");
assert.strictEqual(snapDefaultStatus.nextMap["s-bare"].status, "running");

// Terminal event omitting filepath & lane inherits from prior tracked job
const termInherit = JL.applySseEventToActiveMap(
  {{ "t-io": {{ job_id: "t-io", filepath: "movies/Copy.mkv", lane: "io", status: "running" }} }},
  {{ job_id: "t-io", status: "cancelled" }}
);
assert.strictEqual(termInherit.terminalJob.filepath, "movies/Copy.mkv");
assert.strictEqual(termInherit.terminalJob.lane, "io");

// syncActiveMapFromJobsState preserves existing filepath & lane when REST row omits them
const syncedKeepExisting = JL.syncActiveMapFromJobsState(
  {{ "k-1": {{ job_id: "k-1", filepath: "movies/Keep.mkv", lane: "io", lane_label: "File I/O", percent: 50, status: "running" }} }},
  {{ active_jobs: [{{ id: "k-1" }}] }}
);
assert.strictEqual(syncedKeepExisting["k-1"].filepath, "movies/Keep.mkv");
assert.strictEqual(syncedKeepExisting["k-1"].lane, "io");

// resolveFileJobStatus & formatGlobalPillSummary with non-array inputs
assert.strictEqual(JL.resolveFileJobStatus({{ filepath: "z.mkv" }}, null, null), null);
assert.deepStrictEqual(plain(JL.formatGlobalPillSummary(null)), {{ title: "", text: "", percent: 0 }});

console.log("ALL_JOB_LANES_JS_ASSERTIONS_PASSED");
"""
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Node failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}"
        assert "ALL_JOB_LANES_JS_ASSERTIONS_PASSED" in proc.stdout
