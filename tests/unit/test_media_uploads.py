"""Exhaustive unit & Node VM tests for Resumable Library File & Folder Uploads."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import shutil
import subprocess
import time
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    AppStateRepository,
    AuthRepository,
    JobRepository,
    MediaFileRepository,
    MediaUploadRepository,
)
from app.services.library_events import LibraryEventBroker
from app.services.maintenance_service import MaintenanceService
from app.services.media_upload_service import (
    MediaUploadConflictError,
    MediaUploadInsufficientStorageError,
    MediaUploadNotFoundError,
    MediaUploadPermissionError,
    MediaUploadService,
    MediaUploadTooLargeError,
    MediaUploadValidationError,
    compute_unique_upload_filename,
    is_upload_session_active,
    normalize_upload_folder_path,
    validate_session_id,
    validate_upload_filename,
)
from app.services.scanner import LibraryScanner
from app.services.user_settings import UserSettingsService

REPO_ROOT = Path(__file__).resolve().parents[2]
CONSTANTS_JS = REPO_ROOT / "app" / "static" / "js" / "constants.js"
FORMATTERS_JS = REPO_ROOT / "app" / "static" / "js" / "formatters.js"
UPLOAD_CTRL_JS = REPO_ROOT / "app" / "static" / "js" / "upload_controller.js"


def _make_settings(tmp_path: Path) -> Settings:
    storage_dir = tmp_path / "storage"
    data_dir = tmp_path / "data"
    storage_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    return Settings(
        storage_dir=storage_dir,
        data_dir=data_dir,
        static_dir=REPO_ROOT / "app" / "static",
        health_timeout_sec=AppConstants.DEFAULT_HEALTH_TIMEOUT_SEC,
        scan_timeout_sec=AppConstants.DEFAULT_SCAN_TIMEOUT_SEC,
        log_level=AppConstants.DEFAULT_LOG_LEVEL,
        watch_mode=AppConstants.WATCH_MODE_OFF,
        watch_debounce_sec=0.05,
        scan_interval_min=0,
    )


def _build_stack(tmp_path: Path):
    settings = _make_settings(tmp_path)
    db = DatabaseManager(settings.db_path)
    db.initialize()
    upload_repo = MediaUploadRepository(db)
    media_repo = MediaFileRepository(db)
    job_repo = JobRepository(db)
    state_repo = AppStateRepository(db)
    scanner = MagicMock()
    scanner.probe_single_file = AsyncMock(return_value=True)
    broker = LibraryEventBroker(coalesce_sec=0.01)
    inbox_service = MagicMock()
    inbox_service.schedule_file_evaluation = MagicMock()
    service = MediaUploadService(
        settings=settings,
        upload_repo=upload_repo,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        library_broker=broker,
        inbox_service=inbox_service,
    )
    return settings, db, upload_repo, media_repo, job_repo, state_repo, scanner, inbox_service, service


async def _chunk_iter(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


class TestUploadValidationAndHelpers:
    """Positive, negative, and boundary validation for filenames, folders, and session IDs."""

    @pytest.mark.parametrize(
        "name",
        [
            "Movie.2025.2160p.mkv",
            "Episode 01.mp4",
            "subtitle.en.srt",
            "README.txt",
            "cover.jpg",
            "archive.tar.gz",
            "noextension",
            "日本語ファイル.mkv",
        ],
    )
    def test_validate_upload_filename_allows_any_extension(self, name: str) -> None:
        assert validate_upload_filename(name) == name

    @pytest.mark.parametrize(
        "bad_name",
        [
            "",
            "   ",
            ".",
            "..",
            ".hidden",
            ".DS_Store",
            "._resourcefork",
            "dir/file.mkv",
            "dir\\file.mkv",
            "bad\x00name.mkv",
            "foo.mkvforge.tmp",
            "foo.mkvforge.upload.tmp",
            ".mkvforge_split_1234",
            "a" * 256,
        ],
    )
    def test_validate_upload_filename_rejects_unsafe_names(self, bad_name: str) -> None:
        with pytest.raises(MediaUploadValidationError):
            validate_upload_filename(bad_name)

    def test_normalize_upload_folder_path(self) -> None:
        assert normalize_upload_folder_path("") == "/"
        assert normalize_upload_folder_path("/") == "/"
        assert normalize_upload_folder_path("shows/Season 1/") == "/shows/Season 1"
        assert normalize_upload_folder_path("\\movies\\4K\\") == "/movies/4K"

        for bad in ("../etc", "/movies/../secret", "/.hidden", "/a/.mkvforge.tmp", "/bad\x00dir"):
            with pytest.raises(MediaUploadValidationError):
                normalize_upload_folder_path(bad)

    def test_validate_session_id(self) -> None:
        assert validate_session_id("0123456789abcdef0123456789abcdef") == "0123456789abcdef0123456789abcdef"
        for bad in ("", "short", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz", "../etc"):
            with pytest.raises(MediaUploadValidationError):
                validate_session_id(bad)

    def test_compute_unique_upload_filename(self, tmp_path: Path) -> None:
        assert compute_unique_upload_filename(tmp_path, "clip.mkv") == "clip.mkv"
        (tmp_path / "clip.mkv").write_bytes(b"a")
        assert compute_unique_upload_filename(tmp_path, "clip.mkv") == "clip (2).mkv"
        (tmp_path / "clip (2).mkv").write_bytes(b"b")
        assert compute_unique_upload_filename(tmp_path, "clip.mkv") == "clip (3).mkv"
        # Incrementing an already-numbered filename avoids "clip (2) (2).mkv"
        assert compute_unique_upload_filename(tmp_path, "clip (2).mkv") == "clip (3).mkv"


class TestMediaUploadServiceNegativeAndEdgeCases:
    """Verify all 10 negative/crash safeguards at the service level."""

    async def test_multi_chunk_upload_zero_byte_and_nested_folder_creation(
        self, tmp_path: Path
    ) -> None:
        settings, _db, _repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)

        # 1. Multi-chunk arbitrary non-media file in nested folder (auto-created)
        payload = b"hello-world-" * 500
        init = await service.init_upload(
            folder_path="/docs/nested/sub",
            filename="notes.txt",
            total_size=len(payload),
            file_mtime=1700000123456,
            conflict_policy="auto_rename",
        )
        assert init.resumed is False
        assert init.bytes_received == 0

        mid = len(payload) // 2
        st1 = await service.append_chunk(
            init.session_id, offset=0, chunks=_chunk_iter(payload[:mid])
        )
        assert st1.bytes_received == mid

        st2 = await service.append_chunk(
            init.session_id, offset=mid, chunks=_chunk_iter(payload[mid:])
        )
        assert st2.bytes_received == len(payload)

        done = await service.complete_upload(init.session_id)
        assert done.is_media is False
        assert done.filepath == "docs/nested/sub/notes.txt"
        assert (settings.storage_dir / "docs/nested/sub/notes.txt").read_bytes() == payload
        # Same-directory temp file must be gone
        leftover = list((settings.storage_dir / "docs/nested/sub").glob("*.mkvforge.upload.tmp"))
        assert leftover == []

        # 2. Zero-byte file is valid (e.g. .nfo / placeholder)
        init_zero = await service.init_upload(
            folder_path="/docs",
            filename="empty.nfo",
            total_size=0,
            file_mtime=1700000123999,
        )
        done_zero = await service.complete_upload(init_zero.session_id)
        assert done_zero.size_bytes == 0
        assert (settings.storage_dir / "docs/empty.nfo").read_bytes() == b""

    async def test_strict_offset_mismatch_and_oversized_chunk_rejected(
        self, tmp_path: Path
    ) -> None:
        _settings, _db, _repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)
        init = await service.init_upload(
            folder_path="/inbox",
            filename="video.mkv",
            total_size=1024,
            file_mtime=1700000000000,
        )

        # Wrong offset returns 409 with expected_offset
        with pytest.raises(MediaUploadConflictError) as exc_info:
            await service.append_chunk(init.session_id, offset=512, chunks=_chunk_iter(b"abcd"))
        assert exc_info.value.extra.get("expected_offset") == 0

        # Declared content-length exceeding max chunk size -> 413
        with pytest.raises(MediaUploadTooLargeError):
            await service.append_chunk(
                init.session_id,
                offset=0,
                chunks=_chunk_iter(b"abcd"),
                content_length=AppConstants.MEDIA_UPLOAD_MAX_CHUNK_BYTES + 1,
            )

        # Exceeding declared total_size -> 413
        with pytest.raises(MediaUploadTooLargeError):
            await service.append_chunk(
                init.session_id,
                offset=0,
                chunks=_chunk_iter(b"x" * 2048),
            )

    async def test_mid_chunk_disconnect_truncates_cleanly_and_resumes_byte_exact(
        self, tmp_path: Path
    ) -> None:
        settings, _db, _repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)
        part1 = b"A" * 500
        part2 = b"B" * 500
        full = part1 + part2

        init = await service.init_upload(
            folder_path="/movies",
            filename="resume_test.bin",
            total_size=len(full),
            file_mtime=1700000555000,
        )
        await service.append_chunk(init.session_id, offset=0, chunks=_chunk_iter(part1))

        async def _broken_stream() -> AsyncIterator[bytes]:
            yield b"PARTIAL_GARBAGE"
            raise ConnectionResetError("Mobile socket died mid-chunk")

        with pytest.raises(ConnectionResetError):
            await service.append_chunk(init.session_id, offset=len(part1), chunks=_broken_stream())

        # Temp file MUST have been truncated back to committed offset 500 (no corrupt tail!)
        status = await service.get_upload_status(init.session_id)
        assert status.bytes_received == len(part1)
        temp_files = list((settings.storage_dir / "movies").glob("*.mkvforge.upload.tmp"))
        assert len(temp_files) == 1
        assert temp_files[0].stat().st_size == len(part1)

        # Re-init with same fingerprint (simulating mobile app reopen / browser restart) resumes!
        resumed = await service.init_upload(
            folder_path="/movies",
            filename="resume_test.bin",
            total_size=len(full),
            file_mtime=1700000555000,
        )
        assert resumed.resumed is True
        assert resumed.session_id == init.session_id
        assert resumed.bytes_received == len(part1)

        # Finish remaining bytes and verify exact byte integrity
        await service.append_chunk(resumed.session_id, offset=len(part1), chunks=_chunk_iter(part2))
        await service.complete_upload(resumed.session_id)
        assert (settings.storage_dir / "movies/resume_test.bin").read_bytes() == full

    async def test_changed_file_mtime_starts_fresh_session_instead_of_corrupt_resume(
        self, tmp_path: Path
    ) -> None:
        _settings, _db, _repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)
        s1 = await service.init_upload(
            folder_path="/movies",
            filename="edited.mkv",
            total_size=100,
            file_mtime=1700000001000,
        )
        await service.append_chunk(s1.session_id, offset=0, chunks=_chunk_iter(b"x" * 50))

        # Same name & size, DIFFERENT mtime -> MUST NOT resume stale bytes!
        s2 = await service.init_upload(
            folder_path="/movies",
            filename="edited.mkv",
            total_size=100,
            file_mtime=1700000009999,
        )
        assert s2.resumed is False
        assert s2.session_id != s1.session_id
        assert s2.bytes_received == 0

    async def test_conflict_policies_and_active_job_overwrite_lock(
        self, tmp_path: Path
    ) -> None:
        settings, _db, _repo, _media, job_repo, _st, _scanner, _inbox, service = _build_stack(tmp_path)
        target = settings.storage_dir / "movies" / "existing.mkv"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"ORIGINAL")

        # 1. skip -> returns already_exists=True immediately at init (zero bytes uploaded)
        skip_init = await service.init_upload(
            folder_path="/movies",
            filename="existing.mkv",
            total_size=4,
            file_mtime=1,
            conflict_policy="skip",
        )
        assert skip_init.already_exists is True
        assert skip_init.session_id is None

        # 2. auto_rename -> saves as "existing (2).mkv" without touching original
        s_auto = await service.init_upload(
            folder_path="/movies",
            filename="existing.mkv",
            total_size=3,
            file_mtime=2,
            conflict_policy="auto_rename",
        )
        assert s_auto.session_id is not None
        await service.append_chunk(s_auto.session_id, offset=0, chunks=_chunk_iter(b"NEW"))
        res_auto = await service.complete_upload(s_auto.session_id)
        assert res_auto.filename == "existing (2).mkv"
        assert res_auto.renamed is True
        assert target.read_bytes() == b"ORIGINAL"
        assert (settings.storage_dir / "movies/existing (2).mkv").read_bytes() == b"NEW"

        # 3. overwrite blocked (409) if file has an active queued/running job!
        job_repo.create_job(
            job_id="job-active-lock-1",
            filepath="movies/existing.mkv",
            config_json="{}",
        )
        with pytest.raises(MediaUploadConflictError, match="is active on it"):
            await service.init_upload(
                folder_path="/movies",
                filename="existing.mkv",
                total_size=4,
                file_mtime=3,
                conflict_policy="overwrite",
            )

    async def test_disk_full_preflight_mid_transfer_enospc_and_readonly_storage(
        self, tmp_path: Path
    ) -> None:
        settings, _db, upload_repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)

        # 1. Preflight disk full -> 507 before creating session
        low_disk = shutil._ntuple_diskusage(total=10**9, used=10**9 - 1024, free=1024)
        with patch("app.services.media_upload_service.shutil.disk_usage", return_value=low_disk):
            with pytest.raises(MediaUploadInsufficientStorageError):
                await service.init_upload(
                    folder_path="/movies",
                    filename="huge.mkv",
                    total_size=50_000_000,
                    file_mtime=1,
                )

        # 2. Read-only mount (PermissionError / EROFS) -> 403
        with patch.object(Path, "mkdir", side_effect=OSError(errno.EROFS, "Read-only file system")):
            with pytest.raises(MediaUploadPermissionError):
                await service.init_upload(
                    folder_path="/readonly",
                    filename="clip.mkv",
                    total_size=10,
                    file_mtime=1,
                )

        # 3. Mid-transfer ENOSPC immediately unlinks .tmp AND deletes session so disk recovers!
        init = await service.init_upload(
            folder_path="/movies",
            filename="enospc.bin",
            total_size=100,
            file_mtime=1,
        )
        sess = upload_repo.get_by_id(init.session_id)
        assert sess is not None
        temp_path = settings.storage_dir / str(sess["temp_rel_path"])
        assert temp_path.exists()

        class _EnospcHandle:
            def seek(self, _pos: int) -> int:
                return 0

            def truncate(self, _pos: int) -> int:
                return 0

            def write(self, _data: bytes) -> int:
                raise OSError(errno.ENOSPC, "No space left on device")

            def flush(self) -> None:
                pass

            def close(self) -> None:
                pass

        orig_open = Path.open

        def _fake_open(self_path: Path, mode: str = "r", *args, **kwargs):
            if self_path.resolve() == temp_path.resolve() and mode == "r+b":
                return _EnospcHandle()
            return orig_open(self_path, mode, *args, **kwargs)

        with patch.object(Path, "open", _fake_open):
            with pytest.raises(MediaUploadInsufficientStorageError):
                await service.append_chunk(init.session_id, offset=0, chunks=_chunk_iter(b"1234"))

        assert not temp_path.exists()
        assert upload_repo.get_by_id(init.session_id) is None

    async def test_orphan_gc_and_maintenance_protects_active_upload_temps(
        self, tmp_path: Path
    ) -> None:
        settings, db, upload_repo, media_repo, job_repo, state_repo, _sc, _inb, service = _build_stack(tmp_path)

        # Create 1 active upload session and 1 expired (>24h) session + 1 untracked stray .upload.tmp
        active = await service.init_upload(
            folder_path="/movies",
            filename="active.mkv",
            total_size=200,
            file_mtime=1000,
        )
        await service.append_chunk(active.session_id, offset=0, chunks=_chunk_iter(b"X" * 64))
        active_sess = upload_repo.get_by_id(active.session_id)
        assert active_sess is not None
        active_tmp = settings.storage_dir / str(active_sess["temp_rel_path"])

        expired = await service.init_upload(
            folder_path="/movies",
            filename="stale.mkv",
            total_size=200,
            file_mtime=2000,
        )
        expired_sess = upload_repo.get_by_id(expired.session_id)
        assert expired_sess is not None
        expired_tmp = settings.storage_dir / str(expired_sess["temp_rel_path"])
        old_iso = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
        with db.connect() as conn:
            conn.execute(
                "UPDATE media_upload_sessions SET updated_at = ? WHERE session_id = ?",
                (old_iso, expired.session_id),
            )

        stray_tmp = settings.storage_dir / "movies" / "ghost.00000000000000000000000000000000.mkvforge.upload.tmp"
        stray_tmp.write_bytes(b"stray-bytes")
        old_ts = time.time() - 7200
        os.utime(stray_tmp, (old_ts, old_ts))

        # MaintenanceService._find_stray_temp_files MUST skip the active tracked upload temp file!
        scanner = LibraryScanner(settings, media_repo, state_repo)
        broker = LibraryEventBroker(coalesce_sec=0.01)
        user_settings_service = UserSettingsService(
            state_repo=state_repo,
            auth_repo=AuthRepository(db),
        )
        maint = MaintenanceService(
            settings=settings,
            db=db,
            state_repo=state_repo,
            media_repo=media_repo,
            job_repo=job_repo,
            scanner=scanner,
            library_broker=broker,
            user_settings_service=user_settings_service,
            media_upload_repo=upload_repo,
            media_upload_service=service,
        )
        strays = maint._find_stray_temp_files()
        stray_paths = {p.resolve() for p, _sz in strays}
        assert active_tmp.resolve() not in stray_paths
        assert stray_tmp.resolve() in stray_paths

        # Ensure an allocated session lock for the expired session is also evicted on GC
        service._lock_for(expired.session_id)
        assert expired.session_id in service._session_locks

        # Running cleanup_stale_uploads_sync removes expired DB session, lock, & stray temp, keeps active!
        cleaned_count = service.cleanup_stale_uploads_sync()
        assert cleaned_count >= 2
        assert active_tmp.exists()
        assert upload_repo.get_by_id(active.session_id) is not None
        assert not expired_tmp.exists()
        assert upload_repo.get_by_id(expired.session_id) is None
        assert expired.session_id not in service._session_locks
        assert not stray_tmp.exists()

    async def test_user_ownership_isolation_on_session_access(self, tmp_path: Path) -> None:
        _settings, _db, _repo, _media, _jobs, _st, _scanner, _inbox, service = _build_stack(tmp_path)
        s = await service.init_upload(
            folder_path="/movies",
            filename="private.mkv",
            total_size=10,
            file_mtime=1,
            created_by_user_id=10,
        )
        # Another user cannot inspect, chunk, complete, or cancel user 10's session
        with pytest.raises(MediaUploadPermissionError):
            await service.get_upload_status(s.session_id, user_id=20)
        with pytest.raises(MediaUploadPermissionError):
            await service.append_chunk(s.session_id, offset=0, chunks=_chunk_iter(b"1234"), user_id=20)
        with pytest.raises(MediaUploadPermissionError):
            await service.cancel_upload(s.session_id, user_id=20)
        # Non-existent session raises 404
        with pytest.raises(MediaUploadNotFoundError):
            await service.get_upload_status("a" * 32, user_id=10)

    async def test_active_heartbeat_detection_and_locked_session_never_truncated_by_list_pending(
        self, tmp_path: Path
    ) -> None:
        settings, db, upload_repo, _media, _jobs, _st, _sc, _inb, service = _build_stack(tmp_path)

        # 1. Pure helper boundary checks
        now = datetime(2026, 12, 3, 4, 0, 0, tzinfo=timezone.utc)
        assert is_upload_session_active((now - timedelta(seconds=10)).isoformat(), is_locked=False, now_utc=now) is True
        assert is_upload_session_active((now - timedelta(seconds=30)).isoformat(), is_locked=False, now_utc=now) is True
        assert is_upload_session_active((now - timedelta(seconds=31)).isoformat(), is_locked=False, now_utc=now) is False
        assert is_upload_session_active((now - timedelta(hours=5)).isoformat(), is_locked=True, now_utc=now) is True
        assert is_upload_session_active("not-a-timestamp", is_locked=False, now_utc=now) is False
        assert is_upload_session_active("", is_locked=False, now_utc=now) is False

        # 2. Active locked session whose disk file is mid-chunk ahead of SQLite MUST NOT be truncated!
        live = await service.init_upload(
            folder_path="/downloads",
            filename="live_from_safari.mkv",
            total_size=1000,
            file_mtime=5000,
        )
        live_sess = upload_repo.get_by_id(live.session_id)
        assert live_sess is not None
        live_tmp = settings.storage_dir / str(live_sess["temp_rel_path"])

        idle = await service.init_upload(
            folder_path="/downloads",
            filename="interrupted.mkv",
            total_size=1000,
            file_mtime=6000,
        )
        stale_iso = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
        with db.connect() as conn:
            conn.execute(
                "UPDATE media_upload_sessions SET updated_at = ? WHERE session_id = ?",
                (stale_iso, idle.session_id),
            )

        # Hold lock to simulate mid-chunk streaming write of 400 bytes while SQLite still says 0
        async with service._lock_for(live.session_id):
            live_tmp.write_bytes(b"B" * 400)
            pending = await service.list_pending_uploads()

        by_id = {item.session_id: item for item in pending}
        assert by_id[live.session_id].is_active is True
        assert by_id[live.session_id].bytes_received == 400
        # Crucially: on-disk live bytes were NOT truncated back to 0!
        assert live_tmp.stat().st_size == 400
        assert by_id[idle.session_id].is_active is False


class TestUploadControllerJsVm:
    """Node VM tests verifying frontend upload_controller.js pure helpers & queue resilience."""

    def test_upload_controller_helpers_and_resilience_in_node_vm(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const storage = new Map();
const sandbox = {{
  console,
  setTimeout,
  clearTimeout,
  Date,
  Math,
  Number,
  String,
  Array,
  Object,
  Set,
  Map,
  Promise,
  Error,
  localStorage: {{
    getItem: (k) => (storage.has(k) ? storage.get(k) : null),
    setItem: (k, v) => storage.set(k, String(v)),
  }},
}};
sandbox.window = sandbox;
sandbox.globalThis = sandbox;
vm.createContext(sandbox);

vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(FORMATTERS_JS))}, "utf8"), sandbox);

// Mock Api for queue resilience tests
const apiCalls = [];
let failChunkMode = null;
let serverOffset = 0;
sandbox.MKVForgeApi = {{
  async getPendingMediaUploads() {{ return {{ sessions: [] }}; }},
  async initMediaUpload(payload) {{
    apiCalls.push({{ fn: "init", payload }});
    serverOffset = 0;
    return {{
      session_id: "0123456789abcdef0123456789abcdef",
      bytes_received: 0,
      chunk_size: 4,
      resumed: false,
      target_filename: payload.filename,
    }};
  }},
  async getMediaUploadStatus(sid) {{
    apiCalls.push({{ fn: "status", sid }});
    return {{ session_id: sid, bytes_received: serverOffset, total_size: 8, status: "uploading" }};
  }},
  async uploadMediaChunk(sid, offset, body, opts) {{
    const sz = body && typeof body.byteLength === "number" ? body.byteLength : (body ? body.size : 0);
    apiCalls.push({{ fn: "chunk", sid, offset, size: sz }});
    if (failChunkMode === "409") {{
      failChunkMode = null;
      const err = new Error("offset mismatch");
      err.status = 409;
      err.payload = {{ expected_offset: serverOffset }};
      throw err;
    }}
    if (failChunkMode === "401") {{
      failChunkMode = null;
      const err = new Error("unauthorized");
      err.status = 401;
      throw err;
    }}
    serverOffset = offset + sz;
    if (opts && opts.onProgress) opts.onProgress(sz, sz);
    return {{ session_id: sid, bytes_received: serverOffset, total_size: 8, status: "uploading" }};
  }},
  async completeMediaUpload(sid) {{
    apiCalls.push({{ fn: "complete", sid }});
    return {{
      rel_filepath: "movies/demo.mkv",
      folder_path: "/movies",
      filename: "demo.mkv",
      size_bytes: 8,
      is_media: true,
      renamed_from: null,
    }};
  }},
  async cancelMediaUpload(sid) {{
    apiCalls.push({{ fn: "cancel", sid }});
    return {{ deleted: true }};
  }},
}};

vm.runInContext(fs.readFileSync({json.dumps(str(UPLOAD_CTRL_JS))}, "utf8"), sandbox);
const U = sandbox.MKVForgeUploadController;

// 1. Pure helpers
assert.strictEqual(U.shouldIgnoreDroppedFilename(".DS_Store"), true);
assert.strictEqual(U.shouldIgnoreDroppedFilename("._foo.mkv"), true);
assert.strictEqual(U.shouldIgnoreDroppedFilename("Thumbs.db"), true);
assert.strictEqual(U.shouldIgnoreDroppedFilename("clip.mkvforge.upload.tmp"), true);
assert.strictEqual(U.shouldIgnoreDroppedFilename("movie.mkv"), false);
assert.strictEqual(U.shouldIgnoreDroppedFilename("notes.txt"), false);

assert.strictEqual(U.joinUploadFolder("/", "Show/Season 1"), "/Show/Season 1");
assert.strictEqual(U.joinUploadFolder("/movies", "../escape/sub"), "/movies/escape/sub");
assert.strictEqual(U.joinUploadFolder("/movies", ""), "/movies");

const extracted = U.extractInputFiles([
  {{ name: "ep1.mkv", webkitRelativePath: "Show/Season 1/ep1.mkv" }},
  {{ name: ".DS_Store", webkitRelativePath: "Show/Season 1/.DS_Store" }},
]);
assert.strictEqual(extracted.length, 1);
assert.strictEqual(extracted[0].relativeFolder, "Show/Season 1");

// 2. Configurable concurrency (default 6, no 250MB cap) & chunk size (8/16/32 MiB)
assert.strictEqual(U.resolveMaxParallelUploads(null), 6);
assert.strictEqual(U.resolveMaxParallelUploads({{ upload_max_concurrent: 8 }}), 8);
assert.strictEqual(U.resolveMaxParallelUploads({{ upload_max_concurrent: 4 }}), 4);
assert.strictEqual(U.resolveMaxParallelUploads({{ upload_max_concurrent: 99 }}), 6);
assert.strictEqual(U.resolveUploadChunkSizeBytes(null), 16 * 1024 * 1024);
assert.strictEqual(U.resolveUploadChunkSizeBytes({{ upload_chunk_size_mb: 8 }}), 8 * 1024 * 1024);
assert.strictEqual(U.resolveUploadChunkSizeBytes({{ upload_chunk_size_mb: 32 }}), 32 * 1024 * 1024);
assert.strictEqual(U.resolveUploadChunkSizeBytes({{ upload_chunk_size_mb: 64 }}), 16 * 1024 * 1024);

// 3. Conflict policy persistence
assert.strictEqual(U.loadConflictPolicyPreference(), "auto_rename");
U.saveConflictPolicyPreference("skip");
assert.strictEqual(U.loadConflictPolicyPreference(), "skip");
U.saveConflictPolicyPreference("bogus");
assert.strictEqual(U.loadConflictPolicyPreference(), "skip");

// 4. ETA formatting & progress summary
assert.strictEqual(U.formatEtaCompact(45), "45s");
assert.strictEqual(U.formatEtaCompact(125), "2m 5s");
assert.strictEqual(U.formatEtaCompact(3665), "1h 01m");
const summary = U.computeUploadProgressSummary([
  {{ status: "done", totalSize: 100, bytesUploaded: 100, speedBps: 0 }},
  {{ status: "uploading", totalSize: 100, bytesUploaded: 50, speedBps: 25 }},
]);
assert.strictEqual(summary.percent, 75);
assert.strictEqual(summary.etaSec, 2);

// 5. Async queue test: multi-chunk + 409 offset resync + completion
(async () => {{
  const fakeFile = {{
    name: "demo.mkv",
    size: 8,
    lastModified: 1700000000000,
    slice: (start, end) => ({{
      size: Math.max(0, end - start),
      arrayBuffer: async () => new ArrayBuffer(Math.max(0, end - start)),
    }}),
  }};
  const toasts = [];
  let refreshed = 0;
  const vmObj = Object.assign(
    {{
      route: "library",
      uploadDrawerOpen: false,
      uploadDragActive: false,
      uploadDropFolder: null,
      isDirView: true,
      currentDir: "/movies",
      isLoginRequired: false,
      uploadState: {{
        items: [],
        pendingSessions: [],
        conflictPolicy: "auto_rename",
        targetFolder: "/movies",
        pendingResumeTarget: null,
      }},
      _syncBodyScrollLock() {{}},
      _scheduleMobileNavSync() {{}},
      showToast(msg, type) {{ toasts.push({{ msg, type }}); }},
      loadLibrary() {{ refreshed += 1; }},
    }},
    U.createMethods()
  );

  failChunkMode = "409";
  vmObj.enqueueMediaUploads([{{ file: fakeFile, relativeFolder: "" }}], "/movies");

  for (let i = 0; i < 40; i += 1) {{
    if (vmObj.uploadState.items[0].status === "done") break;
    await new Promise((r) => setTimeout(r, 15));
  }}
  assert.strictEqual(vmObj.uploadState.items[0].status, "done");
  assert.strictEqual(vmObj.uploadState.items[0].percent, 100);
  assert.strictEqual(refreshed >= 1, true);

  // 6. 401 pauses without discarding server session
  failChunkMode = "401";
  const fakeFile2 = {{
    name: "auth_test.mkv",
    size: 8,
    lastModified: 1700000000001,
    slice: (start, end) => ({{ size: Math.max(0, end - start) }}),
  }};
  vmObj.enqueueMediaUploads([{{ file: fakeFile2, relativeFolder: "" }}], "/movies");
  for (let i = 0; i < 40; i += 1) {{
    if (vmObj.uploadState.items[0].status === "paused") break;
    await new Promise((r) => setTimeout(r, 15));
  }}
  assert.strictEqual(vmObj.uploadState.items[0].status, "paused");
  assert.strictEqual(Boolean(vmObj.uploadState.items[0].sessionId), true);
  assert.strictEqual(apiCalls.some((c) => c.fn === "cancel"), false);

  // 7. Offline auto-pause & online auto-resume
  vmObj.uploadState.items[0].status = "uploading";
  vmObj.handleUploadNetworkOffline();
  assert.strictEqual(vmObj.uploadState.items[0].status, "paused_offline");
  vmObj.handleUploadNetworkOnline();
  assert.notStrictEqual(vmObj.uploadState.items[0].status, "paused_offline");

  // 8. Auto-open drawer toggle + plain HTTP warning helper
  vmObj.uploadDrawerOpen = false;
  vmObj.userSettings = {{ upload_max_concurrent: 6, upload_auto_open_drawer: false, upload_keep_screen_awake: false }};
  sandbox.location = {{ protocol: "http:" }};
  assert.strictEqual(vmObj.isPlainHttpUploadWarningVisible(), true);
  vmObj.userSettings.upload_max_concurrent = 4;
  assert.strictEqual(vmObj.isPlainHttpUploadWarningVisible(), false);
  sandbox.location = {{ protocol: "https:" }};
  vmObj.userSettings.upload_max_concurrent = 8;
  assert.strictEqual(vmObj.isPlainHttpUploadWarningVisible(), false);
  vmObj.enqueueMediaUploads([{{ file: fakeFile, relativeFolder: "" }}], "/movies");
  assert.strictEqual(vmObj.uploadDrawerOpen, false);

  console.log("UPLOAD_VM_OK");
}})().catch((err) => {{
  console.error(err);
  process.exit(1);
}});
"""
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Node VM test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        assert "UPLOAD_VM_OK" in proc.stdout

    def test_api_upload_media_chunk_uses_fetch_on_safari(self) -> None:
        api_js = REPO_ROOT / "app" / "static" / "js" / "api.js"
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

let fetchCalled = 0;
let xhrCalled = 0;
let lastAbortSignal = null;

class FakeAbortController {{
  constructor() {{ this.signal = {{ aborted: false }}; }}
  abort() {{ this.signal.aborted = true; }}
}}
class FakeXHR {{
  open() {{ xhrCalled += 1; }}
}}

const sandbox = {{
  console,
  setTimeout,
  clearTimeout,
  AbortController: FakeAbortController,
  XMLHttpRequest: FakeXHR,
  navigator: {{
    userAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15",
  }},
  fetch: async (url, opts) => {{
    fetchCalled += 1;
    lastAbortSignal = opts.signal;
    assert.strictEqual(opts.method, "POST");
    return {{
      ok: true,
      status: 200,
      text: async () => JSON.stringify({{ session_id: "s1", bytes_received: 16 }}),
    }};
  }},
}};
sandbox.window = sandbox;
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(api_js))}, "utf8"), sandbox);

(async () => {{
  let handle = null;
  let progressLoaded = 0;
  let arrayBufferMaterialized = false;
  const fakeBlob = {{
    size: 16,
    arrayBuffer: async () => {{
      arrayBufferMaterialized = true;
      return new ArrayBuffer(16);
    }},
  }};
  const res = await sandbox.MKVForgeApi.uploadMediaChunk(
    "s1",
    0,
    fakeBlob,
    {{
      onXhr: (h) => {{ handle = h; }},
      onProgress: (loaded) => {{ progressLoaded = loaded; }},
    }}
  );
  assert.strictEqual(fetchCalled, 1);
  assert.strictEqual(xhrCalled, 0);
  assert.strictEqual(arrayBufferMaterialized, true);
  assert.strictEqual(res.bytes_received, 16);
  assert.strictEqual(progressLoaded, 16);
  assert.strictEqual(typeof handle.abort, "function");
  assert.strictEqual(Boolean(lastAbortSignal), true);
  console.log("SAFARI_FETCH_OK");
}})().catch((err) => {{
  console.error(err);
  process.exit(1);
}});
"""
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Safari fetch VM test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        assert "SAFARI_FETCH_OK" in proc.stdout

    def test_production_hardening_webkit_ua_timeouts_413_and_retry_guards(self) -> None:
        api_js = REPO_ROOT / "app" / "static" / "js" / "api.js"
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

// --- Part A: api.js WebKit UA detection, scaled fetch timeouts, 413 guidance, XHR stall watchdog ---
let fakeTimers = [];
let nextTimerId = 1;
const mockSetTimeout = (fn, ms) => {{
  const id = nextTimerId++;
  fakeTimers.push({{ id, fn, ms, cleared: false }});
  return id;
}};
const mockClearTimeout = (id) => {{
  for (const t of fakeTimers) if (t.id === id) t.cleared = true;
}};

let lastXhr = null;
class FakeXHR {{
  constructor() {{
    this.upload = {{}};
    this.headers = {{}};
    this.aborted = false;
    lastXhr = this;
  }}
  open(method, url) {{ this.method = method; this.url = url; }}
  setRequestHeader(k, v) {{ this.headers[k] = v; }}
  abort() {{
    this.aborted = true;
    if (typeof this.onabort === "function") this.onabort();
  }}
  send(body) {{ this.sentBody = body; }}
}}

const sandbox = {{
  console,
  setTimeout: mockSetTimeout,
  clearTimeout: mockClearTimeout,
  XMLHttpRequest: FakeXHR,
  navigator: {{
    userAgent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
  }},
  fetch: async () => ({{ ok: false, status: 413, text: async () => "<html>413 Request Entity Too Large</html>" }}),
}};
sandbox.window = sandbox;
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(api_js))}, "utf8"), sandbox);
const Api = sandbox.MKVForgeApi;

// 1. All WebKit browsers (macOS Safari + ALL iOS browsers: Safari, CriOS, FxiOS, EdgiOS) use fetch()
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.2 Safari/605.1.15", true), true);
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) CriOS/130.0 Mobile/15E148 Safari/604.1", true), true);
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) FxiOS/130.0 Mobile/15E148 Safari/605.1.15", true), true);
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (iPad; CPU OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) EdgiOS/130.0 Mobile/15E148 Safari/605.1.15", true), true);
// Desktop & Android Chromium/Firefox use XHR
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36", true), false);
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Mobile Safari/537.36", true), false);
assert.strictEqual(Api.shouldUseFetchForMediaUpload("Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:131.0) Gecko/20100101 Firefox/131.0", true), false);

// 2. Chunk-scaled fetch timeout (5 min for 8 MiB, ~8.7 min for 16 MiB, 15 min cap for 32 MiB)
assert.strictEqual(Api.computeMediaChunkFetchTimeoutMs(8 * 1024 * 1024), 300000);
assert.strictEqual(Api.computeMediaChunkFetchTimeoutMs(16 * 1024 * 1024) > 500000, true);
assert.strictEqual(Api.computeMediaChunkFetchTimeoutMs(32 * 1024 * 1024), 900000);

(async () => {{
  // 3. XHR stall watchdog resets on progress and aborts with transient 408 when truly stalled
  fakeTimers = [];
  const pStall = Api.uploadMediaChunk("s1", 0, {{ size: 1024 }});
  assert.strictEqual(fakeTimers.length, 1);
  assert.strictEqual(fakeTimers[0].ms, 60000);
  // Progress advances -> previous timer cleared, new timer armed
  lastXhr.upload.onprogress({{ loaded: 512, total: 1024 }});
  assert.strictEqual(fakeTimers[0].cleared, true);
  assert.strictEqual(fakeTimers.length, 2);
  // Now trigger stall timer -> rejects with transient 408
  fakeTimers[1].fn();
  let stallErr = null;
  try {{ await pStall; }} catch (e) {{ stallErr = e; }}
  assert.strictEqual(stallErr.status, 408);
  assert.strictEqual(stallErr.transient, true);

  // 4. HTTP 413 without JSON detail gives actionable Chunk Size / reverse proxy guidance
  fakeTimers = [];
  const p413 = Api.uploadMediaChunk("s1", 0, {{ size: 1024 }});
  lastXhr.status = 413;
  lastXhr.responseText = "<html>413 Request Entity Too Large</html>";
  lastXhr.onload();
  let err413 = null;
  try {{ await p413; }} catch (e) {{ err413 = e; }}
  assert.strictEqual(err413.status, 413);
  assert.strictEqual(err413.message.includes("Chunk Size"), true);
  assert.strictEqual(err413.message.includes("client_max_body_size"), true);

  // --- Part B: upload_controller.js zero-copy Blob, bounded 409 cap, /init & /complete retry, 404 expired re-init ---
  const ctrlBox = {{
    console,
    setTimeout: (fn) => setImmediate(fn),
    clearTimeout: () => {{}},
    Date, Math, Number, String, Array, Object, Set, Map, Promise, Error,
    localStorage: {{ getItem: () => null, setItem: () => {{}} }},
  }};
  ctrlBox.window = ctrlBox;
  ctrlBox.globalThis = ctrlBox;
  vm.createContext(ctrlBox);
  vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), ctrlBox);
  vm.runInContext(fs.readFileSync({json.dumps(str(FORMATTERS_JS))}, "utf8"), ctrlBox);

  let initAttempts = 0;
  let completeAttempts = 0;
  let chunkMode = "ok";
  let chunk409Hits = 0;
  let status404Once = true;

  ctrlBox.MKVForgeApi = {{
    async getPendingMediaUploads() {{ return {{ sessions: [] }}; }},
    async initMediaUpload(p) {{
      initAttempts += 1;
      if (initAttempts === 1) {{
        const e = new Error("503"); e.status = 503; throw e;
      }}
      return {{ session_id: "sess-fresh", bytes_received: 0, chunk_size: 4, resumed: false }};
    }},
    async getMediaUploadStatus(sid) {{
      if (status404Once && sid === "sess-expired") {{
        status404Once = false;
        const e = new Error("not found"); e.status = 404; throw e;
      }}
      return {{ session_id: sid, bytes_received: 0, total_size: 8 }};
    }},
    async uploadMediaChunk(sid, offset, body) {{
      if (chunkMode === "loop409") {{
        chunk409Hits += 1;
        const e = new Error("mismatch"); e.status = 409; e.payload = {{ expected_offset: 0 }}; throw e;
      }}
      return {{ session_id: sid, bytes_received: offset + body.size }};
    }},
    async completeMediaUpload(sid) {{
      completeAttempts += 1;
      if (completeAttempts === 1) {{
        const e = new Error("502"); e.status = 502; throw e;
      }}
      return {{ filepath: "movies/a.mkv", is_media: true, renamed: false }};
    }},
    async cancelMediaUpload() {{ return {{ deleted: true }}; }},
  }};
  vm.runInContext(fs.readFileSync({json.dumps(str(UPLOAD_CTRL_JS))}, "utf8"), ctrlBox);

  let arrayBufferCalled = false;
  const zeroCopyFile = {{
    name: "a.mkv",
    size: 8,
    lastModified: 1000,
    slice: (s, e) => ({{
      size: Math.max(0, e - s),
      arrayBuffer: async () => {{ arrayBufferCalled = true; return new ArrayBuffer(e - s); }},
    }}),
  }};

  const appVm = Object.assign({{
    route: "library",
    uploadDrawerOpen: false,
    userSettings: {{ upload_max_concurrent: 6, upload_chunk_size_mb: 16, upload_auto_open_drawer: true, upload_keep_screen_awake: false }},
    uploadState: {{ items: [], pendingSessions: [], conflictPolicy: "auto_rename", targetFolder: "/movies", pendingResumeTarget: null }},
    _syncBodyScrollLock() {{}},
    _scheduleMobileNavSync() {{}},
    showToast() {{}},
    loadLibrary() {{}},
  }}, ctrlBox.MKVForgeUploadController.createMethods());

  // 5. Expired paused session (404) -> transparently re-inits, retries 503 on /init & 502 on /complete, zero ArrayBuffer copy
  appVm.uploadState.items = [{{
    localId: "up-exp",
    file: zeroCopyFile,
    filename: "a.mkv",
    folderPath: "/movies",
    totalSize: 8,
    fileMtime: 1000,
    bytesUploaded: 4,
    percent: 50,
    speedBps: 0,
    status: "queued",
    error: null,
    conflictPolicy: "auto_rename",
    sessionId: "sess-expired",
    resumed: false,
    renamedTo: null,
    isMedia: false,
    retries: 0,
    _xhr: null,
  }}];
  await appVm._runSingleUploadItem(appVm.uploadState.items[0]);
  assert.strictEqual(appVm.uploadState.items[0].status, "done");
  assert.strictEqual(initAttempts, 2);
  assert.strictEqual(completeAttempts, 2);
  assert.strictEqual(arrayBufferCalled, false);

  // 6. Bounded 409 offset resync cap stops infinite loop after MAX_CONSECUTIVE_OFFSET_RESYNCS (5)
  chunkMode = "loop409";
  appVm.uploadState.items = [{{
    localId: "up-409",
    file: zeroCopyFile,
    filename: "b.mkv",
    folderPath: "/movies",
    totalSize: 8,
    fileMtime: 1001,
    bytesUploaded: 0,
    percent: 0,
    speedBps: 0,
    status: "queued",
    error: null,
    conflictPolicy: "auto_rename",
    sessionId: "sess-fresh",
    resumed: false,
    renamedTo: null,
    isMedia: false,
    retries: 0,
    _xhr: null,
  }}];
  await appVm._runSingleUploadItem(appVm.uploadState.items[0]);
  assert.strictEqual(appVm.uploadState.items[0].status, "error");
  assert.strictEqual(chunk409Hits, 6); // 5 resyncs + 6th triggers failure

  // 7. Remote active vs interrupted partitioning + discard guard on active other-device sessions
  const part = ctrlBox.MKVForgeUploadController.partitionRemoteUploadSessions([
    {{ session_id: "rem-1", is_active: true, total_size: 200, bytes_received: 100 }},
    {{ session_id: "int-1", is_active: false, total_size: 200, bytes_received: 50 }},
    null,
  ]);
  assert.strictEqual(part.activeRemote.length, 1);
  assert.strictEqual(part.activeRemote[0].session_id, "rem-1");
  assert.strictEqual(part.interrupted.length, 1);
  assert.strictEqual(part.interrupted[0].session_id, "int-1");
  const remSum = ctrlBox.MKVForgeUploadController.computeRemoteActiveSummary(part.activeRemote);
  assert.strictEqual(remSum.count, 1);
  assert.strictEqual(remSum.percent, 50);

  let cancelCalls = 0;
  ctrlBox.MKVForgeApi.cancelMediaUpload = async () => {{ cancelCalls += 1; return {{ deleted: true }}; }};
  appVm.uploadState.pendingSessions = [
    {{ session_id: "rem-1", is_active: true, total_size: 200, bytes_received: 100 }},
    {{ session_id: "int-1", is_active: false, total_size: 200, bytes_received: 50 }},
  ];
  // Active remote session MUST be protected from discard!
  await appVm.discardPendingMediaUpload("rem-1");
  assert.strictEqual(cancelCalls, 0);
  assert.strictEqual(appVm.remoteActiveUploads().length, 1);
  // Interrupted session CAN be discarded normally
  await appVm.discardPendingMediaUpload("int-1");
  assert.strictEqual(cancelCalls, 1);
  assert.strictEqual(appVm.interruptedUploads().length, 0);

  console.log("HARDENING_ALL_OK");
}})().catch((err) => {{
  console.error(err);
  process.exit(1);
}});
"""
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=False)
        assert proc.returncode == 0, f"Hardening VM test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        assert "HARDENING_ALL_OK" in proc.stdout
