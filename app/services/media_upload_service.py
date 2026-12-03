"""Resumable, same-directory chunked single/multi-file Library upload service.

Architectural Guarantees:
- Writes directly to `{target_dir}/{filename}.{session_id}.mkvforge.upload.tmp` on the
  target `/storage` filesystem (zero `/tmp` double-write, instant `<1 ms` atomic `os.replace()`).
- `.mkvforge.upload.tmp` contains `.mkvforge.`, so `LibraryWatcher`, `LibraryScanner`, and
  `InboxRuleService` ignore in-flight uploads until atomic commit.
- SQLite-backed `media_upload_sessions` survive browser closes, mobile OS kills, and Docker
  restarts; matching `(folder, filename, total_size, file_mtime, user_id)` resumes byte-exact.
- Non-blocking `complete_upload()` inserts MKV Forge's `'scanning'` placeholder immediately
  and runs `probe_single_file()` + `inbox_service.schedule_file_evaluation()` in a tracked
  background task so 60+ GB files never stall at 100% or time out behind reverse proxies.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import errno
import logging
import os
from pathlib import Path
import re
import shutil
from typing import Any, AsyncIterator
import uuid

from app.config import AppConstants, Settings
from app.db.repositories import (
    JobRepository,
    MediaFileRepository,
    MediaUploadRepository,
)
from app.models.schemas import (
    MediaUploadCompleteResponse,
    MediaUploadInitResponse,
    MediaUploadPendingItem,
    MediaUploadStatusResponse,
)
from app.services.folder_sync import FolderReconcileCache
from app.services.library_events import LibraryEventBroker
from app.utils.paths import (
    PathSafetyError,
    extract_folder,
    is_mkvforge_staging_path,
    is_mkvforge_temp_file,
    is_supported_media_file,
    safe_resolve_path,
    to_relative_storage_path,
)

logger = logging.getLogger(__name__)

_SAFE_SESSION_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_COLLISION_NUM_RE = re.compile(r"\s*\((\d+)\)$")
_MAX_FILENAME_LEN: int = 255


class MediaUploadError(RuntimeError):
    """Base error for Library media upload operations."""

    status_code: int = AppConstants.HTTP_BAD_REQUEST

    def __init__(self, message: str, *, extra: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.extra: dict[str, Any] = extra or {}


class MediaUploadValidationError(MediaUploadError):
    status_code: int = AppConstants.HTTP_BAD_REQUEST


class MediaUploadPermissionError(MediaUploadError):
    status_code: int = AppConstants.HTTP_FORBIDDEN


class MediaUploadNotFoundError(MediaUploadError):
    status_code: int = AppConstants.HTTP_NOT_FOUND


class MediaUploadConflictError(MediaUploadError):
    status_code: int = AppConstants.HTTP_CONFLICT


class MediaUploadTooLargeError(MediaUploadError):
    status_code: int = AppConstants.HTTP_PAYLOAD_TOO_LARGE


class MediaUploadInsufficientStorageError(MediaUploadError):
    status_code: int = AppConstants.HTTP_INSUFFICIENT_STORAGE


def _translate_os_error(exc: OSError, action: str) -> MediaUploadError:
    """Map filesystem permission / read-only / ENOSPC OSErrors to accurate HTTP errors."""
    if exc.errno == errno.ENOSPC:
        return MediaUploadInsufficientStorageError(
            f"Not enough free space on storage volume to {action}"
        )
    if isinstance(exc, PermissionError) or exc.errno in (
        errno.EROFS,
        errno.EACCES,
        errno.EPERM,
    ):
        if exc.errno == errno.EROFS:
            return MediaUploadPermissionError(
                f"Permission denied: storage volume is read-only (cannot {action})"
            )
        return MediaUploadPermissionError(
            f"Permission denied: cannot {action} ({exc.strerror or exc})"
        )
    return MediaUploadValidationError(f"Filesystem error while trying to {action}: {exc}")


def validate_upload_filename(raw_name: str) -> str:
    """Validate a single uploaded filename (allows any extension, blocks traversal/hidden/temp)."""
    cleaned = str(raw_name or "").strip()
    if not cleaned:
        raise MediaUploadValidationError("Filename must not be empty")
    if len(cleaned) > _MAX_FILENAME_LEN:
        raise MediaUploadValidationError(
            f"Filename exceeds maximum length of {_MAX_FILENAME_LEN} characters"
        )
    if "/" in cleaned or "\\" in cleaned or "\x00" in cleaned:
        raise MediaUploadValidationError("Filename must not contain path separators or null bytes")
    if cleaned in (".", "..") or cleaned.startswith("."):
        raise MediaUploadValidationError(f"Hidden or relative filenames are not allowed: {raw_name!r}")
    if AppConstants.TEMP_MARKER in cleaned.lower():
        raise MediaUploadValidationError(
            f"Filename contains reserved MKV Forge temporary marker: {raw_name!r}"
        )
    return cleaned


def normalize_upload_folder_path(raw_folder: str | None) -> str:
    """Normalize & validate a destination display folder path inside `/storage` (allows `/`)."""
    raw = str(raw_folder or "/").strip().replace("\\", "/")
    if "\x00" in raw:
        raise MediaUploadValidationError("Folder path contains null byte")
    segments = [seg.strip() for seg in raw.split("/") if seg.strip()]
    for seg in segments:
        if seg in (".", "..") or seg.startswith("."):
            raise MediaUploadValidationError(f"Invalid folder segment: {seg!r}")
        if AppConstants.TEMP_MARKER in seg.lower() or is_mkvforge_staging_path(seg):
            raise MediaUploadValidationError(
                f"Reserved MKV Forge folder segment is not allowed: {seg!r}"
            )
    return "/" if not segments else "/" + "/".join(segments)


def validate_session_id(session_id: str) -> str:
    cleaned = str(session_id or "").strip().lower()
    if not _SAFE_SESSION_ID_RE.match(cleaned):
        raise MediaUploadValidationError(f"Invalid upload session ID: {session_id!r}")
    return cleaned


def compute_unique_upload_filename(target_dir: Path, filename: str) -> str:
    """Return a non-colliding filename inside `target_dir` using ` (2)`, ` (3)`, ..."""
    candidate = target_dir / filename
    if not candidate.exists():
        return filename

    p = Path(filename)
    stem = p.stem
    suffix = p.suffix
    match = _COLLISION_NUM_RE.search(stem)
    if match:
        base_stem = stem[: match.start()].strip() or "file"
        counter = int(match.group(1)) + 1
    else:
        base_stem = stem or "file"
        counter = 2

    for _ in range(AppConstants.MEDIA_UPLOAD_MAX_AUTO_RENAME_ATTEMPTS):
        cand_name = f"{base_stem} ({counter}){suffix}"
        if not (target_dir / cand_name).exists():
            return cand_name
        counter += 1

    raise MediaUploadConflictError(
        f"Unable to find an unused filename for {filename!r} in {target_dir.name}"
    )


def _safe_unlink(path: Path) -> None:
    try:
        if path.exists() or path.is_symlink():
            path.unlink()
    except OSError:
        pass


def _reconcile_temp_file_size_sync(temp_path: Path, db_bytes: int) -> int | None:
    """Reconcile on-disk `.tmp` size against SQLite `bytes_received`, truncating torn tails.

    Returns reconciled byte offset, or `None` if the temp file no longer exists on disk.
    """
    if not temp_path.is_file():
        return None
    try:
        disk_size = int(temp_path.stat().st_size)
    except OSError:
        return None
    safe_bytes = max(0, min(int(db_bytes), disk_size))
    if disk_size > safe_bytes:
        try:
            with temp_path.open("r+b") as handle:
                handle.truncate(safe_bytes)
        except OSError:
            pass
    return safe_bytes


def is_upload_session_active(
    updated_at_iso: str,
    *,
    is_locked: bool,
    now_utc: datetime | None = None,
    active_window_sec: int = AppConstants.MEDIA_UPLOAD_ACTIVE_HEARTBEAT_SEC,
) -> bool:
    """Return True if a session is actively streaming right now or updated within `active_window_sec`."""
    if is_locked:
        return True
    raw = str(updated_at_iso or "").strip()
    if not raw:
        return False
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            parsed = parsed.astimezone(timezone.utc)
    except ValueError:
        return False
    now = now_utc or datetime.now(timezone.utc)
    age_sec = (now - parsed).total_seconds()
    return age_sec <= max(0, int(active_window_sec))


class MediaUploadService:
    """Coordinates resumable chunked single/multi-file uploads directly into `STORAGE_DIR`."""

    def __init__(
        self,
        *,
        settings: Settings,
        upload_repo: MediaUploadRepository,
        media_repo: MediaFileRepository,
        job_repo: JobRepository,
        scanner: Any | None = None,
        folder_cache: FolderReconcileCache | None = None,
        library_broker: LibraryEventBroker | None = None,
        inbox_service: Any | None = None,
    ) -> None:
        self._settings = settings
        self._upload_repo = upload_repo
        self._media_repo = media_repo
        self._job_repo = job_repo
        self._scanner = scanner
        self._folder_cache = folder_cache
        self._library_broker = library_broker
        self._inbox_service = inbox_service

        self._session_locks: dict[str, asyncio.Lock] = {}
        self._commit_lock = asyncio.Lock()
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._stop_event = asyncio.Event()

    def _lock_for(self, session_id: str) -> asyncio.Lock:
        lock = self._session_locks.get(session_id)
        if lock is None:
            lock = asyncio.Lock()
            self._session_locks[session_id] = lock
        return lock

    async def shutdown(self) -> None:
        """Cancel pending background post-upload probe tasks cleanly on app shutdown."""
        self._stop_event.set()
        for task in list(self._bg_tasks):
            if not task.done():
                task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
            self._bg_tasks.clear()
        self._session_locks.clear()

    def _resolve_target_dir_sync(self, folder_path: str, *, create_missing: bool = False) -> Path:
        rel_dir = folder_path.strip().lstrip("/")
        try:
            target_dir = (
                self._settings.storage_dir.resolve(strict=False)
                if not rel_dir
                else safe_resolve_path(rel_dir, self._settings.storage_dir, allow_root=True)
            )
        except PathSafetyError as exc:
            raise MediaUploadValidationError(str(exc)) from exc

        if target_dir.exists() and not target_dir.is_dir():
            raise MediaUploadConflictError(f"Destination path is not a directory: {folder_path}")
        if create_missing and not target_dir.exists():
            try:
                target_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise _translate_os_error(exc, f"create folder {folder_path}") from exc
        return target_dir

    def _check_disk_space_sync(self, target_dir: Path, needed_bytes: int) -> None:
        if needed_bytes <= 0:
            return
        try:
            usage = shutil.disk_usage(target_dir)
        except OSError:
            return
        required = int(needed_bytes) + AppConstants.MEDIA_UPLOAD_FREE_SPACE_BUFFER_BYTES
        if int(usage.free) < required:
            raise MediaUploadInsufficientStorageError(
                f"Not enough free space on storage volume "
                f"({usage.free // (1024 * 1024)} MiB free, need {required // (1024 * 1024)} MiB)"
            )

    def _assert_session_owner(
        self, session: dict[str, Any], user_id: int | None
    ) -> None:
        owner_id = session.get("created_by_user_id")
        if owner_id is not None and user_id is not None and int(owner_id) != int(user_id):
            raise MediaUploadPermissionError(
                "Upload session belongs to another user"
            )

    async def init_upload(
        self,
        *,
        folder_path: str,
        filename: str,
        total_size: int,
        file_mtime: int = 0,
        conflict_policy: str = AppConstants.MEDIA_UPLOAD_CONFLICT_AUTO_RENAME,
        created_by_user_id: int | None = None,
    ) -> MediaUploadInitResponse:
        """Create or resume a chunked Library upload session inside `STORAGE_DIR`."""
        norm_folder = normalize_upload_folder_path(folder_path)
        clean_name = validate_upload_filename(filename)
        safe_total = int(total_size)
        if safe_total < 0:
            raise MediaUploadValidationError("total_size must be non-negative")
        safe_mtime = max(0, int(file_mtime))
        if conflict_policy not in AppConstants.MEDIA_UPLOAD_ALLOWED_CONFLICT_POLICIES:
            raise MediaUploadValidationError(f"Invalid conflict policy: {conflict_policy!r}")

        def _init_sync() -> MediaUploadInitResponse:
            target_dir = self._resolve_target_dir_sync(norm_folder, create_missing=True)
            final_path = target_dir / clean_name
            final_rel = to_relative_storage_path(final_path, self._settings.storage_dir)

            # Check upfront collision policy
            if final_path.exists():
                if conflict_policy == AppConstants.MEDIA_UPLOAD_CONFLICT_SKIP:
                    return MediaUploadInitResponse(
                        session_id=None,
                        folder_path=norm_folder,
                        filename=clean_name,
                        total_size=safe_total,
                        bytes_received=0,
                        conflict_policy=conflict_policy,  # type: ignore[arg-type]
                        resumed=False,
                        already_exists=True,
                        existing_filepath=final_rel,
                    )
                if conflict_policy == AppConstants.MEDIA_UPLOAD_CONFLICT_OVERWRITE:
                    active_job = self._job_repo.get_active_job_for_filepath(final_rel)
                    if active_job is not None:
                        raise MediaUploadConflictError(
                            f"Cannot overwrite {clean_name!r} while a job ({active_job['id']}) is active on it"
                        )

            # Cross-restart / mobile-kill resumable fingerprint match
            if safe_total > 0:
                existing = self._upload_repo.find_resumable(
                    folder_path=norm_folder,
                    filename=clean_name,
                    total_size=safe_total,
                    file_mtime=safe_mtime,
                    created_by_user_id=created_by_user_id,
                )
                if existing is not None:
                    try:
                        existing_temp = safe_resolve_path(
                            str(existing["temp_rel_path"]), self._settings.storage_dir
                        )
                    except PathSafetyError:
                        existing_temp = None

                    reconciled = (
                        _reconcile_temp_file_size_sync(
                            existing_temp, int(existing["bytes_received"])
                        )
                        if existing_temp is not None
                        else None
                    )
                    if reconciled is not None and reconciled < safe_total:
                        remaining = safe_total - reconciled
                        self._check_disk_space_sync(target_dir, remaining)
                        self._upload_repo.update_bytes_received(
                            str(existing["session_id"]),
                            reconciled,
                            conflict_policy=conflict_policy,
                        )
                        return MediaUploadInitResponse(
                            session_id=str(existing["session_id"]),
                            folder_path=norm_folder,
                            filename=clean_name,
                            total_size=safe_total,
                            bytes_received=reconciled,
                            conflict_policy=conflict_policy,  # type: ignore[arg-type]
                            resumed=reconciled > 0,
                            already_exists=False,
                        )
                    # Temp file missing or stale -> discard old row and start fresh
                    self._upload_repo.delete_session(str(existing["session_id"]))
                    if existing_temp is not None:
                        _safe_unlink(existing_temp)

            # Preflight disk space check before creating temp file
            self._check_disk_space_sync(target_dir, safe_total)

            session_id = uuid.uuid4().hex
            temp_name = f"{clean_name}.{session_id}{AppConstants.MEDIA_UPLOAD_TEMP_SUFFIX}"
            temp_path = target_dir / temp_name
            temp_rel = to_relative_storage_path(temp_path, self._settings.storage_dir)

            # Verify write permissions immediately (catches :ro mounts before chunk 1)
            try:
                with temp_path.open("wb"):
                    pass
            except OSError as exc:
                raise _translate_os_error(exc, f"upload {clean_name!r}") from exc

            self._upload_repo.create_session(
                session_id=session_id,
                folder_path=norm_folder,
                filename=clean_name,
                temp_rel_path=temp_rel,
                total_size=safe_total,
                file_mtime=safe_mtime,
                conflict_policy=conflict_policy,
                created_by_user_id=created_by_user_id,
            )
            return MediaUploadInitResponse(
                session_id=session_id,
                folder_path=norm_folder,
                filename=clean_name,
                total_size=safe_total,
                bytes_received=0,
                conflict_policy=conflict_policy,  # type: ignore[arg-type]
                resumed=False,
                already_exists=False,
            )

        return await asyncio.to_thread(_init_sync)

    async def list_pending_uploads(
        self, *, user_id: int | None = None
    ) -> list[MediaUploadPendingItem]:
        """Return active (other-device) & interrupted upload sessions safely without mutating live writes."""
        locked_sids = frozenset(
            sid for sid, lock in list(self._session_locks.items()) if lock.locked()
        )
        now_utc = datetime.now(timezone.utc)

        def _list_sync() -> list[MediaUploadPendingItem]:
            rows = self._upload_repo.list_pending(created_by_user_id=user_id)
            items: list[MediaUploadPendingItem] = []
            for row in rows:
                sid = str(row["session_id"])
                total_size = int(row["total_size"])
                db_bytes = int(row["bytes_received"])
                is_locked = sid in locked_sids
                updated_at_str = str(row["updated_at"])
                active_flag = is_upload_session_active(
                    updated_at_str,
                    is_locked=is_locked,
                    now_utc=now_utc,
                )
                try:
                    temp_path = safe_resolve_path(
                        str(row["temp_rel_path"]), self._settings.storage_dir
                    )
                except PathSafetyError:
                    if not active_flag:
                        self._upload_repo.delete_session(sid)
                    continue

                if active_flag:
                    # NEVER truncate a temp file that is actively transferring or within the 30s heartbeat!
                    try:
                        disk_size = int(temp_path.stat().st_size) if temp_path.is_file() else db_bytes
                    except OSError:
                        disk_size = db_bytes
                    reported_bytes = max(db_bytes, min(total_size, disk_size))
                else:
                    reconciled = _reconcile_temp_file_size_sync(temp_path, db_bytes)
                    if reconciled is None:
                        self._upload_repo.delete_session(sid)
                        continue
                    if reconciled != db_bytes:
                        self._upload_repo.update_bytes_received(sid, reconciled)
                    reported_bytes = reconciled

                items.append(
                    MediaUploadPendingItem(
                        session_id=sid,
                        folder_path=str(row["folder_path"]),
                        filename=str(row["filename"]),
                        total_size=total_size,
                        file_mtime=int(row["file_mtime"]),
                        bytes_received=reported_bytes,
                        conflict_policy=str(row["conflict_policy"]),
                        updated_at=updated_at_str,
                        is_active=active_flag,
                    )
                )
            return items

        return await asyncio.to_thread(_list_sync)

    async def get_upload_status(
        self, session_id: str, *, user_id: int | None = None
    ) -> MediaUploadStatusResponse:
        """Return reconciled server-committed byte offset for `session_id`."""
        sid = validate_session_id(session_id)

        def _status_sync() -> MediaUploadStatusResponse:
            session = self._upload_repo.get_by_id(sid)
            if session is None:
                raise MediaUploadNotFoundError(f"Upload session not found: {sid}")
            self._assert_session_owner(session, user_id)
            temp_path = safe_resolve_path(
                str(session["temp_rel_path"]), self._settings.storage_dir
            )
            reconciled = _reconcile_temp_file_size_sync(
                temp_path, int(session["bytes_received"])
            )
            if reconciled is None:
                self._upload_repo.delete_session(sid)
                raise MediaUploadNotFoundError(
                    f"Temporary upload file missing for session {sid}"
                )
            if reconciled != int(session["bytes_received"]):
                self._upload_repo.update_bytes_received(sid, reconciled)
            return MediaUploadStatusResponse(
                session_id=sid,
                folder_path=str(session["folder_path"]),
                filename=str(session["filename"]),
                total_size=int(session["total_size"]),
                bytes_received=reconciled,
                conflict_policy=str(session["conflict_policy"]),  # type: ignore[arg-type]
            )

        return await asyncio.to_thread(_status_sync)

    async def append_chunk(
        self,
        session_id: str,
        *,
        offset: int,
        chunks: AsyncIterator[bytes],
        content_length: int | None = None,
        user_id: int | None = None,
    ) -> MediaUploadStatusResponse:
        """Stream one sequential binary chunk into the session's same-directory temp file."""
        sid = validate_session_id(session_id)
        if offset < 0:
            raise MediaUploadValidationError("Chunk offset must be non-negative")
        if (
            content_length is not None
            and content_length > AppConstants.MEDIA_UPLOAD_MAX_CHUNK_BYTES
        ):
            raise MediaUploadTooLargeError(
                f"Chunk exceeds maximum per-request size of "
                f"{AppConstants.MEDIA_UPLOAD_MAX_CHUNK_BYTES // (1024 * 1024)} MiB"
            )

        async with self._lock_for(sid):
            session = await asyncio.to_thread(self._upload_repo.get_by_id, sid)
            if session is None:
                raise MediaUploadNotFoundError(f"Upload session not found: {sid}")
            self._assert_session_owner(session, user_id)

            total_size = int(session["total_size"])
            temp_path = safe_resolve_path(
                str(session["temp_rel_path"]), self._settings.storage_dir
            )
            reconciled = await asyncio.to_thread(
                _reconcile_temp_file_size_sync, temp_path, int(session["bytes_received"])
            )
            if reconciled is None:
                await asyncio.to_thread(self._upload_repo.delete_session, sid)
                raise MediaUploadNotFoundError(
                    f"Temporary upload file missing for session {sid}"
                )
            if reconciled != int(session["bytes_received"]):
                await asyncio.to_thread(
                    self._upload_repo.update_bytes_received, sid, reconciled
                )

            if offset != reconciled:
                raise MediaUploadConflictError(
                    f"Chunk offset mismatch: got {offset}, expected {reconciled}",
                    extra={"expected_offset": reconciled},
                )

            if content_length is not None and (offset + content_length) > total_size:
                raise MediaUploadTooLargeError(
                    f"Chunk would exceed declared total_size ({total_size} bytes)"
                )

            written_in_chunk = 0
            buffer = bytearray()

            def _open_at_offset() -> Any:
                handle = temp_path.open("r+b")
                handle.seek(offset)
                handle.truncate(offset)
                return handle

            def _write_and_clear(handle: Any, data: bytes) -> None:
                handle.write(data)

            def _rollback_truncate(handle: Any | None) -> None:
                try:
                    if handle is not None:
                        handle.flush()
                        handle.seek(offset)
                        handle.truncate(offset)
                        handle.close()
                    elif temp_path.is_file():
                        with temp_path.open("r+b") as h:
                            h.truncate(offset)
                except OSError:
                    pass

            handle: Any | None = None
            try:
                handle = await asyncio.to_thread(_open_at_offset)
                async for piece in chunks:
                    if not piece:
                        continue
                    written_in_chunk += len(piece)
                    if written_in_chunk > AppConstants.MEDIA_UPLOAD_MAX_CHUNK_BYTES:
                        raise MediaUploadTooLargeError(
                            f"Chunk exceeds maximum per-request size of "
                            f"{AppConstants.MEDIA_UPLOAD_MAX_CHUNK_BYTES // (1024 * 1024)} MiB"
                        )
                    if (offset + written_in_chunk) > total_size:
                        raise MediaUploadTooLargeError(
                            f"Uploaded bytes exceed declared total_size ({total_size} bytes)"
                        )
                    buffer.extend(piece)
                    if len(buffer) >= AppConstants.MEDIA_UPLOAD_STREAM_READ_BYTES:
                        payload = bytes(buffer)
                        buffer.clear()
                        await asyncio.to_thread(_write_and_clear, handle, payload)

                if buffer:
                    payload = bytes(buffer)
                    buffer.clear()
                    await asyncio.to_thread(_write_and_clear, handle, payload)

                def _flush_close(h: Any) -> None:
                    h.flush()
                    h.close()

                await asyncio.to_thread(_flush_close, handle)
                handle = None
            except ConnectionError:
                # Client dropped socket mid-chunk -> truncate cleanly back to `offset`
                await asyncio.to_thread(_rollback_truncate, handle)
                raise
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    # Immediate cleanup on ENOSPC so a failed upload never wedges the NAS at 100% full
                    if handle is not None:
                        try:
                            await asyncio.to_thread(handle.close)
                        except OSError:
                            pass
                    await asyncio.to_thread(_safe_unlink, temp_path)
                    await asyncio.to_thread(self._upload_repo.delete_session, sid)
                    self._session_locks.pop(sid, None)
                    raise _translate_os_error(exc, f"write chunk for {session['filename']!r}") from exc
                await asyncio.to_thread(_rollback_truncate, handle)
                raise _translate_os_error(exc, f"write chunk for {session['filename']!r}") from exc
            except BaseException:
                # Truncate back to exact pre-chunk `offset` on client disconnect / cancellation / validation error
                await asyncio.to_thread(_rollback_truncate, handle)
                raise

            new_offset = offset + written_in_chunk
            await asyncio.to_thread(
                self._upload_repo.update_bytes_received, sid, new_offset
            )
            return MediaUploadStatusResponse(
                session_id=sid,
                folder_path=str(session["folder_path"]),
                filename=str(session["filename"]),
                total_size=total_size,
                bytes_received=new_offset,
                conflict_policy=str(session["conflict_policy"]),  # type: ignore[arg-type]
            )

    async def complete_upload(
        self,
        session_id: str,
        *,
        user_id: int | None = None,
    ) -> MediaUploadCompleteResponse:
        """Atomically commit the uploaded temp file, insert instant placeholder, and schedule probe/automation."""
        sid = validate_session_id(session_id)

        async with self._lock_for(sid):
            async with self._commit_lock:
                def _commit_sync() -> tuple[MediaUploadCompleteResponse, Path, str]:
                    session = self._upload_repo.get_by_id(sid)
                    if session is None:
                        raise MediaUploadNotFoundError(f"Upload session not found: {sid}")
                    self._assert_session_owner(session, user_id)

                    total_size = int(session["total_size"])
                    bytes_received = int(session["bytes_received"])
                    folder_path = str(session["folder_path"])
                    filename = str(session["filename"])
                    conflict_policy = str(session["conflict_policy"])

                    temp_path = safe_resolve_path(
                        str(session["temp_rel_path"]), self._settings.storage_dir
                    )
                    if not temp_path.is_file():
                        self._upload_repo.delete_session(sid)
                        raise MediaUploadNotFoundError(
                            f"Temporary upload file missing for session {sid}"
                        )
                    disk_size = int(temp_path.stat().st_size)
                    if bytes_received != total_size or disk_size != total_size:
                        raise MediaUploadValidationError(
                            f"Upload incomplete: received {disk_size} of {total_size} bytes"
                        )

                    target_dir = self._resolve_target_dir_sync(folder_path, create_missing=True)
                    final_name = filename
                    renamed = False
                    final_path = target_dir / final_name

                    if final_path.exists():
                        if conflict_policy == AppConstants.MEDIA_UPLOAD_CONFLICT_SKIP:
                            _safe_unlink(temp_path)
                            self._upload_repo.delete_session(sid)
                            raise MediaUploadConflictError(
                                f"File already exists: {filename!r}"
                            )
                        if conflict_policy == AppConstants.MEDIA_UPLOAD_CONFLICT_OVERWRITE:
                            final_rel_check = to_relative_storage_path(
                                final_path, self._settings.storage_dir
                            )
                            active_job = self._job_repo.get_active_job_for_filepath(
                                final_rel_check
                            )
                            if active_job is not None:
                                raise MediaUploadConflictError(
                                    f"Cannot overwrite {filename!r} while job {active_job['id']} is active"
                                )
                        else:
                            final_name = compute_unique_upload_filename(target_dir, filename)
                            final_path = target_dir / final_name
                            renamed = final_name != filename

                    try:
                        os.replace(temp_path, final_path)
                    except OSError as exc:
                        raise _translate_os_error(exc, f"commit {final_name!r}") from exc

                    self._upload_repo.delete_session(sid)
                    final_rel = to_relative_storage_path(
                        final_path, self._settings.storage_dir
                    )
                    final_st = final_path.stat()
                    media_flag = is_supported_media_file(final_path)
                    file_id: int | None = None

                    if self._folder_cache is not None:
                        self._folder_cache.invalidate_folder(
                            extract_folder(final_rel), include_parent=True
                        )

                    if media_flag:
                        # Instant Library visibility via native 'scanning' placeholder (zero /complete hang!)
                        file_id, _ = self._media_repo.upsert_scanning_placeholder(
                            filepath=final_rel,
                            folder=extract_folder(final_rel),
                            filename=final_path.name,
                            size_bytes=int(final_st.st_size),
                            mtime=float(final_st.st_mtime),
                        )

                    resp = MediaUploadCompleteResponse(
                        session_id=sid,
                        filepath=final_rel,
                        folder_path=extract_folder(final_rel),
                        filename=final_path.name,
                        size_bytes=int(final_st.st_size),
                        is_media=media_flag,
                        file_id=file_id,
                        renamed=renamed,
                    )
                    return resp, final_path, final_rel

                resp, _final_path, final_rel = await asyncio.to_thread(_commit_sync)

            self._session_locks.pop(sid, None)

        if self._library_broker is not None:
            if resp.is_media and resp.file_id is not None:
                self._library_broker.record_change(
                    action="added",
                    filepath=final_rel,
                    file_id=resp.file_id,
                )
            else:
                self._library_broker.record_change(
                    action="updated",
                    filepath=final_rel,
                )

        if resp.is_media and not self._stop_event.is_set():
            task = asyncio.create_task(
                self._finalize_media_probe_and_automation(final_rel)
            )
            self._bg_tasks.add(task)
            task.add_done_callback(self._bg_tasks.discard)

        return resp

    async def _finalize_media_probe_and_automation(self, rel_filepath: str) -> None:
        """Background probe + SSE update + Automation trigger right after atomic upload commit."""
        try:
            refreshed: dict[str, Any] | None = None
            if self._scanner is not None:
                refreshed = await self._scanner.probe_single_file(
                    rel_filepath, low_io_priority=False
                )
            else:
                refreshed = await asyncio.to_thread(
                    self._media_repo.get_by_filepath, rel_filepath
                )

            if refreshed is None:
                return
            if self._library_broker is not None:
                self._library_broker.record_change(
                    action="updated",
                    filepath=rel_filepath,
                    file_id=int(refreshed["id"]),
                )
            if self._inbox_service is not None:
                self._inbox_service.schedule_file_evaluation(refreshed)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "Post-upload probe/automation failed for %s: %s",
                rel_filepath,
                exc,
            )

    async def cancel_upload(
        self, session_id: str, *, user_id: int | None = None
    ) -> bool:
        """Abort an upload session and immediately unlink its temporary bytes on disk."""
        sid = validate_session_id(session_id)
        async with self._lock_for(sid):
            def _cancel_sync() -> bool:
                session = self._upload_repo.get_by_id(sid)
                if session is None:
                    raise MediaUploadNotFoundError(f"Upload session not found: {sid}")
                self._assert_session_owner(session, user_id)
                try:
                    temp_path = safe_resolve_path(
                        str(session["temp_rel_path"]), self._settings.storage_dir
                    )
                    _safe_unlink(temp_path)
                except PathSafetyError:
                    pass
                return self._upload_repo.delete_session(sid)

            deleted = await asyncio.to_thread(_cancel_sync)
            self._session_locks.pop(sid, None)
            return deleted

    def cleanup_stale_uploads_sync(
        self, *, max_age_hours: int = AppConstants.MEDIA_UPLOAD_SESSION_TTL_HOURS
    ) -> int:
        """Remove expired upload sessions (>24h) and orphaned `*.mkvforge.upload.tmp` files."""
        removed = 0
        cutoff_dt = datetime.now(timezone.utc) - timedelta(hours=max(0, int(max_age_hours)))
        cutoff_iso = cutoff_dt.isoformat()

        expired = self._upload_repo.list_expired(cutoff_iso)
        for row in expired:
            sid = str(row["session_id"])
            try:
                temp_path = safe_resolve_path(
                    str(row["temp_rel_path"]), self._settings.storage_dir
                )
                if temp_path.exists():
                    _safe_unlink(temp_path)
                    removed += 1
            except PathSafetyError:
                pass
            self._upload_repo.delete_session(sid)
            lock = self._session_locks.get(sid)
            if lock is not None and not lock.locked():
                self._session_locks.pop(sid, None)

        # Prune any remaining unlocked session locks whose DB row no longer exists
        for stale_sid in list(self._session_locks.keys()):
            lock = self._session_locks.get(stale_sid)
            if (
                lock is not None
                and not lock.locked()
                and self._upload_repo.get_by_id(stale_sid) is None
            ):
                self._session_locks.pop(stale_sid, None)

        # Also sweep any stray *.mkvforge.upload.tmp on STORAGE_DIR not tracked by an active session
        active_temp_rel_paths = self._upload_repo.list_all_temp_paths()
        storage_root = self._settings.storage_dir
        if storage_root.is_dir():
            suffix_lower = AppConstants.MEDIA_UPLOAD_TEMP_SUFFIX.lower()
            for root_str, _dirnames, filenames in os.walk(storage_root, followlinks=False):
                root_path = Path(root_str)
                for fname in filenames:
                    if not fname.lower().endswith(suffix_lower):
                        continue
                    candidate = root_path / fname
                    if candidate.is_symlink():
                        continue
                    try:
                        rel_p = to_relative_storage_path(candidate, storage_root)
                    except PathSafetyError:
                        continue
                    if rel_p in active_temp_rel_paths:
                        continue
                    _safe_unlink(candidate)
                    removed += 1

        if removed > 0:
            logger.info("Cleaned up %d stale/orphaned media upload temp file(s)", removed)
        return removed
