# Specification — Single, Multi-File & Recursive Folder Library Upload

> **Status:** Implemented & verified (`1,224` unit tests + `260` integration tests passing, `0` failures).

## 1. Research Summary: Why NOT FileBrowser Quantum's Upload Pattern

A review of [`gtsteffaniak/filebrowser`](https://github.com/gtsteffaniak/filebrowser) (FileBrowser Quantum) and its issue tracker highlights four architectural pain points explicitly avoided in MKV Forge:

| FileBrowser Quantum Pattern | Failure Mode / Pain Point | MKV Forge Design Choice |
| :--- | :--- | :--- |
| **TUS protocol + separate `/tmp` cache staging dir** | Doubles disk I/O for 20–80 GB 4K MKVs (write to `/tmp` → copy/assemble onto `/storage`), risks `/tmp` `ENOSPC`, and causes container UID permission failures on cache dirs. | **Write directly to a same-directory `.mkvforge.upload.tmp` file** on `/storage`. Commit is a `<1 ms` atomic `os.replace()` rename on the same filesystem. |
| **Complex TUS client loop & multi-threaded per-file chunking** | Documented freezes at the first chunk boundary on iOS/iPadOS/Safari, plus random-write disk thrashing inside a single file. | **Sequential per-file chunks** (`8` / `16` / `32 MiB`, configurable in Settings, default `16 MiB`) with server-verified byte offsets, `XMLHttpRequest` byte-level progress + 120 s timeout, and user-configurable parallel file concurrency (`1 / 2 / 4 / 6 / 7 / 8`, default `6`). |
| **Unbounded/unverified patch lengths** | Required security patches when `Upload-Length` wasn't strictly enforced before writing chunks to disk. | **Strict server-side enforcement** on every chunk: exact `offset == bytes_received`, hard cap `bytes_received + len <= total_size`, max per-chunk cap `32 MiB` (`413`), and preflight `shutil.disk_usage` (`507`) check *before* transfer starts. |
| **Binary `override=true/false` + watcher races** | Partial files can trigger watcher/scanner races, and there is no safe `Auto-rename` or active-job lock check. | **`.mkvforge.upload.tmp` is ignored** by `LibraryWatcher`, `LibraryScanner`, `InboxRuleService`, and active sessions are protected inside `MaintenanceService`. Supports `auto_rename` / `skip` / `overwrite`, blocks overwrite on active-job files (`409`), and explicitly probes + triggers Automation rules on commit. |

---

## 2. Backend Architecture (Zero New Dependencies)

### A. Constants, Settings & SQLite Session Ledger
- **[app/config.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/config.py)** (`AppConstants`):
  - `MEDIA_UPLOAD_CHUNK_SIZE_BYTES = 16 * 1024 * 1024` (16 MiB default — safely below Cloudflare's 100 MB proxy cap and Nginx defaults)
  - `MEDIA_UPLOAD_MAX_CHUNK_BYTES = 32 * 1024 * 1024` (32 MiB hard per-chunk server ceiling)
  - `MEDIA_UPLOAD_STREAM_READ_BYTES = 1 * 1024 * 1024` (1 MiB streaming write buffer — constant server RAM even for 100 GB files)
  - `MEDIA_UPLOAD_TEMP_SUFFIX = ".mkvforge.upload.tmp"` (contains `.mkvforge.` so `is_mkvforge_temp_file()` automatically hides it from watcher/scanner/automation)
  - `MEDIA_UPLOAD_SESSION_TTL_HOURS = 24` (automatic orphan cleanup)
  - `MEDIA_UPLOAD_CONFLICT_AUTO_RENAME = "auto_rename"`, `SKIP = "skip"`, `OVERWRITE = "overwrite"`
  - `MEDIA_UPLOAD_FREE_SPACE_BUFFER_BYTES = 100 * 1024 * 1024` (100 MiB safety floor on disk-space preflight)
  - Per-user persistent `UserSettings` defaults & allowed values (`USER_SETTING_KEYS` + [app/models/schemas.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/models/schemas.py)):
    - `upload_max_concurrent`: `1 | 2 | 4 | 6 | 7 | 8` (default `6`, no file-size throttle)
    - `upload_chunk_size_mb`: `8 | 16 | 32` (default `16`)
    - `upload_conflict_policy`: `"auto_rename" | "skip" | "overwrite"` (default `"auto_rename"`)
    - `upload_auto_open_drawer`: `bool` (default `True`)
    - `upload_keep_screen_awake`: `bool` (default `True`)
- **[app/db/connection.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/db/connection.py)** & **[app/db/repositories.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/db/repositories.py)**:
  - `media_upload_sessions` table (`session_id PK`, `folder_path`, `filename`, `temp_rel_path`, `total_size`, `file_mtime`, `bytes_received`, `conflict_policy`, `created_by_user_id`, `created_at`, `updated_at`) with resume and updated indexes.
  - `MediaUploadRepository` with atomic CRUD, resumable fingerprint lookup `(folder_path, filename, total_size, file_mtime, created_by_user_id)`, offset updates, pending-session listing, expired-session queries, and `list_all_temp_paths()` (used by `MaintenanceService`).

### B. Pure ASGI Middleware Layer: `app/middleware/asgi.py`
- Both HTTP middlewares in [app/main.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/main.py) (`LocalAuthASGIMiddleware` and `ObservabilityAndCacheASGIMiddleware`) are implemented as **pure ASGI middlewares** instead of Starlette's `@application.middleware("http")` (`BaseHTTPMiddleware`).
- **Why:** Stacked `BaseHTTPMiddleware` wraps `receive` in `_CachedRequest` + nested `anyio` task groups and deadlocks on large streamed `request.stream()` bodies (e.g., 16 MiB `PUT /chunk` requests hanging `(pending)` forever under Uvicorn). Pure ASGI middleware passes `receive` straight through untouched with zero buffering or stream deadlocks.

### C. Dedicated Service: `app/services/media_upload_service.py`
Single-responsibility service handling the full upload lifecycle off the event loop (`asyncio.to_thread` for disk/stat ops):
1. **`init_upload(folder_path, filename, total_size, file_mtime, conflict_policy, created_by_user_id)`**:
   - Normalizes & resolves `folder_path` inside `STORAGE_DIR` via `safe_resolve_path(..., allow_root=True)` and **auto-creates validated nested subdirectories** (supporting recursive folder uploads).
   - **Allows any file type** (including zero-byte files such as `.nfo` / placeholders), while strictly rejecting path traversal (`..`), `/`, `\`, `\x00`, hidden `.` files/folders, `.mkvforge.` temp markers, `.mkvforge_split_*` staging paths, and filenames > 255 chars.
   - Verifies write access immediately (detects `:ro` read-only mounts → `403 Forbidden`).
   - **Cross-restart / mobile-kill resumable match:** Checks `media_upload_sessions` for an unfinished session matching `(folder_path, filename, total_size, file_mtime, user_id)`. If the `.mkvforge.upload.tmp` file exists with `0 < st_size < total_size`, reconciles `bytes_received = min(db_bytes, disk_size)` (truncating any partial un-flushed tail) and returns `{ session_id, bytes_received, resumed: true }`. If `total_size` or `file_mtime` changed, starts a fresh session rather than splicing mismatched bytes.
   - Checks disk free space via `shutil.disk_usage(target_dir)` against remaining bytes (`total_size - bytes_received + 100 MiB buffer` → `507 Insufficient Storage`).
   - Evaluates existing target collisions upfront (`skip` → `already_exists: true`; `overwrite` on active-job file → `409 Conflict`; `auto_rename` → resolved atomically at commit time).
   - Creates empty `{target_dir}/{filename}.{session_id}.mkvforge.upload.tmp` and persists the SQLite session row.
2. **`list_pending_uploads(user_id)` & `get_upload_status(session_id, user_id)`**:
   - Enforces per-user ownership isolation (`403 Forbidden` across distinct local users).
   - Reconciles `bytes_received` against on-disk `.tmp` size (truncating torn tails cleanly) and powers the **Interrupted Uploads** recovery list.
3. **`append_chunk(session_id, offset, chunks, content_length, user_id)`**:
   - Per-session `asyncio.Lock` prevents overlapping writes to the same upload while allowing multiple files/tabs/users to upload in parallel.
   - Verifies `offset == session.bytes_received` (`409 Conflict` with `{ expected_offset }` on mismatch).
   - Streams `request.stream()` in 1 MiB slices into the temp file and breaks cleanly once `content_length` bytes have been written (protecting against proxies that delay trailing EOF).
   - On client disconnect (`ConnectionError`) or mid-chunk error, **truncates back to `offset`** so zero torn bytes remain.
   - On `errno.ENOSPC` mid-transfer, **immediately unlinks the `.tmp` file** and deletes the session (`507 Insufficient Storage`).
   - Rejects payloads exceeding `total_size` or `MEDIA_UPLOAD_MAX_CHUNK_BYTES` (32 MiB) with `413 Payload Too Large`.
4. **`complete_upload(session_id, user_id)` — Non-Blocking Atomic Commit & Background Indexing**:
   - Verifies `bytes_received == total_size` and on-disk `.tmp` size == `total_size`.
   - Under `_commit_lock`, resolves final filename (`auto_rename` computes `Name (2).ext`, re-checking collisions; `overwrite` re-verifies no active job), atomically commits via `os.replace(temp_path, final_path)` (`<1 ms`), and deletes the session row.
   - Invalidates `folder_reconcile_cache`.
   - **Instant Library Visibility:** For `.mkv`/`.mp4` files, immediately inserts a `'scanning'` placeholder via `media_repo.upsert_scanning_placeholder(...)`, emits `library_broker.record_change(...)`, returns `201 Created` immediately, and runs a tracked background task calling `scanner.probe_single_file()` → `library_broker.record_change(...)` → `inbox_service.schedule_file_evaluation(probed_row)`. Non-media files are immediately visible under Folder View's "Other Files".
5. **`cancel_upload(session_id, user_id)` & `cleanup_stale_uploads_sync()`**:
   - Immediately unlinks `.mkvforge.upload.tmp` and removes the session row.
   - `cleanup_stale_uploads_sync()` runs on startup and inside `MaintenanceService.clean_temp_and_uploads()` to reap expired (`> 24h`) sessions and untracked stray `*.mkvforge.upload.tmp` files while protecting active tracked sessions inside `MaintenanceService._find_stray_temp_files()`.

### D. API Router: `app/api/media_uploads.py`
Mounted under `/api/uploads/media` (registered before `/api/uploads/*`, protected by `LocalAuthASGIMiddleware`):
- `GET /api/uploads/media/pending` → `200 OK` (`MediaUploadPendingListResponse`)
- `POST /api/uploads/media/init` → `201 Created` (`MediaUploadInitResponse`)
- `GET /api/uploads/media/{session_id}` → `200 OK` (`MediaUploadStatusResponse`)
- `POST` / `PUT /api/uploads/media/{session_id}/chunk?offset=<N>` → `200 OK` (`MediaUploadStatusResponse`; streams `POST` chunks, routing all WebKit browsers — macOS Safari + all iOS/iPadOS browsers including Chrome/Firefox/Edge on iOS — through `fetch()` + `AbortController` with chunk-scoped `ArrayBuffer` materialization and chunk-scaled timeouts `5–15 min`, while Desktop/Android Chromium & Firefox stream zero-copy `Blob` slices over `XMLHttpRequest` with a 60 s inactivity stall watchdog)
- `POST /api/uploads/media/{session_id}/complete` → `201 Created` (`MediaUploadCompleteResponse`)
- `DELETE /api/uploads/media/{session_id}` → `200 OK` (`{ deleted: true, session_id }`)

---

## 3. Frontend Architecture, Resilience & UX Design

### A. Modular Controller: `app/static/js/upload_controller.js` (`MKVForgeUploadController`)
Standalone, Node-VM-testable queue engine (zero external JS libraries):
- **Configurable Parallelism & Chunk Size (No Size Throttle):**
  - Parallel file uploads governed directly by `userSettings.upload_max_concurrent` (`1 / 2 / 4 / 6 / 7 / 8`, default `6`) — applies uniformly regardless of file size.
  - Per-file sequential chunk size governed by `userSettings.upload_chunk_size_mb` (`8 / 16 / 32 MiB`, default `16 MiB`, clamped `<= 32 MiB`) via `XMLHttpRequest` with live byte-level progress, EMA speed (`MB/s`), ETA, instant abort, and 120 s timeout (`MEDIA_UPLOAD_CHUNK_TIMEOUT`).
- **Recursive Folder & OS Junk Filtering:**
  - Supports recursive folder drag-and-drop (`webkitGetAsEntry()`) and `<input webkitdirectory>` folder selection, preserving relative subdirectory structure and filtering OS junk (`.DS_Store`, `Thumbs.db`, `desktop.ini`, `._*`, hidden `.` entries, and `.mkvforge.` temp files).
- **Exhaustive Failure & Mobile Resilience:**
  - **Mobile/Tab Kill Recovery:** Calls `GET /api/uploads/media/pending` on startup/resume; surfaces interrupted sessions in the Upload Drawer with **Resume** (re-pick file) and **Discard (freed bytes)**, showing an informative toast if a different file was selected. If a paused session expired (`> 24 h` GC → `404`), clicking Resume transparently re-initializes from byte 0.
  - **Offline / Wi-Fi ↔ 5G Handoff:** Per-chunk, `/init`, and `/complete` exponential retry (`1s → 2s → 4s → 8s`) with `GET /status` offset resync; `409 expected_offset` resyncs are bounded (max 5 consecutive) to prevent hot loops; `HTTP 413` surfaces an actionable Settings/proxy hint; `window.offline` transitions active items to `Paused (Offline)` and `window.online` auto-resumes.
  - **Docker/Server Restart & Auth Expiry (`401`):** Sessions persist in SQLite across restarts; `401` pauses uploads without discarding server sessions so they resume after re-login.
  - **Optional Screen Wake Lock & Drawer Auto-Open:** Respects `userSettings.upload_keep_screen_awake` (acquiring/releasing `navigator.wakeLock`) and `userSettings.upload_auto_open_drawer` on drop/select.
  - **Tab-Close Guard:** `beforeunload` warning active only while transfers are actively running.

### B. Native MKV Forge UI Touchpoints (`app/static/index.html`)
1. **Desktop & Mobile Entry Points:**
   - Desktop: Primary `Upload` button beside `New Folder` (Directory view), `Upload` button in `All Files` header (opens destination folder picker first), `Upload Files` CTA in Empty Folder state, and `Upload Here…` in Folder Context Menu.
   - Mobile: 1-tap `Upload` icon button right beside `Select` & 3-dot menu (`Upload Files…` and `Upload Folder…` inside the 3-dot menu, plus `Upload` in `All Files` and `Upload Here…` in Folder Context Menu).
2. **Full-Area & Per-Folder-Tile Drag-and-Drop (Grid & List Views):**
   - Sticky non-blocking drag overlay (`pointer-events-none`) displays the live drop target path (`uploadDropFolder || currentDir`) plus an active Watch-Folder Automation notice when applicable.
   - Hovering any individual folder tile (Grid view) or folder row (List view) highlights that folder (`uploadDropFolder === sub.path`) and drops files/folders directly inside it.
3. **Native Docked Status + Slide-Over Upload Drawer (`z-50`, `upload_drawer` in `C.NAV_HISTORY.LAYERS`):**
   - Desktop: Compact **Docked Upload Card** in the left sidebar (hidden when idle).
   - Mobile: Slim pinned upload banner directly below the mobile header.
   - Drawer: Target path, `+ Files` / `+ Folder`, persisted Conflict Policy selector, Automation notice, aggregate progress/speed/ETA + `Clear finished`, **Interrupted Uploads** recovery section, and per-file queue controls (`Pause` / `Resume` / `Retry` / `Auto-rename` / `Overwrite` / `Cancel`).
4. **Settings → General & Display → Uploads & Transfers (`C.SETTINGS_SECTIONS.UPLOADS_TRANSFERS`):**
   - **Concurrent Uploads** (`1 / 2 / 4 / 6 / 7 / 8`, default `6`) with an automatic amber inline warning banner when `>= 6` over plain `http:` (explaining the browser 6-socket HTTP/1.1 cap vs full HTTPS/HTTP2 parallelism).
   - **Chunk Size** (`8 MiB` / `16 MiB` / `32 MiB`, default `16 MiB`).
   - **Existing File Policy** (`Auto-rename (2)` / `Skip existing` / `Overwrite`).
   - **Auto-Open Upload Drawer** toggle (default `On`).
   - **Keep Screen Awake During Uploads** toggle (default `On`).

---

## 4. Verification & Test Coverage
- **[tests/unit/test_media_uploads.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/tests/unit/test_media_uploads.py):** 34 backend unit & Node VM tests covering validation, zero-byte & nested folder uploads, strict offset `409`, oversized chunks `413`, mid-chunk disconnect rollback + byte-exact resume, changed `file_mtime` fresh start, all 3 conflict policies + active-job lock, preflight/mid-transfer `ENOSPC` + `:ro` permissions, 24h orphan GC + `MaintenanceService` protection, cross-user isolation, and Node VM tests of `upload_controller.js` (`resolveMaxParallelUploads`, `resolveUploadChunkSizeBytes`, `isPlainHttpUploadWarningVisible`, `upload_auto_open_drawer`, `409` resync, `401` pause-without-discard, offline/online recovery).
- **[tests/integration/test_media_uploads_api.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/tests/integration/test_media_uploads_api.py):** Live FastAPI integration tests covering multi-chunk `.mkv` upload → instant indexing + background probe + Watch-Folder Automation trigger, cross-reload resume via `GET /pending` + `POST /init`, arbitrary `.srt`/`.nfo` nested uploads, `DELETE` immediate `.tmp` unlink, local-auth `401` + cross-user `403`, pure-ASGI middleware guardrail (zero `BaseHTTPMiddleware`) + stalled-EOF `Content-Length` completion, and `/api/settings` positive & `422` negative validation for all 5 upload preferences.
- **[tests/unit/test_index_html_structure.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/tests/unit/test_index_html_structure.py)** & **[tests/unit/test_design_system.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/tests/unit/test_design_system.py):** Balanced DOM tags, script load order, cache-busters, Upload UI landmarks, and **Uploads & Transfers** Settings section placement under **General & Display**.
