# Implementation Plan — Hybrid Engine Status & Host Telemetry

## Overview
Add lightweight, app-centric runtime telemetry to MKV Forge using a **hybrid UI**:
1. **Dashboard — Compact "Engine Status" Strip (Option A):** Sits cleanly below the 4-card KPI stat strip. Quiet single-row hairline layout when idle; subtly expands with active engine pills and clear dual-tone stacked meters when `ffmpeg`, `mkvmerge`, `ffprobe`, or `mkvpropedit` is running.
2. **Jobs Page — Live Engine Pills Bar:** Sits right under the Jobs header above active job panels so users watching live remux/transcode progress immediately see active engine CPU/RAM alongside Host Total pressure.

Both surfaces compare **MKV Forge (App + spawned children)** as the primary metric against **Host Total** as subtle secondary context (stacked dual-tone bar: solid accent for MKV Forge over faint muted fill for Host Total, paired with compact `App X% (Host Y%)` readouts), so you can tell at a glance whether MKV Forge or another Docker container is saturating the server.

---

## Architecture & File Segregation

### 1. Constants & Schemas
- **[app/config.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/config.py)** (`AppConstants`):
  - `SYSTEM_METRICS_CACHE_TTL_SEC = 1.0` (server-side snapshot memoization across tabs)
  - `SYSTEM_METRICS_SCRATCH_LOW_FREE_BYTES = 20 * 1024**3` (20 GiB low-headroom threshold)
  - `SYSTEM_METRICS_SCRATCH_LOW_USED_PERCENT = 80.0`
  - `SYSTEM_METRICS_PRESSURE_WARN_PERCENT = 85.0`
  - `SYSTEM_METRICS_KNOWN_ENGINES = ("ffmpeg", "mkvmerge", "ffprobe", "mkvpropedit")`
- **[app/models/schemas.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/models/schemas.py)**:
  - `EngineProcessMetric`: `name`, `count`, `cpu_percent`, `ram_bytes`
  - `ScratchDiskMetric`: `path_label`, `free_bytes`, `total_bytes`, `used_percent`, `is_separate_mount`, `is_low`, `should_display`
  - `SystemMetricsResponse`:
    - `status`: `"idle" | "busy"`
    - `platform`: `"linux" | "darwin" | "other"`
    - `cpu_cores`: effective logical cores (float/int, respecting Linux cgroup v2/v1 CPU quota if present)
    - `app_cpu_percent`, `host_cpu_percent` (both normalized `0.0–100.0` on the same scale, clamped `app <= host <= 100.0`)
    - `app_ram_bytes`, `app_ram_percent`, `host_ram_used_bytes`, `host_ram_total_bytes`, `host_ram_percent` (same `0.0–100.0` scale, clamped `app <= host_used <= host_total`)
    - `engines: list[EngineProcessMetric]` (active spawned binaries only)
    - `active_jobs_count`, `queued_jobs_count`, `scan_running`
    - `scratch: ScratchDiskMetric | None`
    - `sampled_at`: ISO timestamp

### 2. Zero-Dependency Backend Collector (`app/services/system_metrics_service.py`)
Single-responsibility service using pure Python stdlib (zero new pip packages):
- **Linux / Docker Collector (Primary):**
  - **Host Total CPU %:** Delta of `/proc/stat` aggregate `cpu` line (`active / total` jiffies) — works in standard Docker containers without `--pid=host`.
  - **Host Total RAM:** Parses `/proc/meminfo` (`MemTotal`, `MemAvailable`, with `MemFree + Buffers + Cached` fallback).
  - **MKV Forge Tree (App + Children):** Walks `/proc/<pid>/stat` to build the `ppid → children` graph rooted at `os.getpid()` (catching Python/uvicorn, `nice`/`ionice` wrappers, `ffmpeg`, `mkvmerge`, `ffprobe`, and `mkvpropedit`).
    - Computes CPU % from per-PID `(utime + stime)` tick deltas normalized by `(elapsed_sec * CLK_TCK * host_cpu_cores)` so MKV Forge % and Host Total % share the exact same `0–100%` scale.
    - Sums `VmRSS` from `/proc/<pid>/status` for total App RAM and per-engine RSS.
  - **Cgroup Awareness:** Optionally reads `/sys/fs/cgroup/cpu.max` (v2) or `cpu.cfs_quota_us` (v1) for informational effective core count without skewing the Host Total comparison scale.
- **macOS Collector (Clean Local-Dev Fallback):**
  - Single lightweight `ps -axo pid=,ppid=,pcpu=,rss=,comm=` call builds both the `os.getpid()` descendant tree (MKV Forge + children + per-engine breakdown) and Host CPU total (normalized by `sysctl -n hw.ncpu`).
  - Reads Host RAM via `sysctl -n hw.memsize` + `vm_stat` (`active + wired + compressed` pages).
- **Scratch / Temp Disk Headroom:**
  - Resolves effective Stage-1 scratch directory via existing `resolve_processing_policy()` (`settings.scratch_dir` / `settings.data_scratch_dir` / configured storage folder / system temp).
  - Detects `is_separate_mount` via `os.stat(scratch_dir).st_dev != os.stat(storage_dir).st_dev`, checks `shutil.disk_usage(scratch_dir)`, and sets `should_display = is_separate_mount or is_low`.
- **Instant First Read & Caching:**
  - Performs a single fast non-blocking baseline tick sample at app startup (`warmup()`) so the very first Dashboard request already has a valid CPU delta.
  - Caches snapshots for `1.0s` under a lock so multiple open tabs never cause redundant `/proc` or `ps` work.

### 3. API Router & Lifespan Wiring
- **[app/api/system_metrics.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/api/system_metrics.py)**:
  - `GET /api/system/metrics` (authenticated via the standard auth middleware/session, completely decoupled from `GET /api/dashboard` so polling never re-runs SQLite library analytics).
- **[app/main.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/main.py)**:
  - Instantiates `SystemMetricsService(settings=..., job_repo=..., scanner=..., user_settings_service=...)`, warms up the baseline sample during `lifespan`, and mounts `system_metrics_router`.

### 4. Frontend Controller & Responsive UI
- **[app/static/js/constants.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/constants.js)**:
  - Adds `SYSTEM_METRICS` constants (`POLL_BUSY_MS: 2500`, `POLL_IDLE_MS: 10000`, `WARN_PERCENT: 85`).
- **[app/static/js/api.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/api.js)**:
  - Adds `getSystemMetrics()` calling `GET /api/system/metrics`.
- **[app/static/js/system_metrics_controller.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/system_metrics_controller.js)** *(new modular controller)*:
  - Manages `systemMetrics` state, adaptive polling timer, and `document.visibilitychange` listener:
    - Polls **only** on `Dashboard` or `Jobs` when `document.visibilityState === "visible"`.
    - `2.5s` cadence when busy (`status === "busy" || isJobRunning || isScanRunning`), `10s` cadence when idle.
    - Immediately stops polling when tab is hidden or user navigates to Library / Editor / Settings; fetches once immediately on return.
  - Exposes pure formatting & clamping helpers (`metricsCpuBarStyle`, `metricsRamBarStyle`, `metricsHostPressureTone`, `metricsEnginePillLabel`) so HTML stays clean and testable in Node VM.
- **[app/static/js/app.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/app.js)**:
  - Spreads `...SystemMetricsCtrl.createMethods()` with safe no-op fallback stubs for standalone JS VM tests; hooks `syncSystemMetricsPolling()` into `init()`, `navigate()`, and `visibilitychange`.
- **[app/static/index.html](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/index.html)**:
  - **Dashboard — Compact Engine Status Strip** (below the 4 KPI cards):
    - *Idle:* Slim single hairline row: `● Engine Idle` · stacked dual-tone CPU bar + `App X% (Host Y%)` · stacked dual-tone RAM bar + `App 120 MB (Host 6.2/16 GB)` · conditional Scratch pill · `Performance →`.
    - *Busy:* Subtly expands with live pulse dot, `Engine Active`, inline active engine pills (`ffmpeg ×1 · 46% · 410 MB`, `mkvmerge ×1 · 6% · 180 MB`), compact legend (`MKV Forge` solid accent vs `Host` faint muted layer), amber warning tone when Host CPU/RAM ≥ 85% or Scratch is low, and `View jobs →`.
  - **Jobs Page — Live Engine Pills Bar** (right below the Jobs header, above Active Job Panels):
    - Displays active engine pills (or quiet `Engine Idle` tag), compact dual-tone CPU & RAM readouts (`App X% (Host Y%)`), conditional Scratch pill, and quick `Performance` link.
  - Responsive by default: `flex-wrap`, `min-w-0`, `truncate`, no hardcoded widths/heights, zero `text-[10px]` / `text-[9px]`.

---

## Verification Plan
1. **Unit Tests (`tests/unit/test_system_metrics.py`):**
   - Pure parser tests with realistic fixture strings for Linux `/proc/stat`, `/proc/meminfo`, `/proc/<pid>/stat` (including spaces/parentheses in process names!), `/proc/<pid>/status`, and macOS `ps` + `vm_stat`.
   - Process-tree traversal test proving multi-level descendants (`python → nice → ionice → ffmpeg` + `mkvmerge`) are summed into `app_cpu_percent`, `app_ram_bytes`, and `engines`, while unrelated host PIDs are excluded from `app_*` and reflected in `host_*`.
   - Edge cases & negative tests: vanished PIDs (`FileNotFoundError`), malformed `/proc` lines, zero elapsed time, `app > host` rounding clamped safely (`app <= host <= 100%`), first cold sample returning `0.0` safely, Scratch `is_separate_mount` vs `is_low` visibility rules, and `1.0s` snapshot cache deduplication.
   - Node VM tests for `system_metrics_controller.js`: adaptive `2.5s` vs `10s` cadence, pause on `visibilityState === "hidden"`, stop on non-Dashboard/Jobs routes, immediate resume on visibility return, and bar clamping helpers.
2. **Integration Tests (`tests/integration/test_system_metrics_api.py`):**
   - Authenticated `GET /api/system/metrics` returns `200` with valid `SystemMetricsResponse` schema, unauthenticated returns `401` when auth is enabled, busy vs idle status reflects active jobs, and scratch headroom reflects configured scratch dir.
3. **HTML Contract & Regression Checks:**
   - Update `tests/unit/test_index_html_structure.py` (cache-busters, script load order, balanced tags, Dashboard Engine Strip & Jobs Engine Pills landmarks).
   - Rebuild Tailwind CSS (`./.tools/tailwindcss`) and run full unit + integration test suites sequentially (`0` failures).
