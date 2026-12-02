# Implementation Plan: Visual MKV Split / Trim & Join / Append

Lossless container splitting, range trimming, and multi-part joining powered by `mkvmerge`, built with the **same visual timeline & frame-preview language as the Chapter Editor** — with zero video re-encoding.

---

## 1. Visual UX Design & Entry Points

### A. Visual Split / Trim Sheet (Single File — Chapter-Editor Style)
Instead of forcing users to choose between disconnected "Split" vs. "Trim" tabs and type raw timestamps blindly, Split & Trim uses **one unified visual timeline + keep/skip segments** (inspired by LosslessCut & MKV Forge's own Chapter Editor):

* **Entry points:**
  * File context menu (`⋯`) → **Split / Trim…**
  * Library bulk selection bar (when 1 file is selected) → `⋯` → **Split / Trim…**
  * File Info modal footer → **Split / Trim**
* **Top Visual Timeline & 3-Frame Scrubber (reuses existing `/api/files/{id}/frame` + `chapters.js`):**
  * **Interactive Movie Timeline Bar:** Colored segments (`Part 1`, `Part 2`, `Part 3`, …) divided by **✂ Cut Markers** (and subtle chapter ticks if the file has chapters).
  * **Tap anywhere on the timeline** → opens the exact same **3-frame visual peek** (`-15s | Selected | +15s`) + fine-tune nudge bar (`-30s  -5s  -1s | +1s  +5s  +30s`) + **`✂ Add Cut Here`** button so you can land visually on the exact fade-to-black, episode break, or intro end.
* **Lightweight Action Toolbar (matches Chapter Editor 1:1):**
  * **`From Chapters ▾`** *(when file has chapters)*: One-click **Cut at all chapters** (drops cuts at every chapter & pre-fills segment names from chapter titles) OR **Pick chapters…** (check specific chapters like `#5, #9, #13` to slice a 4-episode Blu-ray rip into 4 files).
  * **`Scan Scenes`**: Reuses the `12 / 24 / 40` scene contact-sheet grid — tap any scene thumbnails to drop `✂` cut points directly on visual transitions.
  * **`By Size ▾`**: Inline popover (`4 GB FAT32`, `8 GB`, `25 GB`, or custom MB/GB) for automatic size-based splitting (`--split size:...`).
  * **`+ Cut`** *(manual timestamp)* + **`Undo`** (reverts last cut/segment change).
* **Resulting Segments List (Unified Split + Trim!):**
  * Every cut automatically produces editable segment cards:
    * `[✓] Part 1   00:00:00 → 00:02:15  (2m 15s)   [Movie - Part 01.mkv]`
    * `[✓] Part 2   00:02:15 → 01:42:00  (1h 39m)   [Movie - Part 02.mkv]`
    * `[✓] Part 3   01:42:00 → 01:46:30  (4m 30s)   [Movie - Part 03.mkv]`
  * **Uncheck any segment to drop it** — e.g., uncheck `Part 1` (intro) and `Part 3` (credits) to **Trim** the movie down to 1 clean file, OR keep all checked to **Split** into multiple files!
  * Each cut marker has a `✕` button to remove that cut (merging the two adjacent segments back together) and an eye icon to re-preview the frame at that cut point.
  * Optional toggle when 2+ non-adjacent segments are kept (e.g. cut out a commercial/bad middle): **Merge kept segments into 1 file** (`--split parts:S1-E1,+S2-E2`).
* **Output & Preview Footer:**
  * Destination folder picker (defaults to source folder, reuses `openFolderPicker()`).
  * Opt-in toggle (default **OFF**): **Delete original after split succeeds** (guarded by `confirm_delete_file`).
  * Collapsible **Inspect CLI Command** showing exact `mkvmerge --split ...` command + 1-line note: *"Lossless split aligns to the nearest video keyframe."*

### B. Join / Append Sheet (2+ Files)
* **Entry point:**
  * Library multi-select `⋯` menu (when 2+ files are selected) → **Join / Append…**
* **Modal layout (responsive desktop & mobile sheet, `z-50`):**
  1. **Ordered Parts List (2..50 files):**
     * Natural-sorted initially (`Part1`, `Part2`, `CD1`, `CD2`) with **Up / Down reorder** & **Remove** controls, showing each part's resolution, video codec, audio summary, duration, and size.
  2. **Live Compatibility Preflight Banner** (`POST /api/files/join/preview`, <5ms from cached probe metadata):
     * **Compatible (Green):** Video codec, resolution, and audio layouts match — seamless lossless append.
     * **Warning (Amber):** Minor mismatch (e.g., extra subtitle track on Part 2) — warns clearly; still allowed.
     * **Incompatible (Red — Blocked):** Mismatched video codec or resolution (`HEVC 1080p` vs `H.264 720p`) — blocks guaranteed-to-fail append with a clear explanation.
  3. **Join Options & Output:**
     * Checkbox (default **ON**): **Add chapter markers at join points** (`--generate-chapters when-appending`).
     * Destination folder picker + output filename (smart cleaned default, e.g., `LOTR Part 1.mkv` + `LOTR Part 2.mkv` → `LOTR.mkv`, collision-checked).
     * Opt-in toggle (default **OFF**): **Delete original part files after join succeeds** (guarded by `confirm_delete_file`).
     * Combined duration/size summary + collapsible **Inspect CLI Command** preview.

---

## 2. Backend Architecture & Modularity

Strict single-responsibility segregation — zero monoliths, zero magic numbers:

1. **[NEW] `app/services/split_join_service.py`**:
   * `validate_split_config(...)`: validates cut points (strictly ascending, `0 < ts < duration`), kept segment filenames (unique, valid `.mkv`, no traversal/reserved markers), and size bounds (`>= 10 MB`).
   * `build_mkvmerge_split_command(source_path, staging_output_pattern, split_cfg)`:
     * **All segments kept (manual/timestamp cuts):** `--split timestamps:T1,T2,...`
     * **All segments kept (pure chapter cuts):** `--split chapters:all` or `--split chapters:N1,N2,...`
     * **Subset of segments kept (Trim / Skip / Extract):** `--split parts:S1-E1,S2-E2` (or `--split parts:S1-E1,+S2-E2` when `merge_kept_segments=True`)
     * **Size mode:** `--split size:<N>M`
   * `analyze_join_compatibility(media_rows)`: compares video codec, resolution, and audio tracks across all ordered parts → `compatible | warning | incompatible` with actionable diagnostics.
   * `build_mkvmerge_join_command(part_paths, output_tmp_path, join_cfg)`: uses MKVToolNix bracket append syntax `[ part1.mkv part2.mkv ... ]` + optional `--generate-chapters when-appending`.
   * `execute_split_job(...)`: runs `mkvmerge --gui-mode` with live `%` progress, stages outputs inside hidden `<dest>/.mkvforge_split_<jobid>/`, verifies **zero** filename collisions before committing all outputs atomically via `_move_without_overwrite`, optionally deletes original ONLY after all outputs exist on disk, probes new files into SQLite, invalidates folder caches, and deletes staging dir in `finally:`.
   * `execute_join_job(...)`: runs preflight checks, writes `<dest>/<Out>.mkv.mkvforge.tmp`, commits atomically via `_move_without_overwrite`, optionally deletes original parts ONLY after output is verified, cleans old DB rows, probes new file, invalidates folder caches, and cleans temp file in `finally:`.
2. **[NEW] `app/api/split_join.py`** (mounted under `/api/files`):
   * `POST /api/files/{file_id}/split/preview` — read-only planned outputs + disk check + exact CLI command.
   * `POST /api/files/{file_id}/split` — validates & enqueues `split` job (`202 Accepted`).
   * `POST /api/files/join/preview` — read-only compatibility report + planned output + disk check + exact CLI command.
   * `POST /api/files/join` — validates & enqueues `join` job (`202 Accepted`).
3. **`app/config.py`** (`AppConstants`), **`app/models/schemas.py`**, **`app/services/job_worker.py`**, **`app/services/preflight.py`**, **`app/services/job_summary.py`**:
   * Add `JOB_OP_SPLIT = "split"`, `JOB_OP_JOIN = "join"`, staging prefix `.mkvforge_split_`, limits & constants.
   * Route `split` and `join` to the `media` lane; lock **all** input part filepaths on `join` against concurrent edits/deletes.
   * Sweep orphaned `.mkvforge_split_*` staging directories during startup crash recovery.
   * Add disk-space preflight checks and crisp job summary chips (`Split · 4 parts`, `Trim · 00:02:15–01:42:00`, `Join · 2 parts`).

---

## 3. Frontend Architecture & Modularity

1. **`app/static/js/constants.js`**: Add frozen `SPLIT_JOIN` constants (modes, size presets, limits, compatibility states).
2. **`app/static/js/api.js`**: Add thin wrappers (`previewSplitFile`, `enqueueSplitFile`, `previewJoinFiles`, `enqueueJoinFiles`).
3. **[NEW] `app/static/js/split_join_engine.js`**: Pure zero-DOM helpers (segment builder from cut points, smart default filename generator for splits & joins, natural part sorting, timestamp/size validation — 100% Node-VM testable).
4. **[NEW] `app/static/js/split_join_controller.js`**: Dedicated Alpine controller mixin for `splitModal` (timeline scrubbing, 3-frame peek reusing existing frame fetcher pattern, Scan Scenes grid, From Chapters cuts, By Size mode, Undo stack, live CLI preview) and `joinModal` (reordering, live compatibility check, output naming, live CLI preview).
5. **`app/static/js/app.js`** & **`app/static/index.html`**: Wire mixin, entry points, responsive `splitModal` & `joinModal` markup (`z-50`, folder picker at `z-[60]`), and SSE completion handling.

---

## 4. Safety Guardrails & Exhaustive Tests

* **Non-destructive by default** (`delete_original: false`), atomic staging/commit (`_move_without_overwrite`), collision abort before moving anything, full cancellation & crash-recovery cleanup of `.mkvforge_split_*`, and cross-part locking on Join.
* **Tests:**
  * `tests/unit/test_split_join.py`: Schema validation, `mkvmerge` argv for all split/trim/merge/size/join modes, compatibility matrix, atomic execution/collision/cancel/crash-recovery tests, real `mkvmerge` round-trip test (skipped locally if `mkvmerge` absent, runs in Docker/CI), and Node VM tests for `split_join_engine.js` & `split_join_controller.js`.
  * `tests/integration/test_split_join_api.py`: Preview & enqueue endpoints, multi-part conflict guards, error paths, zero preview side effects.
  * `tests/unit/test_index_html_structure.py`: Balanced HTML, z-index stacking, modal landmarks, cache-busters.
  * Full regression pass: `pytest tests/unit/` + `pytest tests/integration/`.
