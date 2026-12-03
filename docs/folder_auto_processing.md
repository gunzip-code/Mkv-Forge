# Implementation Plan — Watch-Folder Auto-Processing (Inbox Rules)

Attach any saved **Batch Template** to an inbox folder (for example, `/downloads` → clean tags + add E-AC-3 5.1 + Save As to `/movies` + delete original after success) so newly arriving media files are processed automatically, safely, and hands-free.

---

## 1. Core Architectural Guardrails

Watch-folder automation can easily cause runaway loops, corrupted partial downloads, or accidental mass-processing if built naively. This design enforces **6 strict guardrails**:

1. **4-Layer Infinite-Loop Prevention**
   - **Save-time path validation:** Reject rules whose template has `output_mode = "save_as"` with `destination_folder` equal to the watched folder — or inside the watched folder when `include_subfolders = true` (e.g., watching `/downloads/**` and outputting to `/downloads/done`).
   - **Auto-ignore remux outputs:** Never trigger Inbox Rules on `*.remux.mkv` / `*.remux.<N>.mkv` outputs (`keep_both` artifacts), temp files (`*.mkvforge.*`), or split staging dirs (`.mkvforge_split_*`).
   - **Content-signature ledger (`inbox_rule_runs`):** Persist `(rule_id, filepath, size_bytes, mtime, template_updated_at, outcome, job_id)` in SQLite. Once a file fingerprint has been processed, skipped, or baselined for that rule + template version, it is never re-evaluated.
   - **Post-job output stamping + Batch Compiler convergence:** When `JobWorker` finishes an inbox-triggered job, stamp the committed output's `(filepath, size_bytes, mtime)` in `inbox_rule_runs` (`outcome = "output_of_rule"`) before releasing the watcher, and rely on `compile_batch_plans()` naturally returning `status = "skip"` ("Already matches rule") on already-clean files.

2. **Safe Arrival Detection (Handles Preserved `mtime` from `mv`, `rsync -a`, & Torrents)**
   - On rule creation (`process_existing = false`, the safe default), snapshot currently indexed `media_files` inside the watched folder into `inbox_rule_runs` as `outcome = "baseline_ignored"` in one atomic transaction.
   - Any *newly arriving* file spotted by `LibraryWatcher` (`WATCH_MODE=watch` or `WATCH_MODE=poll`) or folder reconcile triggers immediately — **even if `mv` or a torrent client preserved an older 2021 `mtime`!**
   - Existing files are never auto-processed unless the user explicitly clicks **`Run on Existing Files…`** (which opens the existing Batch Dry-Run Preview first).

3. **Download-In-Progress & Sample File Protection**
   - Reuses `LibraryWatcher._wait_for_stability()` (ignoring `.part`, `.!qB`, `.crdownload`, `.tmp`, `.uploading`, `.mkvforge.*`) **plus** an optional per-rule **`min_settle_sec`** quiet window (default `15s`, range `0–3600s`) verified before enqueueing.
   - Optional per-rule **filename filters**:
     - `include_extensions`: defaults to `["mkv", "mp4"]` (configurable subset of supported extensions).
     - `exclude_globs`: sensible default `["*sample*", "*trailer*"]` (case-insensitive `fnmatch` against filename) so Radarr/Sonarr/torrent sample clips are automatically ignored and logged as `ignored_filter`.
     - `min_file_size_mb`: optional minimum file size guard (default `0`, e.g. set `50 MB` to skip tiny extras/samples).

4. **Non-Destructive Collision Handling & Move Safety**
   - `collision_policy`: `"skip"` (default — never overwrites, logs `outcome = "conflict"` with clear reason in the Activity Log) or `"auto_rename"` (appends ` (2).mkv`, ` (3).mkv` cleanly using the existing suffix helper).
   - If the attached template has `delete_original = true` (move workflow `/downloads` → `/movies`), display an explicit warning badge (**`Deletes source after verified commit`**) in the rule editor; execution reuses `finalize_remux_output(..., delete_original=True)` which deletes the source *only* after the destination MKV is verified and committed.

5. **Deterministic Single-Rule Matching & Template Referential Integrity**
   - Enforce **at most one Inbox Rule per `folder_path`** (unique index on normalized folder path).
   - When multiple rules overlap via `include_subfolders = true` (e.g., `/downloads` and `/downloads/anime`), the **deepest matching enabled rule** (longest folder prefix) wins deterministically.
   - Deleting a Batch Template (`DELETE /api/templates/{id}`) that is currently referenced by any Inbox Rule returns **`409 Conflict`** naming the attached rule(s) so rules can never become orphaned.

6. **Transparent Observability & Zero Silent Failures**
   - Every evaluation writes a compact row to `inbox_rule_runs` (`queued`, `skipped`, `conflict`, `ignored_filter`, `error`, `baseline_ignored`) visible in the rule's **Activity Log** (capped/pruned cleanly to keep SQLite lean).
   - If `WATCH_MODE=off`, display a clear amber banner in the Inbox Rules UI explaining that automatic triggers require `WATCH_MODE=watch` or `poll` while keeping **Test (Dry-Run)** and **Run Now** fully usable.
   - Inbox-triggered jobs set `created_by_name = "Inbox: <Rule Name>"` so they are immediately recognizable in the Live Jobs Drawer and Job History.

---

## 2. Database Schema & Persistence

### [app/db/connection.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/db/connection.py) & [app/db/repositories.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/db/repositories.py)

Add two tables in `DatabaseManager.initialize()` (idempotent `CREATE TABLE IF NOT EXISTS`):

```sql
CREATE TABLE IF NOT EXISTS inbox_rules (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    name                TEXT NOT NULL,
    folder_path         TEXT NOT NULL UNIQUE,   -- Canonical display path, e.g. '/downloads'
    include_subfolders  INTEGER NOT NULL DEFAULT 0,
    template_id         INTEGER NOT NULL REFERENCES job_templates(id),
    enabled             INTEGER NOT NULL DEFAULT 1,
    min_settle_sec      INTEGER NOT NULL DEFAULT 15,
    min_file_size_mb    INTEGER NOT NULL DEFAULT 0,
    include_extensions  TEXT NOT NULL DEFAULT '["mkv","mp4"]',
    exclude_globs       TEXT NOT NULL DEFAULT '["*sample*","*trailer*"]',
    collision_policy    TEXT NOT NULL DEFAULT 'skip', -- 'skip' | 'auto_rename'
    last_triggered_at   TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS inbox_rule_runs (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id             INTEGER NOT NULL REFERENCES inbox_rules(id) ON DELETE CASCADE,
    filepath            TEXT NOT NULL,          -- Relative storage path
    filename            TEXT NOT NULL,
    size_bytes          INTEGER NOT NULL DEFAULT 0,
    mtime               REAL NOT NULL DEFAULT 0,
    template_updated_at TEXT NOT NULL DEFAULT '',
    outcome             TEXT NOT NULL,          -- 'queued' | 'skipped' | 'conflict' | 'ignored_filter' | 'error' | 'baseline_ignored' | 'output_of_rule'
    reason              TEXT,
    job_id              TEXT,
    created_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inbox_runs_lookup
    ON inbox_rule_runs(rule_id, filepath, size_bytes, mtime, template_updated_at);
CREATE INDEX IF NOT EXISTS idx_inbox_runs_rule_time
    ON inbox_rule_runs(rule_id, created_at DESC);
```

Add `InboxRuleRepository` in [app/db/repositories.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/db/repositories.py):
- `list_rules()`, `get_by_id(rule_id)`, `get_by_folder(folder_path)`, `list_by_template_id(template_id)`
- `create_rule(...)`, `update_rule(...)`, `toggle_enabled(rule_id, enabled)`, `delete_rule(rule_id)`
- `record_run(...)`, `record_baseline_files(rule_id, media_rows, template_updated_at)`, `has_recorded_fingerprint(...)`
- `list_runs(rule_id, limit=50)`, `get_rule_stats(rule_id)` (counts of `queued`, `skipped`, `conflict`, `error`), `prune_old_runs(rule_id, keep_latest=200)`

---

## 3. Backend Service, Schemas & API

### New & Modified Backend Modules

1. **[app/config.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/config.py)** — Add frozen `AppConstants` for Inbox Rules (zero magic numbers):
   - `INBOX_DEFAULT_SETTLE_SEC = 15`, `INBOX_MIN_SETTLE_SEC = 0`, `INBOX_MAX_SETTLE_SEC = 3600`
   - `INBOX_COLLISION_SKIP = "skip"`, `INBOX_COLLISION_AUTO_RENAME = "auto_rename"`
   - `INBOX_DEFAULT_EXTENSIONS = ("mkv", "mp4")`, `INBOX_DEFAULT_EXCLUDE_GLOBS = ("*sample*", "*trailer*")`
   - `INBOX_OUTCOME_*` constants, `INBOX_RUN_HISTORY_LIMIT = 200`, `INBOX_MAX_RULES = 50`.

2. **[app/models/schemas.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/models/schemas.py)** — Add Pydantic v2 schemas:
   - `InboxRuleUpsertRequest` (validates normalized `folder_path`, rejects root `"/"` unless explicitly allowed? Better: allow any valid folder inside `STORAGE_DIR` including subfolders, reject traversal/null bytes, validate `min_settle_sec`, `include_extensions`, `exclude_globs`, `collision_policy`).
   - `InboxRuleStats`, `InboxRuleResponse` (includes joined `template_name`, `template_output_mode`, `template_destination_folder`, `template_delete_original`, `stats`).
   - `InboxRuleListResponse` (includes `watch_mode` and `watcher_active` so UI shows the `WATCH_MODE=off` notice accurately).
   - `InboxRuleRunItem`, `InboxRuleRunsResponse`, `InboxRuleDryRunResponse` (reuses `BatchPreviewResponse`!).

3. **[NEW] [app/services/inbox_service.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/services/inbox_service.py)** — Single-responsibility rule matching, loop validation, evaluation, and auto-enqueue engine:
   - `validate_rule_against_template(folder_path, include_subfolders, rule_spec)` — enforces Guardrail #1 (rejects self-looping `destination_folder` inside watched scope).
   - `find_matching_rule(rel_filepath, enabled_rules)` — deepest matching enabled rule wins (Guardrail #5).
   - `matches_file_filters(media_row, rule)` — checks extension, `min_file_size_mb`, `*.remux*.mkv` skip, and `exclude_globs`.
   - `evaluate_file_for_inbox(media_row)` — called asynchronously after `LibraryWatcher` finishes probing a settled file:
     1. Finds deepest matching enabled rule; exits immediately if none.
     2. Checks `has_recorded_fingerprint()` (idempotency guard).
     3. Waits remaining `min_settle_sec` (re-verifying file still exists with unchanged `(size_bytes, mtime)`).
     4. Checks file filters (`ignored_filter` logged if excluded).
     5. Loads template `BatchRuleSpec` + global/owner `UserSettings`, runs `compile_batch_plans([media_row], rule_spec, ...)`.
     6. Handles `skip` (logs `"skipped"`), `conflict` (if `collision_policy == "auto_rename"`, retries with unique suffixed `output_path`; otherwise logs `"conflict"`), `error` (logs `"error"`), and `process` → calls `job_worker.enqueue_job(filepath=..., config=plan.job_config, created_by_name=f"Inbox: {rule['name']}")`, logs `"queued"`, updates `last_triggered_at`, and prunes old run logs.
   - `record_rule_output_fingerprint(filepath, storage_root)` — stamps completed job output into `inbox_rule_runs` (`outcome = "output_of_rule"`) if output lands in any watched folder.
   - `dry_run_rule(rule_id)` — runs `build_batch_preview_response` against current folder contents with zero side effects.

4. **[NEW] [app/api/inbox.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/api/inbox.py)** — REST router mounted in [app/main.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/main.py):
   - `GET /api/inbox-rules` — List all rules with stats, template metadata, and `watch_mode` status.
   - `POST /api/inbox-rules` — Create rule (validates folder exists or is safe inside storage, checks loop guard, snapshots existing files as `baseline_ignored`).
   - `PUT /api/inbox-rules/{rule_id}` — Update rule (re-validates loop guard).
   - `PATCH /api/inbox-rules/{rule_id}/toggle` — Quick Pause / Resume (`{ "enabled": true | false }`).
   - `DELETE /api/inbox-rules/{rule_id}` — Delete rule & cascade its run log.
   - `POST /api/inbox-rules/{rule_id}/dry-run` — Dry-run preview against files currently in the folder (`BatchPreviewResponse` + filter exclusions count).
   - `POST /api/inbox-rules/{rule_id}/run-now` — Explicitly evaluate and enqueue matching existing files in the folder (accepts optional `excluded_file_ids` from Dry-Run).
   - `GET /api/inbox-rules/{rule_id}/runs` — Paginated recent Activity Log (`queued` / `skipped` / `conflict` / `ignored_filter` / `error`).

5. **Minimal Hooks in Existing Services:**
   - [app/services/watcher.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/services/watcher.py): Accept optional `inbox_service: InboxRuleService | None = None`; right after `_process_settled_upsert` probes a file and emits `library_changed`, schedule `asyncio.create_task(self._inbox_service.evaluate_file_for_inbox(refreshed))` (non-blocking, tracked/cancelled cleanly on shutdown).
   - [app/services/job_worker.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/services/job_worker.py): On successful job completion, call `inbox_service.record_rule_output_fingerprint(result.output_rel_filepath)` so outputs never loop back.
   - [app/api/batch.py](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/api/batch.py): In `DELETE /api/templates/{template_id}`, check `inbox_repo.list_by_template_id(template_id)` and return `409 Conflict` if referenced; in `PUT /api/templates/{template_id}`, re-validate any attached Inbox Rules against loop safety before saving.

---

## 4. Frontend Modular Architecture & UX

### New & Modified Frontend Files (Zero Magic Numbers, Responsive, Inline Offline SVGs)
- **[NEW] [app/static/js/inbox_controller.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/inbox_controller.js)** — Dedicated Alpine controller mixin (reactive methods only, matching `chapters_controller.js` / `split_join_controller.js` pattern) managing:
  - `inboxRules` list + `inboxRulesByFolder` lookup map (for instant folder badges!).
  - `inboxModal` (Rules Manager + Create/Edit Rule form + Dry-Run preview + Activity Log drawer).
  - `openInboxManagerModal()`, `openInboxRuleEditorForFolder(folderPath)`, `saveInboxRule()`, `toggleInboxRuleEnabled(rule)`, `deleteInboxRule(rule)` (with app-styled confirmation), `runInboxRuleDryRun(rule)`, `runInboxRuleNow(rule)`, `loadInboxRuleRuns(rule)`.
- **[app/static/js/constants.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/constants.js)** & **[app/static/js/api.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/api.js)** — Add `INBOX` constants, `API.INBOX_RULES`, `NAV_HISTORY.LAYERS.INBOX_MODAL`, and typed fetch wrappers.
- **[app/static/js/app.js](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/js/app.js)** — Mix in `InboxCtrl.createMethods()`, load `inboxRules` on app boot alongside templates, wire Folder Picker (`purpose: "inbox_folder"`), Escape/mobile back-button layer, and `runContextMenuAction("inbox_rule")`.
- **[app/static/index.html](file:///Users/manojbiswas/Documents/Projects/Mkv-Forge/app/static/index.html)** — 4 clean, high-discoverability touchpoints:
  1. **Folder Context Menu** (`⋯` on any folder) → **`Auto-Process Rule…`** (right below `Batch Process Folder…`).
  2. **Library Folder Header Badge** → When viewing a folder covered by an Inbox Rule, show an interactive pill next to the folder breadcrumb: **`Auto: <Template>`** (green dot when active, amber `Paused` when disabled) — tapping opens that rule's status & Activity Log.
  3. **Settings → Automation / Watch Folders** (and a quick button in the Batch Studio header) → Opens the **Inbox Rules Manager** showing all configured rules, `WATCH_MODE` status banner, Pause/Resume switch, stats (`Queued · Skipped · Conflicts`), **Dry-Run**, **Run Now**, **Activity Log**, and **`+ New Inbox Rule`**.
  4. **Create / Edit Inbox Rule Sheet (`z-50`):**
     - Rule Name, Watched Folder (`Choose Folder…`), `Include subfolders` toggle.
     - Saved **Batch Template** dropdown (with live summary chips of what the template does — e.g. `Clear Title · + E-AC-3 5.1 · Save As → /movies` — plus an amber **`Deletes original after commit`** badge if `delete_original` is enabled, and a quick `+ Create Template in Batch Studio` link if none exist yet!).
     - Collapsible **Safety & Filters** section: Settle delay (`15s`), Collision policy (`Skip & log` vs `Auto-rename (2).mkv`), Extensions (`mkv`, `mp4`), Exclude globs (`*sample*, *trailer*`), Min file size (MB).
     - Live **`Test Rule (Dry-Run)`** preview before saving.

---

## 5. Exhaustive Verification & Test Plan

1. **Unit Tests — `[NEW] tests/unit/test_inbox_rules.py`:**
   - Schema validation (positive & negative: invalid folder traversal, negative settle time, bad collision policy, invalid extensions).
   - **Loop-prevention validation:** watching `/downloads` + saving to `/downloads`, watching `/downloads` (`include_subfolders=True`) + saving to `/downloads/done`, vs valid `/downloads` → `/movies` and valid `/downloads` (`include_subfolders=False`) → `/downloads/done`.
   - Deepest-prefix rule precedence (`/downloads/anime` beats `/downloads` with `include_subfolders=True`).
   - File filter matching (`*sample*`, `*trailer*`, `*.remux.mkv`, extension filter, `min_file_size_mb`).
   - Baseline snapshot ignoring pre-existing files while triggering newly arrived files with **old preserved `mtime` (e.g. 2020)**.
   - Idempotency ledger: same `(rule_id, filepath, size, mtime, template_updated_at)` never enqueues twice; editing template updates `template_updated_at` cleanly for future arrivals.
   - Collision policies: `"skip"` logs `conflict` without enqueuing; `"auto_rename"` computes unique ` (2).mkv` and enqueues.
   - Post-job output stamping (`output_of_rule`) prevents watcher echo re-processing.
   - Node VM tests for `inbox_controller.js` (create/edit/toggle/dry-run/run-now/activity log/folder badge lookup).

2. **Integration Tests — `[NEW] tests/integration/test_inbox_rules_api.py`:**
   - Full CRUD (`GET/POST/PUT/PATCH toggle/DELETE /api/inbox-rules`), duplicate folder `409`, loop-config `400`, missing template `404`.
   - Template deletion guard: `DELETE /api/templates/{id}` returns `409 Conflict` while attached to an Inbox Rule, and succeeds once rule is deleted.
   - Template edit loop guard: updating an attached template to output back into its watched folder returns `400`.
   - End-to-end watcher-to-inbox trigger test: drop a new file into `/downloads` → `LibraryWatcher._process_settled_upsert` probes it → `InboxRuleService` compiles template and enqueues a job in `JobRepository` with `created_by_name == "Inbox: ..."`, while pre-existing baselined files and `*sample*.mkv` are not queued.
   - `POST /api/inbox-rules/{id}/dry-run` (zero side effects) + `POST /api/inbox-rules/{id}/run-now` + `GET /api/inbox-rules/{id}/runs`.

3. **HTML Structure & Full Regression Suites:**
   - Update `tests/unit/test_index_html_structure.py` with Inbox Rules landmarks, cache-busters, balanced tags, zero forbidden emojis, and design-system compliance.
   - Rebuild `app/static/css/app.css` via `./.tools/tailwindcss`, run `node --check`, and run full `pytest tests/unit/` and `pytest tests/integration/`.

---

## Open Decisions for Your Approval
Before implementing, please confirm (or tweak) these 3 defaults:
1. **Default `min_settle_sec`:** `15s` (on top of `LibraryWatcher`'s `watch_debounce_sec`, configurable `0–3600s` per rule).
2. **Default `exclude_globs`:** `["*sample*", "*trailer*"]` (configurable per rule).
3. **UI Navigation Home:** Manage all Inbox Rules inside **Settings → Automation (Inbox Rules)** *plus* quick contextual access via **Folder Context Menu (`Auto-Process Rule…`)** and the **Folder Header `Auto: <Template>` pill** (keeps the slim left sidebar uncluttered).
