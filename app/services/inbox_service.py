"""Watch-Folder Auto-Processing (Inbox Rules) service.

Evaluates newly settled media files against folder-scoped Batch Templates with:
- Multi-rule folder cycle validation (single-rule self-loops & multi-rule cycles).
- Non-root folder enforcement and 1-rule-per-folder uniqueness.
- In-flight `(rule_id, rel_filepath)` settle-window deduplication and post-sleep
  re-verification of rule enabled state, file stability, and active-job locks.
- Safe content-fingerprint ledger (`inbox_rule_runs`) with baseline snapshots
  (handles preserved old `mtime` on `mv`/`rsync`/torrents) and post-job output
  stamping to prevent infinite re-processing loops.
"""

from __future__ import annotations

import asyncio
import fnmatch
import json
import logging
import os
import re
import time
from pathlib import Path, PurePosixPath
from typing import Any, Sequence

from app.config import AppConstants, Settings
from app.db.repositories import (
    InboxRuleRepository,
    JobRepository,
    MediaFileRepository,
    TemplateRepository,
)
from app.models.schemas import (
    BatchFileOverride,
    BatchRuleSpec,
    InboxRuleDryRunResponse,
    InboxRuleRunNowResponse,
    JobConfig,
    normalize_inbox_folder_path,
)
from app.services.batch_compiler import (
    build_batch_preview_response,
    compile_batch_plans,
)
from app.services.job_worker import DuplicateJobError, JobWorker
from app.services.user_settings import UserSettingsService
from app.utils.paths import (
    PathSafetyError,
    extract_folder,
    is_mkvforge_staging_path,
    is_mkvforge_temp_file,
    safe_resolve_path,
    to_relative_storage_path,
)

logger = logging.getLogger(__name__)

_REMUX_OUTPUT_RE = re.compile(
    rf"{re.escape(AppConstants.KEEP_BOTH_INFIX)}(?:\.\d+)?{re.escape(AppConstants.EXT_MKV)}$",
    re.IGNORECASE,
)
_COLLISION_NUM_RE = re.compile(r"\s*\((\d+)\)$")
_MAX_AUTO_RENAME_ATTEMPTS: int = 200


class InboxRuleValidationError(ValueError):
    """Raised when an Inbox Rule or attached template violates safety/cycle invariants."""


def _normalize_display_folder_allow_root(raw: str | None) -> str:
    """Normalize a display folder path (allowing `/` for template destinations)."""
    cleaned = str(raw or "/").strip().replace("\\", "/")
    segments = [s.strip() for s in cleaned.split("/") if s.strip() and s.strip() != "."]
    return "/" if not segments else "/" + "/".join(segments)


def folder_matches_scope(
    candidate_folder: str,
    watch_folder: str,
    include_subfolders: bool,
) -> bool:
    """Return True iff `candidate_folder` is matched by `(watch_folder, include_subfolders)`."""
    cand = _normalize_display_folder_allow_root(candidate_folder)
    watch = _normalize_display_folder_allow_root(watch_folder)
    if cand == watch:
        return True
    if include_subfolders:
        return cand.startswith(f"{watch}/")
    return False


def _parse_template_rule_spec(raw_json: str | dict[str, Any] | None) -> BatchRuleSpec:
    if isinstance(raw_json, dict):
        return BatchRuleSpec.model_validate(raw_json)
    if not raw_json:
        return BatchRuleSpec()
    return BatchRuleSpec.model_validate(json.loads(str(raw_json)))


def resolve_effective_rule_spec(
    template_spec: BatchRuleSpec,
    rule: dict[str, Any] | None,
) -> BatchRuleSpec:
    """Resolve effective `BatchRuleSpec` by applying any per-rule output override on top of template defaults."""
    if not rule:
        return template_spec
    mode_override = rule.get("output_mode_override")
    if not mode_override:
        return template_spec
    if mode_override == AppConstants.OUTPUT_MODE_SAVE_AS:
        dest = _normalize_display_folder_allow_root(rule.get("destination_folder_override"))
        del_orig = bool(rule.get("delete_original_override"))
        return template_spec.model_copy(
            update={
                "output_mode": AppConstants.OUTPUT_MODE_SAVE_AS,
                "destination_folder": dest,
                "delete_original": del_orig,
            }
        )
    return template_spec.model_copy(
        update={
            "output_mode": str(mode_override),
            "destination_folder": None,
            "delete_original": False,
        }
    )


def validate_rule_graph_acyclic(
    *,
    all_rules: Sequence[dict[str, Any]],
    candidate_rule: dict[str, Any] | None = None,
    candidate_rule_spec: BatchRuleSpec | None = None,
    updated_template_id: int | None = None,
    updated_template_spec: BatchRuleSpec | None = None,
) -> None:
    """Verify no single-rule self-loop or multi-rule folder cycle exists (Guardrails #3 & #4).

    Builds a directed graph where edge `A -> B` exists whenever rule `A`'s effective output spec
    uses `output_mode == "save_as"` and writes into a `destination_folder` watched by rule `B`.
    Raises `InboxRuleValidationError` with the exact cycle path if any loop is found.
    """
    nodes: list[dict[str, Any]] = []
    cand_id = candidate_rule.get("id") if candidate_rule is not None else None

    for existing in all_rules:
        if cand_id is not None and existing.get("id") == cand_id:
            continue
        folder = normalize_inbox_folder_path(str(existing["folder_path"]))
        if (
            updated_template_id is not None
            and int(existing["template_id"]) == int(updated_template_id)
            and updated_template_spec is not None
        ):
            base_spec = updated_template_spec
        else:
            base_spec = _parse_template_rule_spec(existing.get("template_rule_json"))
        spec = resolve_effective_rule_spec(base_spec, existing)
        nodes.append(
            {
                "key": f"rule:{existing['id']}",
                "folder_path": folder,
                "include_subfolders": bool(existing.get("include_subfolders")),
                "spec": spec,
            }
        )

    if candidate_rule is not None:
        folder = normalize_inbox_folder_path(str(candidate_rule["folder_path"]))
        base_spec = (
            candidate_rule_spec
            if candidate_rule_spec is not None
            else _parse_template_rule_spec(candidate_rule.get("template_rule_json"))
        )
        spec = resolve_effective_rule_spec(base_spec, candidate_rule)
        nodes.append(
            {
                "key": f"rule:{cand_id if cand_id is not None else 'new'}",
                "folder_path": folder,
                "include_subfolders": bool(candidate_rule.get("include_subfolders")),
                "spec": spec,
            }
        )

    # Build adjacency list: edge A -> B iff A outputs via save_as into B's watched scope
    adjacency: dict[str, list[str]] = {n["key"]: [] for n in nodes}
    folder_by_key: dict[str, str] = {n["key"]: n["folder_path"] for n in nodes}

    for src in nodes:
        src_spec: BatchRuleSpec = src["spec"]
        if src_spec.output_mode != AppConstants.OUTPUT_MODE_SAVE_AS:
            continue
        dest_folder = _normalize_display_folder_allow_root(src_spec.destination_folder)
        for dst in nodes:
            if folder_matches_scope(
                dest_folder, dst["folder_path"], dst["include_subfolders"]
            ):
                if src["key"] == dst["key"]:
                    raise InboxRuleValidationError(
                        f"Loop detected: rule on {src['folder_path']} cannot write "
                        f"outputs into its own watched folder ({dest_folder})."
                    )
                adjacency[src["key"]].append(dst["key"])

    # 3-color DFS to detect any multi-rule cycle (A -> B -> A or A -> B -> C -> A)
    UNVISITED, VISITING, VISITED = 0, 1, 2
    state: dict[str, int] = {k: UNVISITED for k in adjacency}
    stack: list[str] = []

    def _dfs(node_key: str) -> None:
        state[node_key] = VISITING
        stack.append(node_key)
        for nxt in adjacency[node_key]:
            if state[nxt] == VISITING:
                cycle_start = stack.index(nxt)
                cycle_keys = [*stack[cycle_start:], nxt]
                cycle_chain = " → ".join(folder_by_key[k] for k in cycle_keys)
                raise InboxRuleValidationError(
                    f"Multi-rule loop detected ({cycle_chain}). Choose a destination "
                    "folder that does not feed back into another watched folder."
                )
            if state[nxt] == UNVISITED:
                _dfs(nxt)
        stack.pop()
        state[node_key] = VISITED

    for key in adjacency:
        if state[key] == UNVISITED:
            _dfs(key)


def find_matching_rule(
    rel_filepath: str,
    rules: Sequence[dict[str, Any]],
) -> dict[str, Any] | None:
    """Return the deepest enabled Inbox Rule whose folder scope matches `rel_filepath`."""
    file_folder = _normalize_display_folder_allow_root(extract_folder(rel_filepath))
    best: dict[str, Any] | None = None
    best_depth = -1
    for rule in rules:
        if not rule.get("enabled"):
            continue
        watch_folder = _normalize_display_folder_allow_root(str(rule.get("folder_path") or ""))
        if watch_folder == "/":
            continue
        if not folder_matches_scope(
            file_folder, watch_folder, bool(rule.get("include_subfolders"))
        ):
            continue
        depth = len(watch_folder)
        if depth > best_depth:
            best_depth = depth
            best = rule
    return best


def matches_file_filters(
    media_row: dict[str, Any],
    rule: dict[str, Any],
) -> tuple[bool, str | None]:
    """Return `(True, None)` if `media_row` passes all Inbox Rule filters, else `(False, reason)`."""
    rel_fp = str(media_row.get("filepath") or "")
    filename = str(media_row.get("filename") or Path(rel_fp).name)

    if not rel_fp or is_mkvforge_staging_path(rel_fp) or is_mkvforge_temp_file(Path(filename)):
        return False, "Internal MKV Forge temporary or staging artifact"

    if _REMUX_OUTPUT_RE.search(filename):
        return False, "Ignored MKV Forge .remux.mkv output file"

    ext = Path(filename).suffix.lower().lstrip(".")
    allowed_exts = {
        str(e).strip().lower().lstrip(".")
        for e in (rule.get("include_extensions") or AppConstants.INBOX_DEFAULT_EXTENSIONS)
        if str(e).strip()
    }
    if ext not in allowed_exts:
        return False, f"Extension .{ext or 'none'} not in rule filter ({', '.join(sorted(allowed_exts))})"

    min_mb = int(rule.get("min_file_size_mb") or 0)
    size_bytes = int(media_row.get("size_bytes") or 0)
    if min_mb > 0 and size_bytes < min_mb * AppConstants.BYTES_PER_MIB:
        return False, f"File size below minimum threshold ({min_mb} MB)"

    lower_name = filename.lower()
    for raw_pat in rule.get("exclude_globs") or ():
        pat = str(raw_pat or "").strip().lower()
        if pat and fnmatch.fnmatchcase(lower_name, pat):
            return False, f"Filename matched exclude pattern {raw_pat!r}"

    return True, None


def scan_disk_baseline_files_sync(
    folder_path: str,
    storage_root: Path,
    *,
    include_subfolders: bool,
) -> list[dict[str, Any]]:
    """Fast stat-only disk scan returning pre-existing media files for rule baselining (Eng #4).

    Skips symlinks, hidden entries/directories (e.g. `.mkvforge_split_*`, `.DS_Store`),
    internal MKV Forge staging/temp artifacts, and non-media files.
    """
    rel_dir = folder_path.strip().lstrip("/")
    if not rel_dir:
        return []
    try:
        root_dir = safe_resolve_path(rel_dir, storage_root, allow_root=False)
    except PathSafetyError:
        return []
    if not root_dir.is_dir():
        return []

    media_exts = {
        f".{ext.lower().lstrip('.')}"
        for ext in AppConstants.INBOX_ALLOWED_EXTENSIONS
    }
    results: list[dict[str, Any]] = []
    stack: list[Path] = [root_dir]

    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    name = entry.name
                    if not name or name.startswith("."):
                        continue
                    try:
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            if include_subfolders:
                                sub_path = Path(entry.path)
                                sub_rel = to_relative_storage_path(sub_path, storage_root)
                                if not is_mkvforge_staging_path(sub_rel):
                                    stack.append(sub_path)
                            continue
                        if not entry.is_file(follow_symlinks=False):
                            continue
                    except OSError:
                        continue

                    entry_path = Path(entry.path)
                    if is_mkvforge_temp_file(entry_path):
                        continue
                    if entry_path.suffix.lower() not in media_exts:
                        continue
                    try:
                        rel_fp = to_relative_storage_path(entry_path, storage_root)
                        if is_mkvforge_staging_path(rel_fp):
                            continue
                        st = entry.stat(follow_symlinks=False)
                    except (PathSafetyError, OSError):
                        continue

                    results.append(
                        {
                            "filepath": rel_fp,
                            "filename": name,
                            "size_bytes": int(st.st_size),
                            "mtime": float(st.st_mtime),
                        }
                    )
        except OSError:
            continue

    return results


def compute_unique_auto_rename_output(
    rel_output_path: str,
    storage_root: Path,
    *,
    reserved_rel_paths: set[str] | None = None,
) -> str:
    """Return a non-colliding relative `.mkv` output path by appending ` (2)`, ` (3)`, ...

    Checks BOTH existing files on disk AND `reserved_rel_paths` (pending active/queued jobs
    or earlier files in the same Dry-Run / Run Now batch) to eliminate TOCTOU races (Eng #2).
    """
    posix = PurePosixPath(rel_output_path.strip().lstrip("/"))
    parent_prefix = "" if str(posix.parent) == "." else f"{posix.parent}/"
    stem = posix.stem or "output"
    suffix = posix.suffix or AppConstants.EXT_MKV
    reserved_lower = {
        str(p).strip().lstrip("/").lower()
        for p in (reserved_rel_paths or ())
        if str(p).strip()
    }

    match = _COLLISION_NUM_RE.search(stem)
    if match:
        base_stem = stem[: match.start()].strip() or "output"
        counter = int(match.group(1)) + 1
    else:
        base_stem = stem
        counter = 2

    for _ in range(_MAX_AUTO_RENAME_ATTEMPTS):
        cand_rel = f"{parent_prefix}{base_stem} ({counter}){suffix}"
        abs_cand = safe_resolve_path(cand_rel, storage_root)
        if not abs_cand.exists() and cand_rel.lower() not in reserved_lower:
            return cand_rel
        counter += 1

    raise InboxRuleValidationError(
        f"Unable to find an unused auto-rename filename for {rel_output_path!r}"
    )


class InboxRuleService:
    """Coordinates live watcher auto-processing, dry-run previews, and manual Run Now."""

    def __init__(
        self,
        *,
        settings: Settings,
        inbox_repo: InboxRuleRepository,
        template_repo: TemplateRepository,
        media_repo: MediaFileRepository,
        job_repo: JobRepository,
        job_worker: JobWorker,
        user_settings_service: UserSettingsService,
        scanner: Any | None = None,
    ) -> None:
        self._settings = settings
        self._inbox_repo = inbox_repo
        self._template_repo = template_repo
        self._media_repo = media_repo
        self._job_repo = job_repo
        self._job_worker = job_worker
        self._user_settings_service = user_settings_service
        self._scanner = scanner

        # Guardrail #2: track in-flight (rule_id, rel_filepath) evaluations across settle sleep
        self._inflight_keys: set[tuple[int, str]] = set()
        self._active_tasks: set[asyncio.Task[Any]] = set()
        # Serialize compile -> output-reservation -> enqueue -> record_run under 100+ file bursts
        self._eval_lock = asyncio.Lock()
        self._runs_since_prune: dict[int, int] = {}
        self._reconcile_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    def start_reconciliation_loop(self) -> None:
        """Start background startup + periodic reconciliation sweep for enabled rules.

        Recovers files stranded across restarts/crashes, offline drops, or OS watcher
        queue overflows. Only runs when live filesystem watching (`watch` or `poll`) is active.
        """
        if self._settings.watch_mode == AppConstants.WATCH_MODE_OFF:
            return
        self._stop_event.clear()
        if self._reconcile_task is not None and not self._reconcile_task.done():
            return
        self._reconcile_task = asyncio.create_task(self._reconcile_loop())

    async def _reconcile_loop(self) -> None:
        try:
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=AppConstants.INBOX_RECONCILE_STARTUP_DELAY_SEC,
                )
                return
            except asyncio.TimeoutError:
                pass

            while not self._stop_event.is_set():
                try:
                    recovered = await self.reconcile_enabled_rules()
                    if recovered > 0:
                        logger.info(
                            "Automation reconciliation recovered %d untracked file(s)",
                            recovered,
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Automation reconciliation sweep failed: %s", exc)

                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=AppConstants.INBOX_RECONCILE_INTERVAL_SEC,
                    )
                    return
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            raise

    async def shutdown(self) -> None:
        """Cancel reconciliation loop and any pending settle-wait tasks cleanly on shutdown."""
        self._stop_event.set()
        if self._reconcile_task is not None and not self._reconcile_task.done():
            self._reconcile_task.cancel()
            await asyncio.gather(self._reconcile_task, return_exceptions=True)
        self._reconcile_task = None
        for task in list(self._active_tasks):
            if not task.done():
                task.cancel()
        if self._active_tasks:
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
            self._active_tasks.clear()
        self._inflight_keys.clear()

    def schedule_file_evaluation(
        self,
        media_row: dict[str, Any],
        *,
        skip_settle_wait: bool = False,
    ) -> None:
        """Non-blocking entry point invoked by `LibraryWatcher` or post-job cascade."""
        if self._stop_event.is_set() or not media_row:
            return
        task = asyncio.create_task(
            self.evaluate_file_for_inbox(media_row, skip_settle_wait=skip_settle_wait)
        )
        self._active_tasks.add(task)
        task.add_done_callback(self._active_tasks.discard)

    async def _maybe_prune_old_runs(self, rule_id: int, *, force: bool = False) -> None:
        """Throttle `prune_old_runs()` so 100-file bursts don't run 100 redundant DELETE scans."""
        next_count = self._runs_since_prune.get(rule_id, 0) + 1
        if force or next_count >= AppConstants.INBOX_PRUNE_EVERY_N_RUNS:
            self._runs_since_prune[rule_id] = 0
            await asyncio.to_thread(self._inbox_repo.prune_old_runs, rule_id)
        else:
            self._runs_since_prune[rule_id] = next_count

    def _compile_single_plan_sync(
        self,
        media_row: dict[str, Any],
        rule: dict[str, Any],
        rule_spec: BatchRuleSpec,
        *,
        output_filename_override: str | None = None,
    ) -> Any:
        user_prefs = self._user_settings_service.get(user_id=None)
        active_filepaths = self._job_repo.list_active_filepaths()
        overrides: dict[int, BatchFileOverride] | None = None
        if output_filename_override:
            overrides = {
                int(media_row["id"]): BatchFileOverride(
                    output_filename=output_filename_override,
                )
            }
        plans = compile_batch_plans(
            [media_row],
            rule_spec,
            active_job_filepaths=active_filepaths,
            storage_root=self._settings.storage_dir,
            user_preferred_language=user_prefs.preferred_language,
            smart_fill_track_format=user_prefs.smart_fill_track_format,
            default_audio_quality=user_prefs.default_audio_quality,
            file_overrides=overrides,
        )
        return plans[0] if plans else None

    def _collect_reserved_output_paths_sync(self) -> set[str]:
        """Collect normalized relative output paths already claimed by active/queued jobs (Eng #2)."""
        reserved: set[str] = set()
        raw_configs = self._job_repo.list_active_and_queued_configs()
        for raw_json in raw_configs:
            if not raw_json:
                continue
            try:
                parsed = json.loads(raw_json)
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(parsed, dict):
                continue
            out_path = str(parsed.get("output_path") or "").strip().lstrip("/")
            if out_path:
                reserved.add(out_path.lower())
        return reserved

    async def _record_failed_automation_job_log(
        self,
        *,
        filepath: str,
        config_json: str,
        error_message: str,
        stage: str,
        created_by_name: str,
        output_filepath: str | None = None,
    ) -> str | None:
        """Record an Automation conflict/error into Jobs History so users see it immediately in Jobs & Drawer."""
        recorder = getattr(self._job_worker, "record_failed_automation_job", None)
        if recorder is None:
            return None
        try:
            row = await recorder(
                filepath=filepath,
                config_json=config_json,
                error_message=error_message,
                stage=stage,
                output_filepath=output_filepath,
                created_by_name=created_by_name,
            )
            if isinstance(row, dict) and row.get("id"):
                return str(row["id"])
        except Exception as exc:
            logger.warning(
                "Failed to record automation failure in job history for %s: %s",
                filepath,
                exc,
            )
        return None

    async def evaluate_file_for_inbox(
        self,
        media_row: dict[str, Any],
        *,
        skip_settle_wait: bool = False,
        explicit_rule_id: int | None = None,
        ignore_fingerprint: bool = False,
        reserved_outputs: set[str] | None = None,
    ) -> str | None:
        """Evaluate one `media_row` against matching Inbox Rule and enqueue if actionable.

        Returns the recorded outcome (`queued`, `skipped`, `conflict`, `ignored_filter`, `error`)
        or `None` if no rule matched / already handled / aborted during settle window.
        """
        rel_fp = str(media_row.get("filepath") or "").strip().lstrip("/")
        if not rel_fp:
            return None

        if explicit_rule_id is not None:
            rule = await asyncio.to_thread(self._inbox_repo.get_by_id, explicit_rule_id)
        else:
            enabled_rules = await asyncio.to_thread(
                self._inbox_repo.list_rules, enabled_only=True
            )
            rule = find_matching_rule(rel_fp, enabled_rules)

        if rule is None:
            return None

        rule_id = int(rule["id"])
        inflight_key = (rule_id, rel_fp)
        # Guardrail #2: prevent duplicate concurrent evaluations during settle sleep / Run Now
        if inflight_key in self._inflight_keys:
            logger.debug("Inbox rule #%d already evaluating %s; skipping duplicate", rule_id, rel_fp)
            return None

        self._inflight_keys.add(inflight_key)
        try:
            initial_size = int(media_row.get("size_bytes") or 0)
            initial_mtime = float(media_row.get("mtime") or 0.0)
            initial_tpl_ts = str(rule.get("template_updated_at") or "")

            if not ignore_fingerprint:
                already_seen = await asyncio.to_thread(
                    self._inbox_repo.has_recorded_fingerprint,
                    rule_id=rule_id,
                    filepath=rel_fp,
                    size_bytes=initial_size,
                    mtime=initial_mtime,
                    template_updated_at=initial_tpl_ts,
                )
                if already_seen:
                    return None

            settle_sec = int(rule.get("min_settle_sec") or 0)
            if not skip_settle_wait and settle_sec > 0:
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=float(settle_sec)
                    )
                    return None  # App shutting down
                except asyncio.TimeoutError:
                    pass

            if self._stop_event.is_set():
                return None

            # Serialize compile -> output-reservation -> enqueue -> record_run so 100+ file
            # bursts never race on `auto_rename` output names or cause SQLite lock storms.
            async with self._eval_lock:
                if self._stop_event.is_set():
                    return None

                # Guardrail #2: Re-fetch rule after sleeping — abort if paused or deleted
                fresh_rule = await asyncio.to_thread(self._inbox_repo.get_by_id, rule_id)
                if fresh_rule is None:
                    return None
                if explicit_rule_id is None and not fresh_rule.get("enabled"):
                    logger.info(
                        "Inbox rule #%d paused during settle window; skipping %s",
                        rule_id,
                        rel_fp,
                    )
                    return None
                rule = fresh_rule

                # Verify file still exists on disk and remained quiet across settle window
                try:
                    abs_path = await asyncio.to_thread(
                        safe_resolve_path, rel_fp, self._settings.storage_dir
                    )
                    st = await asyncio.to_thread(abs_path.stat)
                except (PathSafetyError, OSError):
                    return None

                if not skip_settle_wait and settle_sec > 0:
                    if (
                        int(st.st_size) != initial_size
                        or abs(float(st.st_mtime) - initial_mtime)
                        > AppConstants.MTIME_TOLERANCE_SEC
                    ):
                        logger.debug(
                            "File %s changed during inbox settle window; deferring to next event",
                            rel_fp,
                        )
                        return None

                fresh_row = await asyncio.to_thread(
                    self._media_repo.get_by_filepath, rel_fp
                )
                if fresh_row is None:
                    return None
                if (
                    str(fresh_row.get("scan_status") or AppConstants.FILE_SCAN_STATUS_READY)
                    != AppConstants.FILE_SCAN_STATUS_READY
                ):
                    return None

                size_now = int(fresh_row.get("size_bytes") or st.st_size)
                mtime_now = float(fresh_row.get("mtime") or st.st_mtime)
                tpl_updated_at = str(rule.get("template_updated_at") or "")
                filename = str(fresh_row.get("filename") or abs_path.name)

                if not ignore_fingerprint:
                    already_seen = await asyncio.to_thread(
                        self._inbox_repo.has_recorded_fingerprint,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                    )
                    if already_seen:
                        return None

                # Guardrail #2: Re-check active job lock before compiling/enqueueing
                active_job = await asyncio.to_thread(
                    self._job_repo.get_active_job_for_filepath, rel_fp
                )
                if active_job is not None:
                    return None

                # Check per-rule filters (extensions, min size, exclude globs, .remux.mkv)
                passed, filter_reason = matches_file_filters(fresh_row, rule)
                if not passed:
                    await asyncio.to_thread(
                        self._inbox_repo.record_run,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        filename=filename,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                        outcome=AppConstants.INBOX_OUTCOME_IGNORED_FILTER,
                        reason=filter_reason,
                    )
                    await self._maybe_prune_old_runs(rule_id)
                    return AppConstants.INBOX_OUTCOME_IGNORED_FILTER

                created_by = f"{AppConstants.INBOX_CREATED_BY_PREFIX}{rule['name']}"[:120]

                try:
                    base_rule_spec = _parse_template_rule_spec(rule.get("template_rule_json"))
                    rule_spec = resolve_effective_rule_spec(base_rule_spec, rule)
                except Exception as exc:
                    err_msg = f"Invalid template rule: {exc}"
                    failed_job_id = await self._record_failed_automation_job_log(
                        filepath=rel_fp,
                        config_json="{}",
                        error_message=err_msg,
                        stage=AppConstants.INBOX_OUTCOME_ERROR,
                        created_by_name=created_by,
                    )
                    await asyncio.to_thread(
                        self._inbox_repo.record_run,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        filename=filename,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                        outcome=AppConstants.INBOX_OUTCOME_ERROR,
                        reason=err_msg,
                        job_id=failed_job_id,
                    )
                    await self._maybe_prune_old_runs(rule_id)
                    return AppConstants.INBOX_OUTCOME_ERROR

                plan = await asyncio.to_thread(
                    self._compile_single_plan_sync, fresh_row, rule, rule_spec
                )
                if plan is None:
                    return None

                # Check against pending queued/active job outputs as well as disk files (Eng #2)
                reserved_now = await asyncio.to_thread(
                    self._collect_reserved_output_paths_sync
                )
                if reserved_outputs:
                    reserved_now |= {
                        p.strip().lstrip("/").lower() for p in reserved_outputs if p
                    }

                has_queue_collision = bool(
                    plan.output_rel_path
                    and rule_spec.output_mode == AppConstants.OUTPUT_MODE_SAVE_AS
                    and plan.output_rel_path.strip().lstrip("/").lower() in reserved_now
                )
                effective_collision_error = (
                    plan.collision_error
                    or (
                        f"Destination path already claimed by another queued job: {PurePosixPath(plan.output_rel_path).name}"
                        if has_queue_collision and plan.output_rel_path
                        else None
                    )
                )

                # Handle destination collision with optional auto-rename policy
                if (
                    effective_collision_error
                    and rule.get("collision_policy") == AppConstants.INBOX_COLLISION_AUTO_RENAME
                    and plan.output_rel_path
                ):
                    try:
                        new_rel = await asyncio.to_thread(
                            compute_unique_auto_rename_output,
                            plan.output_rel_path,
                            self._settings.storage_dir,
                            reserved_rel_paths=reserved_now,
                        )
                        new_filename = PurePosixPath(new_rel).name
                        plan = await asyncio.to_thread(
                            self._compile_single_plan_sync,
                            fresh_row,
                            rule,
                            rule_spec,
                            output_filename_override=new_filename,
                        )
                        if plan is not None and not plan.collision_error:
                            effective_collision_error = None
                            if reserved_outputs is not None:
                                reserved_outputs.add(new_rel.strip().lstrip("/").lower())
                    except Exception as exc:
                        logger.warning(
                            "Inbox auto-rename failed for %s (rule #%d): %s",
                            rel_fp,
                            rule_id,
                            exc,
                        )
                    if plan is None:
                        return None

                if effective_collision_error:
                    conflict_msg = (
                        f"Destination conflict: {effective_collision_error} "
                        f"(remove the existing file and click Run Now on rule {rule['name']!r}, "
                        "or switch the rule collision policy to Auto-rename)"
                    )
                    cfg_json = (
                        plan.job_config.model_dump_json()
                        if plan.job_config is not None
                        else json.dumps(
                            {
                                "output_mode": rule_spec.output_mode,
                                "output_path": plan.output_rel_path,
                                "delete_original": bool(rule_spec.delete_original),
                            }
                        )
                    )
                    failed_job_id = await self._record_failed_automation_job_log(
                        filepath=rel_fp,
                        config_json=cfg_json,
                        error_message=conflict_msg,
                        stage=AppConstants.INBOX_OUTCOME_CONFLICT,
                        output_filepath=plan.output_rel_path,
                        created_by_name=created_by,
                    )
                    await asyncio.to_thread(
                        self._inbox_repo.record_run,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        filename=filename,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                        outcome=AppConstants.INBOX_OUTCOME_CONFLICT,
                        reason=effective_collision_error,
                        job_id=failed_job_id,
                    )
                    await self._maybe_prune_old_runs(rule_id)
                    return AppConstants.INBOX_OUTCOME_CONFLICT

                if plan.action != AppConstants.BATCH_PLAN_ACTION_ENQUEUE:
                    await asyncio.to_thread(
                        self._inbox_repo.record_run,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        filename=filename,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                        outcome=AppConstants.INBOX_OUTCOME_SKIPPED,
                        reason=plan.reason or "Already matches template",
                    )
                    await self._maybe_prune_old_runs(rule_id)
                    return AppConstants.INBOX_OUTCOME_SKIPPED

                if plan.job_config is None:
                    err_msg = plan.reason or "Unable to compile job"
                    failed_job_id = await self._record_failed_automation_job_log(
                        filepath=rel_fp,
                        config_json="{}",
                        error_message=err_msg,
                        stage=AppConstants.INBOX_OUTCOME_ERROR,
                        created_by_name=created_by,
                    )
                    await asyncio.to_thread(
                        self._inbox_repo.record_run,
                        rule_id=rule_id,
                        filepath=rel_fp,
                        filename=filename,
                        size_bytes=size_now,
                        mtime=mtime_now,
                        template_updated_at=tpl_updated_at,
                        outcome=AppConstants.INBOX_OUTCOME_ERROR,
                        reason=err_msg,
                        job_id=failed_job_id,
                    )
                    await self._maybe_prune_old_runs(rule_id)
                    return AppConstants.INBOX_OUTCOME_ERROR

                # Persist originating rule_id directly on JobConfig so lineage survives
                # any run-history pruning even under 200+ file backlogs.
                job_config_with_lineage = plan.job_config.model_copy(
                    update={"automation_rule_id": rule_id}
                )
                try:
                    job_row = await self._job_worker.enqueue_job(
                        filepath=rel_fp,
                        config=job_config_with_lineage,
                        created_by_user_id=None,
                        created_by_name=created_by,
                    )
                except DuplicateJobError:
                    return None

                job_id = str(job_row["id"])
                if reserved_outputs is not None and plan.output_rel_path:
                    reserved_outputs.add(plan.output_rel_path.strip().lstrip("/").lower())
                await asyncio.to_thread(
                    self._inbox_repo.record_run,
                    rule_id=rule_id,
                    filepath=rel_fp,
                    filename=filename,
                    size_bytes=size_now,
                    mtime=mtime_now,
                    template_updated_at=tpl_updated_at,
                    outcome=AppConstants.INBOX_OUTCOME_QUEUED,
                    reason=f"Queued job via template {rule['template_name']!r}",
                    job_id=job_id,
                )
                await asyncio.to_thread(self._inbox_repo.touch_last_triggered, rule_id)
                await self._maybe_prune_old_runs(rule_id)
                logger.info(
                    "Inbox rule #%d (%s) queued job %s for %s",
                    rule_id,
                    rule["name"],
                    job_id,
                    rel_fp,
                )
                return AppConstants.INBOX_OUTCOME_QUEUED
        finally:
            self._inflight_keys.discard(inflight_key)

    async def record_rule_output_fingerprint(
        self,
        output_rel_filepath: str | None,
        *,
        job_id: str | None = None,
        origin_rule_id: int | None = None,
    ) -> int | None:
        """Stamp committed job output into `inbox_rule_runs` (`output_of_rule`) to prevent loops.

        Lock-in #1 (Multi-rule acyclic pipelines):
        - If `job_id` originated from an Automation rule (`resolved_origin_id`), stamp ONLY that
          originating rule when the output falls inside its own watched scope, allowing
          intentional downstream acyclic rules (e.g. `/downloads -> /staging -> /movies`)
          to cascade cleanly.
        - If `job_id` was a manual/non-automation job (`resolved_origin_id is None`), stamp ALL
          matching watched rules so manual Save As into a watched folder does not loop.

        Returns the resolved originating `rule_id` (or `None` for manual jobs).
        """
        resolved_origin = (
            int(origin_rule_id)
            if origin_rule_id is not None
            else await asyncio.to_thread(self._inbox_repo.get_rule_id_for_job, job_id)
        )
        rel_fp = str(output_rel_filepath or "").strip().lstrip("/")
        if not rel_fp:
            return resolved_origin
        rules = await asyncio.to_thread(self._inbox_repo.list_rules)
        file_folder = _normalize_display_folder_allow_root(extract_folder(rel_fp))
        matching_rules = [
            r
            for r in rules
            if folder_matches_scope(
                file_folder,
                str(r["folder_path"]),
                bool(r.get("include_subfolders")),
            )
            and (resolved_origin is None or int(r["id"]) == resolved_origin)
        ]
        if not matching_rules:
            return resolved_origin
        try:
            abs_path = await asyncio.to_thread(
                safe_resolve_path, rel_fp, self._settings.storage_dir
            )
            st = await asyncio.to_thread(abs_path.stat)
        except (PathSafetyError, OSError):
            return resolved_origin

        for r in matching_rules:
            await asyncio.to_thread(
                self._inbox_repo.record_run,
                rule_id=int(r["id"]),
                filepath=rel_fp,
                filename=abs_path.name,
                size_bytes=int(st.st_size),
                mtime=float(st.st_mtime),
                template_updated_at=str(r.get("template_updated_at") or ""),
                outcome=AppConstants.INBOX_OUTCOME_OUTPUT,
                reason="Output generated by MKV Forge job",
                job_id=job_id,
            )
        return resolved_origin

    async def cascade_completed_job_output(
        self,
        output_rel_filepath: str | None,
        *,
        job_id: str | None = None,
        origin_rule_id: int | None = None,
    ) -> bool:
        """Trigger downstream acyclic rule evaluation after an automation job commits its output.

        Because `LibraryWatcher` intentionally suppresses filesystem events for `output_path`
        while the originating job is still running, `JobWorker` invokes this immediately after
        `mark_completed()` so multi-stage pipelines (e.g. `IN -> Staging -> OUT`) cascade
        reliably without waiting on OS watcher echoes or redundant settle delays.
        """
        if self._stop_event.is_set():
            return False
        resolved_origin = (
            int(origin_rule_id)
            if origin_rule_id is not None
            else await asyncio.to_thread(self._inbox_repo.get_rule_id_for_job, job_id)
        )
        # Never cascade manual (non-automation) jobs into watch rules
        if resolved_origin is None:
            return False

        rel_fp = str(output_rel_filepath or "").strip().lstrip("/")
        if not rel_fp:
            return False

        enabled_rules = await asyncio.to_thread(
            self._inbox_repo.list_rules, enabled_only=True
        )
        downstream = find_matching_rule(rel_fp, enabled_rules)
        if downstream is None or int(downstream["id"]) == resolved_origin:
            return False

        media_row = await asyncio.to_thread(self._media_repo.get_by_filepath, rel_fp)
        if media_row is None:
            return False
        if (
            str(media_row.get("scan_status") or AppConstants.FILE_SCAN_STATUS_READY)
            != AppConstants.FILE_SCAN_STATUS_READY
        ):
            return False

        logger.info(
            "Cascading completed job %s output %s from rule #%d to downstream rule #%d (%s)",
            job_id,
            rel_fp,
            resolved_origin,
            int(downstream["id"]),
            downstream["name"],
        )
        self.schedule_file_evaluation(media_row, skip_settle_wait=True)
        return True

    async def reconcile_enabled_rules(
        self,
        *,
        skip_settle_wait: bool = False,
    ) -> int:
        """Recover untracked files in enabled watched folders after restarts or watcher drops.

        1. If a scanner is wired, discovers any settled on-disk media files that arrived while
           offline (never indexed into `media_files` yet) and probes them with low I/O priority.
        2. Queries `media_files` inside each enabled rule's scope for ready files that have
           neither an active fingerprint nor an active job, then evaluates aged files directly
           and schedules brand-new files with their normal `min_settle_sec` window.

        Returns the number of files newly processed or scheduled during this sweep.
        """
        if self._stop_event.is_set():
            return 0
        enabled_rules = await asyncio.to_thread(
            self._inbox_repo.list_rules, enabled_only=True
        )
        if not enabled_rules:
            return 0

        now = time.time()
        handled = 0

        # Step 1: Discover unindexed offline-arrived files on disk (when scanner is available)
        if self._scanner is not None:
            for rule in enabled_rules:
                if self._stop_event.is_set():
                    return handled
                rule_id = int(rule["id"])
                min_age = max(
                    float(self._settings.watch_debounce_sec),
                    float(rule.get("min_settle_sec") or 0),
                )
                disk_files = await asyncio.to_thread(
                    scan_disk_baseline_files_sync,
                    str(rule["folder_path"]),
                    self._settings.storage_dir,
                    include_subfolders=bool(rule.get("include_subfolders")),
                )
                if not disk_files:
                    continue
                indexed_rows = await asyncio.to_thread(
                    self._media_repo.list_by_folder_scope,
                    str(rule["folder_path"]),
                    include_subfolders=bool(rule.get("include_subfolders")),
                    limit=AppConstants.BATCH_MAX_FILES_PER_REQUEST,
                )
                indexed_paths = {str(r["filepath"]) for r in indexed_rows}
                for entry in disk_files:
                    if self._stop_event.is_set():
                        return handled
                    rel_fp = str(entry["filepath"])
                    if rel_fp in indexed_paths:
                        continue
                    matched = find_matching_rule(rel_fp, enabled_rules)
                    if matched is None or int(matched["id"]) != rule_id:
                        continue
                    age_sec = now - float(entry.get("mtime") or 0.0)
                    if not skip_settle_wait and age_sec < min_age:
                        continue
                    try:
                        await self._scanner.probe_single_file(
                            rel_fp, low_io_priority=True
                        )
                    except Exception as exc:
                        logger.debug(
                            "Reconciliation skipped probing %s: %s", rel_fp, exc
                        )

        # Step 2: Evaluate ready indexed files that have no active fingerprint & no active job
        for rule in enabled_rules:
            if self._stop_event.is_set():
                return handled
            rule_id = int(rule["id"])
            settle_sec = int(rule.get("min_settle_sec") or 0)
            untracked = await asyncio.to_thread(
                self._inbox_repo.list_untracked_ready_media_for_rule,
                rule_id=rule_id,
                folder_path=str(rule["folder_path"]),
                include_subfolders=bool(rule.get("include_subfolders")),
                template_updated_at=str(rule.get("template_updated_at") or ""),
            )
            for row in untracked:
                if self._stop_event.is_set():
                    return handled
                rel_fp = str(row.get("filepath") or "").strip().lstrip("/")
                if not rel_fp:
                    continue
                # Enforce deepest-prefix rule ownership across overlapping rules
                matched = find_matching_rule(rel_fp, enabled_rules)
                if matched is None or int(matched["id"]) != rule_id:
                    continue
                if (rule_id, rel_fp) in self._inflight_keys:
                    continue
                age_sec = time.time() - float(row.get("mtime") or 0.0)
                if skip_settle_wait or settle_sec <= 0 or age_sec >= float(settle_sec):
                    outcome = await self.evaluate_file_for_inbox(
                        row,
                        skip_settle_wait=True,
                        explicit_rule_id=rule_id,
                    )
                    if outcome is not None:
                        handled += 1
                else:
                    self.schedule_file_evaluation(row, skip_settle_wait=False)
                    handled += 1

        return handled

    async def dry_run_rule(self, rule_id: int) -> InboxRuleDryRunResponse:
        """Run a zero-side-effect dry-run preview of `rule_id` against current folder files."""
        rule = await asyncio.to_thread(self._inbox_repo.get_by_id, rule_id)
        if rule is None:
            raise KeyError(f"Inbox rule {rule_id} not found")

        rows = await asyncio.to_thread(
            self._media_repo.list_by_folder_scope,
            str(rule["folder_path"]),
            include_subfolders=bool(rule.get("include_subfolders")),
        )
        eligible: list[dict[str, Any]] = []
        filtered_names: list[str] = []
        for row in rows:
            ok, _reason = matches_file_filters(row, rule)
            if ok:
                eligible.append(row)
            else:
                filtered_names.append(str(row.get("filename") or row.get("filepath")))

        base_rule_spec = _parse_template_rule_spec(rule.get("template_rule_json"))
        rule_spec = resolve_effective_rule_spec(base_rule_spec, rule)
        user_prefs = await asyncio.to_thread(
            self._user_settings_service.get, user_id=None
        )
        active_filepaths = await asyncio.to_thread(self._job_repo.list_active_filepaths)
        scope_label = (
            f"{len(eligible)} matching file{'s' if len(eligible) != 1 else ''} "
            f"in {rule['folder_path']}"
            + (" (including subfolders)" if rule.get("include_subfolders") else "")
        )
        preview = await asyncio.to_thread(
            build_batch_preview_response,
            eligible,
            rule_spec,
            batch_scope_label=scope_label,
            active_job_filepaths=active_filepaths,
            storage_root=self._settings.storage_dir,
            user_preferred_language=user_prefs.preferred_language,
            smart_fill_track_format=user_prefs.smart_fill_track_format,
            default_audio_quality=user_prefs.default_audio_quality,
        )

        # Eng #1 & #2: When collision_policy is auto_rename, resolve collisions in Dry-Run preview
        # against both disk and queued job outputs so exact renamed targets & Run Now count match runtime!
        if (
            rule.get("collision_policy") == AppConstants.INBOX_COLLISION_AUTO_RENAME
            and rule_spec.output_mode == AppConstants.OUTPUT_MODE_SAVE_AS
            and preview.items
        ):
            reserved = await asyncio.to_thread(self._collect_reserved_output_paths_sync)
            overrides: dict[int, BatchFileOverride] = {}
            for item in preview.items:
                out_rel = (item.output_rel_path or "").strip().lstrip("/")
                if not out_rel:
                    continue
                needs_rename = bool(item.collision_error) or (out_rel.lower() in reserved)
                if needs_rename:
                    try:
                        new_rel = await asyncio.to_thread(
                            compute_unique_auto_rename_output,
                            out_rel,
                            self._settings.storage_dir,
                            reserved_rel_paths=reserved,
                        )
                        reserved.add(new_rel.strip().lstrip("/").lower())
                        overrides[int(item.file_id)] = BatchFileOverride(
                            output_filename=PurePosixPath(new_rel).name
                        )
                    except InboxRuleValidationError:
                        continue
                else:
                    reserved.add(out_rel.lower())

            if overrides:
                preview = await asyncio.to_thread(
                    build_batch_preview_response,
                    eligible,
                    rule_spec,
                    batch_scope_label=scope_label,
                    active_job_filepaths=active_filepaths,
                    storage_root=self._settings.storage_dir,
                    user_preferred_language=user_prefs.preferred_language,
                    smart_fill_track_format=user_prefs.smart_fill_track_format,
                    default_audio_quality=user_prefs.default_audio_quality,
                    file_overrides=overrides,
                )

        return InboxRuleDryRunResponse(
            rule_id=rule_id,
            filtered_out_count=len(filtered_names),
            filtered_out_files=filtered_names[:50],
            preview=preview,
        )

    async def run_rule_now(
        self,
        rule_id: int,
        *,
        excluded_file_ids: Sequence[int] | None = None,
    ) -> InboxRuleRunNowResponse:
        """Explicitly run `rule_id` against existing files in its watched folder."""
        from app.api.jobs import _row_to_job_item

        rule = await asyncio.to_thread(self._inbox_repo.get_by_id, rule_id)
        if rule is None:
            raise KeyError(f"Inbox rule {rule_id} not found")

        excluded = {int(fid) for fid in (excluded_file_ids or ())}
        rows = await asyncio.to_thread(
            self._media_repo.list_by_folder_scope,
            str(rule["folder_path"]),
            include_subfolders=bool(rule.get("include_subfolders")),
        )
        enqueued = 0
        skipped = 0
        conflicts = 0
        filtered_out = 0
        created_jobs = []
        reserved_outputs: set[str] = set()

        for row in rows:
            if int(row["id"]) in excluded:
                skipped += 1
                continue
            outcome = await self.evaluate_file_for_inbox(
                row,
                skip_settle_wait=True,
                explicit_rule_id=rule_id,
                ignore_fingerprint=True,
                reserved_outputs=reserved_outputs,
            )
            if outcome == AppConstants.INBOX_OUTCOME_QUEUED:
                enqueued += 1
                active_row = await asyncio.to_thread(
                    self._job_repo.get_active_job_for_filepath, str(row["filepath"])
                )
                if active_row is not None:
                    created_jobs.append(_row_to_job_item(active_row))
            elif outcome == AppConstants.INBOX_OUTCOME_SKIPPED:
                skipped += 1
            elif outcome == AppConstants.INBOX_OUTCOME_CONFLICT:
                conflicts += 1
            elif outcome == AppConstants.INBOX_OUTCOME_IGNORED_FILTER:
                filtered_out += 1

        if enqueued or skipped or conflicts or filtered_out:
            await self._maybe_prune_old_runs(rule_id, force=True)

        return InboxRuleRunNowResponse(
            rule_id=rule_id,
            enqueued_count=enqueued,
            skipped_count=skipped,
            conflict_count=conflicts,
            filtered_out_count=filtered_out,
            jobs=created_jobs,
        )
