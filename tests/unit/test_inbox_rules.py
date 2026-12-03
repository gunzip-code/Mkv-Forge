"""Exhaustive unit tests for Watch-Folder Auto-Processing (Inbox Rules).

Covers all 5 strict guardrails:
1. Ledger pruning protection (`baseline_ignored`, `output_of_rule`, active files in `media_files`).
2. `min_settle_sec` sleep window guard (`_inflight_keys`, post-sleep rule/file/job re-checks).
3. Multi-rule folder cycle validation (self-loops, 2-node, 3-node, template edits).
4. Storage root `/` rejection & path traversal protection.
5. Unique folder path constraint (one rule per source folder).
Plus: deepest-prefix rule precedence, file filters, preserved-mtime arrival,
collision policies (`skip` vs `auto_rename`), output fingerprint loop prevention,
and Node VM tests for `inbox_controller.js`.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.config import AppConstants, Settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    AppStateRepository,
    InboxRuleRepository,
    JobRepository,
    MediaFileRepository,
    MediaFileUpsert,
    TemplateRepository,
    utc_now_iso,
)
from app.services.user_settings import UserSettingsService
from app.models.schemas import (
    BatchRuleSpec,
    InboxRuleUpsertRequest,
    JobTemplateUpsertRequest,
    normalize_inbox_folder_path,
)
from app.services.inbox_service import (
    InboxRuleService,
    InboxRuleValidationError,
    compute_unique_auto_rename_output,
    find_matching_rule,
    matches_file_filters,
    resolve_effective_rule_spec,
    scan_disk_baseline_files_sync,
    validate_rule_graph_acyclic,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CONSTANTS_JS = REPO_ROOT / "app" / "static" / "js" / "constants.js"
BATCH_JS = REPO_ROOT / "app" / "static" / "js" / "batch.js"
INBOX_CTRL_JS = REPO_ROOT / "app" / "static" / "js" / "inbox_controller.js"
TEMPLATES_CTRL_JS = REPO_ROOT / "app" / "static" / "js" / "templates_controller.js"


def _make_settings(tmp_path: Path) -> Settings:
    storage_dir = tmp_path / "storage"
    data_dir = tmp_path / "data"
    storage_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    return Settings(
        storage_dir=storage_dir,
        data_dir=data_dir,
        static_dir=REPO_ROOT / "app" / "static",
        health_timeout_sec=5,
        scan_timeout_sec=30,
        log_level="INFO",
        watch_mode="off",
    )


def _seed_media_file(
    media_repo: MediaFileRepository,
    storage_dir: Path,
    *,
    rel_filepath: str,
    folder: str,
    filename: str,
    size_bytes: int = 2048,
    mtime: float | None = None,
    container_title: str = "Dirty Scene Title",
) -> dict[str, Any]:
    disk_path = storage_dir / rel_filepath
    disk_path.parent.mkdir(parents=True, exist_ok=True)
    disk_path.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * max(0, size_bytes - 4))
    resolved_mtime = float(mtime) if mtime is not None else disk_path.stat().st_mtime
    raw_probe = {
        "container": {"properties": {"title": container_title} if container_title else {}},
        "tracks": [
            {
                "id": 0,
                "type": "video",
                "codec": "HEVC",
                "properties": {
                    "language": "und",
                    "default_track": True,
                    "forced_track": False,
                    "pixel_dimensions": "1920x1080",
                },
            },
            {
                "id": 1,
                "type": "audio",
                "codec": "AAC",
                "properties": {
                    "language": "eng",
                    "default_track": True,
                    "forced_track": False,
                    "audio_channels": 6,
                },
            },
        ],
        "global_tags": [],
        "track_tags": [],
        "attachments": [],
        "chapters": [],
    }
    file_id = media_repo.upsert(
        MediaFileUpsert(
            filepath=rel_filepath,
            folder=folder,
            filename=filename,
            size_bytes=disk_path.stat().st_size,
            mtime=resolved_mtime,
            duration_us=60_000_000,
            resolution="1080p",
            video_codec="HEVC",
            audio_summary_json=json.dumps(
                [{"codec": "AAC", "channels": 6, "channel_layout": "5.1", "language": "eng"}]
            ),
            subtitle_count=0,
            container_title=container_title,
            has_global_tags=False,
            has_aac_51=True,
            has_ac3_eac3=False,
            raw_json=json.dumps(raw_probe),
            scanned_at=utc_now_iso(),
        )
    )
    row = media_repo.get_by_id(file_id)
    assert row is not None
    return row


def _create_template(
    template_repo: TemplateRepository,
    *,
    name: str,
    output_mode: str = "save_as",
    destination_folder: str | None = "/movies",
    delete_original: bool = False,
    clear_container_title: bool = True,
) -> int:
    rule = BatchRuleSpec(
        clear_container_title=clear_container_title,
        output_mode=output_mode,
        destination_folder=destination_folder,
        delete_original=delete_original,
    )
    row = template_repo.create_template(
        name=name,
        description="Unit test template",
        rule_json=rule.model_dump_json(),
    )
    return int(row["id"])


class TestInboxSchemaValidation:
    """Guardrail #4 & input validation tests."""

    @pytest.mark.parametrize(
        "raw_path,expected",
        [
            ("/downloads", "/downloads"),
            ("downloads/", "/downloads"),
            ("/downloads/movies/", "/downloads/movies"),
            ("  /TV//Inbox/ ", "/TV/Inbox"),
        ],
    )
    def test_valid_folder_paths_normalized(self, raw_path: str, expected: str) -> None:
        assert normalize_inbox_folder_path(raw_path) == expected

    @pytest.mark.parametrize("bad_path", ["/", "", "   ", ".", "///", "/downloads/../movies", ".."])
    def test_guardrail4_rejects_storage_root_and_traversal(self, bad_path: str) -> None:
        with pytest.raises(ValueError):
            normalize_inbox_folder_path(bad_path)

    def test_upsert_request_defaults_and_negative_bounds(self) -> None:
        req = InboxRuleUpsertRequest(
            name="Downloads Inbox",
            folder_path="/downloads",
            template_id=1,
        )
        assert req.min_settle_sec == AppConstants.INBOX_DEFAULT_SETTLE_SEC == 15
        assert req.exclude_globs == ["*sample*", "*trailer*"]
        assert req.collision_policy == AppConstants.INBOX_COLLISION_SKIP

        with pytest.raises(ValidationError):
            InboxRuleUpsertRequest(name="Root", folder_path="/", template_id=1)

        with pytest.raises(ValidationError):
            InboxRuleUpsertRequest(
                name="Bad Ext",
                folder_path="/downloads",
                template_id=1,
                include_extensions=["avi"],
            )

        with pytest.raises(ValidationError):
            InboxRuleUpsertRequest(
                name="Too Long Settle",
                folder_path="/downloads",
                template_id=1,
                min_settle_sec=99999,
            )


class TestMultiRuleCycleValidation:
    """Guardrail #3: single-rule self-loops & multi-rule folder cycle detection."""

    def test_single_rule_self_loop_rejected(self) -> None:
        rule_spec = BatchRuleSpec(output_mode="save_as", destination_folder="/downloads")
        with pytest.raises(InboxRuleValidationError, match="loop|watched"):
            validate_rule_graph_acyclic(
                all_rules=[],
                candidate_rule={"id": None, "folder_path": "/downloads", "include_subfolders": False},
                candidate_rule_spec=rule_spec,
            )

    def test_single_rule_recursive_subfolder_dest_rejected(self) -> None:
        rule_spec = BatchRuleSpec(output_mode="save_as", destination_folder="/downloads/done")
        with pytest.raises(InboxRuleValidationError, match="loop|watched|subfolder"):
            validate_rule_graph_acyclic(
                all_rules=[],
                candidate_rule={"id": None, "folder_path": "/downloads", "include_subfolders": True},
                candidate_rule_spec=rule_spec,
            )

    def test_non_recursive_rule_writing_to_child_folder_allowed(self) -> None:
        rule_spec = BatchRuleSpec(output_mode="save_as", destination_folder="/downloads/done")
        validate_rule_graph_acyclic(
            all_rules=[],
            candidate_rule={"id": None, "folder_path": "/downloads", "include_subfolders": False},
            candidate_rule_spec=rule_spec,
        )

    def test_two_node_cycle_rejected(self) -> None:
        tpl_a = BatchRuleSpec(output_mode="save_as", destination_folder="/b")
        tpl_b = BatchRuleSpec(output_mode="save_as", destination_folder="/a")
        existing = [
            {
                "id": 1,
                "name": "Rule A",
                "folder_path": "/a",
                "include_subfolders": False,
                "template_id": 10,
                "template_rule_json": tpl_a.model_dump_json(),
            }
        ]
        with pytest.raises(InboxRuleValidationError, match="loop"):
            validate_rule_graph_acyclic(
                all_rules=existing,
                candidate_rule={"id": None, "folder_path": "/b", "include_subfolders": False},
                candidate_rule_spec=tpl_b,
            )

    def test_three_node_cycle_rejected(self) -> None:
        tpl_ab = BatchRuleSpec(output_mode="save_as", destination_folder="/b")
        tpl_bc = BatchRuleSpec(output_mode="save_as", destination_folder="/c")
        tpl_ca = BatchRuleSpec(output_mode="save_as", destination_folder="/a/sub")
        existing = [
            {
                "id": 1,
                "name": "R1",
                "folder_path": "/a",
                "include_subfolders": True,
                "template_id": 1,
                "template_rule_json": tpl_ab.model_dump_json(),
            },
            {
                "id": 2,
                "name": "R2",
                "folder_path": "/b",
                "include_subfolders": False,
                "template_id": 2,
                "template_rule_json": tpl_bc.model_dump_json(),
            },
        ]
        with pytest.raises(InboxRuleValidationError, match="loop"):
            validate_rule_graph_acyclic(
                all_rules=existing,
                candidate_rule={"id": None, "folder_path": "/c", "include_subfolders": False},
                candidate_rule_spec=tpl_ca,
            )

    def test_acyclic_pipeline_chain_allowed(self) -> None:
        tpl_stage = BatchRuleSpec(output_mode="save_as", destination_folder="/staging")
        tpl_final = BatchRuleSpec(output_mode="save_as", destination_folder="/movies")
        existing = [
            {
                "id": 1,
                "name": "Stage",
                "folder_path": "/downloads",
                "include_subfolders": False,
                "template_id": 1,
                "template_rule_json": tpl_stage.model_dump_json(),
            }
        ]
        validate_rule_graph_acyclic(
            all_rules=existing,
            candidate_rule={"id": None, "folder_path": "/staging", "include_subfolders": False},
            candidate_rule_spec=tpl_final,
        )


class TestRuleMatchingAndFilters:
    """Deepest-prefix rule precedence, glob filters, and auto-rename helper."""

    def test_deepest_enabled_rule_wins(self) -> None:
        rules = [
            {"id": 1, "folder_path": "/downloads", "include_subfolders": True, "enabled": True},
            {"id": 2, "folder_path": "/downloads/anime", "include_subfolders": False, "enabled": True},
            {"id": 3, "folder_path": "/downloads/anime/ova", "include_subfolders": False, "enabled": False},
        ]
        assert find_matching_rule("/downloads/anime/ep1.mkv", rules)["id"] == 2
        assert find_matching_rule("/downloads/movies/m1.mkv", rules)["id"] == 1
        # Disabled rule at /downloads/anime/ova falls back to /downloads (recursive)
        assert find_matching_rule("/downloads/anime/ova/ep1.mkv", rules)["id"] == 1
        assert find_matching_rule("/other/m1.mkv", rules) is None

    def test_file_filters_exclude_globs_extensions_and_min_size(self) -> None:
        rule = {
            "include_extensions": ["mkv"],
            "exclude_globs": ["*sample*", "*trailer*"],
            "min_file_size_mb": 10,
        }
        ok, reason = matches_file_filters(
            {"filepath": "dl/Movie.Sample.mkv", "filename": "Movie.Sample.mkv", "size_bytes": 50 * 1024 * 1024}, rule
        )
        assert not ok and reason and "pattern" in reason.lower()

        ok, reason = matches_file_filters(
            {"filepath": "dl/Movie.mp4", "filename": "Movie.mp4", "size_bytes": 50 * 1024 * 1024}, rule
        )
        assert not ok and reason and "extension" in reason.lower()

        ok, reason = matches_file_filters(
            {"filepath": "dl/Tiny.mkv", "filename": "Tiny.mkv", "size_bytes": 2 * 1024 * 1024}, rule
        )
        assert not ok and reason and "minimum" in reason.lower()

        ok, reason = matches_file_filters(
            {"filepath": "dl/Movie.2025.mkv", "filename": "Movie.2025.mkv", "size_bytes": 25 * 1024 * 1024}, rule
        )
        assert ok and reason is None

    def test_compute_unique_auto_rename_output(self, tmp_path: Path) -> None:
        (tmp_path / "movies").mkdir()
        (tmp_path / "movies" / "Film.mkv").write_bytes(b"1")
        (tmp_path / "movies" / "Film (2).mkv").write_bytes(b"2")
        chosen = compute_unique_auto_rename_output("movies/Film.mkv", tmp_path)
        assert chosen == "movies/Film (3).mkv"


class TestInboxRepositoryGuardrails:
    """Guardrail #1 (safe ledger pruning) & Guardrail #5 (unique folder path)."""

    def test_guardrail5_unique_folder_path_enforced(self, tmp_path: Path) -> None:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        tpl_repo = TemplateRepository(db)
        inbox_repo = InboxRuleRepository(db)
        tid = _create_template(tpl_repo, name="Clean Tags")

        inbox_repo.create_rule(name="R1", folder_path="/downloads", template_id=tid)
        with pytest.raises(sqlite3.IntegrityError):
            inbox_repo.create_rule(name="R2", folder_path="/downloads", template_id=tid)

    def test_guardrail1_prune_never_evicts_baseline_output_or_present_files(
        self, tmp_path: Path
    ) -> None:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        media_repo = MediaFileRepository(db)
        tpl_repo = TemplateRepository(db)
        inbox_repo = InboxRuleRepository(db)
        tid = _create_template(tpl_repo, name="Clean Tags")
        rule = inbox_repo.create_rule(name="DL", folder_path="/downloads", template_id=tid)
        rule_id = int(rule["id"])

        # Seed two files that STAY in media_files
        f_base = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/old_baseline.mkv",
            folder="/downloads",
            filename="old_baseline.mkv",
        )
        f_out = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/generated_out.mkv",
            folder="/downloads",
            filename="generated_out.mkv",
        )
        f_live = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/active_file.mkv",
            folder="/downloads",
            filename="active_file.mkv",
        )

        # Record baseline, output_of_rule, and superseded + latest live run
        tpl_ts = str(rule.get("template_updated_at") or "")
        inbox_repo.record_baseline_files(rule_id, [f_base], tpl_ts)
        inbox_repo.record_run(
            rule_id=rule_id,
            filepath=f_out["filepath"],
            filename=f_out["filename"],
            mtime=float(f_out["mtime"]),
            size_bytes=int(f_out["size_bytes"]),
            template_updated_at=tpl_ts,
            outcome=AppConstants.INBOX_OUTCOME_OUTPUT,
            reason="Output stamped",
        )
        # Superseded older run for active_file (older mtime) + latest run
        inbox_repo.record_run(
            rule_id=rule_id,
            filepath=f_live["filepath"],
            filename=f_live["filename"],
            mtime=1600000000.0,
            size_bytes=1024,
            template_updated_at=tpl_ts,
            outcome=AppConstants.INBOX_OUTCOME_SKIPPED,
            reason="Older superseded run",
        )
        inbox_repo.record_run(
            rule_id=rule_id,
            filepath=f_live["filepath"],
            filename=f_live["filename"],
            mtime=float(f_live["mtime"]),
            size_bytes=int(f_live["size_bytes"]),
            template_updated_at=tpl_ts,
            outcome=AppConstants.INBOX_OUTCOME_QUEUED,
            reason="Latest run",
        )

        # Add 6 runs for files that are NO LONGER in media_files (deleted files)
        for idx in range(6):
            inbox_repo.record_run(
                rule_id=rule_id,
                filepath=f"downloads/deleted_{idx}.mkv",
                filename=f"deleted_{idx}.mkv",
                mtime=1700000000.0 + idx,
                size_bytes=1000,
                template_updated_at=tpl_ts,
                outcome=AppConstants.INBOX_OUTCOME_QUEUED,
                reason=f"Deleted file {idx}",
            )

        deleted = inbox_repo.prune_old_runs(rule_id, keep_latest=2)
        assert deleted >= 4

        # Protected fingerprints MUST STILL EXIST!
        assert inbox_repo.has_recorded_fingerprint(
            rule_id=rule_id,
            filepath=f_base["filepath"],
            mtime=float(f_base["mtime"]),
            size_bytes=int(f_base["size_bytes"]),
            template_updated_at=tpl_ts,
        )
        assert inbox_repo.has_recorded_fingerprint(
            rule_id=rule_id,
            filepath=f_out["filepath"],
            mtime=float(f_out["mtime"]),
            size_bytes=int(f_out["size_bytes"]),
            template_updated_at=tpl_ts,
        )
        assert inbox_repo.has_recorded_fingerprint(
            rule_id=rule_id,
            filepath=f_live["filepath"],
            mtime=float(f_live["mtime"]),
            size_bytes=int(f_live["size_bytes"]),
            template_updated_at=tpl_ts,
        )
        # Superseded older run for active_file was pruned
        assert not inbox_repo.has_recorded_fingerprint(
            rule_id=rule_id,
            filepath=f_live["filepath"],
            mtime=1600000000.0,
            size_bytes=1024,
            template_updated_at=tpl_ts,
        )


class TestInboxServiceExecutionAndGuardrail2:
    """Guardrail #2 settle-window protection, preserved-mtime, collisions & echo loop."""

    def _build_service(self, tmp_path: Path) -> tuple[
        Settings, MediaFileRepository, TemplateRepository, JobRepository, InboxRuleRepository, InboxRuleService, AsyncMock
    ]:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        media_repo = MediaFileRepository(db)
        tpl_repo = TemplateRepository(db)
        job_repo = JobRepository(db)
        state_repo = AppStateRepository(db)
        user_settings_service = UserSettingsService(state_repo=state_repo)
        inbox_repo = InboxRuleRepository(db)
        mock_worker = AsyncMock()
        job_seq = [0]

        async def _fake_enqueue_job(
            *,
            filepath: str,
            config: Any,
            created_by_user_id: Any = None,
            created_by_name: str | None = None,
        ) -> dict[str, Any]:
            job_seq[0] += 1
            return job_repo.create_job(
                job_id=f"job-unit-{job_seq[0]}",
                filepath=filepath,
                config_json=config.model_dump_json(),
                created_by_user_id=created_by_user_id,
                created_by_name=created_by_name or AppConstants.AUTH_ANONYMOUS_DISPLAY_NAME,
            )
        mock_worker.enqueue_job.side_effect = _fake_enqueue_job
        service = InboxRuleService(
            settings=settings,
            media_repo=media_repo,
            template_repo=tpl_repo,
            job_repo=job_repo,
            user_settings_service=user_settings_service,
            inbox_repo=inbox_repo,
            job_worker=mock_worker,
        )
        return settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker

    @pytest.mark.asyncio
    async def test_guardrail2_concurrent_duplicate_events_deduplicated_during_sleep(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = self._build_service(tmp_path)
        tid = _create_template(tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies")
        inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=1,
        )
        row = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/arrival.mkv",
            folder="/downloads",
            filename="arrival.mkv",
        )

        # Speed up wait_for slightly while still yielding to the event loop
        real_wait_for = asyncio.wait_for

        async def _fast_wait_for(coro: Any, timeout: float | None = None) -> Any:
            return await real_wait_for(coro, timeout=0.05)

        monkeypatch.setattr(asyncio, "wait_for", _fast_wait_for)

        results = await asyncio.gather(
            service.evaluate_file_for_inbox(row),
            service.evaluate_file_for_inbox(row),
            service.evaluate_file_for_inbox(row),
        )
        assert results.count(AppConstants.INBOX_OUTCOME_QUEUED) == 1
        assert mock_worker.enqueue_job.await_count == 1
        jobs = job_repo.list_queued()
        assert len(jobs) == 1
        assert jobs[0]["created_by_name"] == "Auto: DL"

    @pytest.mark.asyncio
    async def test_guardrail2_pausing_rule_during_sleep_aborts_enqueue(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = self._build_service(tmp_path)
        tid = _create_template(tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies")
        rule = inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=2,
        )
        disk_path = settings.storage_dir / "downloads" / "paused_mid_sleep.mkv"
        disk_path.parent.mkdir(parents=True, exist_ok=True)
        disk_path.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 2044)
        st = disk_path.stat()
        row = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/paused_mid_sleep.mkv",
            folder="/downloads",
            filename="paused_mid_sleep.mkv",
            size_bytes=st.st_size,
            mtime=st.st_mtime,
        )

        real_wait_for = asyncio.wait_for

        async def _wait_and_pause(coro: Any, timeout: float | None = None) -> Any:
            inbox_repo.toggle_enabled(int(rule["id"]), False)
            return await real_wait_for(coro, timeout=0.01)

        monkeypatch.setattr(asyncio, "wait_for", _wait_and_pause)

        outcome = await service.evaluate_file_for_inbox(row)
        assert outcome is None
        assert mock_worker.enqueue_job.await_count == 0
        assert len(job_repo.list_queued()) == 0

    @pytest.mark.asyncio
    async def test_guardrail2_active_job_for_filepath_blocks_double_enqueue(
        self, tmp_path: Path
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = self._build_service(tmp_path)
        tid = _create_template(tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies")
        inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=0,
        )
        row = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/busy.mkv",
            folder="/downloads",
            filename="busy.mkv",
        )
        # Pre-seed an active queued job on this filepath
        job_repo.create_job(
            job_id="job-pre-existing",
            filepath=row["filepath"],
            config_json="{}",
        )

        outcome = await service.evaluate_file_for_inbox(row)
        assert outcome is None
        assert mock_worker.enqueue_job.await_count == 0

    @pytest.mark.asyncio
    async def test_preserved_old_mtime_triggers_while_baselined_file_ignored(
        self, tmp_path: Path
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = self._build_service(tmp_path)
        tid = _create_template(tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies")
        old_existing = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/existing.mkv",
            folder="/downloads",
            filename="existing.mkv",
            mtime=1580000000.0,  # Year 2020
        )
        rule = inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=0,
        )
        inbox_repo.record_baseline_files(
            int(rule["id"]), [old_existing], str(rule.get("template_updated_at") or "")
        )

        # Existing baselined file MUST NOT trigger
        assert await service.evaluate_file_for_inbox(old_existing) is None
        assert mock_worker.enqueue_job.await_count == 0

        # Newly arrived file ALSO with 2020 preserved mtime MUST trigger!
        new_preserved = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/new_2020_release.mkv",
            folder="/downloads",
            filename="new_2020_release.mkv",
            mtime=1580000000.0,
        )
        outcome = await service.evaluate_file_for_inbox(new_preserved)
        assert outcome == AppConstants.INBOX_OUTCOME_QUEUED
        assert mock_worker.enqueue_job.await_count == 1

    @pytest.mark.asyncio
    async def test_collision_skip_vs_auto_rename_and_output_echo_guard(
        self, tmp_path: Path
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = self._build_service(tmp_path)
        tid = _create_template(tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies")
        # Create pre-existing file at destination /movies/dup.mkv
        dest = settings.storage_dir / "movies" / "dup.mkv"
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"existing output")

        rule = inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=0,
            collision_policy=AppConstants.INBOX_COLLISION_SKIP,
        )
        row = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/dup.mkv",
            folder="/downloads",
            filename="dup.mkv",
        )
        assert await service.evaluate_file_for_inbox(row) == AppConstants.INBOX_OUTCOME_CONFLICT
        assert mock_worker.enqueue_job.await_count == 0

        # Switch collision policy to auto_rename + new file mtime -> queues with (2).mkv
        inbox_repo.update_rule(
            int(rule["id"]),
            name="DL",
            folder_path="/downloads",
            include_subfolders=False,
            template_id=tid,
            enabled=True,
            min_settle_sec=0,
            min_file_size_mb=0,
            include_extensions=["mkv", "mp4"],
            exclude_globs=["*sample*", "*trailer*"],
            collision_policy=AppConstants.INBOX_COLLISION_AUTO_RENAME,
        )
        row2 = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/dup.mkv",
            folder="/downloads",
            filename="dup.mkv",
            mtime=1700000123.0,
        )
        assert await service.evaluate_file_for_inbox(row2) == AppConstants.INBOX_OUTCOME_QUEUED
        jobs = job_repo.list_queued()
        cfg = json.loads(jobs[0]["config_json"])
        assert cfg["output_path"] == "movies/dup (2).mkv"

        # Output fingerprint stamping prevents watcher echo loops
        out_disk = settings.storage_dir / "downloads" / "echo_out.mkv"
        out_disk.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 100)
        st = out_disk.stat()
        await service.record_rule_output_fingerprint("downloads/echo_out.mkv", job_id="job-echo-1")
        echo_row = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/echo_out.mkv",
            folder="/downloads",
            filename="echo_out.mkv",
            size_bytes=st.st_size,
            mtime=st.st_mtime,
        )
        assert await service.evaluate_file_for_inbox(echo_row) is None

    @pytest.mark.asyncio
    async def test_delete_and_reupload_same_mtime_retriggers_while_preserving_history(
        self, tmp_path: Path
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker = (
            self._build_service(tmp_path)
        )
        tid = _create_template(
            tpl_repo, name="To Movies", output_mode="save_as", destination_folder="/movies"
        )
        rule = inbox_repo.create_rule(
            name="DL",
            folder_path="/downloads",
            template_id=tid,
            min_settle_sec=0,
        )
        rule_id = int(rule["id"])

        # 1. First upload of BigBuckBunny.mkv with preserved mtime -> converts!
        preserved_mtime = 1650000000.0
        row1 = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/BigBuckBunny.mkv",
            folder="/downloads",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=preserved_mtime,
        )
        assert await service.evaluate_file_for_inbox(row1) == AppConstants.INBOX_OUTCOME_QUEUED
        assert mock_worker.enqueue_job.await_count == 1

        # Complete/clear first job so no active job lock remains
        job_repo.mark_completed("job-unit-1", output_filepath="movies/BigBuckBunny.mkv")

        # Without deleting file, same unchanged file does NOT re-trigger
        assert await service.evaluate_file_for_inbox(row1) is None

        # 2. User deletes downloads/BigBuckBunny.mkv (via watcher/delete_by_filepaths)
        media_repo.delete_by_filepaths(["downloads/BigBuckBunny.mkv"])

        # 3. User copies EXACT SAME BigBuckBunny.mkv back with IDENTICAL size & PRESERVED mtime!
        row2 = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/BigBuckBunny.mkv",
            folder="/downloads",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=preserved_mtime,
        )
        assert await service.evaluate_file_for_inbox(row2) == AppConstants.INBOX_OUTCOME_QUEUED
        assert mock_worker.enqueue_job.await_count == 2

        # 4. Also verify delete_by_id (UI Delete) deactivates fingerprints too!
        job_repo.mark_completed("job-unit-2", output_filepath="movies/BigBuckBunny.mkv")
        assert media_repo.delete_by_id(int(row2["id"])) is True
        row3 = _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/BigBuckBunny.mkv",
            folder="/downloads",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=preserved_mtime,
        )
        assert await service.evaluate_file_for_inbox(row3) == AppConstants.INBOX_OUTCOME_QUEUED
        assert mock_worker.enqueue_job.await_count == 3

        # 5. Latest run is recorded in Activity Log and all 3 jobs exist in Jobs table!
        runs = inbox_repo.list_runs(rule_id)
        assert len(runs) >= 1
        assert runs[0]["job_id"] == "job-unit-3"
        assert len(job_repo.list_history()) == 2
        assert len(job_repo.list_queued()) == 1


class TestInboxControllerFrontendVM:
    """Node VM tests verifying `inbox_controller.js` logic and Guardrail #4 in browser context."""

    @pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runtime not installed")
    def test_inbox_controller_lifecycle_and_guardrails(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const apiCalls = [];
const sandbox = {{
  window: null,
  MKVForgeApi: {{
    async getInboxRules() {{
      apiCalls.push(["getInboxRules"]);
      return {{
        rules: [
          {{ id: 1, name: "DL Root", folder_path: "/downloads", include_subfolders: true, template_id: 7, template_name: "Clean", enabled: true }},
          {{ id: 2, name: "Anime", folder_path: "/downloads/anime", include_subfolders: false, template_id: 8, template_name: "AnimeTpl", enabled: false }},
        ],
        watch_mode: "watch",
        watcher_active: true,
      }};
    }},
    async createInboxRule(p) {{ apiCalls.push(["createInboxRule", p]); return {{ id: 3, ...p }}; }},
    async updateInboxRule(id, p) {{ apiCalls.push(["updateInboxRule", id, p]); return {{ id, ...p }}; }},
    async toggleInboxRule(id, enabled) {{ apiCalls.push(["toggleInboxRule", id, enabled]); return {{ id, name: "DL Root", enabled }}; }},
    async deleteInboxRule(id) {{ apiCalls.push(["deleteInboxRule", id]); return {{ deleted: true }}; }},
    async dryRunInboxRule(id) {{ apiCalls.push(["dryRunInboxRule", id]); return {{ rule_id: id, filtered_out_count: 0, filtered_out_files: [], preview: {{ enqueue_count: 2, skip_compliant_count: 0, skip_active_job_count: 0, skip_other_count: 0, collision_count: 0, items: [] }} }}; }},
    async runInboxRuleNow(id, excluded) {{ apiCalls.push(["runInboxRuleNow", id, excluded]); return {{ enqueued_count: 2, skipped_count: 0, conflict_count: 0 }}; }},
    async getInboxRuleRuns(id) {{ apiCalls.push(["getInboxRuleRuns", id]); return {{ runs: [{{ id: 9, filepath: "downloads/a.mkv", outcome: "queued", reason: "ok" }}] }}; }},
  }},
}};
sandbox.window = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(INBOX_CTRL_JS))}, "utf8"), sandbox);

const toasts = [];
const app = {{
  isDirView: true,
  currentDir: "/downloads/movies",
  batchTemplates: [
    {{ id: "user:7", template_id: 7, name: "Clean", rule: {{ output_mode: "save_as", destination_folder: "/movies" }} }},
  ],
  inboxState: {{ loaded: false, loading: false, error: null, rules: [], watchMode: "watch", watcherActive: false }},
  inboxRuleModal: null,
  inboxDryRunModal: null,
  inboxRunsModal: null,
  inboxDeleteModal: null,
  _scheduleMobileNavSync() {{}},
  showToast(msg, kind) {{ toasts.push([kind, msg]); }},
  async loadBatchTemplates() {{}},
  async loadJobs() {{}},
  openJobsDrawer() {{}},
  ...sandbox.MKVForgeInboxController.createMethods(),
}};

(async () => {{
  await app.loadInboxRules();
  assert.strictEqual(app.inboxState.rules.length, 2);

  // Inherited match on /downloads/movies -> rule 1
  const inherited = app.inboxActiveFolderRule();
  assert.strictEqual(inherited.rule.id, 1);
  assert.strictEqual(inherited.inherited, true);

  // Exact match on /downloads/anime -> rule 2 beats rule 1
  app.currentDir = "/downloads/anime";
  const exact = app.inboxActiveFolderRule();
  assert.strictEqual(exact.rule.id, 2);
  assert.strictEqual(exact.inherited, false);

  // Guardrail #4: opening editor for "/" rejected with error toast
  await app.openInboxRuleEditorForFolder("/");
  assert.strictEqual(app.inboxRuleModal, null);
  assert.strictEqual(toasts[0][0], "error");

  // Open new rule editor for /incoming -> defaults 15s & *sample*, *trailer*
  await app.openInboxRuleEditorForFolder("/incoming");
  assert.strictEqual(app.inboxRuleModal.folderPath, "/incoming");
  assert.strictEqual(app.inboxRuleModal.minSettleSec, 15);
  assert.strictEqual(app.inboxRuleModal.excludeGlobsText, "*sample*, *trailer*");
  assert.strictEqual(app.inboxRuleCanSave(), true);

  // Cannot save if folderPath forced to "/"
  app.inboxRuleModal.folderPath = "/";
  assert.strictEqual(app.inboxRuleCanSave(), false);
  app.inboxRuleModal.folderPath = "/incoming";
  await app.saveInboxRule();
  assert.strictEqual(app.inboxRuleModal, null);
  const createCall = apiCalls.find((c) => c[0] === "createInboxRule");
  assert.ok(createCall);
  assert.strictEqual(JSON.stringify(createCall[1].exclude_globs), JSON.stringify(["*sample*", "*trailer*"]));

  // Toggle, dry-run, run-now, activity log, delete confirmation
  await app.toggleInboxRuleEnabled({{ id: 1, enabled: true }});
  await app.openInboxRuleDryRun({{ id: 1, name: "DL Root" }});
  assert.strictEqual(app.inboxDryRunModal.data.preview.enqueue_count, 2);
  await app.executeInboxRuleRunNow(1);
  assert.strictEqual(app.inboxDryRunModal, null);

  await app.openInboxRuleRunsModal({{ id: 1, name: "DL Root" }});
  assert.strictEqual(app.inboxRunsModal.runs.length, 1);
  app.closeInboxRunsModal();

  app.requestDeleteInboxRule({{ id: 1, name: "DL Root", folder_path: "/downloads" }});
  assert.strictEqual(app.inboxDeleteModal.id, 1);
  await app.confirmDeleteInboxRule();
  assert.strictEqual(app.inboxDeleteModal, null);
  assert.ok(apiCalls.some((c) => c[0] === "deleteInboxRule" && c[1] === 1));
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


class TestEffectiveOutputOverridesAndTemplatesController:
    """Guardrails #1, #2, #3 for per-rule output overrides & standalone Templates manager."""

    def test_resolve_effective_rule_spec_all_four_modes(self) -> None:
        base_save_as = BatchRuleSpec(
            clear_container_title=True,
            output_mode="save_as",
            destination_folder="/archive",
            delete_original=True,
        )
        # 1. Inherit (None) -> keeps template output
        eff_inherit = resolve_effective_rule_spec(base_save_as, {"output_mode_override": None})
        assert eff_inherit.output_mode == "save_as"
        assert eff_inherit.destination_folder == "/archive"
        assert eff_inherit.delete_original is True

        # 2. Override to save_as /movies with delete_original=False
        eff_save = resolve_effective_rule_spec(
            base_save_as,
            {
                "output_mode_override": "save_as",
                "destination_folder_override": "/movies",
                "delete_original_override": False,
            },
        )
        assert eff_save.output_mode == "save_as"
        assert eff_save.destination_folder == "/movies"
        assert eff_save.delete_original is False

        # 3. Override to replace -> clears destination & delete_original
        eff_replace = resolve_effective_rule_spec(
            base_save_as, {"output_mode_override": "replace"}
        )
        assert eff_replace.output_mode == "replace"
        assert eff_replace.destination_folder is None
        assert eff_replace.delete_original is False

        # 4. Override to keep_both -> clears destination & delete_original
        eff_keep = resolve_effective_rule_spec(
            base_save_as, {"output_mode_override": "keep_both"}
        )
        assert eff_keep.output_mode == "keep_both"
        assert eff_keep.destination_folder is None
        assert eff_keep.delete_original is False

    def test_upsert_request_validates_output_override_bounds(self) -> None:
        # Missing destination_folder_override for save_as -> rejected
        with pytest.raises(ValidationError):
            InboxRuleUpsertRequest(
                name="Bad Override",
                folder_path="/downloads",
                template_id=1,
                output_mode_override="save_as",
                destination_folder_override=None,
            )

        # Traversal in destination_folder_override -> rejected
        with pytest.raises(ValidationError):
            InboxRuleUpsertRequest(
                name="Traversal Override",
                folder_path="/downloads",
                template_id=1,
                output_mode_override="save_as",
                destination_folder_override="/movies/../secrets",
            )

        # Non-save_as override clears stale destination/delete_original
        req = InboxRuleUpsertRequest(
            name="Replace Clean",
            folder_path="/downloads",
            template_id=1,
            output_mode_override="replace",
            destination_folder_override="/ignored",
            delete_original_override=True,
        )
        assert req.destination_folder_override is None
        assert req.delete_original_override is None

    def test_effective_cycle_detection_catches_override_self_loop_and_multi_rule_cycle(
        self,
    ) -> None:
        replace_tpl = BatchRuleSpec(output_mode="replace")

        # Self-loop created purely by rule override (even though template is replace!)
        with pytest.raises(InboxRuleValidationError, match="(?i)loop"):
            validate_rule_graph_acyclic(
                all_rules=[],
                candidate_rule={
                    "id": None,
                    "folder_path": "/downloads",
                    "include_subfolders": False,
                    "output_mode_override": "save_as",
                    "destination_folder_override": "/downloads",
                },
                candidate_rule_spec=replace_tpl,
            )

        # Multi-rule cycle created purely by per-rule overrides on the SAME replace template
        existing = [
            {
                "id": 1,
                "folder_path": "/a",
                "include_subfolders": False,
                "template_id": 1,
                "template_rule_json": replace_tpl.model_dump_json(),
                "output_mode_override": "save_as",
                "destination_folder_override": "/b",
            }
        ]
        with pytest.raises(InboxRuleValidationError, match="loop"):
            validate_rule_graph_acyclic(
                all_rules=existing,
                candidate_rule={
                    "id": None,
                    "folder_path": "/b",
                    "include_subfolders": False,
                    "output_mode_override": "save_as",
                    "destination_folder_override": "/a",
                },
                candidate_rule_spec=replace_tpl,
            )

        # Same template overridden to replace breaks a cycle that template default would have caused
        save_to_a_tpl = BatchRuleSpec(output_mode="save_as", destination_folder="/a")
        validate_rule_graph_acyclic(
            all_rules=existing,
            candidate_rule={
                "id": None,
                "folder_path": "/b",
                "include_subfolders": False,
                "output_mode_override": "replace",
            },
            candidate_rule_spec=save_to_a_tpl,
        )

    @pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runtime not installed")
    def test_stacked_template_editor_auto_selects_and_preserves_rule_draft(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

let templates = [
  {{
    id: "user:7",
    template_id: 7,
    name: "Existing Clean",
    description: "",
    rule: {{
      clear_container_title: true,
      output_mode: "replace",
      destination_folder: null,
      delete_original: false,
    }},
  }},
];
const apiCalls = [];
const sandbox = {{
  window: null,
  MKVForgeApi: {{
    async listTemplates() {{ return {{ templates }}; }},
    async createTemplate(p) {{
      apiCalls.push(["createTemplate", p]);
      const created = {{ id: "user:99", template_id: 99, ...p }};
      templates = [...templates, created];
      return created;
    }},
    async updateTemplate(id, p) {{
      apiCalls.push(["updateTemplate", id, p]);
      return {{ id: "user:" + id, template_id: id, ...p }};
    }},
    async deleteTemplate(id) {{
      apiCalls.push(["deleteTemplate", id]);
      templates = templates.filter((t) => t.template_id !== id);
      return {{ deleted: true }};
    }},
    async getInboxRules() {{
      return {{
        rules: [
          {{
            id: 1,
            name: "Movies Rule",
            folder_path: "/downloads/movies",
            template_id: 7,
            template_name: "Existing Clean",
            template_output_mode: "inplace",
            output_mode_override: "save_as",
            destination_folder_override: "/movies",
            delete_original_override: true,
            effective_output_mode: "save_as",
            effective_destination_folder: "/movies",
            effective_delete_original: true,
            enabled: true,
          }},
        ],
        watch_mode: "watch",
        watcher_active: true,
      }};
    }},
    async createInboxRule(p) {{ apiCalls.push(["createInboxRule", p]); return {{ id: 2, ...p }}; }},
  }},
}};
sandbox.window = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(BATCH_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(INBOX_CTRL_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(TEMPLATES_CTRL_JS))}, "utf8"), sandbox);

const app = {{
  isDirView: true,
  currentDir: "/downloads/movies",
  userSettings: {{}},
  batchTemplates: [...templates],
  inboxState: {{ loaded: false, loading: false, error: null, rules: [], watchMode: "watch", watcherActive: false }},
  inboxRuleModal: null,
  inboxDryRunModal: null,
  inboxRunsModal: null,
  inboxDeleteModal: null,
  templateModal: null,
  templateDeleteModal: null,
  _scheduleMobileNavSync() {{}},
  showToast() {{}},
  async loadBatchTemplates() {{
    const res = await sandbox.MKVForgeApi.listTemplates();
    this.batchTemplates = res.templates;
  }},
  ...sandbox.MKVForgeInboxController.createMethods(),
  ...sandbox.MKVForgeTemplatesController.createMethods(),
}};

(async () => {{
  await app.loadInboxRules();

  // Guardrail #2: Effective UI summary reflects per-rule override (not base template inplace)
  const eff = app.inboxRuleEffectiveSummary(app.inboxState.rules[0]);
  assert.strictEqual(eff.mode, "save_as");
  assert.strictEqual(eff.dest, "/movies");
  assert.strictEqual(eff.deleteOriginal, true);
  assert.strictEqual(eff.isOverride, true);
  assert.strictEqual(eff.label, "→ /movies");

  // Usage count detects attached template #7
  assert.strictEqual(app.templateUsageCount(7), 1);

  // Guardrail #1: Open Rule Editor, fill draft + custom output override, then open stacked + New Template
  await app.openInboxRuleEditor(null, "/downloads/tv");
  app.inboxRuleModal.name = "My TV Rule";
  app.inboxRuleModal.outputModeOverride = "save_as";
  app.inboxRuleModal.destinationFolderOverride = "/tv";
  app.inboxRuleModal.deleteOriginalOverride = true;

  app.openNewTemplateFromInboxRule();
  assert.ok(app.templateModal);
  assert.strictEqual(app.templateModal.autoSelectInInboxRule, true);
  // Rule draft still open underneath!
  assert.strictEqual(app.inboxRuleModal.name, "My TV Rule");

  app.templateModal.name = "Dolby Clean";
  app.templateModal.rule.clear_container_title = true;
  await app.saveTemplate();

  // Template modal closed, Rule modal preserved, and newly created template #99 auto-selected!
  assert.strictEqual(app.templateModal, null);
  assert.strictEqual(app.inboxRuleModal.name, "My TV Rule");
  assert.strictEqual(app.inboxRuleModal.destinationFolderOverride, "/tv");
  assert.strictEqual(app.inboxRuleModal.templateId, 99);

  // Save rule sends exact override payload
  await app.saveInboxRule();
  const createRuleCall = apiCalls.find((c) => c[0] === "createInboxRule");
  assert.ok(createRuleCall);
  assert.strictEqual(createRuleCall[1].template_id, 99);
  assert.strictEqual(createRuleCall[1].output_mode_override, "save_as");
  assert.strictEqual(createRuleCall[1].destination_folder_override, "/tv");
  assert.strictEqual(createRuleCall[1].delete_original_override, true);

  // Duplicate template & delete unused template #99
  app.openTemplateEditor(app.batchTemplates[0], {{ duplicate: true }});
  assert.strictEqual(app.templateModal.templateId, null);
  assert.strictEqual(app.templateModal.name, "Existing Clean (Copy)");
  app.closeTemplateModal();

  app.requestDeleteTemplate({{ template_id: 99, name: "Dolby Clean" }});
  assert.strictEqual(app.templateDeleteModal.attachedRuleNames.length, 0);
  await app.confirmDeleteTemplate();
  assert.strictEqual(app.templateDeleteModal, null);
  assert.ok(apiCalls.some((c) => c[0] === "deleteTemplate" && c[1] === 99));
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

    @pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runtime not installed")
    def test_template_summary_chips_all_conditions_and_pydantic_round_trip(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

let savedPayload = null;
const sandbox = {{
  window: null,
  MKVForgeApi: {{
    async listTemplates() {{ return {{ templates: [] }}; }},
    async createTemplate(p) {{
      savedPayload = p;
      return {{ id: "user:42", template_id: 42, ...p }};
    }},
  }},
}};
sandbox.window = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(BATCH_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(TEMPLATES_CTRL_JS))}, "utf8"), sandbox);

const {{ buildTemplateSummaryChips }} = sandbox.MKVForgeTemplatesController;

// 1. Null / undefined / malformed rules never crash
assert.strictEqual(buildTemplateSummaryChips(null).length, 0);
assert.strictEqual(buildTemplateSummaryChips(undefined).length, 0);
assert.strictEqual(buildTemplateSummaryChips("bad").length, 0);

// 2. Zero-edits template shows clear fallback + output mode, NEVER opaque "active"
const noEdits = buildTemplateSummaryChips({{
  audio: {{ enabled: false }},
  container: {{
    title_action: "keep",
    strip_global_tags: false,
    strip_track_tags: false,
    strip_attachments: false,
    strip_chapters: false,
    smart_fill_track_names: false,
    rebuild_container: false,
  }},
  track_filter: {{
    keep_audio_mode: "all",
    keep_subtitle_mode: "all",
    retag_und_audio_to_preferred: false,
    convert_styled_subs_to_srt: false,
  }},
  rename: {{ enabled: true, pattern: "   " }},
  output_mode: "keep_both",
  delete_original: true,
}});
const noEditLabels = noEdits.map((c) => c.label);
assert.ok(noEditLabels.includes("No track or metadata edits"));
assert.ok(noEditLabels.includes("Keep both (.remux.mkv)"));
assert.ok(!noEditLabels.includes("Deletes original")); // ignored unless save_as
assert.ok(!noEditLabels.some((l) => /\\d+ active/i.test(l)));

// 3. Rich template with audio replace, 5 audio langs (+2), remove subs (suppressing SRT!), combined Strip tags, save_as + delete_original
const rich = buildTemplateSummaryChips({{
  audio: {{ enabled: true, target_codec: "opus", bitrate: "320k", drop_source_track: true }},
  container: {{
    title_action: "clear",
    strip_global_tags: true,
    strip_track_tags: true,
    strip_attachments: true,
    strip_chapters: true,
    smart_fill_track_names: true,
    rebuild_container: true,
  }},
  track_filter: {{
    keep_audio_mode: "preferred_only",
    keep_audio_languages: ["eng", "hin", "jpn", "fra", "deu"],
    keep_subtitle_mode: "none",
    retag_und_audio_to_preferred: true,
    retag_und_target_language: "eng",
    convert_styled_subs_to_srt: true,
  }},
  rename: {{ enabled: true, pattern: "{{show}} - S01E{{ep}}" }},
  output_mode: "save_as",
  destination_folder: "/movies",
  delete_original: true,
}});
const richLabels = rich.map((c) => c.label);
assert.ok(richLabels.includes("Replace → Opus 320k"));
assert.ok(richLabels.includes("Audio: eng, hin, jpn +2"));
assert.ok(richLabels.includes("Remove subs"));
assert.ok(!richLabels.includes("Subs → SRT")); // suppressed when remove subs
assert.ok(richLabels.includes("Retag und → eng"));
assert.ok(richLabels.includes("Clear title"));
assert.ok(richLabels.includes("Strip tags"));
assert.ok(!richLabels.includes("Strip global tags"));
assert.ok(richLabels.includes("Strip attachments"));
assert.ok(richLabels.includes("Strip chapters"));
assert.ok(richLabels.includes("Smart Fill names"));
assert.ok(richLabels.includes("Rebuild container"));
assert.ok(richLabels.includes("Rename pattern"));
assert.ok(richLabels.includes("Save to /movies"));
assert.ok(richLabels.includes("Deletes original"));

// 4. FLAC (no bitrate) + global-only tags + preferred subs with empty lang fallback + SRT
const flacGlobal = buildTemplateSummaryChips({{
  audio: {{ enabled: true, target_codec: "flac", bitrate: null, drop_source_track: false }},
  container: {{ title_action: "keep", strip_global_tags: true, strip_track_tags: false }},
  track_filter: {{
    keep_audio_mode: "all",
    keep_subtitle_mode: "preferred_only",
    keep_subtitle_languages: [],
    preferred_language: "hin",
    convert_styled_subs_to_srt: true,
  }},
  output_mode: "replace",
}});
const fgLabels = flacGlobal.map((c) => c.label);
assert.ok(fgLabels.includes("Add FLAC"));
assert.ok(fgLabels.includes("Subs: hin"));
assert.ok(fgLabels.includes("Subs → SRT"));
assert.ok(fgLabels.includes("Strip global tags"));
assert.ok(fgLabels.includes("Replace in place"));

// 5. Track-only tags
const trackOnly = buildTemplateSummaryChips({{
  audio: {{ enabled: false }},
  container: {{ title_action: "keep", strip_global_tags: false, strip_track_tags: true }},
  output_mode: "replace",
}});
assert.ok(trackOnly.map((c) => c.label).includes("Strip track tags"));

// 6. Full Template Editor modal codec switching & save round-trip
const app = {{
  userSettings: {{}},
  batchTemplates: [],
  inboxState: {{ rules: [] }},
  inboxRuleModal: null,
  templateModal: null,
  templateDeleteModal: null,
  _scheduleMobileNavSync() {{}},
  showToast() {{}},
  async loadBatchTemplates() {{}},
  async loadInboxRules() {{}},
  ...sandbox.MKVForgeTemplatesController.createMethods(),
}};

(async () => {{
  app.openTemplateEditor(null);
  assert.strictEqual(app.templateAudioSupportsDolbySkip(), true);
  assert.ok(app.templateAudioApplyToOptions().length > 0);
  assert.ok(app.templateBitrateOptions().length > 0);

  // Switch to FLAC -> zero apply-to options, zero bitrate options, no Dolby skip
  app.templateModal.rule.audio.target_codec = "flac";
  app.onTemplateCodecChange();
  assert.strictEqual(app.templateAudioSupportsDolbySkip(), false);
  assert.strictEqual(app.templateAudioApplyToOptions().length, 0);
  assert.strictEqual(app.templateBitrateOptions().length, 0);
  assert.strictEqual(app.templateModal.rule.audio.bitrate, null);

  // Switch to AC-3 -> restores Dolby options & bitrate
  app.templateModal.rule.audio.target_codec = "ac3";
  app.onTemplateCodecChange();
  assert.strictEqual(app.templateAudioSupportsDolbySkip(), true);
  assert.ok(app.templateBitrateOptions().includes(app.templateModal.rule.audio.bitrate));

  // Populate all 3 tabs including edge-case duplicate/short lang codes & blank retag fallback
  app.templateModal.name = "Full Roundtrip";
  app.templateModal.description = "Verified against Pydantic";
  app.templateModal.rule.audio.drop_source_track = true;
  app.templateModal.rule.track_filter.keep_audio_mode = "preferred_only";
  app.templateModal.keepAudioLangsText = "eng, ENG, a, hin, jpn";
  app.templateModal.rule.track_filter.keep_subtitle_mode = "preferred_only";
  app.templateModal.keepSubLangsText = "eng, hin";
  app.templateModal.rule.track_filter.retag_und_audio_to_preferred = true;
  app.templateModal.rule.track_filter.retag_und_target_language = "x"; // invalid < 2 chars -> safe fallback
  app.templateModal.rule.track_filter.convert_styled_subs_to_srt = true;
  app.templateModal.rule.container.title_action = "clear";
  app.templateModal.rule.container.strip_global_tags = true;
  app.templateModal.rule.container.strip_track_tags = true;
  app.templateModal.rule.container.strip_attachments = true;
  app.templateModal.rule.container.strip_chapters = true;
  app.templateModal.rule.container.smart_fill_track_names = true;
  app.templateModal.rule.container.rebuild_container = true;
  app.templateModal.rule.output_mode = "save_as";
  app.templateModal.rule.destination_folder = "/movies";
  app.templateModal.rule.delete_original = true;
  app.templateModal.rule.rename.enabled = true;
  app.templateModal.rule.rename.pattern = "{{name}}";
  app.templateModal.rule.rename.start_number = 1;

  await app.saveTemplate();
  assert.ok(savedPayload);
  console.log(JSON.stringify(savedPayload));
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
        payload = json.loads(proc.stdout.strip().splitlines()[-1])

        # Validate the EXACT JS-generated payload against Python's real Pydantic schemas!
        validated = JobTemplateUpsertRequest.model_validate(payload)
        assert validated.name == "Full Roundtrip"
        assert validated.rule.audio.target_codec == "ac3"
        assert validated.rule.audio.drop_source_track is True
        assert validated.rule.track_filter.keep_audio_languages == ["eng", "hin", "jpn"]
        assert validated.rule.track_filter.keep_subtitle_languages == ["eng", "hin"]
        assert validated.rule.track_filter.retag_und_target_language == "und"
        assert validated.rule.container.title_action == "clear"
        assert validated.rule.container.strip_chapters is True
        assert validated.rule.container.smart_fill_track_names is True
        assert validated.rule.container.rebuild_container is True
        assert validated.rule.output_mode == "save_as"
        assert validated.rule.destination_folder == "/movies"
        assert validated.rule.delete_original is True


class TestArchitectReviewFixesAndUX:
    """Exhaustive unit coverage for Engineering #2, #4, #6 & UX #1, #3, #4."""

    def test_eng2_auto_rename_respects_disk_and_reserved_queue_paths(self, tmp_path: Path) -> None:
        storage_dir = tmp_path / "storage"
        dest_dir = storage_dir / "movies"
        dest_dir.mkdir(parents=True, exist_ok=True)
        (dest_dir / "Film.mkv").write_bytes(b"disk-existing")

        # Disk has Film.mkv; queue has Film (2).mkv reserved (case-insensitive check)
        reserved = {"movies/film (2).mkv"}
        chosen = compute_unique_auto_rename_output(
            "movies/Film.mkv", storage_dir, reserved_rel_paths=reserved
        )
        assert chosen == "movies/Film (3).mkv"

        # If caller adds chosen to reserved, next call picks (4)
        reserved.add(chosen.lower())
        chosen2 = compute_unique_auto_rename_output(
            "movies/Film.mkv", storage_dir, reserved_rel_paths=reserved
        )
        assert chosen2 == "movies/Film (4).mkv"

    def test_eng4_disk_baseline_scan_skips_hidden_staging_symlinks_and_non_media(
        self, tmp_path: Path
    ) -> None:
        storage_dir = tmp_path / "storage"
        dl = storage_dir / "downloads"
        sub = dl / "nested"
        hidden_dir = dl / ".mkvforge_split_abc123"
        dot_dir = dl / ".hidden"
        for d in (dl, sub, hidden_dir, dot_dir):
            d.mkdir(parents=True, exist_ok=True)

        # Valid media files
        (dl / "Movie.mkv").write_bytes(b"mkv1")
        (dl / "Clip.MP4").write_bytes(b"mp41")
        (sub / "Episode.mkv").write_bytes(b"mkv2")

        # Must ALL be skipped:
        (dl / ".DS_Store").write_bytes(b"ds")
        (dl / ".hidden_movie.mkv").write_bytes(b"hid")
        (dl / "partial.mkv.tmp").write_bytes(b"tmp")
        (dl / "readme.txt").write_bytes(b"txt")
        (dl / "subs.srt").write_bytes(b"srt")
        (hidden_dir / "part_01.mkv").write_bytes(b"staging")
        (dot_dir / "secret.mkv").write_bytes(b"dotdir")

        # Symlink to outside media file must be skipped
        outside = tmp_path / "outside.mkv"
        outside.write_bytes(b"outside")
        (dl / "linked.mkv").symlink_to(outside)

        # Non-recursive scan: only top-level valid media files
        top_rows = scan_disk_baseline_files_sync(
            "/downloads", storage_dir, include_subfolders=False
        )
        top_paths = {r["filepath"] for r in top_rows}
        assert top_paths == {"downloads/Movie.mkv", "downloads/Clip.MP4"}
        for r in top_rows:
            assert r["size_bytes"] > 0
            assert r["mtime"] > 0

        # Recursive scan: includes nested/Episode.mkv, still excludes staging/hidden/symlinks/non-media
        rec_rows = scan_disk_baseline_files_sync(
            "/downloads", storage_dir, include_subfolders=True
        )
        rec_paths = {r["filepath"] for r in rec_rows}
        assert rec_paths == {
            "downloads/Movie.mkv",
            "downloads/Clip.MP4",
            "downloads/nested/Episode.mkv",
        }

        # Missing directory returns [] safely without raising
        assert (
            scan_disk_baseline_files_sync(
                "/does-not-exist", storage_dir, include_subfolders=True
            )
            == []
        )

    def test_eng6_template_save_as_requires_valid_destination_folder(self) -> None:
        # Missing destination_folder on save_as MUST fail validation
        with pytest.raises(ValidationError):
            JobTemplateUpsertRequest(
                name="Bad SaveAs",
                rule=BatchRuleSpec(output_mode="save_as", destination_folder=None),
            )

        # Blank destination_folder on save_as MUST fail validation
        with pytest.raises(ValidationError):
            JobTemplateUpsertRequest(
                name="Blank SaveAs",
                rule=BatchRuleSpec(output_mode="save_as", destination_folder="   "),
            )

        # Path traversal destination_folder on save_as MUST fail validation
        with pytest.raises(ValidationError):
            JobTemplateUpsertRequest(
                name="Escape SaveAs",
                rule=BatchRuleSpec(output_mode="save_as", destination_folder="/movies/../etc"),
            )

        # Valid save_as destination_folder succeeds and normalizes
        ok = JobTemplateUpsertRequest(
            name="Good SaveAs",
            rule=BatchRuleSpec(output_mode="save_as", destination_folder="movies/ready/"),
        )
        assert ok.rule.destination_folder == "/movies/ready"

        # Non-save_as modes do not require destination_folder
        ok_replace = JobTemplateUpsertRequest(
            name="Replace OK",
            rule=BatchRuleSpec(output_mode="replace", destination_folder=None),
        )
        assert ok_replace.rule.output_mode == "replace"

    def test_eng6_bulk_rule_stats_and_latest_visible_runs(self, tmp_path: Path) -> None:
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        tpl_repo = TemplateRepository(db)
        inbox_repo = InboxRuleRepository(db)
        tid = _create_template(tpl_repo, name="Clean", output_mode="save_as", destination_folder="/movies")
        r1 = inbox_repo.create_rule(name="R1", folder_path="/dl1", template_id=tid)
        r2 = inbox_repo.create_rule(name="R2", folder_path="/dl2", template_id=tid)
        id1, id2 = int(r1["id"]), int(r2["id"])

        # R1: 1 baselined (internal, hidden from latest visible), 1 queued, 1 conflict (most recent)
        inbox_repo.record_run(
            rule_id=id1,
            filepath="dl1/old.mkv",
            filename="old.mkv",
            size_bytes=10,
            mtime=1.0,
            template_updated_at="t1",
            outcome=AppConstants.INBOX_OUTCOME_BASELINE,
            reason="baselined",
        )
        inbox_repo.record_run(
            rule_id=id1,
            filepath="dl1/ok.mkv",
            filename="ok.mkv",
            size_bytes=20,
            mtime=2.0,
            template_updated_at="t1",
            outcome=AppConstants.INBOX_OUTCOME_QUEUED,
            reason="queued",
            job_id="job-1",
        )
        inbox_repo.record_run(
            rule_id=id1,
            filepath="dl1/dup.mkv",
            filename="dup.mkv",
            size_bytes=30,
            mtime=3.0,
            template_updated_at="t1",
            outcome=AppConstants.INBOX_OUTCOME_CONFLICT,
            reason="conflict",
            job_id="job-2",
        )
        # R2: only output_of_rule (internal, should NOT show as latest visible run)
        inbox_repo.record_run(
            rule_id=id2,
            filepath="dl2/echo.mkv",
            filename="echo.mkv",
            size_bytes=40,
            mtime=4.0,
            template_updated_at="t1",
            outcome=AppConstants.INBOX_OUTCOME_OUTPUT,
            reason="echo",
        )

        stats_map = inbox_repo.get_all_rule_stats()
        assert stats_map[id1]["queued"] == 1
        assert stats_map[id1]["conflict"] == 1
        assert stats_map[id1]["skipped"] == 0  # baseline_ignored not counted as visible skipped
        assert stats_map[id2]["queued"] == 0

        latest_map = inbox_repo.get_latest_visible_runs_by_rule()
        assert id1 in latest_map
        assert latest_map[id1]["filename"] == "dup.mkv"
        assert latest_map[id1]["outcome"] == AppConstants.INBOX_OUTCOME_CONFLICT
        assert id2 not in latest_map

        # Also verify get_rule_id_for_job lookup
        assert inbox_repo.get_rule_id_for_job("job-1") == id1
        assert inbox_repo.get_rule_id_for_job("unknown-manual-job") is None

    @pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runtime not installed")
    def test_ux1_ux3_ux4_frontend_vm_helpers(self) -> None:
        script = f"""
const fs = require("fs");
const vm = require("vm");
const assert = require("assert");

const sandbox = {{
  window: null,
  MKVForgeApi: {{}},
}};
sandbox.window = sandbox;
vm.createContext(sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(CONSTANTS_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(BATCH_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(TEMPLATES_CTRL_JS))}, "utf8"), sandbox);
vm.runInContext(fs.readFileSync({json.dumps(str(INBOX_CTRL_JS))}, "utf8"), sandbox);

const TC = sandbox.MKVForgeTemplatesController;

// UX #1: includeOutput=false hides template's overridden output & Deletes original chips
const baseRule = {{
  audio: {{
    enabled: true,
    target_codec: "aac",
    bitrate: "256k",
    source_language_mode: "custom",
    custom_source_language: "jpn",
  }},
  output_mode: "save_as",
  destination_folder: "/archive",
  delete_original: true,
}};
const withOutput = TC.buildTemplateSummaryChips(baseRule, {{ includeOutput: true }});
assert.ok(withOutput.some((c) => c.label.includes("Save to /archive")));
assert.ok(withOutput.some((c) => c.label === "Deletes original"));
// UX #3: custom source language appears in audio chip
assert.ok(withOutput.some((c) => c.label.includes("AAC 256k") && c.label.includes("jpn")));

const withoutOutput = TC.buildTemplateSummaryChips(baseRule, {{ includeOutput: false }});
assert.ok(!withoutOutput.some((c) => c.label.includes("Save to")));
assert.ok(!withoutOutput.some((c) => c.label === "Deletes original"));
assert.ok(withoutOutput.some((c) => c.label.includes("AAC 256k")));

// UX #1 & #4: inboxRuleDraftEffectiveSummary & cross-navigation helpers
let loadedInbox = false;
let loadedTemplates = false;
const app = {{
  activeSettingsSection: "templates",
  mobileSettingsSection: "templates",
  batchTemplates: [
    {{ id: "user:5", template_id: 5, name: "Archive", rule: baseRule }},
  ],
  inboxState: {{
    rules: [
      {{ id: 1, name: "Downloads", folder_path: "/downloads", template_id: 5 }},
      {{ id: 2, name: "Anime", folder_path: "/anime", template_id: 5 }},
    ],
  }},
  inboxRuleModal: {{
    templateId: 5,
    outputModeOverride: "inherit",
    destinationFolderOverride: "",
    deleteOriginalOverride: false,
  }},
  ...TC.createMethods(),
  ...sandbox.MKVForgeInboxController.createMethods(),
  async loadInboxRules() {{ loadedInbox = true; }},
  async loadBatchTemplates() {{ loadedTemplates = true; }},
}};

// Inherit mode reflects template destination + delete_original
const effInherit = app.inboxRuleDraftEffectiveSummary();
assert.ok(effInherit.label.includes("/archive"));
assert.strictEqual(effInherit.deleteOriginal, true);
assert.strictEqual(effInherit.isOverride, false);

// Override to save_as /movies without delete_original
app.inboxRuleModal.outputModeOverride = "save_as";
app.inboxRuleModal.destinationFolderOverride = "/movies";
app.inboxRuleModal.deleteOriginalOverride = false;
const effOverride = app.inboxRuleDraftEffectiveSummary();
assert.strictEqual(effOverride.label, "Save to /movies");
assert.strictEqual(effOverride.deleteOriginal, false);
assert.strictEqual(effOverride.isOverride, true);

// UX #4: templateUsageTooltip lists rule names & cross-links switch sections
const tip = app.templateUsageTooltip(5);
assert.ok(tip.includes("Downloads") && tip.includes("Anime"));

app.openAutomationSettingsSection();
assert.strictEqual(app.activeSettingsSection, "automation");
assert.strictEqual(app.mobileSettingsSection, "automation");
assert.strictEqual(loadedInbox, true);

app.openTemplatesSettingsSection();
assert.strictEqual(app.activeSettingsSection, "templates");
assert.strictEqual(app.mobileSettingsSection, "templates");
assert.strictEqual(loadedTemplates, true);
"""
        proc = subprocess.run(
            ["node", "-e", script],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Node VM test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"


class TestMultiRuleScaleAndResilience:
    """Stress, burst, backlog-pruning, and restart-reconciliation tests (100+ files/day)."""

    @staticmethod
    def _build_service(tmp_path: Path, *, scanner: Any | None = None):
        settings = _make_settings(tmp_path)
        db = DatabaseManager(settings.db_path)
        db.initialize()
        media_repo = MediaFileRepository(db)
        tpl_repo = TemplateRepository(db)
        job_repo = JobRepository(db)
        inbox_repo = InboxRuleRepository(db)
        user_settings = UserSettingsService(AppStateRepository(db))

        counter = {"n": 0}

        async def _fake_enqueue(
            *, filepath: str, config: Any, created_by_user_id=None, created_by_name=None
        ):
            counter["n"] += 1
            jid = f"job-scale-{counter['n']}"
            return job_repo.create_job(
                job_id=jid,
                filepath=filepath,
                config_json=config.model_dump_json(),
                created_by_user_id=created_by_user_id,
                created_by_name=created_by_name,
            )

        mock_worker = AsyncMock()
        mock_worker.enqueue_job = AsyncMock(side_effect=_fake_enqueue)
        service = InboxRuleService(
            settings=settings,
            inbox_repo=inbox_repo,
            template_repo=tpl_repo,
            media_repo=media_repo,
            job_repo=job_repo,
            job_worker=mock_worker,
            user_settings_service=user_settings,
            scanner=scanner,
        )
        return settings, media_repo, tpl_repo, job_repo, inbox_repo, service, mock_worker

    @pytest.mark.asyncio
    async def test_100_file_simultaneous_burst_auto_rename_zero_toctou_and_throttled_pruning(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, _ = (
            self._build_service(tmp_path)
        )
        tid = _create_template(
            tpl_repo,
            name="ToOut",
            output_mode="save_as",
            destination_folder="/out",
        )
        rule = inbox_repo.create_rule(
            name="BurstRule",
            folder_path="/downloads",
            include_subfolders=True,
            template_id=tid,
            min_settle_sec=0,
            collision_policy=AppConstants.INBOX_COLLISION_AUTO_RENAME,
        )
        rule_id = int(rule["id"])

        # Seed 100 files across 100 subfolders all with the EXACT SAME basename (worst-case burst)
        rows = [
            _seed_media_file(
                media_repo,
                settings.storage_dir,
                rel_filepath=f"downloads/sub_{i:03d}/SameName.mkv",
                folder=f"/downloads/sub_{i:03d}",
                filename="SameName.mkv",
            )
            for i in range(100)
        ]

        # Count prune_old_runs calls to confirm throttling prevents 100 redundant DELETE scans
        prune_calls = {"count": 0}
        real_prune = inbox_repo.prune_old_runs

        def _counting_prune(rid: int, **kwargs: Any) -> int:
            prune_calls["count"] += 1
            return real_prune(rid, **kwargs)

        monkeypatch.setattr(inbox_repo, "prune_old_runs", _counting_prune)

        # Fire ALL 100 evaluations simultaneously!
        outcomes = await asyncio.gather(
            *(service.evaluate_file_for_inbox(row) for row in rows)
        )
        assert all(o == AppConstants.INBOX_OUTCOME_QUEUED for o in outcomes)

        queued_jobs = job_repo.list_queued()
        assert len(queued_jobs) == 100

        # Every single job MUST have a unique output_path AND persisted automation_rule_id
        output_paths: list[str] = []
        for j in queued_jobs:
            cfg = json.loads(j["config_json"])
            assert cfg["automation_rule_id"] == rule_id
            output_paths.append(cfg["output_path"])
        assert len(set(output_paths)) == 100
        assert "out/SameName.mkv" in output_paths
        assert "out/SameName (100).mkv" in output_paths

        # Pruning was throttled (100 / 25 = 4 calls, not 100)
        expected_prunes = 100 // AppConstants.INBOX_PRUNE_EVERY_N_RUNS
        assert prune_calls["count"] == expected_prunes

    def test_250_file_backlog_pruning_preserves_active_job_lineage(
        self, tmp_path: Path
    ) -> None:
        settings, media_repo, tpl_repo, job_repo, inbox_repo, _service, _ = (
            self._build_service(tmp_path)
        )
        tid = _create_template(
            tpl_repo, name="Stage1", output_mode="save_as", destination_folder="/staging"
        )
        rule = inbox_repo.create_rule(
            name="HighVolume", folder_path="/downloads", template_id=tid
        )
        rule_id = int(rule["id"])

        # Simulate 250 queued jobs whose source files were already removed from media_files
        # (exceeding INBOX_RUN_HISTORY_LIMIT = 200)
        for i in range(1, 251):
            jid = f"backlog-job-{i}"
            fp = f"downloads/file_{i:03d}.mkv"
            job_repo.create_job(job_id=jid, filepath=fp, config_json="{}")
            inbox_repo.record_run(
                rule_id=rule_id,
                filepath=fp,
                filename=f"file_{i:03d}.mkv",
                size_bytes=1024,
                mtime=1700000000.0 + i,
                template_updated_at="t1",
                outcome=AppConstants.INBOX_OUTCOME_QUEUED,
                reason="queued",
                job_id=jid,
            )

        # Even with aggressive keep_latest=50, active/queued job #1 MUST NOT be pruned!
        deleted_active = inbox_repo.prune_old_runs(rule_id, keep_latest=50)
        assert deleted_active == 0
        assert inbox_repo.get_rule_id_for_job("backlog-job-1") == rule_id

        # Once jobs complete, excess deleted-file history rows ARE cleanly pruned down to 50
        for i in range(1, 251):
            job_repo.mark_completed(
                f"backlog-job-{i}", output_filepath=f"staging/file_{i:03d}.mkv"
            )
        deleted_after = inbox_repo.prune_old_runs(rule_id, keep_latest=50)
        assert deleted_after == 200

    @pytest.mark.asyncio
    async def test_reconcile_enabled_rules_recovers_stranded_files_offline_drops_and_is_idempotent(
        self, tmp_path: Path
    ) -> None:
        import time

        # Wire a lightweight fake scanner that indexes newly discovered offline files on disk
        scanner_calls: list[str] = []
        holder: dict[str, Any] = {}

        class _FakeScanner:
            async def probe_single_file(
                self, rel_fp: str, *, low_io_priority: bool = False
            ) -> dict[str, Any]:
                assert low_io_priority is True
                scanner_calls.append(rel_fp)
                p = holder["settings"].storage_dir / rel_fp
                st = p.stat()
                return _seed_media_file(
                    holder["media_repo"],
                    holder["settings"].storage_dir,
                    rel_filepath=rel_fp,
                    folder=f"/{Path(rel_fp).parent.as_posix()}",
                    filename=p.name,
                    size_bytes=st.st_size,
                    mtime=st.st_mtime,
                )

        settings, media_repo, tpl_repo, job_repo, inbox_repo, service, _ = (
            self._build_service(tmp_path, scanner=_FakeScanner())
        )
        holder["settings"] = settings
        holder["media_repo"] = media_repo

        tid_stage1 = _create_template(
            tpl_repo, name="ToStaging", output_mode="save_as", destination_folder="/staging"
        )
        tid_stage2 = _create_template(
            tpl_repo, name="ToOut", output_mode="save_as", destination_folder="/out"
        )

        r_in = inbox_repo.create_rule(
            name="To-Staging",
            folder_path="/downloads/IN",
            template_id=tid_stage1,
            enabled=True,
            min_settle_sec=15,
        )
        r_stg = inbox_repo.create_rule(
            name="FromStaging",
            folder_path="/staging",
            template_id=tid_stage2,
            enabled=True,
            min_settle_sec=15,
        )
        inbox_repo.create_rule(
            name="PausedRule",
            folder_path="/paused",
            template_id=tid_stage2,
            enabled=False,
            min_settle_sec=0,
        )

        aged_mtime = time.time() - 600.0
        fresh_mtime = time.time()

        # 1. 20 aged stranded files in /downloads/IN
        for i in range(20):
            _seed_media_file(
                media_repo,
                settings.storage_dir,
                rel_filepath=f"downloads/IN/stranded_in_{i:02d}.mkv",
                folder="/downloads/IN",
                filename=f"stranded_in_{i:02d}.mkv",
                mtime=aged_mtime,
            )

        # 2. 5 pre-existing baselined files in /downloads/IN -> MUST NOT trigger
        baseline_rows = [
            _seed_media_file(
                media_repo,
                settings.storage_dir,
                rel_filepath=f"downloads/IN/base_{i}.mkv",
                folder="/downloads/IN",
                filename=f"base_{i}.mkv",
                mtime=aged_mtime,
            )
            for i in range(5)
        ]
        inbox_repo.record_baseline_files(
            int(r_in["id"]), baseline_rows, str(r_in.get("template_updated_at") or "")
        )

        # 3. 15 aged stranded Stage-1 outputs in /staging -> MUST recover into FromStaging
        for i in range(15):
            _seed_media_file(
                media_repo,
                settings.storage_dir,
                rel_filepath=f"staging/stranded_stg_{i:02d}.mkv",
                folder="/staging",
                filename=f"stranded_stg_{i:02d}.mkv",
                mtime=aged_mtime,
            )

        # 4. 3 files in /paused (paused rule) -> MUST NOT trigger
        for i in range(3):
            _seed_media_file(
                media_repo,
                settings.storage_dir,
                rel_filepath=f"paused/p_{i}.mkv",
                folder="/paused",
                filename=f"p_{i}.mkv",
                mtime=aged_mtime,
            )

        # 5. 1 UNINDEXED offline-arrived file on disk in /downloads/IN (never in media_files yet)
        offline_disk = settings.storage_dir / "downloads" / "IN" / "offline_arrival.mkv"
        offline_disk.parent.mkdir(parents=True, exist_ok=True)
        offline_disk.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 2048)
        os.utime(offline_disk, (aged_mtime, aged_mtime))

        # 6. 1 brand-new file still inside min_settle_sec -> scheduled async, not rushed
        _seed_media_file(
            media_repo,
            settings.storage_dir,
            rel_filepath="downloads/IN/just_arrived.mkv",
            folder="/downloads/IN",
            filename="just_arrived.mkv",
            mtime=fresh_mtime,
        )

        recovered = await service.reconcile_enabled_rules()
        # 20 stranded IN + 1 offline arrival + 15 stranded Staging + 1 brand-new scheduled = 37
        assert recovered == 37
        assert scanner_calls == ["downloads/IN/offline_arrival.mkv"]

        queued_paths = {j["filepath"] for j in job_repo.list_queued()}
        assert len(queued_paths) == 36  # 20 + 1 offline + 15 staging (just_arrived is sleeping 15s)
        assert "downloads/IN/offline_arrival.mkv" in queued_paths
        assert all(not p.startswith("paused/") for p in queued_paths)
        assert all("base_" not in p for p in queued_paths)

        # Second reconciliation sweep immediately after MUST be 100% idempotent (0 duplicates)!
        recovered_again = await service.reconcile_enabled_rules()
        assert recovered_again == 0

        await service.shutdown()
