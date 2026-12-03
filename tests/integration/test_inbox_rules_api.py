"""End-to-end integration tests for Watch-Folder Auto-Processing (Inbox Rules) API & Watcher."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx

from app.config import AppConstants, Settings
from app.db.repositories import MediaFileUpsert, utc_now_iso
from app.models.schemas import BatchRuleSpec


def _seed_media_file(
    app: Any,
    storage_dir: Path,
    *,
    rel_filepath: str,
    folder: str,
    filename: str,
    container_title: str = "Scene.Release.Title",
    size_bytes: int = 2048,
    mtime: float | None = None,
) -> int:
    disk_path = storage_dir / rel_filepath
    disk_path.parent.mkdir(parents=True, exist_ok=True)
    disk_path.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * max(0, size_bytes - 4))
    st = disk_path.stat()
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
    return app.state.media_repo.upsert(
        MediaFileUpsert(
            filepath=rel_filepath,
            folder=folder,
            filename=filename,
            size_bytes=st.st_size,
            mtime=mtime if mtime is not None else st.st_mtime,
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


async def _create_template_via_api(
    client: httpx.AsyncClient,
    *,
    name: str,
    output_mode: str = "save_as",
    destination_folder: str | None = "/movies",
    delete_original: bool = False,
) -> int:
    rule = BatchRuleSpec(
        clear_container_title=True,
        output_mode=output_mode,
        destination_folder=destination_folder,
        delete_original=delete_original,
    )
    resp = await client.post(
        "/api/templates",
        json={"name": name, "description": "Inbox test", "rule": rule.model_dump()},
    )
    assert resp.status_code == 201, resp.text
    return int(resp.json()["template_id"])


class TestInboxRulesApiLifecycleAndGuardrails:
    """REST CRUD & all 5 guardrails via live FastAPI app."""

    async def test_full_crud_and_guardrails_4_and_5(
        self, api_client: httpx.AsyncClient
    ) -> None:
        tid = await _create_template_via_api(api_client, name="Clean To Movies")

        # Guardrail #4: storage root "/" MUST be rejected (422)
        bad_root = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Root Danger",
                "folder_path": "/",
                "template_id": tid,
            },
        )
        assert bad_root.status_code == 422

        # Create valid rule with defaults
        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Downloads Inbox",
                "folder_path": "/downloads",
                "template_id": tid,
            },
        )
        assert created.status_code == 201, created.text
        body = created.json()
        rule_id = body["id"]
        assert body["folder_path"] == "/downloads"
        assert body["min_settle_sec"] == 15
        assert body["exclude_globs"] == ["*sample*", "*trailer*"]
        assert body["template_name"] == "Clean To Movies"
        assert body["enabled"] is True

        # Guardrail #5: second rule on same source folder MUST return 409 Conflict
        dup = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Second Downloads Rule",
                "folder_path": "/downloads/",
                "template_id": tid,
            },
        )
        assert dup.status_code == 409

        # List rules
        listed = await api_client.get("/api/inbox-rules")
        assert listed.status_code == 200
        assert len(listed.json()["rules"]) == 1

        # Pause & resume toggle
        paused = await api_client.patch(
            f"/api/inbox-rules/{rule_id}/toggle", json={"enabled": False}
        )
        assert paused.status_code == 200
        assert paused.json()["enabled"] is False

        # Update rule
        updated = await api_client.put(
            f"/api/inbox-rules/{rule_id}",
            json={
                "name": "Downloads Updated",
                "folder_path": "/downloads",
                "include_subfolders": True,
                "template_id": tid,
                "enabled": True,
                "min_settle_sec": 30,
                "min_file_size_mb": 5,
                "include_extensions": ["mkv"],
                "exclude_globs": ["*sample*"],
                "collision_policy": "auto_rename",
            },
        )
        assert updated.status_code == 200
        assert updated.json()["min_settle_sec"] == 30
        assert updated.json()["collision_policy"] == "auto_rename"

        # Delete template while attached MUST return 409 Conflict
        del_tpl_blocked = await api_client.delete(f"/api/templates/{tid}")
        assert del_tpl_blocked.status_code == 409

        # Delete inbox rule, then template deletion succeeds
        deleted = await api_client.delete(f"/api/inbox-rules/{rule_id}")
        assert deleted.status_code == 200
        assert deleted.json()["deleted"] is True

        del_tpl_ok = await api_client.delete(f"/api/templates/{tid}")
        assert del_tpl_ok.status_code == 200

    async def test_guardrail3_multi_rule_cycles_and_template_edit_guard(
        self, api_client: httpx.AsyncClient
    ) -> None:
        tpl_to_b = await _create_template_via_api(
            api_client, name="Move A to B", destination_folder="/b"
        )
        tpl_to_a = await _create_template_via_api(
            api_client, name="Move B to A", destination_folder="/a"
        )
        tpl_to_c = await _create_template_via_api(
            api_client, name="Move B to C", destination_folder="/c"
        )

        # Self-loop: /b -> /b rejected with 400
        self_loop = await api_client.post(
            "/api/inbox-rules",
            json={"name": "Self Loop", "folder_path": "/b", "template_id": tpl_to_b},
        )
        assert self_loop.status_code == 400

        # Valid Rule 1: /a -> /b
        r1 = await api_client.post(
            "/api/inbox-rules",
            json={"name": "A to B", "folder_path": "/a", "template_id": tpl_to_b},
        )
        assert r1.status_code == 201

        # Multi-rule cycle: /b -> /a rejected with 400!
        cycle = await api_client.post(
            "/api/inbox-rules",
            json={"name": "B to A", "folder_path": "/b", "template_id": tpl_to_a},
        )
        assert cycle.status_code == 400
        assert "loop" in cycle.json()["detail"].lower()

        # Valid acyclic chain: /b -> /c succeeds
        r2 = await api_client.post(
            "/api/inbox-rules",
            json={"name": "B to C", "folder_path": "/b", "template_id": tpl_to_c},
        )
        assert r2.status_code == 201

        # Editing template tpl_to_c to point back to /a MUST be rejected (400)!
        bad_tpl_edit = await api_client.put(
            f"/api/templates/{tpl_to_c}",
            json={
                "name": "Move B to C",
                "description": "Now cyclic!",
                "rule": BatchRuleSpec(
                    clear_container_title=True,
                    output_mode="save_as",
                    destination_folder="/a",
                ).model_dump(),
            },
        )
        assert bad_tpl_edit.status_code == 400
        assert "loop" in bad_tpl_edit.json()["detail"].lower()

    async def test_dry_run_run_now_and_watcher_trigger_end_to_end(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        tid = await _create_template_via_api(
            api_client,
            name="Clean And Move",
            output_mode="save_as",
            destination_folder="/movies",
        )

        # Pre-existing file present BEFORE rule creation -> gets baselined!
        existing_id = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/PreExisting.mkv",
            folder="/downloads",
            filename="PreExisting.mkv",
        )
        # Sample file matching default exclude glob
        _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/Clip.sample.mkv",
            folder="/downloads",
            filename="Clip.sample.mkv",
        )

        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Downloads Auto",
                "folder_path": "/downloads",
                "template_id": tid,
                "min_settle_sec": 0,
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["id"]

        # Dry-Run shows PreExisting.mkv would process and Clip.sample.mkv filtered out, with ZERO jobs queued
        dry = await api_client.post(f"/api/inbox-rules/{rule_id}/dry-run")
        assert dry.status_code == 200
        dry_body = dry.json()
        assert dry_body["preview"]["enqueue_count"] == 1
        assert dry_body["filtered_out_count"] == 1
        assert "Clip.sample.mkv" in dry_body["filtered_out_files"]
        assert len(api_app.state.job_repo.list_queued()) == 0

        # Watcher / automatic evaluation on baselined PreExisting.mkv does NOT enqueue
        inbox_service = api_app.state.inbox_service
        existing_row = api_app.state.media_repo.get_by_id(existing_id)
        assert await inbox_service.evaluate_file_for_inbox(existing_row) is None
        assert len(api_app.state.job_repo.list_queued()) == 0

        # New file arrives -> automatic evaluation queues it!
        new_id = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/BrandNew.mkv",
            folder="/downloads",
            filename="BrandNew.mkv",
        )
        new_row = api_app.state.media_repo.get_by_id(new_id)
        outcome = await inbox_service.evaluate_file_for_inbox(new_row)
        assert outcome == AppConstants.INBOX_OUTCOME_QUEUED

        # Re-evaluating BrandNew.mkv with same fingerprint is ignored (no duplicate job)
        assert await inbox_service.evaluate_file_for_inbox(new_row) is None

        # Sample file arriving is logged as ignored_filter
        sample_new_id = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/Movie.Trailer.mkv",
            folder="/downloads",
            filename="Movie.Trailer.mkv",
        )
        sample_row = api_app.state.media_repo.get_by_id(sample_new_id)
        assert (
            await inbox_service.evaluate_file_for_inbox(sample_row)
            == AppConstants.INBOX_OUTCOME_IGNORED_FILTER
        )

        # Manual Run Now queues PreExisting.mkv (since Run Now bypasses baseline) while skipping already-active BrandNew.mkv
        run_now = await api_client.post(
            f"/api/inbox-rules/{rule_id}/run-now",
            json={"excluded_file_ids": []},
        )
        assert run_now.status_code == 202
        run_body = run_now.json()
        assert run_body["enqueued_count"] == 1

        # Activity log records queued + ignored_filter runs
        runs_resp = await api_client.get(f"/api/inbox-rules/{rule_id}/runs")
        assert runs_resp.status_code == 200
        runs = runs_resp.json()["runs"]
        outcomes = {r["outcome"] for r in runs}
        assert AppConstants.INBOX_OUTCOME_QUEUED in outcomes
        assert AppConstants.INBOX_OUTCOME_IGNORED_FILTER in outcomes

    async def test_per_rule_output_overrides_effective_cycles_and_replace_in_place_no_loop(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        # One reusable template with default replace-in-place mode
        tpl_reusable = await _create_template_via_api(
            api_client,
            name="Standard Clean",
            output_mode="replace",
            destination_folder=None,
            delete_original=False,
        )

        # Validation: save_as override without destination_folder_override rejected (422)
        missing_dest = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Bad Save As",
                "folder_path": "/downloads/movies",
                "template_id": tpl_reusable,
                "output_mode_override": "save_as",
            },
        )
        assert missing_dest.status_code == 422

        # Guardrail #3: Self-loop via per-rule save_as override rejected (400)
        self_loop = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Self Loop Override",
                "folder_path": "/downloads/movies",
                "template_id": tpl_reusable,
                "output_mode_override": "save_as",
                "destination_folder_override": "/downloads/movies",
                "delete_original_override": False,
            },
        )
        assert self_loop.status_code == 400
        assert "loop" in self_loop.json()["detail"].lower()

        # Reuse ONE template across two watched folders with different destination overrides!
        r_movies = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Movies Auto",
                "folder_path": "/downloads/movies",
                "template_id": tpl_reusable,
                "min_settle_sec": 0,
                "output_mode_override": "save_as",
                "destination_folder_override": "/movies",
                "delete_original_override": True,
            },
        )
        assert r_movies.status_code == 201, r_movies.text
        m_body = r_movies.json()
        assert m_body["output_mode_override"] == "save_as"
        assert m_body["destination_folder_override"] == "/movies"
        assert m_body["delete_original_override"] is True
        assert m_body["effective_output_mode"] == "save_as"
        assert m_body["effective_destination_folder"] == "/movies"
        assert m_body["effective_delete_original"] is True

        # Multi-rule cycle via override: /movies -> /downloads/movies MUST fail (400)
        multi_cycle = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Cyclic Movies",
                "folder_path": "/movies",
                "template_id": tpl_reusable,
                "output_mode_override": "save_as",
                "destination_folder_override": "/downloads/movies",
            },
        )
        assert multi_cycle.status_code == 400
        assert "loop" in multi_cycle.json()["detail"].lower()

        # Rule 2 reuses SAME template -> /tv (keep original)
        r_tv = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "TV Auto",
                "folder_path": "/downloads/tv",
                "template_id": tpl_reusable,
                "min_settle_sec": 0,
                "output_mode_override": "save_as",
                "destination_folder_override": "/tv",
                "delete_original_override": False,
            },
        )
        assert r_tv.status_code == 201
        assert r_tv.json()["effective_destination_folder"] == "/tv"
        assert r_tv.json()["effective_delete_original"] is False

        # Dry-Run uses the effective destination (/movies/Film.mkv)
        _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/movies/Film.mkv",
            folder="/downloads/movies",
            filename="Film.mkv",
        )
        dry = await api_client.post(f"/api/inbox-rules/{m_body['id']}/dry-run")
        assert dry.status_code == 200
        items = dry.json()["preview"]["items"]
        assert len(items) == 1
        assert items[0]["output_rel_path"] == "movies/Film.mkv"

        # Rule 3: Template defaults to save_as /archive, overridden to Replace in place -> no re-trigger loop!
        tpl_save_as = await _create_template_via_api(
            api_client,
            name="Archive Move",
            output_mode="save_as",
            destination_folder="/archive",
            delete_original=True,
        )
        r_inplace = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Replace Override",
                "folder_path": "/downloads/inplace",
                "template_id": tpl_save_as,
                "min_settle_sec": 0,
                "output_mode_override": "replace",
            },
        )
        assert r_inplace.status_code == 201
        in_body = r_inplace.json()
        assert in_body["effective_output_mode"] == "replace"
        assert in_body["effective_destination_folder"] is None
        assert in_body["effective_delete_original"] is False

        fid = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/inplace/Episode.mkv",
            folder="/downloads/inplace",
            filename="Episode.mkv",
        )
        inbox_service = api_app.state.inbox_service
        row = api_app.state.media_repo.get_by_id(fid)
        assert await inbox_service.evaluate_file_for_inbox(row) == AppConstants.INBOX_OUTCOME_QUEUED

        # Simulate JobWorker committing inplace output & stamping output_of_rule before watcher sees new mtime
        disk_file = test_settings.storage_dir / "downloads" / "inplace" / "Episode.mkv"
        disk_file.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x01" * 2048)
        new_st = disk_file.stat()
        await inbox_service.record_rule_output_fingerprint(
            "downloads/inplace/Episode.mkv", job_id="job-inplace-1"
        )
        # Re-seed refreshed DB row with updated disk mtime/size (as LibraryWatcher does)
        _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/inplace/Episode.mkv",
            folder="/downloads/inplace",
            filename="Episode.mkv",
            size_bytes=new_st.st_size,
            mtime=new_st.st_mtime,
            container_title="",
        )
        refreshed_row = api_app.state.media_repo.get_by_filepath("downloads/inplace/Episode.mkv")
        # Watcher evaluation MUST NOT re-trigger!
        assert await inbox_service.evaluate_file_for_inbox(refreshed_row) is None

    async def test_destination_conflict_logs_failed_job_in_jobs_history_and_delete_reupload_retriggers(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        tid = await _create_template_via_api(
            api_client,
            name="ToAAC",
            output_mode="save_as",
            destination_folder="/out",
            delete_original=False,
        )
        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "TOAACRule",
                "folder_path": "/downloads/IN",
                "template_id": tid,
                "min_settle_sec": 0,
                "collision_policy": "skip",
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["id"]

        # Pre-existing output file at destination causes conflict
        out_file = test_settings.storage_dir / "out" / "BigBuckBunny.mkv"
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(b"already converted output")

        fid = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/IN/BigBuckBunny.mkv",
            folder="/downloads/IN",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=1650000000.0,
        )
        inbox_service = api_app.state.inbox_service
        row = api_app.state.media_repo.get_by_id(fid)
        assert await inbox_service.evaluate_file_for_inbox(row) == AppConstants.INBOX_OUTCOME_CONFLICT

        # Conflict MUST appear as a failed job in GET /api/jobs history so user sees it immediately!
        jobs_resp = await api_client.get("/api/jobs")
        assert jobs_resp.status_code == 200
        history = jobs_resp.json()["history"]
        assert len(history) == 1
        failed_job = history[0]
        assert failed_job["status"] == "failed"
        assert failed_job["stage"] == "conflict"
        assert failed_job["created_by_name"] == "Auto: TOAACRule"
        assert failed_job["output_mode"] == "save_as"
        assert "BigBuckBunny.mkv" in (failed_job["error_message"] or "")
        assert "conflict" in (failed_job["error_message"] or "").lower()

        # Activity log links the same failed job_id
        runs = (await api_client.get(f"/api/inbox-rules/{rule_id}/runs")).json()["runs"]
        assert runs[0]["outcome"] == "conflict"
        assert runs[0]["job_id"] == failed_job["id"]

        # User clears the destination file, deletes source, and re-uploads SAME file with preserved mtime -> converts!
        out_file.unlink()
        api_app.state.media_repo.delete_by_filepaths(["downloads/IN/BigBuckBunny.mkv"])
        fid2 = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/IN/BigBuckBunny.mkv",
            folder="/downloads/IN",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=1650000000.0,
        )
        row2 = api_app.state.media_repo.get_by_id(fid2)
        assert await inbox_service.evaluate_file_for_inbox(row2) == AppConstants.INBOX_OUTCOME_QUEUED

    async def test_eng1_eng2_auto_rename_dry_run_and_concurrent_batch_run_now_deduplicate_outputs(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        tid = await _create_template_via_api(
            api_client,
            name="AutoRenameTpl",
            output_mode="save_as",
            destination_folder="/out",
            delete_original=False,
        )
        # Pre-existing file at destination /out/Film.mkv
        out_file = test_settings.storage_dir / "out" / "Film.mkv"
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(b"already-there")

        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "AutoRenameRule",
                "folder_path": "/downloads",
                "include_subfolders": True,
                "template_id": tid,
                "min_settle_sec": 0,
                "collision_policy": "auto_rename",
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["id"]

        # Two files with the SAME basename in different subfolders of /downloads
        _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/a/Film.mkv",
            folder="/downloads/a",
            filename="Film.mkv",
        )
        _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/b/Film.mkv",
            folder="/downloads/b",
            filename="Film.mkv",
        )

        # Eng #1: Dry-Run MUST resolve auto_rename collisions -> enqueue_count == 2, collision_count == 0
        dry = await api_client.post(f"/api/inbox-rules/{rule_id}/dry-run")
        assert dry.status_code == 200
        preview = dry.json()["preview"]
        assert preview["enqueue_count"] == 2
        assert preview["collision_count"] == 0
        dry_outputs = sorted(item["output_rel_path"] for item in preview["items"])
        assert dry_outputs == ["out/Film (2).mkv", "out/Film (3).mkv"]
        assert all(item["collision_error"] is None for item in preview["items"])

        # Eng #2: Run Now MUST reserve outputs across the batch -> 2 distinct queued output paths
        run = await api_client.post(f"/api/inbox-rules/{rule_id}/run-now", json={})
        assert run.status_code == 202
        assert run.json()["enqueued_count"] == 2
        assert run.json()["conflict_count"] == 0

        queued_jobs = api_app.state.job_repo.list_queued()
        assert len(queued_jobs) == 2
        queued_outputs = sorted(json.loads(j["config_json"])["output_path"] for j in queued_jobs)
        assert queued_outputs == ["out/Film (2).mkv", "out/Film (3).mkv"]

        # A third concurrent watcher arrival while jobs 1 & 2 are still queued picks (4).mkv!
        fid3 = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/c/Film.mkv",
            folder="/downloads/c",
            filename="Film.mkv",
        )
        row3 = api_app.state.media_repo.get_by_id(fid3)
        assert await api_app.state.inbox_service.evaluate_file_for_inbox(row3) == AppConstants.INBOX_OUTCOME_QUEUED
        queued_jobs_after = api_app.state.job_repo.list_queued()
        all_outputs = sorted(json.loads(j["config_json"])["output_path"] for j in queued_jobs_after)
        assert all_outputs == ["out/Film (2).mkv", "out/Film (3).mkv", "out/Film (4).mkv"]

    async def test_eng3_lockin1_acyclic_multi_rule_pipeline_cascades_while_manual_jobs_are_stamped(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        # Stage 1: /downloads -> /staging
        tid_stage1 = await _create_template_via_api(
            api_client,
            name="Stage1",
            output_mode="save_as",
            destination_folder="/staging",
            delete_original=False,
        )
        # Stage 2: /staging -> /movies
        tid_stage2 = await _create_template_via_api(
            api_client,
            name="Stage2",
            output_mode="save_as",
            destination_folder="/movies",
            delete_original=False,
        )
        r1 = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Stage1Rule",
                "folder_path": "/downloads",
                "template_id": tid_stage1,
                "min_settle_sec": 0,
            },
        )
        assert r1.status_code == 201
        r2 = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Stage2Rule",
                "folder_path": "/staging",
                "template_id": tid_stage2,
                "min_settle_sec": 0,
            },
        )
        assert r2.status_code == 201

        inbox_service = api_app.state.inbox_service

        # 1. File arrives in /downloads -> Stage 1 queues Job 1
        fid_dl = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/Clip.mkv",
            folder="/downloads",
            filename="Clip.mkv",
        )
        row_dl = api_app.state.media_repo.get_by_id(fid_dl)
        assert await inbox_service.evaluate_file_for_inbox(row_dl) == AppConstants.INBOX_OUTCOME_QUEUED
        stage1_job_id = api_app.state.job_repo.list_queued()[0]["id"]

        # 2. Job 1 finishes and writes staging/Clip.mkv -> record_rule_output_fingerprint(job_id=stage1_job_id)
        staging_disk = test_settings.storage_dir / "staging" / "Clip.mkv"
        staging_disk.parent.mkdir(parents=True, exist_ok=True)
        staging_disk.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 120)
        st = staging_disk.stat()
        await inbox_service.record_rule_output_fingerprint("staging/Clip.mkv", job_id=stage1_job_id)

        # 3. Stage 2 MUST pick up staging/Clip.mkv (NOT stamped as output_of_rule for Stage 2!)
        fid_stg = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="staging/Clip.mkv",
            folder="/staging",
            filename="Clip.mkv",
            size_bytes=st.st_size,
            mtime=st.st_mtime,
        )
        row_stg = api_app.state.media_repo.get_by_id(fid_stg)
        assert await inbox_service.evaluate_file_for_inbox(row_stg) == AppConstants.INBOX_OUTCOME_QUEUED

        # 4. Contrast: a MANUAL (non-automation) job writing staging/Manual.mkv MUST stamp Stage 2
        manual_disk = test_settings.storage_dir / "staging" / "Manual.mkv"
        manual_disk.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 120)
        mst = manual_disk.stat()
        await inbox_service.record_rule_output_fingerprint("staging/Manual.mkv", job_id="manual-job-999")
        fid_manual = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="staging/Manual.mkv",
            folder="/staging",
            filename="Manual.mkv",
            size_bytes=mst.st_size,
            mtime=mst.st_mtime,
        )
        row_manual = api_app.state.media_repo.get_by_id(fid_manual)
        assert await inbox_service.evaluate_file_for_inbox(row_manual) is None

    async def test_eng4_lockin2_disk_baseline_scan_protects_unindexed_media_and_skips_hidden_staging(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        # Place an UNINDEXED .mkv on disk and a hidden .mkvforge_split_* staging dir BEFORE rule creation
        dl_dir = test_settings.storage_dir / "downloads"
        staging_dir = dl_dir / ".mkvforge_split_tmp1"
        staging_dir.mkdir(parents=True, exist_ok=True)
        unindexed_file = dl_dir / "OldUnindexed.mkv"
        unindexed_file.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 200)
        unindexed_st = unindexed_file.stat()
        (staging_dir / "chunk.mkv").write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 200)

        tid = await _create_template_via_api(
            api_client,
            name="Clean",
            output_mode="save_as",
            destination_folder="/out",
        )
        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "DiskBaselineRule",
                "folder_path": "/downloads",
                "include_subfolders": True,
                "template_id": tid,
                "min_settle_sec": 0,
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["id"]

        # Verify disk baseline recorded OldUnindexed.mkv and skipped .mkvforge_split_tmp1/chunk.mkv
        runs = api_app.state.inbox_repo.list_runs(rule_id, include_internal=True)
        baselined_paths = {r["filepath"] for r in runs if r["outcome"] == AppConstants.INBOX_OUTCOME_BASELINE}
        assert "downloads/OldUnindexed.mkv" in baselined_paths
        assert "downloads/.mkvforge_split_tmp1/chunk.mkv" not in baselined_paths

        # When scanner later indexes OldUnindexed.mkv with its real disk stat, automation MUST NOT enqueue it!
        fid = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/OldUnindexed.mkv",
            folder="/downloads",
            filename="OldUnindexed.mkv",
            size_bytes=unindexed_st.st_size,
            mtime=unindexed_st.st_mtime,
        )
        row = api_app.state.media_repo.get_by_id(fid)
        assert await api_app.state.inbox_service.evaluate_file_for_inbox(row) is None

    async def test_eng5_folder_exists_flag_and_folder_rename_rewrites_rule_paths(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        # Create watched folder on disk
        watched = test_settings.storage_dir / "downloads" / "IN"
        watched.mkdir(parents=True, exist_ok=True)
        out_dir = test_settings.storage_dir / "out"
        out_dir.mkdir(parents=True, exist_ok=True)

        tid = await _create_template_via_api(
            api_client,
            name="Clean",
            output_mode="save_as",
            destination_folder="/out",
        )
        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "WatchIN",
                "folder_path": "/downloads/IN",
                "template_id": tid,
                "min_settle_sec": 0,
            },
        )
        assert created.status_code == 201
        assert created.json()["folder_exists"] is True
        rule_id = created.json()["id"]

        # Rename /downloads/IN -> /downloads/Incoming via FileOpsService -> rule path auto-rewritten!
        api_app.state.file_ops.rename_folder("/downloads/IN", "Incoming")
        listed = await api_client.get("/api/inbox-rules")
        assert listed.status_code == 200
        rules = listed.json()["rules"]
        rule = next(r for r in rules if r["id"] == rule_id)
        assert rule["folder_path"] == "/downloads/Incoming"
        assert rule["folder_exists"] is True

        # Move /downloads/Incoming -> /archive/Incoming -> rule path auto-rewritten again!
        (test_settings.storage_dir / "archive").mkdir(parents=True, exist_ok=True)
        api_app.state.file_ops.move_folder("/downloads/Incoming", "/archive")
        listed_moved = await api_client.get("/api/inbox-rules")
        rule_moved = next(r for r in listed_moved.json()["rules"] if r["id"] == rule_id)
        assert rule_moved["folder_path"] == "/archive/Incoming"
        assert rule_moved["folder_exists"] is True

        # Remove the watched folder on disk -> folder_exists flips to False!
        (test_settings.storage_dir / "archive" / "Incoming").rmdir()
        listed_missing = await api_client.get("/api/inbox-rules")
        rule_missing = next(r for r in listed_missing.json()["rules"] if r["id"] == rule_id)
        assert rule_missing["folder_exists"] is False

    async def test_ux5_lockin3_conflict_recovery_run_now_reprocesses_after_destination_cleared(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
    ) -> None:
        tid = await _create_template_via_api(
            api_client,
            name="ToAAC",
            output_mode="save_as",
            destination_folder="/out",
            delete_original=False,
        )
        created = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "ConflictRecoverRule",
                "folder_path": "/downloads/IN",
                "template_id": tid,
                "min_settle_sec": 0,
                "collision_policy": "skip",
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["id"]

        # Destination already has BigBuckBunny.mkv -> watcher records `conflict`
        out_file = test_settings.storage_dir / "out" / "BigBuckBunny.mkv"
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(b"old-output")

        fid = _seed_media_file(
            api_app,
            test_settings.storage_dir,
            rel_filepath="downloads/IN/BigBuckBunny.mkv",
            folder="/downloads/IN",
            filename="BigBuckBunny.mkv",
            size_bytes=4096,
            mtime=1650000000.0,
        )
        row = api_app.state.media_repo.get_by_id(fid)
        assert await api_app.state.inbox_service.evaluate_file_for_inbox(row) == AppConstants.INBOX_OUTCOME_CONFLICT

        # GET /api/inbox-rules surfaces last_run_filename & last_run_outcome == "conflict"
        rules_before = (await api_client.get("/api/inbox-rules")).json()["rules"]
        r_before = next(r for r in rules_before if r["id"] == rule_id)
        assert r_before["last_run_filename"] == "BigBuckBunny.mkv"
        assert r_before["last_run_outcome"] == AppConstants.INBOX_OUTCOME_CONFLICT
        assert r_before["stats"]["conflict"] == 1

        # User deletes ONLY the conflicting destination file (leaves source untouched!) and clicks 1-click Run Now
        out_file.unlink()
        run_resp = await api_client.post(f"/api/inbox-rules/{rule_id}/run-now", json={})
        assert run_resp.status_code == 202
        assert run_resp.json()["enqueued_count"] == 1
        assert run_resp.json()["conflict_count"] == 0

        # GET /api/inbox-rules now shows last_run_outcome == "queued"
        rules_after = (await api_client.get("/api/inbox-rules")).json()["rules"]
        r_after = next(r for r in rules_after if r["id"] == rule_id)
        assert r_after["last_run_filename"] == "BigBuckBunny.mkv"
        assert r_after["last_run_outcome"] == AppConstants.INBOX_OUTCOME_QUEUED

    async def test_real_job_worker_two_stage_pipeline_cascades_despite_watcher_echo_suppression(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        import asyncio
        from app.models.schemas import JobConfig
        from app.services import job_worker as jw_mod
        from app.services.mkv_runner import PipelineExecutionResult

        # Replicate the exact 2-stage pipeline:
        # Rule 1 (To-Staging): /downloads/IN -> /downloads/Staging (Deletes original, Settle 15s)
        # Rule 2 (FromStaging): /downloads/Staging -> /downloads/OUT (Deletes original, Settle 15s)
        tid_stage1 = await _create_template_via_api(
            api_client,
            name="AAC-EAC3",
            output_mode="save_as",
            destination_folder="/downloads/Staging",
            delete_original=True,
        )
        tid_stage2 = await _create_template_via_api(
            api_client,
            name="AACToOpus",
            output_mode="save_as",
            destination_folder="/downloads/OUT",
            delete_original=True,
        )
        r1_resp = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "To-Staging",
                "folder_path": "/downloads/IN",
                "template_id": tid_stage1,
                "min_settle_sec": 15,
            },
        )
        assert r1_resp.status_code == 201
        r2_resp = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "FromStaging",
                "folder_path": "/downloads/Staging",
                "template_id": tid_stage2,
                "min_settle_sec": 15,
            },
        )
        assert r2_resp.status_code == 201

        watcher_echo_suppressed: list[str] = []

        async def _fake_pipeline(source_path: Path, config: JobConfig, **kwargs: Any) -> PipelineExecutionResult:
            out_rel = str(config.output_path or "").strip().lstrip("/")
            assert out_rel
            out_abs = test_settings.storage_dir / out_rel
            out_abs.parent.mkdir(parents=True, exist_ok=True)
            out_abs.write_bytes(b"\x1a\x45\xdf\xa3" + b"\x00" * 1024)
            st = out_abs.stat()

            # Verify Watcher WOULD suppress this exact output path as an active-job echo!
            any_running, owned = await api_app.state.library_watcher._is_owned_by_running_job(out_rel)
            if any_running and owned:
                watcher_echo_suppressed.append(out_rel)

            # Simulate finalize_remux_output indexing output & deleting original
            out_folder = f"/{Path(out_rel).parent.as_posix()}"
            _seed_media_file(
                api_app,
                test_settings.storage_dir,
                rel_filepath=out_rel,
                folder=out_folder,
                filename=out_abs.name,
                size_bytes=st.st_size,
                mtime=st.st_mtime,
                container_title="Needs Cleanup",
            )
            if config.delete_original and source_path.exists():
                src_rel = source_path.relative_to(test_settings.storage_dir).as_posix()
                source_path.unlink(missing_ok=True)
                api_app.state.media_repo.delete_by_filepaths([src_rel])

            return PipelineExecutionResult(
                output_path=out_abs,
                output_rel_filepath=out_rel,
                mkvmerge_exit_code=0,
                warnings=[],
                replaced_mp4_deleted=False,
            )

        monkeypatch.setattr(jw_mod, "execute_two_stage_pipeline", _fake_pipeline)

        # Start real JobWorker loop (processing jobs sequentially)
        api_app.state.job_worker.start()
        try:
            fid = _seed_media_file(
                api_app,
                test_settings.storage_dir,
                rel_filepath="downloads/IN/BigBuckBunny.mkv",
                folder="/downloads/IN",
                filename="BigBuckBunny.mkv",
                container_title="Needs Cleanup",
            )
            row = api_app.state.media_repo.get_by_id(fid)
            assert (
                await api_app.state.inbox_service.evaluate_file_for_inbox(
                    row, skip_settle_wait=True
                )
                == AppConstants.INBOX_OUTCOME_QUEUED
            )

            # Wait up to 3s for BOTH Stage 1 (To-Staging) AND Stage 2 (FromStaging) to finish!
            # (Stage 2 has min_settle_sec=15, proving internal cascade uses skip_settle_wait=True!)
            deadline = asyncio.get_running_loop().time() + 3.0
            while asyncio.get_running_loop().time() < deadline:
                history = api_app.state.job_repo.list_history()
                if len(history) >= 2:
                    break
                await asyncio.sleep(0.05)

            history = api_app.state.job_repo.list_history()
            assert len(history) == 2
            by_creator = {h["created_by_name"]: h for h in history}
            assert "Auto: To-Staging" in by_creator
            assert "Auto: FromStaging" in by_creator
            assert by_creator["Auto: To-Staging"]["status"] == "completed"
            assert by_creator["Auto: To-Staging"]["output_filepath"] == "downloads/Staging/BigBuckBunny.mkv"
            assert by_creator["Auto: FromStaging"]["status"] == "completed"
            assert by_creator["Auto: FromStaging"]["output_filepath"] == "downloads/OUT/BigBuckBunny.mkv"

            # Confirmed watcher echo suppression WAS active during both stages
            assert "downloads/Staging/BigBuckBunny.mkv" in watcher_echo_suppressed

            # Both rules show queued == 1 in GET /api/inbox-rules
            rules_now = {r["name"]: r for r in (await api_client.get("/api/inbox-rules")).json()["rules"]}
            assert rules_now["To-Staging"]["stats"]["queued"] == 1
            assert rules_now["FromStaging"]["stats"]["queued"] == 1

            # Contrast check: a MANUAL job saving into /downloads/Staging MUST NOT cascade into FromStaging!
            manual_src_id = _seed_media_file(
                api_app,
                test_settings.storage_dir,
                rel_filepath="movies/ManualClip.mkv",
                folder="/movies",
                filename="ManualClip.mkv",
            )
            manual_cfg = JobConfig(
                output_mode="save_as",
                output_path="downloads/Staging/ManualClip.mkv",
                delete_original=False,
            )
            await api_app.state.job_worker.enqueue_job(
                filepath="movies/ManualClip.mkv",
                config=manual_cfg,
                created_by_name="Admin",
            )
            deadline2 = asyncio.get_running_loop().time() + 2.0
            while asyncio.get_running_loop().time() < deadline2:
                if len(api_app.state.job_repo.list_history()) >= 3:
                    break
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.15)

            # Still only 3 jobs total (Stage 1, Stage 2, Manual) -> FromStaging did NOT pick up ManualClip.mkv!
            assert len(api_app.state.job_repo.list_history()) == 3
            assert len(api_app.state.job_repo.list_queued()) == 0
        finally:
            await api_app.state.inbox_service.shutdown()
            await api_app.state.job_worker.shutdown()
