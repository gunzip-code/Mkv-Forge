"""REST API endpoints for Watch-Folder Auto-Processing (Inbox Rules)."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request

from app.config import AppConstants
from app.db.repositories import (
    InboxRuleRepository,
    MediaFileRepository,
    TemplateRepository,
)
from app.models.schemas import (
    BatchRuleSpec,
    InboxRuleDryRunResponse,
    InboxRuleListResponse,
    InboxRuleResponse,
    InboxRuleRunItem,
    InboxRuleRunNowRequest,
    InboxRuleRunNowResponse,
    InboxRuleRunsResponse,
    InboxRuleStats,
    InboxRuleToggleRequest,
    InboxRuleUpsertRequest,
)
from app.services.inbox_service import (
    InboxRuleService,
    InboxRuleValidationError,
    resolve_effective_rule_spec,
    validate_rule_graph_acyclic,
)
from app.services.watcher import LibraryWatcher
from app.utils.paths import PathSafetyError, safe_resolve_path

router = APIRouter(prefix="/api/inbox-rules", tags=["inbox-rules"])


def _row_to_inbox_rule_response(
    row: dict[str, Any],
    stats: dict[str, int],
) -> InboxRuleResponse:
    raw_rule = str(row.get("template_rule_json") or "{}")
    try:
        spec = BatchRuleSpec.model_validate(json.loads(raw_rule))
    except Exception:
        spec = BatchRuleSpec()
    effective_spec = resolve_effective_rule_spec(spec, row)
    raw_mode_override = row.get("output_mode_override")
    raw_del_override = row.get("delete_original_override")
    return InboxRuleResponse(
        id=int(row["id"]),
        name=str(row["name"]),
        folder_path=str(row["folder_path"]),
        include_subfolders=bool(row.get("include_subfolders")),
        template_id=int(row["template_id"]),
        template_name=str(row.get("template_name") or ""),
        template_output_mode=spec.output_mode,
        template_destination_folder=spec.destination_folder,
        template_delete_original=bool(spec.delete_original),
        output_mode_override=raw_mode_override if raw_mode_override else None,
        destination_folder_override=row.get("destination_folder_override"),
        delete_original_override=(
            None if raw_del_override is None else bool(raw_del_override)
        ),
        effective_output_mode=effective_spec.output_mode,
        effective_destination_folder=effective_spec.destination_folder,
        effective_delete_original=bool(effective_spec.delete_original),
        enabled=bool(row.get("enabled")),
        min_settle_sec=int(row.get("min_settle_sec") or 0),
        min_file_size_mb=int(row.get("min_file_size_mb") or 0),
        include_extensions=list(row.get("include_extensions") or AppConstants.INBOX_DEFAULT_EXTENSIONS),
        exclude_globs=list(row.get("exclude_globs") or AppConstants.INBOX_DEFAULT_EXCLUDE_GLOBS),
        collision_policy=str(row.get("collision_policy") or AppConstants.INBOX_COLLISION_SKIP),  # type: ignore[arg-type]
        last_triggered_at=row.get("last_triggered_at"),
        created_at=str(row.get("created_at") or ""),
        updated_at=str(row.get("updated_at") or ""),
        stats=InboxRuleStats(**stats),
    )


def _validate_folder_inside_storage_sync(folder_path: str, storage_dir: Path) -> None:
    rel = folder_path.lstrip("/")
    resolved = safe_resolve_path(rel, storage_dir, allow_root=False)
    if resolved.exists() and not resolved.is_dir():
        raise PathSafetyError(f"Path {folder_path!r} exists but is not a directory")


def _validate_optional_dest_folder_sync(dest_folder: str | None, storage_dir: Path) -> None:
    if not dest_folder:
        return
    rel = dest_folder.lstrip("/")
    resolved = safe_resolve_path(rel, storage_dir, allow_root=True)
    if resolved.exists() and not resolved.is_dir():
        raise PathSafetyError(f"Destination path {dest_folder!r} exists but is not a directory")


@router.get("", response_model=InboxRuleListResponse)
async def list_inbox_rules(request: Request) -> InboxRuleListResponse:
    """Return all configured Inbox Rules with aggregate stats and watcher status."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    watcher: LibraryWatcher | None = getattr(request.app.state, "library_watcher", None)
    watch_mode = request.app.state.settings.watch_mode

    rows = await asyncio.to_thread(inbox_repo.list_rules)
    items: list[InboxRuleResponse] = []
    for row in rows:
        stats = await asyncio.to_thread(inbox_repo.get_rule_stats, int(row["id"]))
        items.append(_row_to_inbox_rule_response(row, stats))

    return InboxRuleListResponse(
        rules=items,
        watch_mode=watch_mode,  # type: ignore[arg-type]
        watcher_active=bool(watcher and watcher.is_active),
    )


@router.post(
    "",
    response_model=InboxRuleResponse,
    status_code=AppConstants.HTTP_CREATED,
)
async def create_inbox_rule(
    request: Request,
    payload: InboxRuleUpsertRequest,
) -> InboxRuleResponse:
    """Create a new Inbox Rule, enforcing non-root folder, uniqueness, cycle checks, and baseline snapshot."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    template_repo: TemplateRepository = request.app.state.template_repo
    media_repo: MediaFileRepository = request.app.state.media_repo
    storage_dir: Path = request.app.state.settings.storage_dir

    try:
        await asyncio.to_thread(
            _validate_folder_inside_storage_sync, payload.folder_path, storage_dir
        )
        await asyncio.to_thread(
            _validate_optional_dest_folder_sync,
            payload.destination_folder_override,
            storage_dir,
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    existing_rules = await asyncio.to_thread(inbox_repo.list_rules)
    if len(existing_rules) >= AppConstants.INBOX_MAX_RULES:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=f"Maximum of {AppConstants.INBOX_MAX_RULES} automation rules reached.",
        )

    # Guardrail #5: Reject duplicate rule for the same source folder
    existing_for_folder = await asyncio.to_thread(
        inbox_repo.get_by_folder, payload.folder_path
    )
    if existing_for_folder is not None:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=(
                f"An automation rule ({existing_for_folder['name']!r}) already exists for "
                f"folder {payload.folder_path}."
            ),
        )

    tpl_row = await asyncio.to_thread(template_repo.get_by_id, payload.template_id)
    if tpl_row is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Batch template {payload.template_id} not found.",
        )

    try:
        tpl_spec = BatchRuleSpec.model_validate(json.loads(str(tpl_row["rule_json"])))
    except Exception as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=f"Attached template has invalid rule configuration: {exc}",
        ) from exc

    # Guardrail #3 & #4: Validate single-rule self-loops & multi-rule cycles (using effective destination)
    try:
        validate_rule_graph_acyclic(
            all_rules=existing_rules,
            candidate_rule={
                "folder_path": payload.folder_path,
                "include_subfolders": payload.include_subfolders,
                "template_id": payload.template_id,
                "output_mode_override": payload.output_mode_override,
                "destination_folder_override": payload.destination_folder_override,
                "delete_original_override": payload.delete_original_override,
            },
            candidate_rule_spec=tpl_spec,
        )
    except (InboxRuleValidationError, ValueError) as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    try:
        created = await asyncio.to_thread(
            inbox_repo.create_rule,
            name=payload.name,
            folder_path=payload.folder_path,
            include_subfolders=payload.include_subfolders,
            template_id=payload.template_id,
            enabled=payload.enabled,
            min_settle_sec=payload.min_settle_sec,
            min_file_size_mb=payload.min_file_size_mb,
            include_extensions=payload.include_extensions,
            exclude_globs=payload.exclude_globs,
            collision_policy=payload.collision_policy,
            output_mode_override=payload.output_mode_override,
            destination_folder_override=payload.destination_folder_override,
            delete_original_override=payload.delete_original_override,
        )
    except sqlite3.IntegrityError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"An automation rule already exists for folder {payload.folder_path}.",
        ) from exc

    # Safe default: baseline currently indexed files so existing media isn't mass-queued
    existing_media = await asyncio.to_thread(
        media_repo.list_by_folder_scope,
        payload.folder_path,
        include_subfolders=payload.include_subfolders,
    )
    if existing_media:
        await asyncio.to_thread(
            inbox_repo.record_baseline_files,
            int(created["id"]),
            existing_media,
            str(created.get("template_updated_at") or ""),
        )

    stats = await asyncio.to_thread(inbox_repo.get_rule_stats, int(created["id"]))
    return _row_to_inbox_rule_response(created, stats)


@router.put("/{rule_id}", response_model=InboxRuleResponse)
async def update_inbox_rule(
    request: Request,
    rule_id: int,
    payload: InboxRuleUpsertRequest,
) -> InboxRuleResponse:
    """Update an existing Inbox Rule, re-validating folder uniqueness and multi-rule cycles."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    template_repo: TemplateRepository = request.app.state.template_repo
    media_repo: MediaFileRepository = request.app.state.media_repo
    storage_dir: Path = request.app.state.settings.storage_dir

    current = await asyncio.to_thread(inbox_repo.get_by_id, rule_id)
    if current is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Automation rule {rule_id} not found.",
        )

    try:
        await asyncio.to_thread(
            _validate_folder_inside_storage_sync, payload.folder_path, storage_dir
        )
        await asyncio.to_thread(
            _validate_optional_dest_folder_sync,
            payload.destination_folder_override,
            storage_dir,
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    # Guardrail #5: Reject moving onto another rule's source folder
    conflict_folder = await asyncio.to_thread(
        inbox_repo.get_by_folder, payload.folder_path
    )
    if conflict_folder is not None and int(conflict_folder["id"]) != rule_id:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=(
                f"An automation rule ({conflict_folder['name']!r}) already exists for "
                f"folder {payload.folder_path}."
            ),
        )

    tpl_row = await asyncio.to_thread(template_repo.get_by_id, payload.template_id)
    if tpl_row is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Batch template {payload.template_id} not found.",
        )

    try:
        tpl_spec = BatchRuleSpec.model_validate(json.loads(str(tpl_row["rule_json"])))
    except Exception as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=f"Attached template has invalid rule configuration: {exc}",
        ) from exc

    all_rules = await asyncio.to_thread(inbox_repo.list_rules)
    try:
        validate_rule_graph_acyclic(
            all_rules=all_rules,
            candidate_rule={
                "id": rule_id,
                "folder_path": payload.folder_path,
                "include_subfolders": payload.include_subfolders,
                "template_id": payload.template_id,
                "output_mode_override": payload.output_mode_override,
                "destination_folder_override": payload.destination_folder_override,
                "delete_original_override": payload.delete_original_override,
            },
            candidate_rule_spec=tpl_spec,
        )
    except (InboxRuleValidationError, ValueError) as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    try:
        updated = await asyncio.to_thread(
            inbox_repo.update_rule,
            rule_id,
            name=payload.name,
            folder_path=payload.folder_path,
            include_subfolders=payload.include_subfolders,
            template_id=payload.template_id,
            enabled=payload.enabled,
            min_settle_sec=payload.min_settle_sec,
            min_file_size_mb=payload.min_file_size_mb,
            include_extensions=payload.include_extensions,
            exclude_globs=payload.exclude_globs,
            collision_policy=payload.collision_policy,
            output_mode_override=payload.output_mode_override,
            destination_folder_override=payload.destination_folder_override,
            delete_original_override=payload.delete_original_override,
        )
    except sqlite3.IntegrityError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"An automation rule already exists for folder {payload.folder_path}.",
        ) from exc

    assert updated is not None
    # If the user changed folder_path or widened include_subfolders, baseline newly covered existing files
    if (
        str(current["folder_path"]) != payload.folder_path
        or (not current["include_subfolders"] and payload.include_subfolders)
    ):
        existing_media = await asyncio.to_thread(
            media_repo.list_by_folder_scope,
            payload.folder_path,
            include_subfolders=payload.include_subfolders,
        )
        unseen = [
            row
            for row in existing_media
            if not await asyncio.to_thread(
                inbox_repo.has_recorded_fingerprint,
                rule_id=rule_id,
                filepath=str(row["filepath"]),
                size_bytes=int(row.get("size_bytes") or 0),
                mtime=float(row.get("mtime") or 0.0),
                template_updated_at=str(updated.get("template_updated_at") or ""),
            )
        ]
        if unseen:
            await asyncio.to_thread(
                inbox_repo.record_baseline_files,
                rule_id,
                unseen,
                str(updated.get("template_updated_at") or ""),
            )

    stats = await asyncio.to_thread(inbox_repo.get_rule_stats, rule_id)
    return _row_to_inbox_rule_response(updated, stats)


@router.patch("/{rule_id}/toggle", response_model=InboxRuleResponse)
async def toggle_inbox_rule(
    request: Request,
    rule_id: int,
    payload: InboxRuleToggleRequest,
) -> InboxRuleResponse:
    """Pause or resume an Inbox Rule."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    updated = await asyncio.to_thread(inbox_repo.toggle_enabled, rule_id, payload.enabled)
    if updated is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Automation rule {rule_id} not found.",
        )
    stats = await asyncio.to_thread(inbox_repo.get_rule_stats, rule_id)
    return _row_to_inbox_rule_response(updated, stats)


@router.delete("/{rule_id}")
async def delete_inbox_rule(
    request: Request,
    rule_id: int,
) -> dict[str, Any]:
    """Delete an Inbox Rule and its run history."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    deleted = await asyncio.to_thread(inbox_repo.delete_rule, rule_id)
    if not deleted:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Automation rule {rule_id} not found.",
        )
    return {"deleted": True, "rule_id": rule_id}


@router.post("/{rule_id}/dry-run", response_model=InboxRuleDryRunResponse)
async def dry_run_inbox_rule(
    request: Request,
    rule_id: int,
) -> InboxRuleDryRunResponse:
    """Preview what `rule_id` would process, skip, or flag as conflict on existing files."""
    inbox_service: InboxRuleService = request.app.state.inbox_service
    try:
        return await inbox_service.dry_run_rule(rule_id)
    except KeyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND, detail=str(exc)
        ) from exc


@router.post(
    "/{rule_id}/run-now",
    response_model=InboxRuleRunNowResponse,
    status_code=AppConstants.HTTP_ACCEPTED,
)
async def run_inbox_rule_now(
    request: Request,
    rule_id: int,
    payload: InboxRuleRunNowRequest | None = None,
) -> InboxRuleRunNowResponse:
    """Explicitly run `rule_id` against existing files currently in its watched folder."""
    inbox_service: InboxRuleService = request.app.state.inbox_service
    excluded = payload.excluded_file_ids if payload is not None else []
    try:
        return await inbox_service.run_rule_now(rule_id, excluded_file_ids=excluded)
    except KeyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND, detail=str(exc)
        ) from exc


@router.get("/{rule_id}/runs", response_model=InboxRuleRunsResponse)
async def list_inbox_rule_runs(
    request: Request,
    rule_id: int,
    limit: int = Query(
        default=AppConstants.INBOX_RUNS_DEFAULT_PAGE_LIMIT,
        ge=1,
        le=AppConstants.INBOX_RUN_HISTORY_LIMIT,
    ),
) -> InboxRuleRunsResponse:
    """Return recent activity log entries for `rule_id`."""
    inbox_repo: InboxRuleRepository = request.app.state.inbox_repo
    rule = await asyncio.to_thread(inbox_repo.get_by_id, rule_id)
    if rule is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Automation rule {rule_id} not found.",
        )
    rows = await asyncio.to_thread(inbox_repo.list_runs, rule_id, limit=limit)
    items = [
        InboxRuleRunItem(
            id=int(r["id"]),
            rule_id=int(r["rule_id"]),
            filepath=str(r["filepath"]),
            filename=str(r["filename"]),
            size_bytes=int(r.get("size_bytes") or 0),
            outcome=str(r["outcome"]),
            reason=r.get("reason"),
            job_id=r.get("job_id"),
            created_at=str(r.get("created_at") or ""),
        )
        for r in rows
    ]
    return InboxRuleRunsResponse(rule_id=rule_id, runs=items)
