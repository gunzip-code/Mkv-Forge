"""API endpoints for lossless MKV Split / Trim and Join / Append preview & execution."""

from __future__ import annotations

import asyncio
import shlex
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from app.api.jobs import _row_to_job_item
from app.config import AppConstants
from app.db.repositories import JobRepository, MediaFileRepository
from app.models.schemas import (
    JobConfig,
    JoinEnqueueResponse,
    JoinJobConfig,
    JoinPreviewRequest,
    JoinPreviewResponse,
    SplitEnqueueResponse,
    SplitPreviewRequest,
    SplitPreviewResponse,
)
from app.services.file_op_audit import extract_request_actor
from app.services.job_worker import DuplicateJobError, JobWorker
from app.services.split_join_service import (
    analyze_join_compatibility,
    build_mkvmerge_join_command,
    build_mkvmerge_split_command,
    check_destination_disk_space,
    compute_split_all_expected_outputs,
    compute_split_planned_outputs,
    resolve_destination_folder,
)
from app.utils.paths import PathSafetyError, safe_resolve_path, to_relative_storage_path

router = APIRouter(prefix="/api/files", tags=["split-join"])


def _check_split_collisions_sync(
    dest_dir: Path,
    source_path: Path,
    planned_outputs: list[str],
    storage_root: Path,
) -> list[str]:
    collisions: list[str] = []
    resolved_src = source_path.resolve(strict=False)
    for name in planned_outputs:
        if name.startswith("…"):
            continue
        target = safe_resolve_path(dest_dir / name, storage_root)
        if target.exists() or target.resolve(strict=False) == resolved_src:
            collisions.append(name)
    return collisions


def _find_active_conflict_for_paths_sync(
    job_repo: JobRepository,
    rel_filepaths: list[str],
) -> tuple[str, str] | None:
    """Return `(job_id, conflicting_rel_filepath)` if any active/queued job touches `rel_filepaths`."""
    for raw in rel_filepaths:
        rel = raw.strip().lstrip("/")
        if not rel:
            continue
        existing = job_repo.get_active_job_for_filepath(rel)
        if existing is not None:
            return str(existing["id"]), rel
    return None


@router.post("/join/preview", response_model=JoinPreviewResponse)
async def preview_join_files(
    request: Request,
    payload: JoinPreviewRequest,
) -> JoinPreviewResponse:
    """Read-only compatibility preflight, destination check, and exact CLI command for Join."""
    media_repo: MediaFileRepository = request.app.state.media_repo
    storage_dir: Path = request.app.state.settings.storage_dir

    rows: list[dict] = []
    part_paths: list[Path] = []
    for fid in payload.file_ids:
        row = await asyncio.to_thread(media_repo.get_by_id, fid)
        if row is None:
            raise HTTPException(
                status_code=AppConstants.HTTP_NOT_FOUND,
                detail=f"Media file {fid} not found",
            )
        if str(row.get("scan_status") or "") == AppConstants.FILE_SCAN_STATUS_SCANNING:
            raise HTTPException(
                status_code=AppConstants.HTTP_CONFLICT,
                detail=f"File {row['filename']} is still being indexed; wait for scanning to finish.",
            )
        try:
            abs_p = await asyncio.to_thread(
                safe_resolve_path, str(row["filepath"]), storage_dir
            )
        except PathSafetyError as exc:
            raise HTTPException(
                status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
            ) from exc
        rows.append(row)
        part_paths.append(abs_p)

    try:
        dest_dir, dest_display = await asyncio.to_thread(
            resolve_destination_folder, payload.destination_folder, storage_dir
        )
        final_path = await asyncio.to_thread(
            safe_resolve_path, dest_dir / payload.output_filename.strip(), storage_dir
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    compat = await asyncio.to_thread(analyze_join_compatibility, rows)
    collision_exists = await asyncio.to_thread(final_path.exists)
    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, compat.total_size_bytes, storage_dir
    )
    argv = build_mkvmerge_join_command(
        part_paths,
        final_path,
        generate_boundary_chapters=payload.generate_boundary_chapters,
    )
    out_rel = to_relative_storage_path(final_path, storage_dir)
    return JoinPreviewResponse(
        status=compat.status,  # type: ignore[arg-type]
        can_join=compat.can_join and not collision_exists,
        parts=compat.parts,
        issues=compat.issues,
        destination_folder=dest_display,
        output_rel_filepath=out_rel,
        collision_exists=collision_exists,
        total_size_bytes=compat.total_size_bytes,
        total_duration_us=compat.total_duration_us,
        disk_space_ok=disk_ok,
        disk_space_warning=disk_warn,
        command=shlex.join(argv),
        argv=argv,
    )


@router.post(
    "/join",
    response_model=JoinEnqueueResponse,
    status_code=AppConstants.HTTP_ACCEPTED,
)
async def enqueue_join_files(
    request: Request,
    payload: JoinPreviewRequest,
) -> JSONResponse:
    """Validate strict compatibility, collisions, and locks across all parts, then enqueue a Join job."""
    media_repo: MediaFileRepository = request.app.state.media_repo
    job_repo: JobRepository = request.app.state.job_repo
    worker: JobWorker = request.app.state.job_worker
    storage_dir: Path = request.app.state.settings.storage_dir

    rows: list[dict] = []
    rel_parts: list[str] = []
    for fid in payload.file_ids:
        row = await asyncio.to_thread(media_repo.get_by_id, fid)
        if row is None:
            raise HTTPException(
                status_code=AppConstants.HTTP_NOT_FOUND,
                detail=f"Media file {fid} not found",
            )
        if str(row.get("scan_status") or "") == AppConstants.FILE_SCAN_STATUS_SCANNING:
            raise HTTPException(
                status_code=AppConstants.HTTP_CONFLICT,
                detail=f"File {row['filename']} is still being indexed; wait for scanning to finish.",
            )
        rel_fp = str(row["filepath"])
        try:
            abs_p = await asyncio.to_thread(safe_resolve_path, rel_fp, storage_dir)
        except PathSafetyError as exc:
            raise HTTPException(
                status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
            ) from exc
        if not await asyncio.to_thread(abs_p.is_file):
            raise HTTPException(
                status_code=AppConstants.HTTP_NOT_FOUND,
                detail=f"Source file missing on disk: {row['filename']}",
            )
        rows.append(row)
        rel_parts.append(rel_fp)

    compat = await asyncio.to_thread(analyze_join_compatibility, rows)
    if not compat.can_join:
        first_err = next((i.message for i in compat.issues if i.severity == "error"), "Files are incompatible for lossless join.")
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=first_err,
        )

    try:
        dest_dir, dest_display = await asyncio.to_thread(
            resolve_destination_folder, payload.destination_folder, storage_dir
        )
        final_path = await asyncio.to_thread(
            safe_resolve_path, dest_dir / payload.output_filename.strip(), storage_dir
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    if await asyncio.to_thread(final_path.exists):
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"Destination file already exists: {final_path.name}",
        )

    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, compat.total_size_bytes, storage_dir
    )
    if not disk_ok:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=disk_warn or "Insufficient free disk space on destination.",
        )

    conflict = await asyncio.to_thread(
        _find_active_conflict_for_paths_sync, job_repo, rel_parts
    )
    if conflict is not None:
        conflict_job_id, conflict_path = conflict
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"File {conflict_path} already has an active or queued job ({conflict_job_id}).",
        )

    join_cfg = JoinJobConfig(
        part_filepaths=rel_parts,
        destination_folder=dest_display,
        output_filename=payload.output_filename.strip(),
        generate_boundary_chapters=payload.generate_boundary_chapters,
        delete_originals=payload.delete_originals,
    )
    job_cfg = JobConfig(
        operation=AppConstants.JOB_OP_JOIN,  # type: ignore[arg-type]
        join_config=join_cfg,
    )
    actor_id, actor_name = extract_request_actor(request)
    try:
        job_row = await worker.enqueue_job(
            filepath=rel_parts[0],
            config=job_cfg,
            created_by_user_id=actor_id,
            created_by_name=actor_name,
        )
    except DuplicateJobError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT, detail=str(exc)
        ) from exc

    out_rel = to_relative_storage_path(final_path, storage_dir)
    resp = JoinEnqueueResponse(
        job=_row_to_job_item(job_row),
        output_rel_filepath=out_rel,
        part_count=len(rel_parts),
    )
    return JSONResponse(
        status_code=AppConstants.HTTP_ACCEPTED,
        content=resp.model_dump(mode="json"),
    )


@router.post("/{file_id}/split/preview", response_model=SplitPreviewResponse)
async def preview_split_file(
    request: Request,
    file_id: int,
    payload: SplitPreviewRequest,
) -> SplitPreviewResponse:
    """Read-only planned outputs, collision check, disk check, and exact CLI command for Split."""
    media_repo: MediaFileRepository = request.app.state.media_repo
    storage_dir: Path = request.app.state.settings.storage_dir

    row = await asyncio.to_thread(media_repo.get_by_id, file_id)
    if row is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Media file {file_id} not found",
        )

    try:
        source_path = await asyncio.to_thread(
            safe_resolve_path, str(row["filepath"]), storage_dir
        )
        dest_dir, dest_display = await asyncio.to_thread(
            resolve_destination_folder, payload.split_config.destination_folder, storage_dir
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    source_size = int(row.get("size_bytes") or 0)
    all_expected_outputs, _ = compute_split_all_expected_outputs(
        payload.split_config,
        source_size_bytes=source_size,
    )
    planned_outputs, est_count = compute_split_planned_outputs(
        payload.split_config,
        source_size_bytes=source_size,
    )
    collisions = await asyncio.to_thread(
        _check_split_collisions_sync,
        dest_dir,
        source_path,
        all_expected_outputs,
        storage_dir,
    )
    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, source_size, storage_dir
    )

    if payload.split_config.mode == AppConstants.SPLIT_MODE_SIZE:
        base = str(payload.split_config.base_filename or source_path.stem).strip()
        preview_pattern = dest_dir / f"{base} - Part %02d{AppConstants.EXT_MKV}"
    elif len(planned_outputs) == 1:
        preview_pattern = dest_dir / planned_outputs[0]
    else:
        preview_pattern = dest_dir / f"{source_path.stem} - Part %03d{AppConstants.EXT_MKV}"

    argv = build_mkvmerge_split_command(
        source_path,
        preview_pattern,
        payload.split_config,
    )
    return SplitPreviewResponse(
        mode=payload.split_config.mode,
        destination_folder=dest_display,
        planned_outputs=planned_outputs,
        estimated_parts_count=est_count,
        collisions=collisions,
        disk_space_ok=disk_ok,
        disk_space_warning=disk_warn,
        command=shlex.join(argv),
        argv=argv,
    )


@router.post(
    "/{file_id}/split",
    response_model=SplitEnqueueResponse,
    status_code=AppConstants.HTTP_ACCEPTED,
)
async def enqueue_split_file(
    request: Request,
    file_id: int,
    payload: SplitPreviewRequest,
) -> JSONResponse:
    """Validate destination, collisions, disk space, and active locks, then enqueue a Split job."""
    media_repo: MediaFileRepository = request.app.state.media_repo
    job_repo: JobRepository = request.app.state.job_repo
    worker: JobWorker = request.app.state.job_worker
    storage_dir: Path = request.app.state.settings.storage_dir

    row = await asyncio.to_thread(media_repo.get_by_id, file_id)
    if row is None:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Media file {file_id} not found",
        )
    if str(row.get("scan_status") or "") == AppConstants.FILE_SCAN_STATUS_SCANNING:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"File {row['filename']} is still being indexed; wait for scanning to finish.",
        )
    rel_fp = str(row["filepath"])
    try:
        source_path = await asyncio.to_thread(safe_resolve_path, rel_fp, storage_dir)
        dest_dir, _ = await asyncio.to_thread(
            resolve_destination_folder, payload.split_config.destination_folder, storage_dir
        )
    except PathSafetyError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST, detail=str(exc)
        ) from exc

    if not await asyncio.to_thread(source_path.is_file):
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Source file missing on disk: {row['filename']}",
        )

    source_size = int(row.get("size_bytes") or 0)
    all_expected_outputs, _ = compute_split_all_expected_outputs(
        payload.split_config,
        source_size_bytes=source_size,
    )
    planned_outputs, _ = compute_split_planned_outputs(
        payload.split_config,
        source_size_bytes=source_size,
    )
    collisions = await asyncio.to_thread(
        _check_split_collisions_sync,
        dest_dir,
        source_path,
        all_expected_outputs,
        storage_dir,
    )
    if collisions:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"Destination file already exists or collides with source: {', '.join(collisions[:3])}",
        )

    disk_ok, disk_warn = await asyncio.to_thread(
        check_destination_disk_space, dest_dir, source_size, storage_dir
    )
    if not disk_ok:
        raise HTTPException(
            status_code=AppConstants.HTTP_BAD_REQUEST,
            detail=disk_warn or "Insufficient free disk space on destination.",
        )

    conflict = await asyncio.to_thread(
        _find_active_conflict_for_paths_sync, job_repo, [rel_fp]
    )
    if conflict is not None:
        conflict_job_id, _ = conflict
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT,
            detail=f"File {rel_fp} already has an active or queued job ({conflict_job_id}).",
        )

    job_cfg = JobConfig(
        operation=AppConstants.JOB_OP_SPLIT,  # type: ignore[arg-type]
        split_config=payload.split_config,
    )
    actor_id, actor_name = extract_request_actor(request)
    try:
        job_row = await worker.enqueue_job(
            filepath=rel_fp,
            config=job_cfg,
            created_by_user_id=actor_id,
            created_by_name=actor_name,
        )
    except DuplicateJobError as exc:
        raise HTTPException(
            status_code=AppConstants.HTTP_CONFLICT, detail=str(exc)
        ) from exc

    resp = SplitEnqueueResponse(
        job=_row_to_job_item(job_row),
        planned_outputs=planned_outputs,
    )
    return JSONResponse(
        status_code=AppConstants.HTTP_ACCEPTED,
        content=resp.model_dump(mode="json"),
    )
