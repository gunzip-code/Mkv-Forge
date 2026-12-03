"""Resumable single & multi-file Library upload endpoints (`/api/uploads/media/*`)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from app.config import AppConstants
from app.models.schemas import (
    MediaUploadCompleteResponse,
    MediaUploadInitRequest,
    MediaUploadInitResponse,
    MediaUploadPendingListResponse,
    MediaUploadStatusResponse,
)
from app.services.media_upload_service import (
    MediaUploadError,
    MediaUploadService,
)

router = APIRouter(prefix="/api/uploads/media", tags=["media-uploads"])


def _extract_current_user_id(request: Request) -> int | None:
    user = getattr(request.state, "current_user", None)
    if user is None:
        return None
    uid = getattr(user, "id", None) if not isinstance(user, dict) else user.get("id")
    if uid is None or int(uid) <= 0:
        return None
    return int(uid)


def _error_response(exc: MediaUploadError) -> JSONResponse:
    body: dict[str, Any] = {"detail": str(exc)}
    if exc.extra:
        body.update(exc.extra)
    return JSONResponse(status_code=exc.status_code, content=body)


@router.get("/pending", response_model=MediaUploadPendingListResponse)
async def list_pending_media_uploads(
    request: Request,
) -> MediaUploadPendingListResponse:
    """Return interrupted/resumable upload sessions for the current user."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    sessions = await service.list_pending_uploads(user_id=user_id)
    return MediaUploadPendingListResponse(sessions=sessions)


@router.post(
    "/init",
    response_model=MediaUploadInitResponse,
    status_code=AppConstants.HTTP_CREATED,
)
async def init_media_upload(
    request: Request,
    payload: MediaUploadInitRequest,
) -> MediaUploadInitResponse | JSONResponse:
    """Initialize or resume a same-directory chunked upload session."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    try:
        return await service.init_upload(
            folder_path=payload.folder_path,
            filename=payload.filename,
            total_size=payload.total_size,
            file_mtime=payload.file_mtime,
            conflict_policy=payload.conflict_policy,
            created_by_user_id=user_id,
        )
    except MediaUploadError as exc:
        return _error_response(exc)


@router.get("/{session_id}", response_model=MediaUploadStatusResponse)
async def get_media_upload_status(
    request: Request,
    session_id: str,
) -> MediaUploadStatusResponse | JSONResponse:
    """Return exact server-committed offset for an active or interrupted upload."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    try:
        return await service.get_upload_status(session_id, user_id=user_id)
    except MediaUploadError as exc:
        return _error_response(exc)


@router.post("/{session_id}/chunk", response_model=MediaUploadStatusResponse)
@router.put("/{session_id}/chunk", response_model=MediaUploadStatusResponse)
async def upload_media_chunk(
    request: Request,
    session_id: str,
    offset: int = Query(..., ge=0),
) -> MediaUploadStatusResponse | JSONResponse:
    """Append one sequential raw binary chunk at `offset`."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    raw_len = request.headers.get("content-length")
    content_length: int | None = None
    if raw_len is not None and raw_len.strip():
        try:
            content_length = int(raw_len.strip())
        except ValueError:
            content_length = None

    try:
        return await service.append_chunk(
            session_id,
            offset=offset,
            chunks=request.stream(),
            content_length=content_length,
            user_id=user_id,
        )
    except MediaUploadError as exc:
        return _error_response(exc)


@router.post(
    "/{session_id}/complete",
    response_model=MediaUploadCompleteResponse,
    status_code=AppConstants.HTTP_CREATED,
)
async def complete_media_upload(
    request: Request,
    session_id: str,
) -> MediaUploadCompleteResponse | JSONResponse:
    """Atomically commit the uploaded file, index media in background, and trigger Automation."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    try:
        return await service.complete_upload(session_id, user_id=user_id)
    except MediaUploadError as exc:
        return _error_response(exc)


@router.delete("/{session_id}", response_model=None)
async def cancel_media_upload(
    request: Request,
    session_id: str,
) -> dict[str, object] | JSONResponse:
    """Abort an upload session and immediately unlink its temporary bytes."""
    service: MediaUploadService = request.app.state.media_upload_service
    user_id = _extract_current_user_id(request)
    try:
        deleted = await service.cancel_upload(session_id, user_id=user_id)
    except MediaUploadError as exc:
        return _error_response(exc)
    if not deleted:
        raise HTTPException(
            status_code=AppConstants.HTTP_NOT_FOUND,
            detail=f"Upload session not found: {session_id}",
        )
    return {"deleted": True, "session_id": session_id}
