"""Single-responsibility audit history logger for instant file & folder operations."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any

from fastapi import Request

from app.config import AppConstants
from app.db.repositories import JobRepository

logger = logging.getLogger(__name__)

_OP_TO_STAGE: dict[str, str] = {
    AppConstants.JOB_OP_DELETE: AppConstants.JOB_STAGE_DELETED,
    AppConstants.JOB_OP_MOVE: AppConstants.JOB_STAGE_MOVED,
    AppConstants.JOB_OP_RENAME: AppConstants.JOB_STAGE_RENAMED,
}


def extract_request_actor(request: Request) -> tuple[int | None, str]:
    """Extract `(user_id, display_name)` from `request.state.current_user`."""
    current_user = getattr(request.state, "current_user", None)
    user_id = (
        int(current_user.id)
        if current_user is not None and not getattr(current_user, "is_anonymous", True)
        else None
    )
    display_name = (
        str(current_user.display_name)
        if current_user is not None and getattr(current_user, "display_name", "")
        else AppConstants.AUTH_ANONYMOUS_DISPLAY_NAME
    )
    return user_id, display_name


async def record_file_op_history(
    request: Request,
    *,
    operation: str,
    filepath: str,
    output_filepath: str | None = None,
    destination_folder: str | None = None,
    new_name: str | None = None,
    is_folder: bool = False,
    affected_files: int = 0,
    batch_id: str | None = None,
) -> dict[str, Any] | None:
    """Persist an instant completed file/folder operation into the Jobs history table.

    Never raises — audit persistence failures are logged as warnings so a completed
    disk mutation is never turned into a false HTTP 500 error.
    """
    job_repo: JobRepository | None = getattr(request.app.state, "job_repo", None)
    if job_repo is None:
        return None

    cleaned_path = (filepath or "").strip().lstrip("/")
    if not cleaned_path:
        return None

    stage = _OP_TO_STAGE.get(operation)
    if stage is None:
        return None

    payload: dict[str, Any] = {
        "operation": operation,
        "is_folder": bool(is_folder),
    }
    if destination_folder:
        payload["destination_folder"] = destination_folder
    if new_name:
        payload["new_name"] = new_name
    if is_folder and affected_files > 0:
        payload["affected_files"] = int(affected_files)

    user_id, display_name = extract_request_actor(request)
    cleaned_output = (
        output_filepath.strip().lstrip("/")
        if isinstance(output_filepath, str) and output_filepath.strip()
        else None
    )

    try:
        return await asyncio.to_thread(
            job_repo.record_completed_file_op,
            job_id=str(uuid.uuid4()),
            filepath=cleaned_path,
            output_filepath=cleaned_output,
            config_json=json.dumps(payload),
            stage=stage,
            created_by_user_id=user_id,
            created_by_name=display_name,
            batch_id=batch_id,
        )
    except Exception as exc:
        logger.warning(
            "Non-fatal error recording %s history for %s: %s",
            operation,
            cleaned_path,
            exc,
        )
        return None
