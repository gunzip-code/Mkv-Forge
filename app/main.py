"""Thin FastAPI application entrypoint and static asset wiring."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.api.auth import router as auth_router
from app.api.batch import router as batch_router
from app.api.chapters import router as chapters_router
from app.api.dashboard import router as dashboard_router
from app.api.events import router as events_router
from app.api.file_ops import router as file_ops_router
from app.api.split_join import router as split_join_router
from app.api.files import router as files_router
from app.api.folders import router as folders_router
from app.api.health import router as health_router
from app.api.inbox import router as inbox_router
from app.api.jobs import router as jobs_router
from app.api.maintenance import router as maintenance_router
from app.api.media_uploads import router as media_uploads_router
from app.api.scan import router as scan_router
from app.api.settings import router as settings_router
from app.api.system_metrics import router as system_metrics_router
from app.api.tools import router as tools_router
from app.api.uploads import router as uploads_router
from app.config import AppConstants, Settings, load_settings
from app.db.connection import DatabaseManager
from app.db.repositories import (
    AppStateRepository,
    AuthRepository,
    InboxRuleRepository,
    JobRepository,
    MediaFileRepository,
    MediaUploadRepository,
    TemplateRepository,
)
from app.logging_config import configure_application_logging
from app.middleware.asgi import (
    LocalAuthASGIMiddleware,
    ObservabilityAndCacheASGIMiddleware,
)
from app.services.auth_service import AuthService
from app.services.file_ops_service import FileOpsService
from app.services.folder_sync import FolderReconcileCache
from app.services.inbox_service import InboxRuleService
from app.services.job_worker import JobWorker
from app.services.library_events import LibraryEventBroker
from app.services.maintenance_service import MaintenanceService
from app.services.media_upload_service import MediaUploadService
from app.services.probe_parser import parse_mkvmerge_json
from app.services.scanner import LibraryScanner
from app.services.sse_broker import JobSSEBroker
from app.services.system_metrics_service import SystemMetricsService
from app.services.upload_service import UploadService
from app.services.user_settings import UserSettingsService
from app.services.watcher import LibraryWatcher

logger = logging.getLogger(__name__)


def _configure_logging(log_level: str) -> None:
    """Configure root and Uvicorn loggers with local timezone formatting."""
    configure_application_logging(log_level)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Construct and wire a FastAPI instance for MKV Forge."""
    resolved_settings = settings if settings is not None else load_settings()
    _configure_logging(resolved_settings.log_level)
    db_manager = DatabaseManager(resolved_settings.db_path)
    state_repo = AppStateRepository(db_manager)
    auth_repo = AuthRepository(db_manager)
    auth_service = AuthService(state_repo=state_repo, auth_repo=auth_repo)
    media_repo = MediaFileRepository(db_manager)
    job_repo = JobRepository(db_manager)
    template_repo = TemplateRepository(db_manager)
    inbox_repo = InboxRuleRepository(db_manager)
    media_upload_repo = MediaUploadRepository(db_manager)
    folder_reconcile_cache = FolderReconcileCache()
    user_settings_service = UserSettingsService(
        state_repo=state_repo,
        auth_repo=auth_repo,
    )
    scanner = LibraryScanner(
        settings=resolved_settings,
        media_repo=media_repo,
        state_repo=state_repo,
        folder_cache=folder_reconcile_cache,
        user_settings_service=user_settings_service,
    )
    job_broker = JobSSEBroker()
    upload_service = UploadService(settings=resolved_settings)
    library_broker = LibraryEventBroker(
        on_change=folder_reconcile_cache.invalidate_for_filepath
    )
    job_worker = JobWorker(
        settings=resolved_settings,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        broker=job_broker,
        upload_service=upload_service,
        folder_cache=folder_reconcile_cache,
        library_broker=library_broker,
        user_settings_service=user_settings_service,
    )
    file_ops = FileOpsService(
        settings=resolved_settings,
        media_repo=media_repo,
        job_repo=job_repo,
        library_broker=library_broker,
        inbox_repo=inbox_repo,
    )
    inbox_service = InboxRuleService(
        settings=resolved_settings,
        inbox_repo=inbox_repo,
        template_repo=template_repo,
        media_repo=media_repo,
        job_repo=job_repo,
        job_worker=job_worker,
        user_settings_service=user_settings_service,
        scanner=scanner,
    )
    job_worker.set_inbox_service(inbox_service)
    library_watcher = LibraryWatcher(
        settings=resolved_settings,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        library_broker=library_broker,
        user_settings_service=user_settings_service,
        inbox_service=inbox_service,
    )
    media_upload_service = MediaUploadService(
        settings=resolved_settings,
        upload_repo=media_upload_repo,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        folder_cache=folder_reconcile_cache,
        library_broker=library_broker,
        inbox_service=inbox_service,
    )
    maintenance_service = MaintenanceService(
        settings=resolved_settings,
        db=db_manager,
        state_repo=state_repo,
        media_repo=media_repo,
        job_repo=job_repo,
        scanner=scanner,
        library_broker=library_broker,
        user_settings_service=user_settings_service,
        media_upload_repo=media_upload_repo,
        media_upload_service=media_upload_service,
    )
    system_metrics_service = SystemMetricsService(
        settings=resolved_settings,
        job_repo=job_repo,
        scanner=scanner,
        user_settings_service=user_settings_service,
    )

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        _configure_logging(resolved_settings.log_level)
        library_broker.bind_loop(asyncio.get_running_loop())
        db_manager.initialize()
        stored_dr_version = state_repo.get(
            AppConstants.STATE_DYNAMIC_RANGE_CLASSIFIER_VERSION
        )
        force_dr_backfill = (
            stored_dr_version != AppConstants.DYNAMIC_RANGE_CLASSIFIER_VERSION
        )
        backfilled = await asyncio.to_thread(
            media_repo.backfill_video_dynamic_range,
            lambda payload: parse_mkvmerge_json(payload).video_dynamic_range,
            force=force_dr_backfill,
        )
        if force_dr_backfill:
            state_repo.set(
                AppConstants.STATE_DYNAMIC_RANGE_CLASSIFIER_VERSION,
                AppConstants.DYNAMIC_RANGE_CLASSIFIER_VERSION,
            )
        if backfilled > 0:
            logger.info("Backfilled video_dynamic_range for %d cached media files", backfilled)
        await job_worker.recover_from_crash()
        await asyncio.to_thread(media_upload_service.cleanup_stale_uploads_sync)
        job_worker.start()
        library_watcher.start()
        inbox_service.start_reconciliation_loop()
        maintenance_service.start_scheduler()
        await system_metrics_service.warmup()
        logger.info(
            "Starting %s v%s (storage=%s, data=%s, db=%s, watch=%s)",
            AppConstants.APP_NAME,
            AppConstants.APP_VERSION,
            resolved_settings.storage_dir,
            resolved_settings.data_dir,
            resolved_settings.db_path,
            resolved_settings.watch_mode,
        )
        yield
        await maintenance_service.shutdown_scheduler()
        await media_upload_service.shutdown()
        await library_watcher.shutdown()
        await inbox_service.shutdown()
        library_broker.close()
        await job_worker.shutdown()
        await scanner.shutdown()
        logger.info("Shutting down %s", AppConstants.APP_NAME)

    application = FastAPI(
        title=AppConstants.APP_NAME,
        version=AppConstants.APP_VERSION,
        lifespan=lifespan,
    )
    application.state.settings = resolved_settings
    application.state.db = db_manager
    application.state.state_repo = state_repo
    application.state.auth_repo = auth_repo
    application.state.auth_service = auth_service
    application.state.media_repo = media_repo
    application.state.job_repo = job_repo
    application.state.template_repo = template_repo
    application.state.inbox_repo = inbox_repo
    application.state.inbox_service = inbox_service
    application.state.media_upload_repo = media_upload_repo
    application.state.media_upload_service = media_upload_service
    application.state.scanner = scanner
    application.state.job_broker = job_broker
    application.state.job_worker = job_worker
    application.state.library_broker = library_broker
    application.state.folder_reconcile_cache = folder_reconcile_cache
    application.state.file_ops = file_ops
    application.state.library_watcher = library_watcher
    application.state.user_settings_service = user_settings_service
    application.state.upload_service = upload_service
    application.state.maintenance_service = maintenance_service
    application.state.system_metrics_service = system_metrics_service

    application.include_router(health_router)
    application.include_router(auth_router)
    application.include_router(dashboard_router)
    application.include_router(system_metrics_router)
    application.include_router(events_router)
    application.include_router(settings_router)
    application.include_router(maintenance_router)
    application.include_router(media_uploads_router)
    application.include_router(uploads_router)
    application.include_router(file_ops_router)
    application.include_router(split_join_router)
    application.include_router(files_router)
    application.include_router(chapters_router)
    application.include_router(folders_router)
    application.include_router(scan_router)
    application.include_router(batch_router)
    application.include_router(inbox_router)
    application.include_router(jobs_router)
    application.include_router(tools_router)

    # Pure ASGI middlewares (outermost added last -> observability wraps local auth)
    application.add_middleware(
        LocalAuthASGIMiddleware,
        auth_service=auth_service,
    )
    application.add_middleware(
        ObservabilityAndCacheASGIMiddleware,
        job_broker=job_broker,
    )

    if resolved_settings.static_dir.is_dir():
        application.mount(
            AppConstants.STATIC_ROUTE_PREFIX,
            StaticFiles(directory=str(resolved_settings.static_dir)),
            name="static",
        )

    @application.get("/favicon.ico", include_in_schema=False, response_model=None)
    async def serve_favicon() -> FileResponse | JSONResponse:
        icon_path = resolved_settings.static_dir / AppConstants.APP_ICON_REL_PATH
        if not icon_path.is_file():
            return JSONResponse(
                status_code=AppConstants.HTTP_NOT_FOUND,
                content={"detail": "App icon not found"},
            )
        return FileResponse(icon_path, media_type=AppConstants.SVG_MEDIA_TYPE)

    @application.get("/", include_in_schema=False, response_model=None)
    async def serve_index() -> FileResponse | JSONResponse:
        index_path = resolved_settings.static_dir / AppConstants.INDEX_FILENAME
        if not index_path.is_file():
            return JSONResponse(
                status_code=AppConstants.HTTP_SERVICE_UNAVAILABLE,
                content={"detail": "Frontend assets not found"},
            )
        return FileResponse(index_path)

    return application


app = create_app()
