"""System & Engine Telemetry API endpoint (Host Total vs. MKV Forge)."""

from __future__ import annotations

from fastapi import APIRouter, Request

from app.models.schemas import SystemMetricsResponse
from app.services.system_metrics_service import SystemMetricsService

router = APIRouter(prefix="/api", tags=["system"])


@router.get("/system/metrics", response_model=SystemMetricsResponse)
async def get_system_metrics(request: Request) -> SystemMetricsResponse:
    """Return live Host Total vs. MKV Forge CPU, RAM, active engines, and scratch headroom."""
    metrics_service: SystemMetricsService = request.app.state.system_metrics_service
    return await metrics_service.get_snapshot()
