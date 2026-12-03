"""Integration tests for GET /api/system/metrics (Host Total vs. MKV Forge telemetry)."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.config import AppConstants, Settings
from app.logging_config import is_quiet_access_path


class TestSystemMetricsApi:
    """Verify /api/system/metrics schema, auth enforcement, busy state, and quiet logging."""

    async def test_get_system_metrics_returns_valid_clamped_snapshot(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
    ) -> None:
        resp = await api_client.get("/api/system/metrics")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] in ("idle", "busy")
        assert body["platform"] in ("linux", "darwin", "other")
        assert body["cpu_cores"] >= 1.0
        assert 0.0 <= body["app_cpu_percent"] <= body["host_cpu_percent"] <= 100.0
        assert 0.0 <= body["app_ram_percent"] <= body["host_ram_percent"] <= 100.0
        assert body["active_jobs_count"] == 0
        assert body["queued_jobs_count"] == 0
        assert isinstance(body["engines"], list)
        assert body["sampled_at"]
        assert is_quiet_access_path("/api/system/metrics") is True

    async def test_active_job_flips_status_to_busy_and_missing_scratch_dir_is_safe(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
        test_settings: Settings,
        tmp_path: Path,
    ) -> None:
        # Point scratch_dir to a non-existent nested path (Guardrail #3)
        api_app.state.system_metrics_service._settings = replace(
            test_settings,
            scratch_dir=tmp_path / "missing_parent" / "scratch_sub",
        )
        # Seed one running job in SQLite
        api_app.state.job_repo.create_job(
            job_id="metrics-active-job-1",
            filepath="movies/demo.mkv",
            config_json="{}",
        )
        claimed = api_app.state.job_repo.claim_next_queued_job()
        assert claimed is not None

        # Bypass 1.0s cache so test observes immediate state transition
        api_app.state.system_metrics_service._cached_snapshot = None
        resp = await api_client.get("/api/system/metrics")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == AppConstants.SYSTEM_METRICS_STATUS_BUSY
        assert body["active_jobs_count"] == 1
        assert body["scratch"] is not None
        assert body["scratch"]["total_bytes"] > 0

    async def test_system_metrics_requires_authentication_in_local_auth_mode(
        self,
        api_client: httpx.AsyncClient,
        api_app: Any,
    ) -> None:
        # Enable local auth mode via real HTTP setup endpoint
        setup_resp = await api_client.post(
            "/api/auth/setup",
            json={
                "mode": AppConstants.AUTH_MODE_LOCAL,
                "username": "admin",
                "display_name": "Admin",
                "password": "StrongPassword123!",
            },
        )
        assert setup_resp.status_code == 200
        # Authenticated session succeeds
        auth_ok = await api_client.get("/api/system/metrics")
        assert auth_ok.status_code == 200

        # Clearing session cookies -> 401 Unauthorized
        api_client.cookies.clear()
        unauth = await api_client.get("/api/system/metrics")
        assert unauth.status_code == 401
