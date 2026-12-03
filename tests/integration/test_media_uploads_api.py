"""End-to-end integration tests for Resumable Library File & Folder Upload API."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx

from app.config import AppConstants
from app.models.schemas import BatchRuleSpec


class TestMediaUploadsApiEndToEnd:
    """Verify full HTTP upload lifecycle, indexing, automation trigger, resume, cancel, and auth."""

    async def test_multi_chunk_mkv_upload_indexes_and_triggers_automation(
        self,
        api_app: Any,
        api_client: httpx.AsyncClient,
    ) -> None:
        storage_dir: Path = api_app.state.settings.storage_dir
        inbox_dir = storage_dir / "inbox"
        dest_dir = storage_dir / "processed"
        inbox_dir.mkdir(parents=True, exist_ok=True)
        dest_dir.mkdir(parents=True, exist_ok=True)

        # Create a processing template + Watch-Folder Automation rule on /inbox
        tpl_resp = await api_client.post(
            "/api/templates",
            json={
                "name": "Upload Auto Clean",
                "description": "Test automation trigger after upload",
                "rule": BatchRuleSpec(
                    clear_container_title=True,
                    output_mode="save_as",
                    destination_folder="/processed",
                    delete_original=False,
                ).model_dump(),
            },
        )
        assert tpl_resp.status_code == 201, tpl_resp.text
        template_id = tpl_resp.json()["template_id"]

        rule_resp = await api_client.post(
            "/api/inbox-rules",
            json={
                "name": "Inbox Auto",
                "folder_path": "/inbox",
                "template_id": template_id,
                "enabled": True,
                "recursive": False,
                "debounce_sec": 0,
            },
        )
        assert rule_resp.status_code == 201, rule_resp.text

        # Spy on scanner.probe_single_file and inbox_service.schedule_file_evaluation
        api_app.state.scanner.probe_single_file = AsyncMock(
            return_value={"id": 1, "filepath": "inbox/Episode.01.mkv", "scan_status": "ready"}
        )
        scheduled_paths: list[str] = []
        orig_schedule = api_app.state.inbox_service.schedule_file_evaluation

        def _spy_schedule(file_record: Any, **kwargs: Any) -> Any:
            fp = file_record["filepath"] if isinstance(file_record, dict) else str(file_record)
            scheduled_paths.append(fp)
            return orig_schedule(file_record, **kwargs)

        api_app.state.inbox_service.schedule_file_evaluation = _spy_schedule

        # Upload a multi-chunk .mkv file into /inbox
        chunk1 = b"\x1a\x45\xdf\xa3" + b"A" * 4092
        chunk2 = b"B" * 4096
        full_bytes = chunk1 + chunk2

        init_resp = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/inbox",
                "filename": "Episode.01.mkv",
                "total_size": len(full_bytes),
                "file_mtime": 1700001111000,
                "conflict_policy": "auto_rename",
            },
        )
        assert init_resp.status_code == AppConstants.HTTP_CREATED, init_resp.text
        init_data = init_resp.json()
        sid = init_data["session_id"]
        assert init_data["resumed"] is False
        assert init_data["bytes_received"] == 0

        # Out-of-order offset returns 409 with expected_offset
        bad_offset = await api_client.put(
            f"/api/uploads/media/{sid}/chunk",
            params={"offset": 999},
            content=chunk1,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert bad_offset.status_code == AppConstants.HTTP_CONFLICT
        assert bad_offset.json()["expected_offset"] == 0

        # Chunk 1 at offset 0
        c1 = await api_client.put(
            f"/api/uploads/media/{sid}/chunk",
            params={"offset": 0},
            content=chunk1,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert c1.status_code == AppConstants.HTTP_OK, c1.text
        assert c1.json()["bytes_received"] == len(chunk1)

        # GET /pending reports this active session with is_active=True
        pending = await api_client.get("/api/uploads/media/pending")
        assert pending.status_code == AppConstants.HTTP_OK
        matched_pending = [s for s in pending.json()["sessions"] if s["session_id"] == sid]
        assert len(matched_pending) == 1
        assert matched_pending[0]["is_active"] is True

        # Simulate browser/app reload: re-init with same fingerprint resumes at len(chunk1)!
        reinit = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/inbox",
                "filename": "Episode.01.mkv",
                "total_size": len(full_bytes),
                "file_mtime": 1700001111000,
                "conflict_policy": "auto_rename",
            },
        )
        assert reinit.status_code == AppConstants.HTTP_CREATED
        assert reinit.json()["resumed"] is True
        assert reinit.json()["session_id"] == sid
        assert reinit.json()["bytes_received"] == len(chunk1)

        # Chunk 2 at offset len(chunk1)
        c2 = await api_client.put(
            f"/api/uploads/media/{sid}/chunk",
            params={"offset": len(chunk1)},
            content=chunk2,
            headers={"Content-Type": "application/octet-stream"},
        )
        assert c2.status_code == AppConstants.HTTP_OK
        assert c2.json()["bytes_received"] == len(full_bytes)

        # Complete upload
        comp = await api_client.post(f"/api/uploads/media/{sid}/complete")
        assert comp.status_code == AppConstants.HTTP_CREATED, comp.text
        comp_data = comp.json()
        assert comp_data["filepath"] == "inbox/Episode.01.mkv"
        assert comp_data["is_media"] is True
        assert comp_data["size_bytes"] == len(full_bytes)

        # Verify byte-exact file on disk and zero leftover .upload.tmp
        final_disk = inbox_dir / "Episode.01.mkv"
        assert final_disk.read_bytes() == full_bytes
        assert list(inbox_dir.glob("*.mkvforge.upload.tmp")) == []

        # Verify instant media_files row exists and background probe + automation triggered
        row = api_app.state.media_repo.get_by_filepath("inbox/Episode.01.mkv")
        assert row is not None
        for _ in range(30):
            if "inbox/Episode.01.mkv" in scheduled_paths:
                break
            await asyncio.sleep(0.02)
        api_app.state.scanner.probe_single_file.assert_awaited()
        assert "inbox/Episode.01.mkv" in scheduled_paths

    async def test_arbitrary_file_types_nested_folders_and_cancel_cleanup(
        self,
        api_app: Any,
        api_client: httpx.AsyncClient,
    ) -> None:
        storage_dir: Path = api_app.state.settings.storage_dir

        # 1. Nested non-media subtitle file (.srt)
        srt_bytes = b"1\n00:00:01,000 --> 00:00:02,000\nHello world\n"
        init_srt = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/shows/Season 1/Subs",
                "filename": "ep01.en.srt",
                "total_size": len(srt_bytes),
                "file_mtime": 1700002222000,
            },
        )
        assert init_srt.status_code == AppConstants.HTTP_CREATED
        sid_srt = init_srt.json()["session_id"]

        put_srt = await api_client.put(
            f"/api/uploads/media/{sid_srt}/chunk",
            params={"offset": 0},
            content=srt_bytes,
        )
        assert put_srt.status_code == AppConstants.HTTP_OK

        comp_srt = await api_client.post(f"/api/uploads/media/{sid_srt}/complete")
        assert comp_srt.status_code == AppConstants.HTTP_CREATED
        assert comp_srt.json()["is_media"] is False
        assert (storage_dir / "shows/Season 1/Subs/ep01.en.srt").read_bytes() == srt_bytes

        # 2. Zero-byte .nfo file
        init_zero = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/shows/Season 1",
                "filename": "tvshow.nfo",
                "total_size": 0,
                "file_mtime": 1700002222001,
            },
        )
        assert init_zero.status_code == AppConstants.HTTP_CREATED
        comp_zero = await api_client.post(
            f"/api/uploads/media/{init_zero.json()['session_id']}/complete"
        )
        assert comp_zero.status_code == AppConstants.HTTP_CREATED
        assert (storage_dir / "shows/Season 1/tvshow.nfo").read_bytes() == b""

        # 3. Cancel mid-upload immediately unlinks .mkvforge.upload.tmp from disk
        init_cancel = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/shows",
                "filename": "cancelled.bin",
                "total_size": 1000,
                "file_mtime": 1700002222002,
            },
        )
        sid_cancel = init_cancel.json()["session_id"]
        await api_client.put(
            f"/api/uploads/media/{sid_cancel}/chunk",
            params={"offset": 0},
            content=b"X" * 200,
        )
        assert len(list((storage_dir / "shows").glob("*.mkvforge.upload.tmp"))) == 1

        del_resp = await api_client.delete(f"/api/uploads/media/{sid_cancel}")
        assert del_resp.status_code == AppConstants.HTTP_OK
        assert del_resp.json()["deleted"] is True
        assert list((storage_dir / "shows").glob("*.mkvforge.upload.tmp")) == []

        # Deleting again returns 404
        del_again = await api_client.delete(f"/api/uploads/media/{sid_cancel}")
        assert del_again.status_code == AppConstants.HTTP_NOT_FOUND

    async def test_local_auth_enforces_401_and_cross_user_isolation(
        self,
        api_app: Any,
        api_client: httpx.AsyncClient,
    ) -> None:
        # Configure local auth with admin user "alice"
        setup_resp = await api_client.post(
            "/api/auth/setup",
            json={
                "mode": "local",
                "username": "alice",
                "display_name": "Alice",
                "password": "alice-strong-password-123",
            },
        )
        assert setup_resp.status_code in (200, 201), setup_resp.text

        # Create second user "bob" while logged in as alice
        create_bob = await api_client.post(
            "/api/auth/users",
            json={
                "username": "bob",
                "display_name": "Bob",
                "password": "bob-strong-password-123",
                "role": "user",
            },
        )
        assert create_bob.status_code in (200, 201), create_bob.text

        # Alice starts an upload session
        alice_init = await api_client.post(
            "/api/uploads/media/init",
            json={
                "folder_path": "/movies",
                "filename": "alice_clip.mkv",
                "total_size": 512,
                "file_mtime": 1700003333000,
            },
        )
        assert alice_init.status_code == AppConstants.HTTP_CREATED, alice_init.text
        alice_sid = alice_init.json()["session_id"]

        # Unauthenticated client MUST receive 401
        transport = httpx.ASGITransport(app=api_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as anon:
            unauth = await anon.get("/api/uploads/media/pending")
            assert unauth.status_code == AppConstants.HTTP_UNAUTHORIZED

            # Sign in as Bob -> Bob cannot inspect or cancel Alice's session (403)
            bob_login = await anon.post(
                "/api/auth/login",
                json={"username": "bob", "password": "bob-strong-password-123"},
            )
            assert bob_login.status_code == AppConstants.HTTP_OK

            bob_pending = await anon.get("/api/uploads/media/pending")
            assert bob_pending.status_code == AppConstants.HTTP_OK
            assert bob_pending.json()["sessions"] == []

            bob_status = await anon.get(f"/api/uploads/media/{alice_sid}")
            assert bob_status.status_code == AppConstants.HTTP_FORBIDDEN

            bob_cancel = await anon.delete(f"/api/uploads/media/{alice_sid}")
            assert bob_cancel.status_code == AppConstants.HTTP_FORBIDDEN

    async def test_pure_asgi_middleware_no_base_http_and_streaming_content_length_eof(
        self,
        api_app: Any,
    ) -> None:
        from starlette.middleware.base import BaseHTTPMiddleware

        # Guardrail: NO BaseHTTPMiddleware wrappers that can deadlock request.stream()!
        middleware_classes = [m.cls for m in api_app.user_middleware]
        assert BaseHTTPMiddleware not in middleware_classes

        # Simulate Uvicorn multi-packet POST streaming cleanly through pure ASGI middleware
        init_res = await api_app.state.media_upload_service.init_upload(
            folder_path="/",
            filename="stream_eof.mkv",
            total_size=4 * 1024 * 1024,
            file_mtime=1700004444000,
        )
        sid = init_res.session_id
        chunk_len = 2 * 1024 * 1024
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": f"/api/uploads/media/{sid}/chunk",
            "raw_path": f"/api/uploads/media/{sid}/chunk".encode(),
            "query_string": b"offset=0",
            "headers": [
                (b"host", b"testserver"),
                (b"content-type", b"application/octet-stream"),
                (b"content-length", str(chunk_len).encode()),
            ],
            "client": ("127.0.0.1", 55555),
            "server": ("127.0.0.1", 7788),
        }
        block = b"Z" * (64 * 1024)
        sent_blocks = 0

        async def receive() -> dict[str, Any]:
            nonlocal sent_blocks
            if sent_blocks < 32:
                sent_blocks += 1
                return {"type": "http.request", "body": block, "more_body": sent_blocks < 32}
            await asyncio.sleep(30)
            return {"type": "http.disconnect"}

        responses: list[dict[str, Any]] = []

        async def send(msg: dict[str, Any]) -> None:
            responses.append(msg)

        await asyncio.wait_for(api_app(scope, receive, send), timeout=5.0)
        assert responses[0]["status"] == AppConstants.HTTP_OK

    async def test_upload_settings_crud_and_validation(
        self,
        api_client: httpx.AsyncClient,
    ) -> None:
        # Defaults match approved spec
        get0 = await api_client.get("/api/settings")
        assert get0.status_code == AppConstants.HTTP_OK
        s0 = get0.json()
        assert s0["upload_max_concurrent"] == 6
        assert s0["upload_chunk_size_mb"] == 16
        assert s0["upload_conflict_policy"] == "auto_rename"
        assert s0["upload_auto_open_drawer"] is True
        assert s0["upload_keep_screen_awake"] is True

        # Valid PATCH persists all 5 upload settings
        patch_ok = await api_client.patch(
            "/api/settings",
            json={
                "upload_max_concurrent": 8,
                "upload_chunk_size_mb": 32,
                "upload_conflict_policy": "skip",
                "upload_auto_open_drawer": False,
                "upload_keep_screen_awake": False,
            },
        )
        assert patch_ok.status_code == AppConstants.HTTP_OK, patch_ok.text
        s1 = patch_ok.json()
        assert s1["upload_max_concurrent"] == 8
        assert s1["upload_chunk_size_mb"] == 32
        assert s1["upload_conflict_policy"] == "skip"
        assert s1["upload_auto_open_drawer"] is False
        assert s1["upload_keep_screen_awake"] is False

        # Invalid concurrency (3, 5, 9) and invalid chunk size (64) rejected with 422
        for bad_payload in (
            {"upload_max_concurrent": 3},
            {"upload_max_concurrent": 5},
            {"upload_max_concurrent": 9},
            {"upload_chunk_size_mb": 64},
            {"upload_conflict_policy": "delete_all"},
        ):
            bad = await api_client.patch("/api/settings", json=bad_payload)
            assert bad.status_code == 422, f"Expected 422 for {bad_payload}, got {bad.status_code}"
