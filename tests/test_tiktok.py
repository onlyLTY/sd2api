from __future__ import annotations

import asyncio
import errno
import time
import base64
import json
import sqlite3
from collections.abc import AsyncIterator
from io import BytesIO
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import AsyncMock, Mock
import wave

import httpx
import pytest
from curl_cffi.requests import AsyncSession as CurlAsyncSession
from fastapi import Request
from fastapi.testclient import TestClient
from PIL import Image

from sd2api.config import RuntimeConfig, Settings, load_runtime_config
from sd2api.feishu import FeishuClient, FeishuError, FeishuNotifier
from sd2api.browser_client import (
    BrowserTikTokClient,
    IMAGE_STUDIO_URL,
    _clear_stale_chromium_profile_locks,
)
from sd2api.browser_pool import (
    SUBACCOUNT_REFRESH_ERROR_PREFIX,
    BrowserPoolClient,
)
from sd2api.models import OpenAICreateVideoRequest, SeedanceCreateRequest, UpstreamTask
from sd2api.maintenance import TaskMaintenance
from sd2api.protocol import (
    ProtocolSession,
    ProtocolTikTokClient,
    UploadedMedia,
    _sign_gateway_request,
)
from sd2api.security import CredentialError, CredentialVault
from sd2api.store import TaskRecord, TaskStore
from sd2api.submissions import VideoSubmissionDispatcher
from sd2api.temp_mail import TempMailClient
from sd2api.tiktok import (
    SUBACCOUNT_INVALID_CODE,
    TikTokClient,
    TikTokUpstreamError,
    UPSTREAM_CAPACITY_CODE,
    UPSTREAM_CAPACITY_MESSAGE,
    UPSTREAM_UNAVAILABLE_CODE,
    UPSTREAM_UNAVAILABLE_MESSAGE,
    is_tiktok_authentication_error,
    is_tiktok_dispatch_ticket_expired,
    is_tiktok_resource_unavailable,
    is_tiktok_rpm_rate_limit,
    is_tiktok_subaccount_invalid,
    tiktok_capacity_rejection_details,
    tiktok_subaccount_invalid_error,
)
from sd2api.uploads import StagedMedia, UploadManager


def png_bytes() -> bytes:
    output = BytesIO()
    Image.new("RGB", (32, 24), (40, 100, 220)).save(output, format="PNG")
    return output.getvalue()


def wav_bytes() -> bytes:
    output = BytesIO()
    with wave.open(output, "wb") as audio:
        audio.setnchannels(1)
        audio.setsampwidth(2)
        audio.setframerate(16_000)
        audio.writeframes(b"\x00\x00" * 32_000)
    return output.getvalue()


@pytest.mark.asyncio
async def test_feishu_client_lists_contacts_and_sends_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(
        sd2api_feishu_app_id="cli_test",
        sd2api_feishu_app_secret="secret",
        sd2api_feishu_receive_id_type="open_id",
        sd2api_feishu_receive_id="ou_user",
    )
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("tenant_access_token/internal"):
            return httpx.Response(
                200,
                json={"code": 0, "tenant_access_token": "tenant-token", "expire": 7200},
            )
        if request.url.path.endswith("/contact/v3/scopes"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "user_ids": ["ou_direct"],
                        "department_ids": ["od_allowed"],
                    },
                },
            )
        if request.url.path.endswith("find_by_department"):
            assert request.url.params["department_id"] == "od_allowed"
            assert request.url.params["department_id_type"] == "open_department_id"
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {"items": [{"open_id": "ou_dept", "name": "Alice"}]},
                },
            )
        if request.url.path.endswith("/contact/v3/users/ou_direct"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {"user": {"open_id": "ou_direct", "name": "Bob"}},
                },
            )
        assert request.headers["Authorization"] == "Bearer tenant-token"
        body = json.loads(request.content)
        assert request.url.params["receive_id_type"] == "open_id"
        assert body["receive_id"] == "ou_user"
        assert json.loads(body["content"])["text"] == "Test message"
        return httpx.Response(
            200, json={"code": 0, "data": {"message_id": "om_message"}}
        )

    feishu = FeishuClient(configured, transport=httpx.MockTransport(handler))
    assert await feishu.list_targets("open_id") == [
        {"id": "ou_dept", "name": "Alice"},
        {"id": "ou_direct", "name": "Bob"},
    ]
    assert await feishu.send_text("Test message") == "om_message"
    assert sum(request.url.path.endswith("tenant_access_token/internal") for request in requests) == 1


@pytest.mark.asyncio
async def test_feishu_client_lists_chats_and_reports_business_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(
        sd2api_feishu_app_id="cli_test",
        sd2api_feishu_app_secret="secret",
        sd2api_feishu_receive_id="oc_chat",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("tenant_access_token/internal"):
            return httpx.Response(
                200, json={"code": 0, "tenant_access_token": "token", "expire": 7200}
            )
        if request.method == "GET":
            return httpx.Response(
                200,
                json={"code": 0, "data": {"items": [{"chat_id": "oc_chat", "name": "Ops"}]}},
            )
        return httpx.Response(200, json={"code": 230001, "msg": "Bot is not in the chat"})

    feishu = FeishuClient(configured, transport=httpx.MockTransport(handler))
    assert await feishu.list_targets("chat_id") == [{"id": "oc_chat", "name": "Ops"}]
    with pytest.raises(FeishuError, match="Bot is not in the chat"):
        await feishu.send_text("Test")


def test_feishu_client_preserves_business_error_from_http_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings()
    feishu = FeishuClient(configured)
    response = httpx.Response(
        403,
        json={"code": 40004, "msg": "no dept authority error"},
    )

    with pytest.raises(FeishuError, match=r"no dept authority error \(code=40004\)"):
        feishu._response_payload(response, "读取飞书通讯录失败")


@pytest.mark.asyncio
async def test_feishu_notifier_deduplicates_manual_action_until_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(
        sd2api_feishu_enabled=True,
        sd2api_feishu_notify_manual_action=True,
        sd2api_feishu_instance_name="Instance B",
        sd2api_feishu_novnc_url="http://example.test:16081/vnc.html",
    )

    class FakeFeishu:
        def __init__(self) -> None:
            self.messages: list[str] = []

        async def send_text(self, message: str) -> str:
            self.messages.append(message)
            return "om_test"

    fake = FakeFeishu()
    notifier = FeishuNotifier(configured, feishu_client=fake)  # type: ignore[arg-type]
    manual = [{
        "id": "account-1",
        "enabled": True,
        "username": "user@example.com",
        "login_state": "captcha_required",
        "login_error": "Complete CAPTCHA",
    }]
    await notifier.check_accounts(manual)
    await notifier.check_accounts(manual)
    assert len(fake.messages) == 1
    assert "Instance B" in fake.messages[0]
    assert "16081" in fake.messages[0]

    await notifier.check_accounts([{**manual[0], "login_state": "logged_in", "login_error": None}])
    await notifier.check_accounts(manual)
    assert len(fake.messages) == 2

    changed_incident = [{
        **manual[0],
        "login_state": "login_failed",
        "login_error": "TikTok session expired; re-login required",
    }]
    await notifier.check_accounts(changed_incident)
    assert len(fake.messages) == 3


@pytest.mark.parametrize(
    "error",
    [
        "TikTokUpstreamError: The persistent Chromium profile is no longer logged in",
        "TikTokUpstreamError: Profile signed out",
        "TikTok session expired; the account must log in again",
    ],
)
def test_feishu_notifier_recognizes_authentication_errors_in_any_account_state(
    error: str,
) -> None:
    assert FeishuNotifier(Settings())._needs_manual_action(
        {
            "login_state": "logged_in",
            "last_error": error,
        }
    )


def test_feishu_notifier_waits_for_automatic_relogin_before_alerting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    notifier = FeishuNotifier(Settings(sd2api_auto_login=True))
    account = {
        "login_state": "pending",
        "last_error": "TikTok session expired; re-login required",
        "auto_login": True,
        "credentials_configured": True,
    }

    assert not notifier._needs_manual_action(account)
    assert notifier._needs_manual_action({**account, "login_state": "login_failed"})
    assert notifier._needs_manual_action({**account, "login_state": "captcha_required"})


def test_feishu_notifier_does_not_treat_transient_keepalive_failure_as_manual() -> None:
    assert not FeishuNotifier(Settings())._needs_manual_action(
        {
            "login_state": "logged_in",
            "last_error": "Session keepalive failed: request timed out",
            "keepalive_error": "request timed out",
        }
    )


@pytest.mark.asyncio
async def test_feishu_notifier_reports_deduplicated_subaccount_refresh_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(
        sd2api_feishu_enabled=True,
        sd2api_feishu_instance_name="Instance A",
    )

    class FakeFeishu:
        def __init__(self) -> None:
            self.messages: list[str] = []

        async def send_text(self, message: str) -> str:
            self.messages.append(message)
            return "om_test"

    fake = FakeFeishu()
    notifier = FeishuNotifier(configured, feishu_client=fake)  # type: ignore[arg-type]
    failure = {
        "id": "account-a",
        "enabled": True,
        "name": "user@example.com",
        "login_state": "logged_in",
        "subaccounts": [
            {
                "advertiser_id": "aio-a",
                "name": "AIO A",
                "last_error": (
                    f"{SUBACCOUNT_REFRESH_ERROR_PREFIX}: "
                    "TikTokUpstreamError: Error 5: Out of memory"
                ),
            }
        ],
    }

    await notifier.check_accounts([failure])
    await notifier.check_accounts([failure])
    assert len(fake.messages) == 1
    assert "Instance A" in fake.messages[0]
    assert "AIO A" in fake.messages[0]
    assert "保留上次有效" in fake.messages[0]

    recovered = {
        **failure,
        "subaccounts": [{**failure["subaccounts"][0], "last_error": None}],
    }
    await notifier.check_accounts([recovered])
    await notifier.check_accounts([failure])
    assert len(fake.messages) == 2

    await notifier.check_accounts([recovered])
    parent_failure = {
        **recovered,
        "last_error": f"{SUBACCOUNT_REFRESH_ERROR_PREFIX}: upstream unavailable",
    }
    await notifier.check_accounts([parent_failure])
    assert len(fake.messages) == 3
    assert "upstream unavailable" in fake.messages[2]


@pytest.mark.asyncio
async def test_feishu_notifier_reports_new_frozen_subaccounts_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(
        sd2api_feishu_enabled=True,
        sd2api_feishu_instance_name="Instance A",
    )

    class FakeFeishu:
        def __init__(self) -> None:
            self.messages: list[str] = []

        async def send_text(self, message: str) -> str:
            self.messages.append(message)
            return "om_test"

    fake = FakeFeishu()
    notifier = FeishuNotifier(configured, feishu_client=fake)  # type: ignore[arg-type]
    healthy = {
        "id": "account-a",
        "enabled": True,
        "name": "user@example.com",
        "login_state": "logged_in",
        "subaccounts": [
            {
                "advertiser_id": "aio-a",
                "name": "AIO A",
                "credits": 3455,
                "credit_frozen": False,
                "credit_frozen_reason": None,
            }
        ],
    }
    frozen = {
        **healthy,
        "subaccounts": [
            {
                **healthy["subaccounts"][0],
                "credit_frozen": True,
                "credit_frozen_reason": "cue_credit_frozen_reason_1",
                "last_error": "CreditAccountFrozen",
            }
        ],
    }

    await notifier.check_accounts([healthy])
    await notifier.check_accounts([frozen])
    await notifier.check_accounts([frozen])

    assert len(fake.messages) == 1
    assert "子账号积分账户被冻结" in fake.messages[0]
    assert "Instance A" in fake.messages[0]
    assert "user@example.com" in fake.messages[0]
    assert "AIO A" in fake.messages[0]
    assert "aio-a" in fake.messages[0]
    assert "3455" in fake.messages[0]
    assert "cue_credit_frozen_reason_1" in fake.messages[0]
    assert "已自动移出调度" in fake.messages[0]

    await notifier.check_accounts([healthy])
    await notifier.check_accounts([frozen])
    assert len(fake.messages) == 2


@pytest.mark.asyncio
async def test_feishu_notifier_seeds_existing_frozen_subaccounts_without_alerting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    configured = Settings(sd2api_feishu_enabled=True)

    class FakeFeishu:
        def __init__(self) -> None:
            self.messages: list[str] = []

        async def send_text(self, message: str) -> str:
            self.messages.append(message)
            return "om_test"

    fake = FakeFeishu()
    notifier = FeishuNotifier(configured, feishu_client=fake)  # type: ignore[arg-type]
    existing = {
        "id": "account-a",
        "enabled": True,
        "subaccounts": [
            {
                "advertiser_id": "aio-a",
                "credit_frozen": True,
                "credits": 3455,
            }
        ],
    }

    await notifier.check_accounts([existing])
    await notifier.check_accounts([existing])

    assert fake.messages == []


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ({"credits": "210", "bonus": "16000"}, 16210),
        ({"credits": 575}, 575),
        ({"credits": "invalid", "bonus": 4000}, 4000),
        ({"credits": True, "bonus": None}, None),
    ],
)
def test_credit_parsers_include_bonus(
    payload: dict[str, Any], expected: int | None
) -> None:
    assert BrowserTikTokClient._parse_credits(payload) == expected
    assert ProtocolTikTokClient._parse_credits(payload) == expected


def mp4_bytes() -> bytes:
    return b"\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isomiso2"


class _VisibleLocator:
    def __init__(self, visible: bool) -> None:
        self.visible = visible

    async def count(self) -> int:
        return int(self.visible)

    def nth(self, index: int) -> "_VisibleLocator":
        return self

    async def is_visible(self) -> bool:
        return self.visible


class _LoginStatePage:
    def __init__(
        self,
        url: str,
        *,
        login_visible: bool = False,
        logout_visible: bool = False,
        generation_visible: bool = False,
    ) -> None:
        self.url = url
        self.login_visible = login_visible
        self.logout_visible = logout_visible
        self.generation_visible = generation_visible

    def get_by_role(self, role: str, *, name) -> _VisibleLocator:
        assert role == "button"
        return _VisibleLocator(self.login_visible)

    def locator(self, selector: str) -> _VisibleLocator:
        return _VisibleLocator(False)

    def get_by_text(self, name, *, exact: bool) -> _VisibleLocator:
        return _VisibleLocator(
            self.logout_visible if exact else self.generation_visible
        )


@pytest.mark.asyncio
async def test_public_studio_landing_page_is_not_logged_in() -> None:
    page = _LoginStatePage(
        "https://ads.tiktok.com/creative/creativestudio/home/en",
        login_visible=True,
    )
    assert await BrowserTikTokClient._is_logged_in(page) is False  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_loading_generation_route_is_not_logged_in() -> None:
    page = _LoginStatePage(
        "https://ads.tiktok.com/creative/creativestudio/image-to-video"
    )
    assert await BrowserTikTokClient._is_logged_in(page) is False  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_generation_workspace_is_logged_in() -> None:
    page = _LoginStatePage(
        "https://ads.tiktok.com/creative/creativestudio/image-to-video",
        generation_visible=True,
    )
    assert await BrowserTikTokClient._is_logged_in(page) is True  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_new_create_workspace_route_is_logged_in() -> None:
    page = _LoginStatePage(
        "https://ads.tiktok.com/creative/creativestudio/create",
        generation_visible=True,
    )
    assert await BrowserTikTokClient._is_logged_in(page) is True  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_chat_workspace_route_is_logged_in() -> None:
    page = _LoginStatePage(
        "https://ads.tiktok.com/creative/creativestudio/chat",
        generation_visible=True,
    )
    assert await BrowserTikTokClient._is_logged_in(page) is True  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_session_cookie_is_a_login_candidate_outside_login_page(
    tmp_path: Path,
) -> None:
    class Context:
        async def cookies(self, urls):
            assert urls == ["https://ads.tiktok.com"]
            return [{"name": "sessionid_ads", "value": "captured-session"}]

    client = BrowserTikTokClient(
        Settings(sd2api_browser_profile=str(tmp_path / "profile")),
        account_id="cookie-login",
    )
    client._context = Context()  # type: ignore[assignment]

    chat = _LoginStatePage("https://ads.tiktok.com/creative/creativestudio/chat")
    login = _LoginStatePage("https://ads.tiktok.com/i18n/login")

    assert await client._has_browser_login_candidate(chat) is True  # type: ignore[arg-type]
    assert await client._has_browser_login_candidate(login) is False  # type: ignore[arg-type]


def test_store_closes_each_connection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = TaskStore(str(tmp_path / "closed-connections.db"))
    original_connect = store._connect
    closed: list[bool] = []

    class TrackingConnection:
        def __init__(self) -> None:
            self.connection = original_connect()
            self.was_closed = False
            closed.append(False)

        def __enter__(self) -> sqlite3.Connection:
            return self.connection.__enter__()

        def __exit__(self, *args: object) -> bool:
            return bool(self.connection.__exit__(*args))

        def close(self) -> None:
            self.connection.close()
            self.was_closed = True
            closed[-1] = True

    monkeypatch.setattr(store, "_connect", TrackingConnection)

    assert store.count_tasks() == 0
    assert closed == [True]

    closed.clear()
    with pytest.raises(sqlite3.OperationalError):
        with store._connection() as connection:
            connection.execute("SELECT * FROM missing_table")
    assert closed == [True]


def test_store_round_trip(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "tasks.db"))
    created = store.create(
        task_id="task-1",
        api="openai",
        model="sora-2",
        prompt="A red ball",
        seconds=5,
    )
    assert created.status == "queued"
    updated = store.update("task-1", status="succeeded", progress=100, video_url="https://cdn/video.mp4")
    assert updated.completed_at is not None
    assert store.get("task-1") == updated
    assert store.list()[0].id == "task-1"
    assert store.list(status="succeeded")[0].id == "task-1"
    assert store.list(search="red ball")[0].id == "task-1"
    assert store.list(limit=1, offset=1) == []
    assert store.count_tasks() == 1
    assert store.count_tasks(status="succeeded", search="red ball") == 1
    assert store.task_counts() == {
        "total": 1,
        "queued": 0,
        "running": 0,
        "succeeded": 1,
        "failed": 0,
    }
    assert store.task_counts(created_since=created.created_at)["today"] == 1
    assert store.task_counts(created_since=created.created_at + 1)["today"] == 0
    with store._connect() as connection:
        task_indexes = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'tasks'"
            )
        }
    assert "tasks_account_advertiser_created_idx" in task_indexes
    assert "tasks_status_created_idx" in task_indexes
    assert "tasks_created_idx" in task_indexes

    with store._connect() as connection:
        plan = connection.execute(
            "EXPLAIN QUERY PLAN SELECT * FROM tasks "
            "ORDER BY created_at DESC, id DESC LIMIT 50"
        ).fetchall()
    assert any("tasks_created_idx" in str(row[3]) for row in plan)

    store.update(
        "task-1",
        raw={"large": "x" * 10_000},
        submission_payload={"media": [{"value": "unused"}]},
    )
    compact = store.list(include_large_fields=False)[0]
    assert compact.raw is None
    assert compact.submission_payload is None
    assert store.get("task-1").raw == {"large": "x" * 10_000}

    event = store.add_event(
        level="success",
        category="video",
        message="视频生成完成",
        task_id="task-1",
        details={"model": "seedance-2.0"},
    )
    assert event.id > 0
    assert event.details == {"model": "seedance-2.0"}
    assert store.list_events(level="success")[0].task_id == "task-1"
    assert store.list_events(category="video", search="seedance")[0].id == event.id
    assert store.list_events(limit=1, offset=1) == []
    assert store.count_events(level="success", search="seedance") == 1
    analytics_rows = store.duration_analytics_rows(
        since=created.created_at - 1,
        until=updated.completed_at + 1,
    )
    assert analytics_rows[0]["status"] == "succeeded"
    assert analytics_rows[0]["completed_at"] == updated.completed_at

    account = store.create_account(
        account_id="account-a",
        name="Account A",
        email_address="account@example.com",
    )
    assert store.account_names({"account-a", "missing"}) == {
        "account-a": "account@example.com"
    }
    assert account["enabled"] is True
    assert store.update_account("account-a", enabled=False)["enabled"] is False
    assert store.list_accounts()[0]["id"] == "account-a"


def test_credential_vault_and_store_do_not_expose_password(tmp_path: Path) -> None:
    vault = CredentialVault("a-long-admin-key-for-tests")
    encrypted = vault.encrypt("correct horse battery staple")
    assert encrypted != "correct horse battery staple"
    assert vault.decrypt(encrypted) == "correct horse battery staple"
    with pytest.raises(CredentialError):
        CredentialVault("a-different-long-test-key").decrypt(encrypted)

    store = TaskStore(str(tmp_path / "credentials.db"))
    account = store.create_account(
        account_id="secure",
        name="Secure account",
        username="user@example.com",
        password_ciphertext=encrypted,
        email_address="codes@example.com",
    )
    assert account["credentials_configured"] is True
    assert "password_ciphertext" not in account
    assert store.account_credentials("secure") == {
        "username": "user@example.com",
        "password_ciphertext": encrypted,
        "email_address": "codes@example.com",
    }


def test_store_tracks_subaccounts_and_preserves_user_selection(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "subaccounts.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "7668593711596617729",
                "name": "symphony-0731-3",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 2000,
                "active": True,
            },
            {
                "advertiser_id": "7668491362075033608",
                "name": "Namcoi LLC_a5mq2y",
                "account_type": "client",
                "seedance_access": False,
                "credits": 2000,
            },
        ],
    )
    selected = store.set_subaccount_enabled(
        "login-a", "7668593711596617729", True
    )
    assert selected["enabled"] is True
    assert selected["seedance_access"] is True
    model_limit = store.update_subaccount_model_limit(
        "login-a",
        "7668593711596617729",
        "seedance-2.0",
        quota_blocked_until=int(time.time()) + 600,
        quota_reason="Daily generation limit reached",
        quota_updated_at=int(time.time()),
    )
    assert model_limit["model"] == "seedance-2.0"
    assert len(store.list_subaccount_model_limits("login-a")) == 1

    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "7668593711596617729",
                "name": "Updated partner name",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 1995,
            }
        ],
    )
    refreshed = store.list_subaccounts("login-a")
    assert len(refreshed) == 2
    partner = next(
        item for item in refreshed if item["advertiser_id"] == "7668593711596617729"
    )
    assert partner["enabled"] is True
    assert partner["credits"] == 1995
    assert store.clear_subaccount_model_limit(
        "login-a", "7668593711596617729", "seedance-2.0"
    ) is True
    assert store.list_subaccount_model_limits("login-a") == []
    assert store.clear_subaccount_model_limit(
        "login-a", "7668593711596617729", "seedance-2.0"
    ) is False


def test_prune_missing_subaccounts_is_atomic_and_ignores_empty_lists(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "prune.db"))
    store.create_account(account_id="parent", name="Parent")
    store.upsert_subaccounts("parent", [{"advertiser_id": "old"}])
    limit = store.update_subaccount_model_limit(
        "parent", "old", "seedance-2.0", quota_blocked_until=1234
    )
    assert store.prune_missing_subaccounts("parent", []) == []
    assert store.list_subaccounts("parent")[0]["advertiser_id"] == "old"
    assert store.list_subaccount_model_limits("parent") == [limit]

    with store._connection() as connection:
        connection.execute(
            """
            CREATE TRIGGER reject_delete BEFORE DELETE ON subaccounts
            BEGIN SELECT RAISE(ABORT, 'cancel prune'); END
            """
        )
    with pytest.raises(sqlite3.IntegrityError, match="cancel prune"):
        store.prune_missing_subaccounts("parent", ["new"])
    assert store.list_subaccounts("parent")[0]["advertiser_id"] == "old"
    assert store.list_subaccount_model_limits("parent") == [limit]


def test_store_clears_legacy_account_wide_quota_on_upgrade(tmp_path: Path) -> None:
    database = tmp_path / "legacy-account-quota.db"
    store = TaskStore(str(database))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [{"advertiser_id": "sub-a", "name": "Sub A"}],
    )
    store.update_subaccount(
        "login-a",
        "sub-a",
        quota_blocked_until=int(time.time()) + 600,
        quota_reason="Daily generation limit reached",
        quota_updated_at=int(time.time()),
        last_error="Daily generation limit reached",
    )

    upgraded = TaskStore(str(database)).list_subaccounts("login-a")[0]

    assert upgraded["quota_blocked_until"] is None
    assert upgraded["quota_reason"] is None
    assert upgraded["quota_updated_at"] is None
    assert upgraded["last_error"] is None


def test_browser_profile_is_reused_by_login_email(tmp_path: Path) -> None:
    root = tmp_path / "profiles"
    store = TaskStore(str(tmp_path / "profiles.db"))
    store.create_account(
        account_id="old-account",
        name="Old",
        username="Login@Example.com",
    )
    legacy = root / "old-account"
    legacy.mkdir(parents=True)
    pool = BrowserPoolClient(
        Settings(sd2api_browser_profile=str(root)),
        store,
    )
    first = Path(pool._profile_path("old-account"))
    assert first.name.startswith("user_")
    assert first.exists()
    assert not legacy.exists()

    store.delete_account("old-account")
    store.create_account(
        account_id="new-account",
        name="New",
        username="login@example.com",
    )
    assert Path(pool._profile_path("new-account")) == first


@pytest.mark.asyncio
async def test_temp_mail_client_reads_tiktok_verification_code() -> None:
    requested: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(request)
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "id": "mail-1",
                        "sender": "TikTok Business <notice@tiktok.com>",
                        "subject": "Your verification code",
                        "receivedAt": datetime.now(timezone.utc).isoformat(),
                        "verificationCode": "654321",
                    }
                ]
            },
        )

    client = TempMailClient(
        base_url="https://mail.example",
        api_key="mail-secret",
        poll_seconds=0.01,
        timeout_seconds=1,
        transport=httpx.MockTransport(handler),
    )
    code = await client.wait_for_code(to_address="login@example.com", since=0)
    assert code == "654321"
    assert requested[0].url.params["to_address"] == "login@example.com"
    assert requested[0].headers["authorization"] == "Bearer mail-secret"


def test_temp_mail_client_extracts_code_from_chinese_message() -> None:
    code = TempMailClient._extract_code(
        {
            "subject": "TikTok 登录验证",
            "textBody": "你的验证码是 482731，请勿向他人透露。",
        }
    )
    assert code == "482731"


def test_temp_mail_client_extracts_alphanumeric_tiktok_html_code() -> None:
    code = TempMailClient._extract_code(
        {
            "subject": "TikTok for Business login verification",
            "htmlBody": """
                <p>Enter this code on the login verification page.</p>
                <strong>SPNRZX</strong>
                <p>Your verification code is valid for 10 minutes.</p>
            """,
        }
    )
    assert code == "SPNRZX"


def test_temp_mail_client_extracts_code_from_tiktok_table_cell() -> None:
    code = TempMailClient._extract_code(
        {
            "subject": "TikTok for Business Verification help",
            "htmlBody": (
                "<table><tr><td> TikTok verification </td></tr>"
                "<tr><td> Your code: ABC12Z </td></tr></table>"
            ),
        }
    )
    assert code == "ABC12Z"


@pytest.mark.asyncio
async def test_multi_box_otp_uses_key_event_for_final_character() -> None:
    class Field:
        def __init__(self) -> None:
            self.events: list[tuple[str, str | None]] = []

        async def fill(self, value: str) -> None:
            self.events.append(("fill", value))

        async def click(self) -> None:
            self.events.append(("click", None))

        async def press(self, value: str) -> None:
            self.events.append(("press", value))

    fields = [Field() for _ in range(6)]
    await BrowserTikTokClient._fill_code_inputs(fields, "ABC12Z")
    assert fields[0].events == [("fill", "A")]
    assert fields[-1].events == [
        ("fill", ""),
        ("click", None),
        ("press", "Z"),
    ]


@pytest.mark.asyncio
async def test_login_detects_manual_success_while_mail_polling(tmp_path: Path) -> None:
    class FakePage:
        url = "https://ads.tiktok.com/login"
        frames: list = []

        @staticmethod
        def is_closed() -> bool:
            return False

        @staticmethod
        async def wait_for_timeout(value: int) -> None:
            pass

    class FakeInput:
        async def fill(self, value: str) -> None:
            pass

    class PendingMail:
        configured = True
        cancelled = False

        async def wait_for_code(self, **kwargs) -> str:
            try:
                await asyncio.Event().wait()
            finally:
                self.cancelled = True
            return "NEVER"

    class ManualLoginClient(BrowserTikTokClient):
        def __init__(self) -> None:
            super().__init__(
                Settings(sd2api_browser_profile=str(tmp_path / "profile")),
                account_id="manual-login",
            )
            self._page = FakePage()  # type: ignore[assignment]
            self._context = object()  # type: ignore[assignment]
            self.login_checks = 0

        async def start(self) -> dict:
            return {}

        async def status(self) -> dict:
            return {"logged_in": True, "login_state": self._login_state}

        async def _is_logged_in(self, page) -> bool:
            self.login_checks += 1
            return self.login_checks >= 4

        async def _open_password_login(self, page) -> None:
            pass

        async def _wait_for_visible(self, page, selectors, *, timeout):
            return FakeInput()

        async def _first_visible(self, page, selectors):
            return FakeInput()

        async def _click_login_action(self, page, pattern) -> None:
            pass

        async def _login_error_text(self, page) -> str | None:
            return None

        async def _captcha_visible(self, page) -> bool:
            return False

        async def _visible_code_inputs(self, page) -> list:
            return [FakeInput()]

    mail = PendingMail()
    client = ManualLoginClient()
    result = await client.login(
        username="login@example.com",
        password="secret",
        email_address="login@example.com",
        mail_client=mail,  # type: ignore[arg-type]
    )
    assert result["logged_in"] is True
    assert client._login_state == "logged_in"
    assert mail.cancelled is True


@pytest.mark.asyncio
async def test_pool_validates_protocol_session_after_browser_login(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "validated-login.db"))
    pool = BrowserPoolClient(
        Settings(
            sd2api_browser_profile=str(tmp_path / "profiles"),
            sd2api_admin_key="test-admin-key-at-least-16-characters",
        ),
        store,
    )
    account = await pool.add_account(
        account_id=None,
        name=None,
        username="login@example.com",
        password="secret-password",
        start=False,
    )

    class Worker:
        stopped = False

        async def login(self, **kwargs):
            return {"login_state": "logged_in"}

        async def stop(self):
            self.stopped = True

    worker = Worker()
    pool._worker = lambda _account_id: worker  # type: ignore[method-assign]
    validation_flags: list[bool] = []

    async def capture(account_id, browser, *, validate=False, **kwargs):
        assert account_id == account["id"]
        assert browser is worker
        validation_flags.append(validate)
        return protocol_session()

    async def refresh(account_id, *, check_access=True):
        assert account_id == account["id"]
        assert check_access is True
        return {}

    pool._capture_protocol_session = capture  # type: ignore[method-assign]
    pool.refresh_subaccounts = refresh  # type: ignore[method-assign]

    await pool._run_login(account["id"])

    assert validation_flags == [True]
    assert worker.stopped is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_stage", ["login", "capture"])
async def test_pool_login_failure_stops_browser_worker(
    tmp_path: Path, failure_stage: str
) -> None:
    store = TaskStore(str(tmp_path / f"failed-{failure_stage}.db"))
    pool = BrowserPoolClient(
        Settings(sd2api_admin_key="test-admin-key-at-least-16-characters"),
        store,
    )
    account = await pool.add_account(
        account_id=None,
        name=None,
        username="login@example.com",
        password="secret-password",
        start=False,
    )

    class Worker:
        stopped = False

        async def login(self, **kwargs):
            if failure_stage == "login":
                raise RuntimeError("login failed")
            return {"login_state": "logged_in"}

        async def stop(self):
            self.stopped = True

    worker = Worker()
    pool._workers[account["id"]] = worker  # type: ignore[assignment]

    async def capture(*args, **kwargs):
        raise RuntimeError("capture failed")

    pool._capture_protocol_session = capture  # type: ignore[method-assign]

    await pool._run_login(account["id"])

    assert worker.stopped is True
    assert account["id"] not in pool._workers
    updated = store.get_account(account["id"])
    assert updated is not None
    if failure_stage == "login":
        assert updated["login_state"] == "login_failed"
    else:
        assert "capture failed" in updated["last_error"]


@pytest.mark.asyncio
async def test_start_reopens_a_closed_browser_page(tmp_path: Path) -> None:
    class ClosedPage:
        @staticmethod
        def is_closed() -> bool:
            return True

    class OpenPage:
        url = "https://ads.tiktok.com/creative/creativestudio/image-to-video"
        default_timeout = 0

        @staticmethod
        def is_closed() -> bool:
            return False

        def set_default_timeout(self, value: int) -> None:
            self.default_timeout = value

    class OpenContext:
        pages: list = []
        closed = False

        async def new_page(self):
            page = OpenPage()
            self.pages = [page]
            return page

        async def close(self) -> None:
            self.closed = True

    class FakePlaywright:
        async def stop(self) -> None:
            pass

    class RecoveryClient(BrowserTikTokClient):
        async def status(self) -> dict:
            return {"running": True}

    client = RecoveryClient(
        Settings(sd2api_browser_profile=str(tmp_path / "profile")),
        account_id="recovery",
    )
    context = OpenContext()
    client._context = context  # type: ignore[assignment]
    client._page = ClosedPage()  # type: ignore[assignment]
    client._playwright = FakePlaywright()  # type: ignore[assignment]

    result = await client.start()
    assert result["running"] is True
    assert isinstance(client._page, OpenPage)
    assert client._page.default_timeout == 30_000
    await client.stop()


def test_browser_login_process_limits_are_applied(tmp_path: Path) -> None:
    client = BrowserTikTokClient(
        Settings(
            sd2api_browser_profile=str(tmp_path / "profile"),
            sd2api_browser_renderer_process_limit=6,
        )
    )

    assert "--disable-site-isolation-trials" in client._chromium_args()
    assert "--renderer-process-limit=6" in client._chromium_args()


def test_browser_removes_singleton_locks_from_an_old_container(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = tmp_path / "profile"
    profile.mkdir()
    (profile / "SingletonLock").symlink_to("old-container-3916")
    (profile / "SingletonCookie").symlink_to("cookie-token")
    (profile / "SingletonSocket").symlink_to("/tmp/old/SingletonSocket")
    monkeypatch.setattr("sd2api.browser_client.socket.gethostname", lambda: "new-container")
    monkeypatch.setattr(
        "sd2api.browser_client.os.kill",
        lambda *_args: pytest.fail("a foreign-container PID must not be probed locally"),
    )

    assert _clear_stale_chromium_profile_locks(profile) is True
    assert not any(
        (profile / name).is_symlink()
        for name in ("SingletonLock", "SingletonCookie", "SingletonSocket")
    )


def test_browser_preserves_singleton_locks_for_a_live_local_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = tmp_path / "profile"
    profile.mkdir()
    (profile / "SingletonLock").symlink_to("current-container-4321")
    (profile / "SingletonCookie").symlink_to("cookie-token")
    monkeypatch.setattr(
        "sd2api.browser_client.socket.gethostname", lambda: "current-container"
    )
    checked: list[tuple[int, int]] = []
    monkeypatch.setattr(
        "sd2api.browser_client.os.kill",
        lambda pid, signal: checked.append((pid, signal)),
    )

    assert _clear_stale_chromium_profile_locks(profile) is False
    assert checked == [(4321, 0)]
    assert (profile / "SingletonLock").is_symlink()
    assert (profile / "SingletonCookie").is_symlink()


def test_browser_removes_singleton_locks_for_a_dead_local_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profile = tmp_path / "profile"
    profile.mkdir()
    (profile / "SingletonLock").symlink_to("current-container-4321")
    (profile / "SingletonSocket").symlink_to("/tmp/old/SingletonSocket")
    monkeypatch.setattr(
        "sd2api.browser_client.socket.gethostname", lambda: "current-container"
    )

    def missing_process(_pid: int, _signal: int) -> None:
        raise ProcessLookupError

    monkeypatch.setattr("sd2api.browser_client.os.kill", missing_process)

    assert _clear_stale_chromium_profile_locks(profile) is True
    assert not (profile / "SingletonLock").is_symlink()
    assert not (profile / "SingletonSocket").is_symlink()


@pytest.mark.parametrize(
    "account_info_url",
    [
        "https://ads.tiktok.com/passport/web/account/info/",
        "https://ads.tiktok.com/CreativeOne/Client/ClientGetAccountInfo"
        "?aid=585599&app_name=creative_aio_client&device_platform=web",
    ],
)
@pytest.mark.asyncio
async def test_browser_session_keepalive_uses_exact_image_studio_url(
    tmp_path: Path, account_info_url: str
) -> None:
    class Response:
        url = account_info_url
        status = 200

    class ResponseInfo:
        async def value(self):
            return Response()

    class ExpectResponse:
        def __init__(self, predicate) -> None:
            assert predicate(Response()) is True
            unrelated = Response()
            unrelated.url = "https://ads.tiktok.com/CreativeOne/Client/ClientGetAccountList"
            assert predicate(unrelated) is False

        async def __aenter__(self):
            info = ResponseInfo()
            info.value = info.value()
            return info

        async def __aexit__(self, *_args) -> None:
            pass

    class Context:
        calls = 0

        async def cookies(self, urls):
            assert urls == ["https://ads.tiktok.com"]
            self.calls += 1
            return [{
                "name": "sessionid_ads",
                "value": f"session-{self.calls}",
                "expires": 100 + self.calls,
            }]

    class Page:
        url = "about:blank"
        navigations: list[str] = []

        @staticmethod
        def is_closed() -> bool:
            return False

        def expect_response(self, predicate, timeout):
            assert timeout == 90_000
            return ExpectResponse(predicate)

        async def goto(self, url, **kwargs):
            self.navigations.append(url)
            self.url = url

        async def wait_for_timeout(self, value):
            assert value == 1500

    class KeepaliveClient(BrowserTikTokClient):
        async def start(self, *, target_url="unused") -> dict:
            assert target_url is None
            return {}

        async def _is_logged_in(self, page) -> bool:
            return True

    client = KeepaliveClient(
        Settings(sd2api_browser_profile=str(tmp_path / "keepalive")),
        account_id="keepalive",
    )
    client._page = Page()  # type: ignore[assignment]
    client._context = Context()  # type: ignore[assignment]

    result = await client.renew_protocol_session()

    assert client._page.navigations == [IMAGE_STUDIO_URL]
    assert result["account_info_status"] == 200
    assert result["rotated_cookie_names"] == ["sessionid_ads"]


@pytest.mark.asyncio
async def test_credits_fallback_reads_new_navigation_text() -> None:
    class Locator:
        def __init__(self, values: list[str]) -> None:
            self.values = values
            self.index = 0

        async def count(self) -> int:
            return len(self.values)

        def nth(self, index: int):
            item = Locator(self.values)
            item.index = index
            return item

        async def is_visible(self) -> bool:
            return True

        async def inner_text(self) -> str:
            return self.values[self.index]

    class Page:
        @staticmethod
        def get_by_role(role, name):
            return Locator([])

        @staticmethod
        def locator(selector):
            assert selector == "nav:visible, header:visible"
            return Locator(["English\n1975\nsymphony-0731-3"])

    assert await BrowserTikTokClient._visible_credits(Page()) == 1975


@pytest.mark.asyncio
async def test_browser_status_treats_target_closed_during_credit_read_as_recoverable(
    tmp_path: Path,
) -> None:
    class Page:
        url = "https://ads.tiktok.com/creative/creativestudio/chat"

        @staticmethod
        def is_closed() -> bool:
            return False

    class Client(BrowserTikTokClient):
        async def _is_logged_in(self, page: Any) -> bool:
            return True

        @staticmethod
        async def _visible_credits(page: Any) -> int | None:
            raise RuntimeError(
                "Locator.inner_text: Target page, context or browser has been closed"
            )

    client = Client(
        Settings(sd2api_browser_profile=str(tmp_path / "profile")),
        account_id="target-closed",
    )
    client._page = Page()  # type: ignore[assignment]

    status = await client.status()

    assert status["running"] is False
    assert status["logged_in"] is False
    assert status["login_state"] == "browser_closed"
    assert "Target page, context or browser has been closed" in status["login_error"]
    assert not FeishuNotifier(Settings())._needs_manual_action(status)


@pytest.mark.asyncio
async def test_subaccount_scan_uses_control_apis_without_ui_navigation(
    tmp_path: Path,
) -> None:
    partner_id = "7668593711596617729"
    client_id = "7668491362075033608"

    class Page:
        url = "https://ads.tiktok.com/creative/creativestudio/create"
        current_id = partner_id
        selected: list[str] = []

        @staticmethod
        def is_closed() -> bool:
            return False

        async def evaluate(self, script, payload) -> None:
            self.current_id = payload["value"]
            self.selected.append(self.current_id)

    class ApiScanClient(BrowserTikTokClient):
        async def start(self) -> dict:
            return {}

        async def _is_logged_in(self, page) -> bool:
            return True

        async def _api_json(self, method, path, *, data=None):
            current_id = self._require_page().current_id
            if path.endswith("ClientGetAccountList"):
                return {
                    "accounts": [
                        {
                            "aioClientID": partner_id,
                            "profileName": "Seedance partner",
                            "accountType": 3,
                        },
                        {
                            "aioClientID": client_id,
                            "profileName": "Client account",
                            "accountType": 1,
                        },
                    ]
                }
            if path.endswith("ClientGetAccountInfo"):
                return {"account": {"aioClientID": current_id}}
            if path.endswith("QueryCreditAccount"):
                return {"credits": "1975" if current_id == partner_id else "2000"}
            if path.endswith("QueryUserLevelDetail"):
                return {
                    "user_level_info": {
                        "user_segment_tier": (
                            "T1" if current_id == partner_id else "T4"
                        )
                    }
                }
            if path.endswith("get_miniapp_permission_with_allowlist"):
                return {
                    "data": {
                        "allowlist": [
                            {
                                "tool": "cue_mini_i2v_seedance",
                                "auth": ["visit", "entry"],
                            }
                        ]
                    }
                }
            raise AssertionError(path)

    page = Page()
    client = ApiScanClient(
        Settings(sd2api_browser_profile=str(tmp_path / "api-scan")),
        account_id="api-scan",
    )
    client._page = page  # type: ignore[assignment]
    client._context = object()  # type: ignore[assignment]

    result = await client.scan_subaccounts(check_access=True)
    assert page.selected == [partner_id, client_id, partner_id]
    assert result == [
        {
            "advertiser_id": partner_id,
            "name": "Seedance partner",
            "account_type": "partner",
            "active": True,
            "credits": 1975,
            "seedance_access": True,
            "last_error": None,
            "last_checked_at": result[0]["last_checked_at"],
        },
        {
            "advertiser_id": client_id,
            "name": "Client account",
            "account_type": "client",
            "active": False,
            "credits": 2000,
            "seedance_access": False,
            "last_error": None,
            "last_checked_at": result[1]["last_checked_at"],
        },
    ]


@pytest.mark.asyncio
async def test_terms_are_automatically_accepted_when_present(
    tmp_path: Path,
) -> None:
    class Page:
        def __init__(self) -> None:
            self.terms_visible = True
            self.accept_visible = True
            self.accept_enabled = False
            self.accept_clicked = False

        def locator(self, selector: str):
            assert selector == '[class*="ai-disclaimer"]:visible'
            return Locator(self, "terms")

        def get_by_text(self, text):
            return Locator(self, "terms")

        def get_by_role(self, role, name):
            assert role == "button"
            return Locator(self, "accept")

        async def wait_for_timeout(self, value: int) -> None:
            assert value == 500

    class Locator:
        def __init__(self, page: Page, kind: str) -> None:
            self.page = page
            self.kind = kind

        async def count(self) -> int:
            return 1

        def nth(self, index: int):
            assert index == 0
            return self

        async def is_visible(self) -> bool:
            return (
                self.page.terms_visible
                if self.kind == "terms"
                else self.page.accept_visible
            )

        async def evaluate(self, script) -> None:
            assert self.kind == "terms"
            self.page.accept_enabled = True

        async def is_enabled(self) -> bool:
            return self.page.accept_enabled

        async def click(self) -> None:
            self.page.accept_clicked = True
            self.page.accept_visible = False

        async def wait_for(self, *, state: str, timeout: int) -> None:
            assert state == "hidden"
            assert timeout == 10_000
            assert not self.page.accept_visible

    page = Page()
    client = BrowserTikTokClient(
        Settings(
            sd2api_browser_profile=str(tmp_path / "terms-auto"),
        ),
        account_id="terms-auto",
    )
    await client._ensure_terms_accepted(page)  # type: ignore[arg-type]
    assert page.accept_clicked is True

    page.terms_visible = False
    page.accept_visible = False
    await client._ensure_terms_accepted(page)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_create_and_check_success() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("/create_generate_task"):
            body = json.loads(request.content)
            assert body["model"] == "5000005"
            assert body["duration"] == 5
            return httpx.Response(200, json={"code": 0, "data": {"taskId": "task-123"}})
        if request.url.path.endswith("/generate-task/check"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "draft_infos": [
                            {
                                "taskId": "task-123",
                                "draftTaskStatus": 0,
                                "renderTaskStatus": 0,
                                "vid": "v123",
                                "videoInfo": {
                                    "VideoInfos": [{"MainUrl": "https://cdn.example/video.mp4"}],
                                    "PosterUrl": "https://cdn.example/poster.jpg",
                                },
                            }
                        ]
                    },
                },
            )
        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    config = Settings(
        tiktok_cookie="sessionid=test; csrftoken=csrf; MONITOR_DEVICE_ID=device"
    )
    client = TikTokClient(config, transport=httpx.MockTransport(handler))
    task_id = await client.create_text_video(prompt="A red ball", model="sora-2", duration=5)
    result = await client.check_task(task_id)

    assert task_id == "task-123"
    assert result.status == "succeeded"
    assert result.video_url == "https://cdn.example/video.mp4"
    assert requests[0].headers["x-csrftoken"] == "csrf"
    assert requests[0].url.params["device_id"] == "device"


@pytest.mark.asyncio
async def test_direct_client_preserves_model_permission_denied_as_403() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            json={"code": 10001100, "message": "没有模型使用权限"},
        )

    client = TikTokClient(
        Settings(tiktok_cookie="sessionid=test"),
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_text_video(
            prompt="A red ball", model="seedance-2.0", duration=5
        )
    assert error.value.status_code == 403
    assert error.value.code == "10001100"
    assert str(error.value) == "没有模型使用权限"


@pytest.mark.asyncio
async def test_check_processing_and_failure() -> None:
    responses = iter(
        [
            {"code": 0, "data": {"draft_infos": [{"draftTaskStatus": 1, "renderTaskStatus": 1}]}},
            {
                "code": 0,
                "data": {
                    "draft_infos": [
                        {
                            "draftTaskStatus": 2,
                            "renderTaskStatus": 1,
                            "generateErrorCode": 10001202,
                            "generateErrorMessage": "generation failed",
                        }
                    ]
                },
            },
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=next(responses))

    config = Settings(tiktok_cookie="sessionid=test; MONITOR_DEVICE_ID=device")
    client = TikTokClient(config, transport=httpx.MockTransport(handler))
    processing = await client.check_task("task-1")
    failed = await client.check_task("task-1")
    assert processing.status == "running"
    assert failed.status == "failed"
    assert failed.error_code == "10001202"


def test_openai_route_accepts_json_and_multipart(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import sd2api.main as main

    class FakeClient:
        calls: list[dict[str, object]] = []

        async def create_text_video(self, **kwargs: object) -> str:
            self.calls.append(kwargs)
            return f"task-{len(self.calls)}"

    fake = FakeClient()
    monkeypatch.setattr(main, "client", fake)
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "api.db")))
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    json_response = api.post(
        "/v1/videos",
        headers=headers,
        json={
            "model": "sora-2",
            "prompt": "A red ball",
            "seconds": 5,
            "size": "720x1280",
        },
    )
    multipart_response = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "sora-2",
            "prompt": "A blue ball",
            "seconds": "5",
            "size": "1280x720",
        },
    )

    assert json_response.status_code == 202
    assert multipart_response.status_code == 202
    assert json_response.json()["status"] == "queued"
    assert multipart_response.json()["size"] == "1280x720"
    assert json_response.json()["id"].startswith("video_")
    assert fake.calls == []
    stored = main.store.get(json_response.json()["id"])
    assert stored is not None
    assert stored.submission_status == "queued"

    idempotent_headers = {**headers, "Idempotency-Key": "caller-job-123"}
    first = api.post(
        "/v1/videos",
        headers=idempotent_headers,
        json={"model": "sora-2", "prompt": "Only once", "seconds": 5},
    )
    repeated = api.post(
        "/v1/videos",
        headers=idempotent_headers,
        json={"model": "sora-2", "prompt": "Only once", "seconds": 5},
    )
    assert first.status_code == repeated.status_code == 202
    assert first.json()["id"] == repeated.json()["id"]


def test_empty_fast_and_mini_requests_are_rejected_before_queueing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeBrowserClient:
        calls: list[dict[str, object]] = []
        text_calls: list[dict[str, object]] = []

        async def create_reference_video(self, **kwargs: object) -> str:
            self.calls.append(kwargs)
            return "fast-reference-task"

        async def create_text_video(self, **kwargs: object) -> str:
            self.text_calls.append(kwargs)
            return "standard-text-task"

    fake = FakeBrowserClient()
    monkeypatch.setattr(main, "BrowserTikTokClient", FakeBrowserClient)
    monkeypatch.setattr(main, "client", fake)
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "empty-fast.db")))
    monkeypatch.setattr(
        main,
        "uploads",
        UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
    )
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    empty_json = api.post(
        "/v1/videos",
        headers=headers,
        json={
            "model": "seedance-2.0-fast",
            "prompt": "Create a fast product video without reference media",
            "seconds": 5,
            "references": [],
        },
    )
    assert empty_json.status_code == 422
    assert "reference-to-video only" in empty_json.json()["detail"]

    empty_multipart = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "seedance-2.0-mini",
            "prompt": "Create a mini product video without reference media",
            "seconds": "5",
        },
    )
    assert empty_multipart.status_code == 422
    assert "reference-to-video only" in empty_multipart.json()["detail"]

    audio_only_multipart = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "seedance-2.0-fast",
            "prompt": "Audio only reference should fail",
            "seconds": "5",
        },
        files=[("reference_media", ("tone.wav", wav_bytes(), "audio/wav"))],
    )
    assert audio_only_multipart.status_code == 422
    assert main.store.list() == []

    video_only_multipart = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "seedance-2.0-fast",
            "prompt": "Single reference video should be accepted",
            "seconds": "5",
        },
        files=[("reference_media", ("motion.mp4", mp4_bytes(), "video/mp4"))],
    )
    assert video_only_multipart.status_code == 202
    video_task_id = video_only_multipart.json()["id"]
    queued = main.store.get(video_task_id)
    assert queued is not None
    assert queued.submission_payload is not None
    assert queued.submission_payload["mode"] == "reference"
    assert [item["kind"] for item in queued.submission_payload["media"]] == ["video"]

    dispatcher = VideoSubmissionDispatcher(
        store=main.store,
        uploads=main.uploads,
        client=fake,
        concurrency=1,
        audit=lambda *args, **kwargs: None,
    )
    asyncio.run(dispatcher._submit(video_task_id))
    assert len(fake.calls) == 1
    assert fake.calls[0]["model"] == "seedance-2.0-fast"
    assert [item.kind for item in fake.calls[0]["media"]] == ["video"]
    assert main.store.get(video_task_id).upstream_task_id == "fast-reference-task"

    standard_text = api.post(
        "/v1/videos",
        headers=headers,
        json={
            "model": "sora-2",
            "prompt": "Plain text video uses standard model",
            "seconds": 4,
        },
    )
    assert standard_text.status_code == 202
    text_task_id = standard_text.json()["id"]
    asyncio.run(dispatcher._submit(text_task_id))
    assert fake.text_calls == [
        {
            "prompt": "Plain text video uses standard model",
            "model": "sora-2",
            "duration": 4,
        }
    ]
    assert main.store.get(text_task_id).upstream_task_id == "standard-text-task"


def test_seedance_empty_mini_and_fast_requests_are_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeBrowserClient:
        calls: list[dict[str, object]] = []

        async def create_reference_video(self, **kwargs: object) -> str:
            self.calls.append(kwargs)
            return "mini-reference-task"

    fake = FakeBrowserClient()
    monkeypatch.setattr(main, "BrowserTikTokClient", FakeBrowserClient)
    monkeypatch.setattr(main, "client", fake)
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "empty-mini.db")))
    monkeypatch.setattr(
        main,
        "uploads",
        UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
    )
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    for model in ("seedance-2.0-mini", "seedance-2.0-fast"):
        response = api.post(
            "/api/v3/contents/generations/tasks",
            headers=headers,
            json={
                "model": model,
                "content": [{"type": "text", "text": "Create a compact product video"}],
                "duration": 5,
            },
        )
        assert response.status_code == 422
        assert "reference-to-video only" in response.json()["detail"]

    assert fake.calls == []


def test_submission_dispatcher_rejects_legacy_empty_r2v_task_with_sanitized_diagnostics(
    tmp_path: Path,
) -> None:
    task_store = TaskStore(str(tmp_path / "legacy-empty-r2v.db"))
    upload_manager = UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads")))
    task_store.create_submission(
        task_id="video_legacy_empty_fast",
        model="seedance-2.0-fast",
        prompt="Secret prompt text that must not appear in diagnostics",
        seconds=4,
        size="720x1280",
        api_key_mask="AX***E5",
        idempotency_key_hash=None,
        payload={"mode": "reference", "media": []},
    )

    class NeverCalledClient:
        async def create_reference_video(self, **kwargs: object) -> str:
            raise AssertionError("Upstream client must not be called for empty R2V task")

    audit_calls: list[dict[str, Any]] = []
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=upload_manager,
        client=NeverCalledClient(),
        concurrency=1,
        audit=lambda *args, **kwargs: audit_calls.append({"args": args, **kwargs}),
    )

    asyncio.run(dispatcher._submit("video_legacy_empty_fast"))

    failed = task_store.get("video_legacy_empty_fast")
    assert failed is not None
    assert failed.status == "failed"
    assert failed.submission_status == "failed"
    assert failed.submission_payload is None
    assert failed.error_code == "visual_reference_required"
    assert "reference-to-video only" in (failed.error_message or "")

    assert len(audit_calls) == 1
    details = audit_calls[0]["details"]
    assert details["error_code"] == "visual_reference_required"
    assert details["mode"] == "reference"
    assert details["model"] == "seedance-2.0-fast"
    assert details["requested_media_counts"] == {
        "image": 0,
        "video": 0,
        "audio": 0,
        "total": 0,
    }
    assert details["staged_media_counts"] == {
        "image": 0,
        "video": 0,
        "audio": 0,
        "total": 0,
    }
    assert details["empty_media"] is True
    assert details["execution_path"] == "submission_validation"
    assert "Secret prompt" not in json.dumps(details)


def test_openai_multipart_image_routes_to_image_video(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeBrowserClient:
        calls: list[dict[str, object]] = []
        reference_calls: list[dict[str, object]] = []

        async def create_image_video(self, **kwargs: object) -> str:
            self.calls.append(kwargs)
            return f"image-task-{len(self.calls)}"

        async def create_reference_video(self, **kwargs: object) -> str:
            self.reference_calls.append(kwargs)
            return f"reference-task-{len(self.reference_calls)}"

    fake = FakeBrowserClient()
    monkeypatch.setattr(main, "BrowserTikTokClient", FakeBrowserClient)
    monkeypatch.setattr(main, "client", fake)
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "image-api.db")))
    monkeypatch.setattr(
        main,
        "uploads",
        UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
    )
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    response = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "sora-2",
            "prompt": "The blue cube slowly rotates",
            "seconds": "5",
            "size": "720x1280",
        },
        files={"input_reference": ("cube.png", png_bytes(), "image/png")},
    )

    assert response.status_code == 202
    task_id = response.json()["id"]
    queued = main.store.get(task_id)
    assert queued is not None
    staged_path = Path(queued.submission_payload["media"][0]["value"])
    assert staged_path.is_file()
    dispatcher = VideoSubmissionDispatcher(
        store=main.store,
        uploads=main.uploads,
        client=fake,
        concurrency=1,
        audit=lambda *args, **kwargs: None,
    )
    asyncio.run(dispatcher._submit(task_id))
    assert len(fake.calls) == 1
    assert fake.calls[0]["duration"] == 5
    attempt_path = Path(str(fake.calls[0]["image_path"]))
    assert attempt_path != staged_path
    assert not attempt_path.exists()
    assert main.store.get(task_id).upstream_task_id == "image-task-1"
    assert staged_path.exists()

    data_url = "data:image/png;base64," + base64.b64encode(png_bytes()).decode("ascii")
    seedance_response = api.post(
        "/api/v3/contents/generations/tasks",
        headers=headers,
        json={
            "model": "seedance-2.0",
            "content": [
                {"type": "text", "text": "The blue cube rotates"},
                {"type": "image_url", "image_url": {"url": data_url}},
            ],
            "duration": 5,
        },
    )
    assert seedance_response.status_code == 200
    assert seedance_response.json()["id"] == "image-task-2"
    assert Path(str(fake.calls[1]["image_path"])).is_file()

    audio_data_url = "data:audio/wav;base64," + base64.b64encode(wav_bytes()).decode("ascii")
    seedance_reference_response = api.post(
        "/api/v3/contents/generations/tasks",
        headers=headers,
        json={
            "model": "seedance-2.0",
            "content": [
                {"type": "text", "text": "Use Image 1 and the supplied audio"},
                {
                    "type": "image_url",
                    "image_url": {"url": data_url},
                    "role": "reference_image",
                },
                {
                    "type": "audio_url",
                    "audio_url": {"url": audio_data_url},
                    "role": "reference_audio",
                },
            ],
            "duration": 5,
        },
    )
    assert seedance_reference_response.status_code == 200
    assert seedance_reference_response.json()["id"] == "reference-task-1"
    assert [item.kind for item in fake.reference_calls[0]["media"]] == ["image", "audio"]

    audio_only_response = api.post(
        "/api/v3/contents/generations/tasks",
        headers=headers,
        json={
            "model": "seedance-2.0",
            "content": [
                {"type": "text", "text": "Audio alone is not a visual reference"},
                {
                    "type": "audio_url",
                    "audio_url": {"url": audio_data_url},
                    "role": "reference_audio",
                },
            ],
            "duration": 5,
        },
    )
    assert audio_only_response.status_code == 422

    openai_reference_response = api.post(
        "/v1/videos",
        headers=headers,
        data={
            "model": "sora-2",
            "prompt": "Use all supplied references",
            "seconds": "5",
            "size": "720x1280",
        },
        files=[
            ("reference_media", ("cube.png", png_bytes(), "image/png")),
            ("reference_media", ("motion.mp4", mp4_bytes(), "video/mp4")),
            ("reference_media", ("tone.wav", wav_bytes(), "audio/wav")),
        ],
    )
    assert openai_reference_response.status_code == 202
    reference_local_id = openai_reference_response.json()["id"]
    asyncio.run(dispatcher._submit(reference_local_id))
    assert main.store.get(reference_local_id).upstream_task_id == "reference-task-2"
    assert [item.kind for item in fake.reference_calls[1]["media"]] == [
        "image",
        "video",
        "audio",
    ]


def test_deleting_queued_openai_video_cleans_staged_media(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeBrowserClient:
        async def create_image_video(self, **kwargs: object) -> str:
            return "unused"

    monkeypatch.setattr(main, "BrowserTikTokClient", FakeBrowserClient)
    monkeypatch.setattr(main, "client", FakeBrowserClient())
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "delete-queued.db")))
    monkeypatch.setattr(
        main,
        "uploads",
        UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
    )
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}
    response = api.post(
        "/v1/videos",
        headers=headers,
        data={"model": "sora-2", "prompt": "test", "seconds": "5"},
        files={"input_reference": ("frame.png", png_bytes(), "image/png")},
    )
    task_id = response.json()["id"]
    record = main.store.get(task_id)
    staged = Path(record.submission_payload["media"][0]["value"])

    deleted = api.delete(f"/v1/videos/{task_id}", headers=headers)

    assert deleted.status_code == 200
    assert main.store.get(task_id) is None
    assert not staged.exists()


@pytest.mark.asyncio
async def test_upload_manager_rejects_private_image_url(tmp_path: Path) -> None:
    manager = UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads")))
    with pytest.raises(TikTokUpstreamError) as error:
        await manager.save_url("http://127.0.0.1/private.png")
    assert error.value.code == "image_url_blocked"


@pytest.mark.asyncio
async def test_submission_dispatcher_marks_interrupted_task_failed_and_cleans_media(
    tmp_path: Path,
) -> None:
    class FakeClient:
        async def create_text_video(self, **kwargs: object) -> str:
            return "unused"

    task_store = TaskStore(str(tmp_path / "submissions.db"))
    upload_manager = UploadManager(
        Settings(sd2api_upload_dir=str(tmp_path / "uploads"))
    )
    staged = upload_manager.root / "queued.png"
    staged.write_bytes(png_bytes())
    task_store.create_submission(
        task_id="video_interrupted",
        model="seedance-2.0",
        prompt="A red ball",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={
            "mode": "image",
            "media": [{"kind": "image", "source": "path", "value": str(staged)}],
        },
    )
    assert task_store.claim_submission("video_interrupted") is not None
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=upload_manager,
        client=FakeClient(),
        concurrency=1,
        audit=lambda *args, **kwargs: None,
    )

    await dispatcher.start()
    await dispatcher.stop()

    recovered = task_store.get("video_interrupted")
    assert recovered is not None
    assert recovered.status == "failed"
    assert recovered.error_code == "submission_interrupted"
    assert not staged.exists()


@pytest.mark.asyncio
async def test_refresh_uses_upstream_id_for_async_submission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeClient:
        checked: list[str] = []

        async def check_task(self, task_id: str) -> UpstreamTask:
            self.checked.append(task_id)
            return UpstreamTask(id=task_id, status="running", progress=20)

    task_store = TaskStore(str(tmp_path / "refresh-local.db"))
    task_store.create_submission(
        task_id="video_local",
        model="seedance-2.0",
        prompt="A red ball",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video_local")
    task_store.complete_submission(
        "video_local",
        upstream_task_id="tiktok_upstream",
        account_id=None,
        advertiser_id=None,
    )
    fake = FakeClient()
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "client", fake)

    refreshed = await main.refresh(task_store.get("video_local"))

    assert fake.checked == ["tiktok_upstream"]
    assert refreshed.id == "video_local"
    assert refreshed.status == "running"


@pytest.mark.asyncio
async def test_submitted_draft_survives_restart_and_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    database = str(tmp_path / "draft-id.db")
    settings = Settings(
        sd2api_database=database,
        sd2api_upload_dir=str(tmp_path / "uploads"),
        tiktok_base_url="https://test.example",
        tiktok_cookie="sessionid=test",
    )
    task_store = TaskStore(database)
    legacy = task_store.create(
        task_id="legacy-task",
        api="seedance",
        model="seedance-2.0",
        prompt="Existing task",
        seconds=5,
    )
    # Model a pre-migration database containing an existing task.
    with sqlite3.connect(database) as connection:
        connection.execute("ALTER TABLE tasks DROP COLUMN draft_id")
    task_store = TaskStore(database)
    migrated = task_store.get(legacy.id)
    assert migrated is not None and migrated.draft_id is None
    task_store.create_submission(
        task_id="video_local",
        model="seedance-2.0",
        prompt="A red ball",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    requested_drafts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(
                200, json={"code": 0, "data": {
                    "task_id": "submitted-id", "draft_infos": [{"id": "draft-id"}],
                }},
            )
        assert request.url.path.endswith("/history/task/detail")
        requested_drafts.append(request.url.params["draftId"])
        return httpx.Response(
            200, json={"code": 0, "data": {
                "id": "draft-id", "taskId": "submitted-id",
                "draftTaskStatus": 2, "renderTaskStatus": 2,
            }},
        )

    fake = TikTokClient(settings, transport=httpx.MockTransport(handler))
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=UploadManager(settings),
        client=fake,
        concurrency=1,
        audit=lambda *args, **kwargs: None,
    )
    await dispatcher._submit("video_local")
    reopened = TaskStore(database)
    record = reopened.get("video_local")
    assert record is not None
    assert record.submission_status == "submitted", record.error_message
    assert (record.upstream_task_id, record.draft_id) == ("submitted-id", "draft-id")
    monkeypatch.setattr(main, "store", reopened)
    monkeypatch.setattr(main, "client", fake)

    result = await main.refresh(record)
    assert requested_drafts == ["draft-id"]
    assert (result.status, result.draft_id) == ("running", "draft-id")
    retried = reopened.retry_submitted_task(
        record.id, expected_upstream_task_id="submitted-id",
        payload={"mode": "text", "media": []},
    )
    assert retried is not None and retried.draft_id is None
    after_stale_write = reopened.update(
        record.id, expected_upstream_task_id="submitted-id",
        status="succeeded", draft_id="old-draft",
    )
    assert (after_stale_write.status, after_stale_write.draft_id) == ("queued", None)


def test_video_routes_accept_local_and_upstream_task_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeBrowserClient:
        async def fetch_video(self, video_url: str) -> tuple[bytes, str]:
            assert video_url == "https://example.com/generated.mp4"
            return b"video-data", "video/mp4"

    task_store = TaskStore(str(tmp_path / "upstream-lookup.db"))
    task_store.create_submission(
        task_id="video_local",
        model="seedance-2.0",
        prompt="A red ball",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video_local")
    task_store.complete_submission(
        "video_local",
        upstream_task_id="tiktok_upstream",
        account_id=None,
        advertiser_id=None,
    )
    task_store.update(
        "video_local",
        status="succeeded",
        progress=100,
        video_url="https://example.com/generated.mp4",
    )
    fake = FakeBrowserClient()
    monkeypatch.setattr(main, "BrowserTikTokClient", FakeBrowserClient)
    monkeypatch.setattr(main, "client", fake)
    monkeypatch.setattr(main, "store", task_store)
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    for task_id in ("video_local", "tiktok_upstream"):
        retrieved = api.get(f"/v1/videos/{task_id}", headers=headers)
        assert retrieved.status_code == 200
        assert retrieved.json()["id"] == "video_local"

    seedance = api.get(
        "/api/v3/contents/generations/tasks/tiktok_upstream", headers=headers
    )
    assert seedance.status_code == 200
    assert seedance.json()["id"] == "video_local"

    content = api.get("/v1/videos/tiktok_upstream/content", headers=headers)
    assert content.status_code == 200
    assert content.content == b"video-data"

    deleted = api.delete("/v1/videos/tiktok_upstream", headers=headers)
    assert deleted.status_code == 200
    assert deleted.json()["id"] == "video_local"
    assert task_store.get("video_local") is None


def test_seedance_delete_accepts_upstream_task_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "seedance-upstream-delete.db"))
    task_store.create_submission(
        task_id="video_local",
        model="seedance-2.0",
        prompt="A red ball",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video_local")
    task_store.complete_submission(
        "video_local",
        upstream_task_id="tiktok_upstream",
        account_id=None,
        advertiser_id=None,
    )
    monkeypatch.setattr(main, "store", task_store)
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    deleted = api.delete(
        "/api/v3/contents/generations/tasks/tiktok_upstream", headers=headers
    )

    assert deleted.status_code == 200
    assert deleted.json() == {"id": "video_local", "deleted": True}
    assert task_store.get("video_local") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [False, True], ids=["no-dispatcher", "submitting"])
async def test_seedance_delete_cleans_staged_media(
    staged_task: tuple[TaskRecord, Path], monkeypatch: pytest.MonkeyPatch, active: bool
) -> None:
    import sd2api.main as main

    record, source = staged_task
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def submit(**kwargs: Any) -> str:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        raise AssertionError("submission should be cancelled")

    main.client.create_reference_video = submit
    dispatcher = VideoSubmissionDispatcher(
        store=main.store,
        uploads=main.uploads,
        client=main.client,
        concurrency=1,
        audit=main.audit_event,
    )
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher if active else None)
    if active:
        main.store.retry_submitted_task(
            record.id,
            expected_upstream_task_id=record.upstream_task_id,
            payload=record.submission_payload,
        )
        await dispatcher.start()
    try:
        if active:
            await asyncio.wait_for(started.wait(), 1)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=main.app), base_url="http://test"
        ) as api:
            deleted = await api.delete(
                f"/api/v3/contents/generations/tasks/{record.id}",
                headers={"Authorization": f"Bearer {main.settings.sd2api_api_key}"},
            )
        assert deleted.status_code == 200
        assert cancelled.is_set() == active
        assert main.store.get(record.id) is None
        assert not source.exists()
        assert not list(main.uploads.root.iterdir())
    finally:
        await dispatcher.stop()


@pytest.mark.asyncio
async def test_submission_worker_survives_cancelled_task(tmp_path: Path) -> None:
    started = asyncio.Event()

    class FakeClient:
        calls = 0

        async def create_text_video(self, **kwargs: object) -> str:
            self.calls += 1
            if self.calls == 1:
                started.set()
                await asyncio.Event().wait()
            return "upstream-second"

    task_store = TaskStore(str(tmp_path / "cancel-submission.db"))
    for task_id in ("video_first", "video_second"):
        task_store.create_submission(
            task_id=task_id,
            model="seedance-2.0",
            prompt=task_id,
            seconds=5,
            size="720x1280",
            api_key_mask=None,
            idempotency_key_hash=None,
            payload={"mode": "text", "media": []},
        )
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
        client=FakeClient(),
        concurrency=1,
        audit=lambda *args, **kwargs: None,
    )
    await dispatcher.start()
    await asyncio.wait_for(started.wait(), timeout=1)

    await dispatcher.cancel("video_first")
    task_store.delete("video_first")
    for _ in range(100):
        second = task_store.get("video_second")
        if second and second.upstream_task_id:
            break
        await asyncio.sleep(0.01)
    await dispatcher.stop()

    second = task_store.get("video_second")
    assert second is not None
    assert second.upstream_task_id == "upstream-second"


def protocol_session() -> ProtocolSession:
    return ProtocolSession.from_dict(
        {
            "version": 1,
            "captured_at": 1,
            "device_id": "device-123",
            "fp_id": "0123456789abcdef0123456789abcdef",
            "sec_ch_ua": '"Chromium";v="151", "Not=A?Brand";v="99"',
            "sec_ch_ua_mobile": "?0",
            "sec_ch_ua_platform": '"Windows"',
            "user_agent": "Protocol Test Browser",
            "cookies": [
                {
                    "name": "sessionid",
                    "value": "session-value",
                    "domain": ".tiktok.com",
                    "path": "/",
                },
                {
                    "name": "csrftoken",
                    "value": "csrf-value",
                    "domain": ".tiktok.com",
                    "path": "/",
                },
                {
                    "name": "s_aio_client_id",
                    "value": "old-advertiser",
                    "domain": ".tiktok.com",
                    "path": "/",
                },
            ],
        }
    )


@pytest.mark.asyncio
async def test_protocol_real_client_uses_chrome_impersonation_backend() -> None:
    client = ProtocolTikTokClient(
        Settings(), protocol_session(), account_id="account-a"
    )
    raw = await client._get_client()
    assert isinstance(raw, CurlAsyncSession)
    assert raw.impersonate == "chrome"
    await client.close()


@pytest.mark.asyncio
async def test_protocol_client_uses_isolated_subaccount_cookie_and_login_headers() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={"BaseResp": {"StatusCode": 0}, "account": {"aioClientID": "123456789012"}},
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    await client.validate()
    await client.close()

    request = requests[0]
    assert "device_id" not in request.url.params
    assert request.headers["x-csrftoken"] == "csrf-value"
    assert request.headers["x-fp-id"] == "0123456789abcdef0123456789abcdef"
    assert request.headers["sec-ch-ua"] == '"Chromium";v="151", "Not=A?Brand";v="99"'
    assert request.headers["sec-ch-ua-mobile"] == "?0"
    assert request.headers["sec-ch-ua-platform"] == '"Windows"'
    assert request.headers["user-agent"] == "Protocol Test Browser"
    assert request.headers["x-creative-source"] == "CreativeStudio/MiniApp/ImageToVideo"
    assert "s_aio_client_id=123456789012" in request.headers["cookie"]
    assert "old-advertiser" not in request.headers["cookie"]


@pytest.mark.asyncio
async def test_protocol_http_error_preserves_upstream_code_and_message() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={
                "BaseResp": {
                    "StatusCode": "daily-quota-code",
                    "StatusMessage": "Daily generation limit reached",
                }
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_text_video(
            prompt="quota", model="seedance-2.0", duration=5
        )
    await client.close()
    assert error.value.status_code == 429
    assert error.value.code == "daily-quota-code"
    assert str(error.value) == "Daily generation limit reached"
    assert error.value.context == {
        "request_method": "POST",
        "request_path": "/creative_bff_i18n/api/cue/t2v/create_generate_task",
        "upstream_status": 429,
        "response_excerpt": (
            '{"BaseResp":{"StatusCode":"daily-quota-code",'
            '"StatusMessage":"Daily generation limit reached"}}'
        ),
        "upstream_model_id": "5000005",
        "execution_path": "protocol_t2v",
        "requested_media_counts": {"image": 0, "video": 0, "audio": 0, "total": 0},
        "uploaded_media_counts": {"image": 0, "video": 0, "audio": 0, "total": 0},
        "empty_media": True,
    }


def test_invalid_subaccount_takes_precedence_over_http_authentication() -> None:
    for exc in (
        tiktok_subaccount_invalid_error(),
        TikTokUpstreamError("INVALID ACCOUNT", status_code=401, code="10001106"),
    ):
        assert is_tiktok_subaccount_invalid(exc)
        assert not is_tiktok_authentication_error(exc)
    for message in ("InvalidLogin", "Invalid Login", "Login Required"):
        assert not is_tiktok_subaccount_invalid(RuntimeError(message))


@pytest.mark.parametrize(
    ("status", "payload"),
    [
        (401, {"code": 10001106, "message": "Invalid Account"}),
        (
            401,
            {"BaseResp": {"StatusCode": "10001106", "StatusMessage": "Invalid Account"}},
        ),
        (403, {"status_code": 10001106, "msg": "Invalid Account"}),
        (400, {"statusCode": 10001106, "status_message": "Invalid Account"}),
        (200, {"code": 10001106, "message": "Invalid Account"}),
    ],
)
@pytest.mark.asyncio
async def test_protocol_invalid_account_is_scoped_to_subaccount(
    status: int, payload: dict[str, Any]
) -> None:
    response = httpx.Response(status, json={**payload, "request_id": "request-1"})
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="parent",
        advertiser_id="removed",
        transport=httpx.MockTransport(lambda request: response),
    )
    path = "/creative_bff_i18n/api/cue/upload/token"
    with pytest.raises(TikTokUpstreamError) as error:
        await client._request("POST", path)
    await client.close()
    assert error.value.status_code == 403
    assert error.value.code == "tiktok_subaccount_invalid"
    assert str(error.value) == "Invalid Account"
    assert not is_tiktok_authentication_error(error.value)
    assert error.value.context == {
        "request_method": "POST",
        "request_path": path,
        "upstream_status": status,
        "response_excerpt": response.text,
        "upstream_code": "10001106",
        "upstream_request_id": "request-1",
    }


@pytest.mark.parametrize(
    ("advertiser_id", "body"),
    [
        ("sub-a", '{"code":10001106,"message":"Login Required"}'),
        (None, '{"code":10001106,"message":"Invalid Account"}'),
        ("sub-a", '{"code":10001106}'),
        ("sub-a", '{"message":"InvalidLogin"}'),
        ("sub-a", ""),
        ("sub-a", "<html>Login Required</html>"),
        ("sub-a", '["Invalid Account"]'),
    ],
)
@pytest.mark.asyncio
async def test_protocol_other_401_responses_still_expire_session(
    advertiser_id: str | None, body: str
) -> None:
    response = httpx.Response(401, text=body, headers={"x-tt-logid": "log-1"})
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="parent",
        advertiser_id=advertiser_id,
        transport=httpx.MockTransport(lambda request: response),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.validate()
    await client.close()
    assert error.value.status_code == 401
    assert error.value.code == "tiktok_authentication_error"
    assert str(error.value) == "TikTok session expired; the account must log in again"
    assert is_tiktok_authentication_error(error.value)
    assert error.value.context["upstream_request_id"] == "log-1"
    assert error.value.context["upstream_status"] == 401


@pytest.mark.asyncio
async def test_protocol_invalid_login_business_error_is_authentication_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "BaseResp": {
                    "StatusCode": "38001001",
                    "StatusMessage": "InvalidLogin",
                }
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.validate()
    await client.close()

    assert error.value.status_code == 401
    assert error.value.code == "tiktok_authentication_error"
    assert str(error.value) == (
        "TikTok session expired; the account must log in again"
    )


@pytest.mark.asyncio
async def test_refresh_subaccounts_clears_session_on_invalid_login(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "refresh-invalid-login.db"))
    store.create_account(account_id="expired", name="Expired")
    store.update_account(
        "expired",
        session_ciphertext="stored-session",
        session_updated_at=int(time.time()),
        login_state="logged_in",
    )
    pool = BrowserPoolClient(Settings(), store)

    class InvalidLoginClient:
        load = 0

        async def discover_subaccounts(self) -> list[dict[str, Any]]:
            raise TikTokUpstreamError(
                "InvalidLogin",
                status_code=502,
                code="38001001",
            )

    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: InvalidLoginClient()
    )

    with pytest.raises(TikTokUpstreamError) as error:
        await pool.refresh_subaccounts("expired")

    assert error.value.status_code == 401
    assert error.value.code == "tiktok_authentication_error"
    account = store.get_account("expired")
    assert account is not None
    assert account["login_state"] == "pending"
    assert account["session_available"] is False
    assert account["last_error"] == (
        "TikTok session expired; the account must log in again"
    )


@pytest.mark.asyncio
async def test_protocol_status_two_is_running_until_zero_with_vid() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "draft_infos": [
                        {
                            "taskId": "task-running",
                            "draftTaskStatus": 2,
                            "renderTaskStatus": 2,
                            "vid": "",
                            "generateErrorCode": None,
                            "generateErrorMessage": None,
                        }
                    ]
                },
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.check_task("task-running")
    await client.close()
    assert result.status == "running"
    assert result.progress == 50
    assert result.error_code is None


@pytest.mark.asyncio
async def test_protocol_task_check_discovers_draft_by_exact_history_task_alias() -> None:
    advertiser_id = "123456789012"
    video_url = "https://example.com/generated.mp4"
    matched = {
        "id": "draft-matched",
        "taskId": "foundry-matched",
        "AIOId": advertiser_id,
        "draftTaskStatus": 2,
        "renderTaskStatus": 2,
        "vid": "",
        "extra": json.dumps(
            {
                "vg_async_task": {
                    "async_task_id": "submit-matched",
                    "foundry_task_id": "foundry-matched",
                    "generation": {"status": "RUNNING"},
                }
            }
        ),
    }
    other_task = {
        **matched,
        "id": "draft-other-task",
        "taskId": "submit-matched-suffix",
        "draftTaskStatus": 3,
        "renderTaskStatus": 3,
        "extra": json.dumps(
            {"vg_async_task": {"async_task_id": "prefix-submit-matched"}}
        ),
    }
    other_advertiser = {
        **matched,
        "id": "draft-other-advertiser",
        "AIOId": "987654321098",
        "draftTaskStatus": 3,
        "renderTaskStatus": 3,
    }
    requests: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        requests.append(path)
        if path.endswith("/generate-task/check"):
            assert request.method == "POST"
            assert json.loads(request.content) == {"taskId": "submit-matched"}
            return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})
        if path.endswith("/history/tasks"):
            assert request.method == "POST"
            assert json.loads(request.content) == {"pageOffset": 0, "pageLimit": 50}
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "draft_infos": [other_task, other_advertiser, matched],
                        "pageOffset": 0,
                        "pageLimit": 50,
                        "total": 3,
                    },
                },
            )
        assert path.endswith("/history/task/detail")
        assert request.method == "GET"
        assert request.url.params["draftId"] == "draft-matched"
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    **matched,
                    "draftTaskStatus": 0,
                    "renderTaskStatus": 0,
                    "vid": "video-matched",
                    "MainUrl": video_url,
                    "extra": json.dumps(
                        {
                            "vg_async_task": {
                                "async_task_id": "submit-matched",
                                "foundry_task_id": "foundry-matched",
                                "generation": {"status": "SUCCEEDED"},
                            }
                        }
                    ),
                },
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id=advertiser_id,
        transport=httpx.MockTransport(handler),
    )
    result = await client.check_task("submit-matched")
    await client.close()

    assert [path.removeprefix("/creative_bff_i18n/api/cue") for path in requests] == [
        "/generate-task/check",
        "/history/tasks",
        "/history/task/detail",
    ]
    assert result.id == "submit-matched"
    assert result.draft_id == "draft-matched"
    assert result.status == "succeeded"
    assert result.video_url == video_url


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("returned_draft", "returned_task"),
    [
        ("draft-different", "submit-matched"),
        ("draft-matched", "submit-different"),
    ],
    ids=["different-draft", "different-task"],
)
async def test_protocol_task_check_rejects_mismatched_detail(
    returned_draft: str, returned_task: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/history/task/detail"):
            assert request.url.params["draftId"] == "draft-matched"
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "id": returned_draft,
                        "taskId": returned_task,
                        "AIOId": "123456789012",
                        "draftTaskStatus": 0,
                        "renderTaskStatus": 0,
                        "vid": "video-different",
                        "MainUrl": "https://example.com/unrelated.mp4",
                    },
                },
            )
        assert request.url.path.endswith(("/generate-task/check", "/history/tasks"))
        return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.check_task("submit-matched", draft_id="draft-matched")
    await client.close()

    assert result.status == "queued"
    assert result.video_url is None


@pytest.mark.asyncio
async def test_protocol_task_check_retries_http_5xx_three_times(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path.endswith("/history/tasks"):
            return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})
        assert request.url.path.endswith("/generate-task/check")
        calls += 1
        if calls <= 3:
            return httpx.Response(502, json={})
        return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.check_task("task-retry")
    await client.close()

    assert result.status == "queued"
    assert calls == 4
    assert sleeps == [0.5, 1.0, 1.5]


@pytest.mark.asyncio
async def test_protocol_task_check_returns_last_5xx_after_three_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(504, json={})

    async def fake_sleep(delay: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.check_task("task-retry-exhausted")
    await client.close()

    assert calls == 4
    assert error.value.status_code == 504
    assert error.value.code == "tiktok_http_504"


def capacity_limit_response() -> dict[str, Any]:
    return {
        "errno": 142901,
        "error_code": "reached_max_replica_limit",
        "error_message": "Function has reached its max replica limit.",
        "request_id": "20261111180432642714F1275240092FCD",
    }


def test_capacity_rejection_requires_explicit_replica_limit_response() -> None:
    matched = TikTokUpstreamError(
        "TikTok returned HTTP 500",
        status_code=500,
        code="tiktok_http_500",
    ).with_context(response_excerpt=json.dumps(capacity_limit_response()))
    generic = TikTokUpstreamError(
        "TikTok returned HTTP 500",
        status_code=500,
        code="tiktok_http_500",
    ).with_context(response_excerpt='{"error_code":"internal_error"}')

    assert tiktok_capacity_rejection_details(matched) == {
        "capacity_errno": 142901,
        "capacity_error_code": "reached_max_replica_limit",
        "capacity_error_message": "Function has reached its max replica limit.",
        "capacity_request_id": "20261111180432642714F1275240092FCD",
    }
    assert tiktok_capacity_rejection_details(generic) is None


@pytest.mark.asyncio
async def test_protocol_upload_token_retries_explicit_capacity_rejection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= 3:
            return httpx.Response(500, json=capacity_limit_response())
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "AccessKeyID": "access",
                    "SecretAccessKey": "secret",
                    "SessionToken": "session-token",
                },
            },
        )

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    token = await client._upload_token()
    await client.close()

    assert token["SessionToken"] == "session-token"
    assert calls == 4
    assert sleeps == [1.0, 2.0, 4.0]


@pytest.mark.asyncio
async def test_protocol_create_task_retries_explicit_capacity_rejection_without_reupload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= 3:
            return httpx.Response(500, json=capacity_limit_response())
        return httpx.Response(200, json={"code": 0, "data": {"taskId": "task-ok"}})

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    task_id = await client._create_task("/create", {"prompt": "test"})
    await client.close()

    assert task_id == "task-ok"
    assert calls == 4
    assert sleeps == [1.0, 2.0, 4.0]


@pytest.mark.asyncio
async def test_protocol_create_task_does_not_retry_generic_http_500(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500, json={"error_code": "internal_error"})

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client._create_task("/create", {"prompt": "test"})
    await client.close()

    assert error.value.code == "tiktok_http_500"
    assert calls == 1
    assert sleeps == []


@pytest.mark.asyncio
async def test_protocol_capacity_retry_exhaustion_preserves_provider_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500, json=capacity_limit_response())

    async def fake_sleep(delay: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client._create_task("/create", {"prompt": "test"})
    await client.close()

    assert calls == 4
    assert error.value.code == UPSTREAM_CAPACITY_CODE
    assert str(error.value) == UPSTREAM_CAPACITY_MESSAGE
    assert error.value.context["capacity_operation"] == "create_task"
    assert error.value.context["capacity_retry_attempts"] == 3
    assert error.value.context["capacity_error_code"] == (
        "reached_max_replica_limit"
    )
    assert error.value.context["capacity_request_id"] == (
        "20261111180432642714F1275240092FCD"
    )
    assert error.value.context["original_upstream_code"] == "tiktok_http_500"


@pytest.mark.asyncio
async def test_protocol_task_check_retries_transport_error_without_exposing_ssl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        if request.url.path.endswith("/history/tasks"):
            return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})
        assert request.url.path.endswith("/generate-task/check")
        calls += 1
        if calls <= 3:
            raise httpx.ConnectError("SSL handshake failed", request=request)
        return httpx.Response(200, json={"code": 0, "data": {"draft_infos": []}})

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.check_task("task-transport-retry")
    await client.close()

    assert result.status == "queued"
    assert calls == 4
    assert sleeps == [0.5, 1.0, 1.5]


@pytest.mark.asyncio
async def test_protocol_validate_retries_tiktok_internal_rpc_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls <= 2:
            return httpx.Response(
                200,
                json={
                    "code": 50000,
                    "message": (
                        "biz error: remote or network error[remote]: "
                        "error_code=1204 cds_key=THRIFT_EGRESS reason=request timeout"
                    ),
                },
            )
        return httpx.Response(200, json={"code": 0, "data": {}})

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.validate()
    await client.close()

    assert result["code"] == 0
    assert calls == 3
    assert sleeps == [0.5, 1.0]


@pytest.mark.asyncio
async def test_protocol_capability_read_retries_upstream_out_of_memory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    account_info_calls = 0
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal account_info_calls
        if request.url.path.endswith("ClientGetAccountInfo"):
            account_info_calls += 1
            if account_info_calls <= 3:
                return httpx.Response(
                    200,
                    json={
                        "code": 5,
                        "message": "Error 5: Out of memory (Needed 8384576 bytes)",
                    },
                )
            return httpx.Response(
                200,
                json={"code": 0, "data": {"account": {"aioClientID": "aio-a"}}},
            )
        if request.url.path.endswith("QueryCreditAccount"):
            return httpx.Response(200, json={"code": 0, "data": {"Credits": 100}})
        if request.url.path.endswith("get_miniapp_permission_with_allowlist"):
            return httpx.Response(
                200,
                json={"code": 0, "data": {"allowlist": ["cue_mini_i2v_seedance_2"]}},
            )
        return httpx.Response(
            200,
            json={"code": 0, "data": {"user_segment_tier": "T1"}},
        )

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="aio-a",
        transport=httpx.MockTransport(handler),
    )
    result = await client.account_capabilities()
    await client.close()

    assert result == {
        "advertiser_id": "aio-a",
        "credits": 100,
        "credit_frozen": False,
        "credit_frozen_reason": None,
        "seedance_access": True,
    }
    assert account_info_calls == 4
    assert sleeps == [0.5, 1.0, 1.5]


@pytest.mark.asyncio
async def test_protocol_capabilities_include_credit_account_frozen_state() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("ClientGetAccountInfo"):
            return httpx.Response(
                200,
                json={"code": 0, "data": {"account": {"aioClientID": "aio-a"}}},
            )
        if request.url.path.endswith("QueryCreditAccount"):
            return httpx.Response(
                200,
                json={
                    "BaseResp": {"StatusCode": 0, "StatusMessage": ""},
                    "credits": "3455",
                    "bonus": "0",
                    "frozen": True,
                    "frozen_reason": "cue_credit_frozen_reason_1",
                },
            )
        if request.url.path.endswith("get_miniapp_permission_with_allowlist"):
            return httpx.Response(
                200,
                json={"code": 0, "data": {"allowlist": ["cue_mini_i2v_seedance_2"]}},
            )
        return httpx.Response(
            200,
            json={"code": 0, "data": {"user_segment_tier": "T1"}},
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="aio-a",
        transport=httpx.MockTransport(handler),
    )

    result = await client.account_capabilities()
    await client.close()

    assert result == {
        "advertiser_id": "aio-a",
        "credits": 3455,
        "credit_frozen": True,
        "credit_frozen_reason": "cue_credit_frozen_reason_1",
        "seedance_access": True,
    }


@pytest.mark.asyncio
async def test_protocol_task_check_does_not_retry_business_error() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"code": 10001202, "message": "Task rejected"},
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.check_task("task-business-error")
    await client.close()

    assert calls == 1
    assert error.value.code == "10001202"


@pytest.mark.asyncio
async def test_refresh_keeps_cached_status_after_transient_retries_are_exhausted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "cached-status.db"))
    record = task_store.create(
        task_id="video-cached",
        api="openai",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        account_id="account-a",
        advertiser_id="aio-a",
    )
    events: list[dict[str, Any]] = []

    class Client:
        async def check_task(self, _task_id: str) -> UpstreamTask:
            raise TikTokUpstreamError(
                "TikTok request temporarily failed",
                status_code=503,
                code="tiktok_transport_error",
            )

    monkeypatch.setattr(main, "client", Client())
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(
        main,
        "audit_event",
        lambda *args, **kwargs: events.append({"args": args, **kwargs}),
    )

    refreshed = await main.refresh(record)

    assert refreshed == record
    assert refreshed.status == "queued"
    assert len(events) == 1
    assert events[0]["details"] == {"error_code": "tiktok_transport_error"}


def test_video_status_hides_poll_auth_failure_and_later_completes_same_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "poll-auth-cache.db"))
    task_store.create_submission(
        task_id="video_poll_auth",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video_poll_auth")
    task_store.complete_submission(
        "video_poll_auth",
        upstream_task_id="tiktok-task-123",
        account_id="account-a",
        advertiser_id="aio-a",
    )
    task_store.update("video_poll_auth", status="running", progress=50)
    events: list[dict[str, Any]] = []

    class Client:
        calls = 0

        async def check_task(self, task_id: str) -> UpstreamTask:
            assert task_id == "tiktok-task-123"
            self.calls += 1
            if self.calls == 1:
                raise TikTokUpstreamError(
                    "TikTok session expired; the account must log in again",
                    status_code=401,
                    code="tiktok_authentication_error",
                )
            return UpstreamTask(
                id=task_id,
                status="succeeded",
                progress=100,
                video_url="https://example.com/video.mp4",
            )

    class Dispatcher:
        wake_calls = 0

        def wake(self) -> None:
            self.wake_calls += 1

    fake_client = Client()
    dispatcher = Dispatcher()
    monkeypatch.setattr(main, "client", fake_client)
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)
    monkeypatch.setattr(
        main,
        "audit_event",
        lambda *args, **kwargs: events.append({"args": args, **kwargs}),
    )
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    unavailable = api.get("/v1/videos/video_poll_auth", headers=headers)

    assert unavailable.status_code == 200
    assert unavailable.json()["id"] == "video_poll_auth"
    assert unavailable.json()["status"] == "in_progress"
    cached = task_store.get("video_poll_auth")
    assert cached is not None
    assert cached.upstream_task_id == "tiktok-task-123"
    assert cached.submission_status == "submitted"
    assert dispatcher.wake_calls == 0
    assert events == [
        {
            "args": ("warning", "video", "TikTok 任务查询认证失效，保留上次任务状态"),
            "account_id": "account-a",
            "task_id": "video_poll_auth",
            "details": {
                "advertiser_id": "aio-a",
                "upstream_task_id": "tiktok-task-123",
                "error_code": "tiktok_authentication_error",
                "error": "TikTok session expired; the account must log in again",
            },
        }
    ]

    completed = api.get("/v1/videos/video_poll_auth", headers=headers)

    assert completed.status_code == 200
    assert completed.json()["id"] == "video_poll_auth"
    assert completed.json()["status"] == "completed"
    saved = task_store.get("video_poll_auth")
    assert saved is not None
    assert saved.upstream_task_id == "tiktok-task-123"
    assert saved.video_url == "https://example.com/video.mp4"


@pytest.fixture
def staged_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TaskRecord, Path]:
    import sd2api.main as main

    store = TaskStore(str(tmp_path / "refresh.db"))
    uploads = UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads")))
    source = uploads.root / "reference.png"
    source.write_bytes(png_bytes())
    store.create_account(account_id="parent", name="Parent")
    store.upsert_subaccounts("parent", [{"advertiser_id": "sub-a"}])
    task = store.create_submission(
        task_id="video-refresh",
        model="seedance-2.0",
        prompt="refresh with a staged reference",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={
            "mode": "reference",
            "media": [{"kind": "image", "source": "path", "value": str(source)}],
        },
    )
    store.claim_submission(task.id)
    store.complete_submission(
        task.id,
        upstream_task_id="browser_first",
        account_id="parent",
        advertiser_id="sub-a",
    )
    record = store.update(task.id, status="running", progress=50)
    client = Mock()
    client.check_task = AsyncMock(
        return_value=UpstreamTask(
            id="browser_first",
            status="failed",
            error_code="10040266",
            error_message="DISPATCH_TICKET_EXPIRED",
        )
    )
    monkeypatch.setattr(main, "store", store)
    monkeypatch.setattr(main, "uploads", uploads)
    monkeypatch.setattr(main, "client", client)
    monkeypatch.setattr(main, "submission_dispatcher", Mock())
    return record, source


def test_admin_refresh_requeues_dispatch_timeout_with_staged_media(
    staged_task: tuple[TaskRecord, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    record, source = staged_task
    refresh = AsyncMock(wraps=main.refresh)
    monkeypatch.setattr(main, "refresh", refresh)
    key = main.settings.sd2api_admin_key or main.settings.sd2api_api_key
    response = TestClient(main.app).get(
        "/admin/tasks?refresh_pending=true", headers={"Authorization": f"Bearer {key}"}
    )

    assert response.status_code == 200
    refresh.assert_awaited_once_with(record)
    assert response.json()["data"][0]["status"] == "queued"
    saved = main.store.get(record.id)
    assert saved.status == saved.submission_status == "queued"
    assert saved.submission_payload == {
        **record.submission_payload,
        "terminal_dispatch_ticket_expired_retries": 1,
    }
    assert source.exists()
    main.submission_dispatcher.wake.assert_called_once_with()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "message", "counter"),
    [
        ("10040266", "DISPATCH_TICKET_EXPIRED", "terminal_dispatch_ticket_expired_retries"),
        ("10040209", "ResourceUnavailable", "terminal_resource_unavailable_retries"),
        ("10043101", "RPM limit exceeded", "terminal_rpm_retries"),
        ("task_not_found", "lost browser task", "browser_task_recovery_retries"),
        ("task_not_found", "recovery exhausted", None),
        ("10001303", "Invalid request", None),
        (None, None, None),
    ],
)
async def test_refresh_uses_full_payload_for_compact_record(
    staged_task: tuple[TaskRecord, Path],
    code: str | None,
    message: str | None,
    counter: str | None,
) -> None:
    import sd2api.main as main

    record, source = staged_task
    if code == "task_not_found" and not counter:
        main.store.update(
            record.id,
            submission_payload={
                **record.submission_payload,
                "browser_task_recovery_retries": main.BROWSER_TASK_RECOVERY_MAX_RETRIES,
            },
        )
    (compact,) = main.store.list(include_large_fields=False)
    assert compact.submission_payload is None
    if code == "10043101":
        main.store.prune_missing_subaccounts("parent", ["sub-b"])
        assert main.store.list_subaccounts("parent") == []
    if code == "task_not_found":
        main.client.check_task.side_effect = TikTokUpstreamError(
            message, code=code, status_code=404
        )
    else:
        main.client.check_task.return_value = UpstreamTask(
            id="browser_first",
            status="failed" if code else "succeeded",
            progress=100,
            error_code=code,
            error_message=message,
        )

    result = await main.refresh(compact)
    assert result == main.store.get(record.id)
    if counter:
        assert result.status == result.submission_status == "queued"
        assert result.submission_payload == {**record.submission_payload, counter: 1}
        assert source.exists()
        main.submission_dispatcher.wake.assert_called_once_with()
    else:
        assert result.status == ("failed" if code else "succeeded")
        assert result.error_code == ("browser_task_lost" if code == "task_not_found" else code)
        assert result.submission_payload is None
        assert not source.exists()
        main.submission_dispatcher.wake.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("dispatch_expired", [True, False], ids=["retry", "running"])
async def test_concurrent_refresh_polls_once(
    staged_task: tuple[TaskRecord, Path], dispatch_expired: bool
) -> None:
    import sd2api.main as main

    record, source = staged_task

    async def poll(task_id: str) -> UpstreamTask:
        await asyncio.sleep(0)  # Let the second caller enter refresh during the poll.
        if dispatch_expired:
            return main.client.check_task.return_value
        return UpstreamTask(id=task_id, status="running", progress=70)

    main.client.check_task.side_effect = poll
    first, second = await asyncio.gather(main.refresh(record), main.refresh(record))
    assert first == second == main.store.get(record.id)
    main.client.check_task.assert_awaited_once_with(record.upstream_task_id)
    if dispatch_expired:
        assert first.status == first.submission_status == "queued"
        assert first.submission_payload["terminal_dispatch_ticket_expired_retries"] == 1
        main.submission_dispatcher.wake.assert_called_once_with()
        assert [event.message for event in main.store.list_events()] == [
            "TikTok 调度排队超时，已重新排队提交",
            "TikTok 调度排队超时",
        ]
    else:
        assert first.status == "running" and first.progress == 70
        main.submission_dispatcher.wake.assert_not_called()
        assert not main.store.list_events()
    assert source.exists()
    assert not main._refresh_locks


@pytest.mark.asyncio
async def test_refresh_lock_allows_other_tasks_and_releases_cancelled_waiters(
    staged_task: tuple[TaskRecord, Path],
) -> None:
    import sd2api.main as main

    record, _ = staged_task
    other = main.store.create(
        task_id="other", api="seedance", model=record.model, prompt="other", seconds=5
    )
    async with main._task_refresh_lock(record.id):
        waiter = asyncio.create_task(main.refresh(record))
        await asyncio.sleep(0)
        assert not waiter.done()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        main.client.check_task.return_value = UpstreamTask(id=other.id, status="running")
        assert (await asyncio.wait_for(main.refresh(other), 1)).status == "running"
        main.client.check_task.assert_awaited_once_with(other.id)
    assert not main._refresh_locks


@pytest.mark.asyncio
@pytest.mark.parametrize("race", ["browser_task_lost", "other_terminal_write", "rpm"])
async def test_stale_refresh_skips_cleanup_audit_and_cooldown(
    staged_task: tuple[TaskRecord, Path], race: str
) -> None:
    import sd2api.main as main

    record, source = staged_task
    if race == "browser_task_lost":
        record = main.store.update(
            record.id,
            submission_payload={
                **record.submission_payload,
                "browser_task_recovery_retries": main.BROWSER_TASK_RECOVERY_MAX_RETRIES,
            },
        )

    async def poll(task_id: str) -> UpstreamTask:
        if race == "other_terminal_write":
            main.store.update(record.id, status="succeeded", submission_payload=None)
            return UpstreamTask(id=task_id, status="succeeded")
        main.store.retry_submitted_task(
            record.id,
            expected_upstream_task_id=task_id,
            payload=record.submission_payload,
        )
        if race == "browser_task_lost":
            raise TikTokUpstreamError("lost task", status_code=404, code="task_not_found")
        return UpstreamTask(id=task_id, status="failed", error_message="RPM limit exceeded")

    main.client.check_task.side_effect = poll
    assert await main.refresh(record) == main.store.get(record.id)
    assert source.exists()
    assert not main.store.count_events(level="success")
    assert not main.store.count_events(level="error")
    assert not main.store.list_subaccounts("parent")[0]["rate_limited_until"]
    main.submission_dispatcher.wake.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "message"), [("10040209", "ResourceUnavailable"), ("10043101", "RPM limit")]
)
async def test_failed_refresh_is_cached_and_force_poll_cannot_retry(
    staged_task: tuple[TaskRecord, Path],
    monkeypatch: pytest.MonkeyPatch,
    code: str,
    message: str,
) -> None:
    import sd2api.main as main

    record, _ = staged_task
    failed = main.store.update(record.id, status="failed", error_code="10001303")
    assert await main.refresh(record) == failed
    main.client.check_task.assert_not_awaited()
    retry = Mock(wraps=main.store.retry_submitted_task)
    monkeypatch.setattr(main.store, "retry_submitted_task", retry)
    main.client.check_task.return_value = UpstreamTask(
        id="browser_first", status="failed", error_code=code, error_message=message
    )
    assert (await main.refresh(failed, force=True)).status == "failed"
    main.client.check_task.assert_awaited_once_with(record.upstream_task_id)
    retry.assert_not_called()


@pytest.mark.asyncio
async def test_refresh_reroutes_terminal_rpm_twice_then_exposes_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "terminal-rpm.db"))
    upload_manager = UploadManager(
        Settings(sd2api_upload_dir=str(tmp_path / "uploads"))
    )
    source = upload_manager.root / "source.png"
    source.write_bytes(png_bytes())
    for account_id, advertiser_id in (("account-a", "aio-a"), ("account-b", "aio-b")):
        task_store.create_account(account_id=account_id, name=account_id)
        task_store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "client",
                    "seedance_access": True,
                    "credits": 100,
                }
            ],
        )
        task_store.set_subaccount_enabled(account_id, advertiser_id, True)

    task_store.create_submission(
        task_id="video-rpm",
        model="seedance-2.0-fast",
        prompt="retry on another account",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={
            "mode": "reference",
            "media": [{"kind": "image", "source": "path", "value": str(source)}],
        },
    )
    task_store.claim_submission("video-rpm")
    record = task_store.complete_submission(
        "video-rpm",
        upstream_task_id="upstream-1",
        account_id="account-a",
        advertiser_id="aio-a",
    )

    class Client:
        async def check_task(self, task_id: str) -> UpstreamTask:
            return UpstreamTask(
                id=task_id,
                status="failed",
                progress=100,
                error_code="10043101",
                error_message=(
                    "provider_code=EndpointAccountRpmRateLimitExceeded "
                    "provider_message=RPM (Requests Per Minute) limit exceeded"
                ),
            )

    class Dispatcher:
        wakes = 0

        def wake(self) -> None:
            self.wakes += 1

    dispatcher = Dispatcher()
    monkeypatch.setattr(main, "client", Client())
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "uploads", upload_manager)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)

    first_retry = await main.refresh(record)
    assert first_retry.status == "queued"
    assert first_retry.upstream_task_id is None
    assert first_retry.submission_payload["terminal_rpm_retries"] == 1
    assert source.exists()
    assert int(
        task_store.list_subaccounts("account-a")[0]["rate_limited_until"] or 0
    ) > int(time.time())

    task_store.claim_submission("video-rpm")
    second_record = task_store.complete_submission(
        "video-rpm",
        upstream_task_id="upstream-2",
        account_id="account-b",
        advertiser_id="aio-b",
    )
    second_retry = await main.refresh(second_record)
    assert second_retry.status == "queued"
    assert second_retry.submission_payload["terminal_rpm_retries"] == 2
    assert int(
        task_store.list_subaccounts("account-b")[0]["rate_limited_until"] or 0
    ) > int(time.time())

    task_store.claim_submission("video-rpm")
    final_record = task_store.complete_submission(
        "video-rpm",
        upstream_task_id="upstream-3",
        account_id="account-a",
        advertiser_id="aio-a",
    )
    failed = await main.refresh(final_record)

    assert failed.status == "failed"
    assert failed.error_code == "10043101"
    assert failed.submission_payload is None
    assert not source.exists()
    assert dispatcher.wakes == 2


@pytest.mark.asyncio
async def test_refresh_retries_terminal_resource_unavailable_then_normalizes_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "resource-unavailable.db"))
    task_store.create_submission(
        task_id="video-resource-unavailable",
        model="seedance-2.0-fast",
        prompt="retry provider timeout",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )

    upstream_message = (
        "ResourceUnavailable: provider_code= provider_message=<html>"
        "<h1>504 Gateway Time-out</h1><center>TLB</center></html>"
    )

    class Client:
        calls = 0

        async def check_task(self, task_id: str) -> UpstreamTask:
            self.calls += 1
            return UpstreamTask(
                id=task_id,
                status="failed",
                progress=100,
                error_code="10040209",
                error_message=upstream_message,
                raw={"upstream_error": upstream_message},
            )

    class Dispatcher:
        wakes = 0

        def wake(self) -> None:
            self.wakes += 1

    events: list[dict[str, Any]] = []
    dispatcher = Dispatcher()
    client = Client()
    monkeypatch.setattr(main, "client", client)
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)
    monkeypatch.setattr(
        main,
        "audit_event",
        lambda *args, **kwargs: events.append({"args": args, **kwargs}),
    )

    for attempt in range(1, 4):
        task_store.claim_submission("video-resource-unavailable")
        submitted = task_store.complete_submission(
            "video-resource-unavailable",
            upstream_task_id=f"upstream-{attempt}",
            account_id=f"account-{attempt}",
            advertiser_id=f"aio-{attempt}",
        )
        retried = await main.refresh(submitted)
        assert retried.id == "video-resource-unavailable"
        assert retried.status == "queued"
        assert retried.upstream_task_id is None
        assert retried.submission_payload[
            "terminal_resource_unavailable_retries"
        ] == attempt

    task_store.claim_submission("video-resource-unavailable")
    final_submission = task_store.complete_submission(
        "video-resource-unavailable",
        upstream_task_id="upstream-4",
        account_id="account-4",
        advertiser_id="aio-4",
    )
    failed = await main.refresh(final_submission)

    assert failed.status == "failed"
    assert failed.error_code == UPSTREAM_UNAVAILABLE_CODE
    assert failed.error_message == UPSTREAM_UNAVAILABLE_MESSAGE
    assert failed.raw == {"upstream_error": upstream_message}
    assert failed.submission_payload is None
    assert dispatcher.wakes == 3
    assert client.calls == 4
    assert await main.refresh(failed) == failed
    assert client.calls == 4
    assert any(
        event.get("details", {}).get("upstream_code") == "10040209"
        and upstream_message in event.get("details", {}).get("upstream_message", "")
        for event in events
    )


@pytest.mark.asyncio
async def test_refresh_retries_terminal_dispatch_ticket_expired_twice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, subaccount_pool: BrowserPoolClient
) -> None:
    import sd2api.main as main

    pool = subaccount_pool
    task_store = pool.store
    task_store.set_subaccount_enabled("parent", "sub-b", False)
    subaccounts = task_store.list_subaccounts("parent")
    uploads = UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads")))
    source = uploads.root / "reference.png"
    source.write_bytes(png_bytes())
    payload = {
        "mode": "reference",
        "media": [{"kind": "image", "source": "path", "value": str(source)}],
    }
    task_id = "video-dispatch-timeout"
    task_store.create_submission(
        task_id=task_id,
        model="seedance-2.0",
        prompt="retry dispatch timeout",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload=payload,
    )
    task_store.claim_submission(task_id)
    task_store.complete_submission(
        task_id,
        upstream_task_id="upstream-0",
        draft_id="draft-0",
        account_id="parent",
        advertiser_id="sub-a",
    )
    record = task_store.update(task_id, status="running", progress=50)
    upstream_message = (
        "DISPATCH_TICKET_EXPIRED: dispatch ticket 13207215 ended: MAX_WAIT_EXCEEDED "
    )
    checks: list[str] = []
    submissions: list[bytes] = []
    wakes: list[str] = []

    async def check_task(upstream_id: str) -> UpstreamTask:
        checks.append(upstream_id)
        return UpstreamTask(
            id=upstream_id,
            status="failed",
            progress=100,
            error_code="10040266",
            error_message=upstream_message,
        )

    async def create_reference_video(*, media: list[StagedMedia], **kwargs: Any) -> str:
        submissions.append(Path(media[0].path).read_bytes())
        return f"upstream-{len(submissions)}"

    dispatcher = VideoSubmissionDispatcher(
        store=task_store, uploads=uploads, client=pool, concurrency=1, audit=main.audit_event
    )
    monkeypatch.setattr(pool, "check_task", check_task)
    monkeypatch.setattr(
        pool._protocol_client("parent", "sub-a"),
        "create_reference_video",
        create_reference_video,
    )
    monkeypatch.setattr(dispatcher, "wake", lambda: wakes.append("wake"))
    monkeypatch.setattr(main, "client", pool)
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "uploads", uploads)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)

    for retry in (1, 2):
        queued = await main.refresh(record)
        assert queued.id == task_id
        assert queued.status == queued.submission_status == "queued"
        assert queued.upstream_task_id is None
        assert queued.draft_id is None
        assert queued.submission_payload == {
            **payload,
            "terminal_dispatch_ticket_expired_retries": retry,
        }
        assert source.exists()
        assert task_store.list_subaccounts("parent") == subaccounts
        assert task_store.list_subaccount_model_limits("parent", "sub-a") == []
        assert wakes == ["wake"] * retry
        requeued, expired = task_store.list_events(level="warning", limit=2)
        assert expired.message == "TikTok 调度排队超时"
        assert expired.details == {
            "advertiser_id": "sub-a",
            "upstream_task_id": record.upstream_task_id,
            "retry": retry - 1,
            "max_retries": 2,
            "upstream_code": "10040266",
            "upstream_message": upstream_message,
        }
        assert requeued.message == "TikTok 调度排队超时，已重新排队提交"
        assert requeued.details["retry"] == retry

        await dispatcher._submit(task_id)
        saved = task_store.get(task_id)
        assert saved is not None
        assert saved.submission_status == "submitted"
        assert saved.upstream_task_id == f"upstream-{retry}"
        assert saved.advertiser_id == "sub-a"
        assert submissions == [source.read_bytes()] * retry

        # A concurrent poll for the old upstream ID must leave the new attempt intact.
        assert await main.refresh(record) == saved
        assert wakes == ["wake"] * retry
        assert task_store.queued_submission_ids() == []
        record = saved

    failed = await main.refresh(record)
    assert failed.status == "failed"
    assert failed.error_code == "10040266"
    assert failed.error_message == upstream_message
    assert failed.submission_payload is None
    assert not source.exists()
    assert task_store.list_subaccounts("parent") == subaccounts
    assert task_store.list_subaccount_model_limits("parent", "sub-a") == []
    assert len(wakes) == 2
    check_count = len(checks)
    warnings = task_store.count_events(level="warning")
    assert await main.refresh(failed) == failed
    assert len(checks) == check_count
    assert task_store.count_events(level="warning") == warnings


@pytest.mark.asyncio
@pytest.mark.parametrize("error_code", [None, "10040104"], ids=["message-only", "quota-code"])
async def test_refresh_dispatch_ticket_expired_without_submission_payload(
    monkeypatch: pytest.MonkeyPatch,
    subaccount_pool: BrowserPoolClient,
    error_code: str | None,
) -> None:
    import sd2api.main as main

    task_store = subaccount_pool.store
    task_store.create(
        task_id="video-no-payload",
        api="openai",
        model="seedance-2.0",
        prompt="no payload",
        seconds=5,
    )
    record = task_store.complete_submission(
        "video-no-payload",
        upstream_task_id="upstream-original",
        account_id="parent",
        advertiser_id="sub-a",
    )
    checks: list[str] = []

    async def check_task(task_id: str) -> UpstreamTask:
        checks.append(task_id)
        return UpstreamTask(
            id=task_id,
            status="failed",
            error_code=error_code,
            error_message="DISPATCH_TICKET_EXPIRED",
        )

    monkeypatch.setattr(subaccount_pool, "check_task", check_task)
    monkeypatch.setattr(main, "client", subaccount_pool)
    monkeypatch.setattr(main, "store", task_store)
    failed = await main.refresh(record)
    assert failed.status == "failed"
    assert failed.error_code == error_code
    assert failed.error_message == "DISPATCH_TICKET_EXPIRED"
    assert task_store.list_subaccount_model_limits("parent", "sub-a") == []
    assert task_store.queued_submission_ids() == []
    assert await main.refresh(failed) == failed
    assert checks == ["upstream-original"]
    await main.refresh(failed, force=True)
    assert checks == ["upstream-original", "upstream-original"]
    assert task_store.count_events(level="warning") == 1


@pytest.mark.asyncio
async def test_refresh_requeues_lost_browser_task_with_original_local_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "lost-browser-task.db"))
    upload_manager = UploadManager(
        Settings(sd2api_upload_dir=str(tmp_path / "uploads"))
    )
    source = Path(upload_manager.root) / "reference.png"
    source.write_bytes(png_bytes())
    task_store.create_submission(
        task_id="video-original",
        model="seedance-2.0-mini",
        prompt="recover browser task",
        seconds=11,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={
            "mode": "reference",
            "media": [{"kind": "image", "source": "path", "value": str(source)}],
        },
    )
    task_store.claim_submission("video-original")
    record = task_store.complete_submission(
        "video-original",
        upstream_task_id="browser_lost",
        account_id="account-a",
        advertiser_id="aio-a",
    )

    class Client:
        async def check_task(self, _task_id: str) -> UpstreamTask:
            raise TikTokUpstreamError(
                "Browser task 'browser_lost' is not present in this running browser session",
                status_code=404,
                code="task_not_found",
            )

    class Dispatcher:
        wakes = 0

        def wake(self) -> None:
            self.wakes += 1

    dispatcher = Dispatcher()
    monkeypatch.setattr(main, "client", Client())
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "uploads", upload_manager)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)

    recovered = await main.refresh(record)

    assert recovered.id == "video-original"
    assert recovered.status == "queued"
    assert recovered.submission_status == "queued"
    assert recovered.upstream_task_id is None
    assert recovered.account_id is None
    assert recovered.advertiser_id is None
    assert recovered.submission_payload["browser_task_recovery_retries"] == 1
    assert source.exists()
    assert dispatcher.wakes == 1


@pytest.mark.asyncio
async def test_upstream_exception_handler_hides_resource_unavailable_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sd2api.main as main

    events: list[dict[str, Any]] = []
    monkeypatch.setattr(
        main,
        "audit_event",
        lambda *args, **kwargs: events.append({"args": args, **kwargs}),
    )
    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/v1/videos",
            "query_string": b"",
            "headers": [],
            "scheme": "http",
            "server": ("testserver", 80),
            "client": ("testclient", 50000),
        }
    )
    upstream_message = (
        "ResourceUnavailable: provider_message=<h1>504 Gateway Time-out</h1>"
    )
    response = await main.handle_upstream_error(
        request,
        TikTokUpstreamError(upstream_message, code="10040209"),
    )

    assert response.status_code == 502
    assert json.loads(response.body) == {
        "error": {
            "message": UPSTREAM_UNAVAILABLE_MESSAGE,
            "type": "upstream_error",
            "param": None,
            "code": UPSTREAM_UNAVAILABLE_CODE,
        }
    }
    assert events[0]["details"] == {
        "code": "10040209",
        "message": upstream_message,
        "path": "/v1/videos",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("starting_status", "retries"),
    [("running", 0), ("failed", 0), ("running", 2)],
    ids=["failover", "historical-failure", "retries-exhausted"],
)
async def test_refresh_handles_terminal_daily_quota(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    starting_status: str,
    retries: int,
) -> None:
    import sd2api.main as main

    now = 2_000_000_000
    monkeypatch.setattr(time, "time", lambda: now)
    task_store = TaskStore(str(tmp_path / "terminal-daily-quota.db"))
    configured = Settings(sd2api_upload_dir=str(tmp_path / "uploads"))
    upload_manager = UploadManager(configured)
    accounts = (("account-a", "aio-a"), ("account-b", "aio-b"))
    for account_id, advertiser_id in accounts:
        task_store.create_account(account_id=account_id, name=account_id)
        task_store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "client",
                    "seedance_access": True,
                    "credits": 100,
                }
            ],
        )
        task_store.set_subaccount_enabled(account_id, advertiser_id, True)

    pool = BrowserPoolClient(configured, task_store)
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=upload_manager,
        client=pool,
        concurrency=1,
        audit=main.audit_event,
    )
    quota_message = "User Generation Day Limit: limit_level=STRATEGY"
    submissions: list[str] = []
    wakes: list[str] = []
    status_checks: list[str] = []

    class ProtocolClient:
        load = 0

        def __init__(self, account_id: str) -> None:
            self.account_id = account_id

        async def create_text_video(self, **kwargs: Any) -> str:
            assert kwargs["model"] == "seedance-2.0"
            submissions.append(self.account_id)
            return "upstream-replacement"

    clients = {
        (account_id, advertiser_id): ProtocolClient(account_id)
        for account_id, advertiser_id in accounts
    }

    async def list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, task_store.list_subaccounts(account_id)
                ),
            }
            for account_id, _ in accounts
        ]

    async def check_task(task_id: str) -> UpstreamTask:
        status_checks.append(task_id)
        assert task_id == "upstream-original"
        return UpstreamTask(
            id=task_id,
            status="failed",
            progress=100,
            error_code="10040104",
            error_message=quota_message,
            draft_id="draft-original",
        )

    monkeypatch.setattr(pool, "list_accounts", list_accounts)
    monkeypatch.setattr(
        pool,
        "_protocol_client",
        lambda account_id, advertiser_id: clients[account_id, advertiser_id],
    )
    monkeypatch.setattr(pool, "check_task", check_task)
    monkeypatch.setattr(dispatcher, "wake", lambda: wakes.append("wake"))
    monkeypatch.setattr(main, "client", pool)
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "uploads", upload_manager)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)

    task_id = "video-daily-quota"
    payload: dict[str, Any] = {"mode": "text", "media": []}
    if retries:
        payload["terminal_daily_quota_retries"] = retries
    task_store.create_submission(
        task_id=task_id,
        model="seedance-2.0",
        prompt="retry after daily quota",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload=payload,
    )
    task_store.claim_submission(task_id)
    task_store.complete_submission(
        task_id,
        upstream_task_id="upstream-original",
        draft_id="draft-original",
        account_id="account-a",
        advertiser_id="aio-a",
    )
    if starting_status == "failed":
        record = task_store.update(
            task_id,
            status="failed",
            error_code="10040104",
            error_message=quota_message,
        )
    else:
        record = task_store.update(task_id, status=starting_status)

    refreshed = await main.refresh(record)

    if starting_status == "failed" or retries == 2:
        assert refreshed.id == task_id
        assert refreshed.status == "failed"
        assert refreshed.error_code == "10040104"
        assert refreshed.upstream_task_id == "upstream-original"
        assert task_store.queued_submission_ids() == []
        assert not wakes
        if starting_status == "failed":
            assert await main.refresh(record, force=True) == record
            assert not status_checks
            assert task_store.list_subaccount_model_limits("account-a", "aio-a") == []
        else:
            stale_poll = task_store.update(
                task_id,
                expected_upstream_task_id="upstream-original",
                require_active=True,
                status="running",
            )
            assert stale_poll == refreshed
            assert task_store.retry_submitted_task(
                task_id,
                expected_upstream_task_id="upstream-original",
                payload=payload,
            ) is None
        return

    assert refreshed.id == task_id
    assert refreshed.status == "queued"
    assert refreshed.submission_status == "queued"
    assert refreshed.upstream_task_id is None
    assert refreshed.draft_id is None
    assert refreshed.account_id is None
    assert refreshed.advertiser_id is None
    assert refreshed.submission_payload == {
        "mode": "text",
        "media": [],
        "terminal_daily_quota_retries": 1,
    }
    assert task_store.get_by_upstream_task_id("upstream-original") is None
    assert await main.refresh(record) == refreshed
    assert wakes == ["wake"]
    assert task_store.queued_submission_ids() == [task_id]

    (blocked,) = task_store.list_subaccount_model_limits("account-a", "aio-a")
    assert blocked["model"] == "seedance-2.0"
    assert blocked["quota_blocked_until"] == (now // 86400 + 1) * 86400
    assert blocked["quota_reason"] == quota_message
    (subaccount,) = pool._decorate_subaccounts(
        "account-a", task_store.list_subaccounts("account-a")
    )
    assert pool._subaccount_eligible(subaccount, "seedance-2.0-fast")

    await dispatcher._submit(task_id)

    assert submissions == ["account-b"]
    saved = task_store.get(task_id)
    assert saved is not None
    assert saved.id == task_id
    assert saved.submission_status == "submitted"
    assert saved.upstream_task_id == "upstream-replacement"
    assert saved.account_id == "account-b"
    assert saved.advertiser_id == "aio-b"
    assert await main.refresh(record) == saved
    assert wakes == ["wake"]
    assert task_store.queued_submission_ids() == []


@pytest.mark.asyncio
async def test_refresh_does_not_reroute_daily_limit_with_overlapping_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "daily-limit.db"))
    task_store.create_submission(
        task_id="video-daily",
        model="seedance-2.0",
        prompt="daily limit",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video-daily")
    record = task_store.complete_submission(
        "video-daily",
        upstream_task_id="upstream-daily",
        account_id="account-a",
        advertiser_id="aio-a",
    )

    class Client:
        async def check_task(self, task_id: str) -> UpstreamTask:
            return UpstreamTask(
                id=task_id,
                status="failed",
                progress=100,
                error_code="10043101",
                error_message="User Generation Day Limit: limit_level=STRATEGY",
            )

    monkeypatch.setattr(main, "client", Client())
    monkeypatch.setattr(main, "store", task_store)

    failed = await main.refresh(record)

    assert failed.status == "failed"
    assert failed.error_message == "User Generation Day Limit: limit_level=STRATEGY"
    assert failed.submission_payload is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("starting_status", "retries", "error_code", "error_message"),
    [
        ("running", 0, "10044200", "CREDIT_INSUFFICIENT: insufficient credits"),
        ("running", 0, "10049999", "CREDIT_INSUFFICIENT: insufficient credits"),
        ("failed", 0, "10044200", "CREDIT_INSUFFICIENT: insufficient credits"),
        ("running", 3, "10044200", "CREDIT_INSUFFICIENT: insufficient credits"),
    ],
    ids=[
        "failover-by-code",
        "failover-by-message",
        "historical-failure",
        "retries-exhausted",
    ],
)
async def test_refresh_handles_terminal_credit_insufficient(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    starting_status: str,
    retries: int,
    error_code: str,
    error_message: str,
) -> None:
    import sd2api.main as main

    now = 2_000_000_000
    monkeypatch.setattr(time, "time", lambda: now)
    task_store = TaskStore(str(tmp_path / "terminal-credit-insufficient.db"))
    configured = Settings(sd2api_upload_dir=str(tmp_path / "uploads"))
    upload_manager = UploadManager(configured)
    staged_image = tmp_path / "uploads" / "ref.png"
    staged_image.write_bytes(b"png-bytes")
    accounts = (("account-a", "aio-a", 16), ("account-b", "aio-b", 200))
    for account_id, advertiser_id, credits in accounts:
        task_store.create_account(account_id=account_id, name=account_id)
        task_store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "client",
                    "seedance_access": True,
                    "credits": credits,
                }
            ],
        )
        task_store.set_subaccount_enabled(account_id, advertiser_id, True)

    pool = BrowserPoolClient(configured, task_store)
    dispatcher = VideoSubmissionDispatcher(
        store=task_store,
        uploads=upload_manager,
        client=pool,
        concurrency=1,
        audit=main.audit_event,
    )
    submissions: list[str] = []
    wakes: list[str] = []
    status_checks: list[str] = []

    class ProtocolClient:
        load = 0

        def __init__(self, account_id: str) -> None:
            self.account_id = account_id

        async def create_reference_video(self, **kwargs: Any) -> str:
            assert kwargs["model"] == "sora-2"
            assert kwargs["duration"] == 15
            assert len(kwargs["media"]) == 1
            assert Path(kwargs["media"][0].path).is_file()
            submissions.append(self.account_id)
            return "upstream-credit-replacement"

        def take_created_draft_id(self, task_id: str) -> str | None:
            return None

    clients = {
        (account_id, advertiser_id): ProtocolClient(account_id)
        for account_id, advertiser_id, _ in accounts
    }

    async def list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, task_store.list_subaccounts(account_id)
                ),
            }
            for account_id, _, _ in accounts
        ]

    async def check_task(task_id: str) -> UpstreamTask:
        status_checks.append(task_id)
        assert task_id == "upstream-original"
        return UpstreamTask(
            id=task_id,
            status="failed",
            progress=100,
            error_code=error_code,
            error_message=error_message,
            draft_id="draft-original",
        )

    monkeypatch.setattr(pool, "list_accounts", list_accounts)
    monkeypatch.setattr(
        pool,
        "_protocol_client",
        lambda account_id, advertiser_id: clients[account_id, advertiser_id],
    )
    monkeypatch.setattr(pool, "check_task", check_task)
    monkeypatch.setattr(dispatcher, "wake", lambda: wakes.append("wake"))
    monkeypatch.setattr(main, "client", pool)
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "uploads", upload_manager)
    monkeypatch.setattr(main, "submission_dispatcher", dispatcher)

    task_id = "video_99c9fba5a22c7a277728acab6a5e226d"
    payload: dict[str, Any] = {
        "mode": "reference",
        "media": [{"kind": "image", "source": "path", "value": str(staged_image)}],
    }
    if retries:
        payload["terminal_credit_insufficient_retries"] = retries
    task_store.create_submission(
        task_id=task_id,
        model="sora-2",
        prompt="retry after insufficient credits",
        seconds=15,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload=payload,
    )
    task_store.claim_submission(task_id)
    task_store.complete_submission(
        task_id,
        upstream_task_id="upstream-original",
        draft_id="draft-original",
        account_id="account-a",
        advertiser_id="aio-a",
    )
    if starting_status == "failed":
        record = task_store.update(
            task_id,
            status="failed",
            error_code=error_code,
            error_message=error_message,
        )
    else:
        record = task_store.update(task_id, status=starting_status)

    refreshed = await main.refresh(record)

    if starting_status == "failed" or retries == 3:
        assert refreshed.id == task_id
        assert refreshed.status == "failed"
        assert refreshed.error_code == error_code
        assert refreshed.upstream_task_id == "upstream-original"
        assert task_store.queued_submission_ids() == []
        assert not wakes
        if starting_status == "failed":
            assert await main.refresh(record, force=True) == record
            assert not status_checks
            assert task_store.list_subaccount_model_limits("account-a", "aio-a") == []
        else:
            (blocked,) = task_store.list_subaccount_model_limits("account-a", "aio-a")
            assert blocked["model"] == "seedance-2.0"
            assert blocked["quota_blocked_until"] == (now // 86400 + 1) * 86400
            assert not staged_image.exists()
        return

    assert refreshed.id == task_id
    assert refreshed.status == "queued"
    assert refreshed.submission_status == "queued"
    assert refreshed.upstream_task_id is None
    assert refreshed.draft_id is None
    assert refreshed.account_id is None
    assert refreshed.advertiser_id is None
    assert refreshed.submission_payload == {
        "mode": "reference",
        "media": [{"kind": "image", "source": "path", "value": str(staged_image)}],
        "terminal_credit_insufficient_retries": 1,
    }
    assert staged_image.exists()
    assert wakes == ["wake"]
    assert task_store.queued_submission_ids() == [task_id]

    (blocked,) = task_store.list_subaccount_model_limits("account-a", "aio-a")
    assert blocked["model"] == "seedance-2.0"
    assert blocked["quota_blocked_until"] == (now // 86400 + 1) * 86400
    assert blocked["quota_reason"] == error_message
    (subaccount_a,) = pool._decorate_subaccounts(
        "account-a", task_store.list_subaccounts("account-a")
    )
    assert not pool._subaccount_eligible(subaccount_a, "sora-2")
    assert pool._subaccount_eligible(subaccount_a, "seedance-2.0-fast")

    await dispatcher._submit(task_id)

    assert submissions == ["account-b"]
    saved = task_store.get(task_id)
    assert saved is not None
    assert saved.id == task_id
    assert saved.submission_status == "submitted"
    assert saved.upstream_task_id == "upstream-credit-replacement"
    assert saved.account_id == "account-b"
    assert saved.advertiser_id == "aio-b"
    assert await main.refresh(record) == saved
    assert wakes == ["wake"]
    assert task_store.queued_submission_ids() == []


def test_protocol_video_url_ignores_empty_preview_and_prefers_original() -> None:
    payload = {
        "previewLink": "",
        "videoInfo": {
            "VideoInfos": [
                {"MainUrl": "https://cdn.example/360.mp4", "VideoMeta": {"Size": "10"}},
                {"MainUrl": "https://cdn.example/720.mp4", "VideoMeta": {"Size": "20"}},
            ],
            "OriginalVideoInfo": {"MainUrl": "https://cdn.example/original.mp4"},
        },
    }
    assert (
        ProtocolTikTokClient._extract_video_url(payload)
        == "https://cdn.example/original.mp4"
    )


def test_upload_gateway_sigv4_is_derived_from_sts_token() -> None:
    path, headers = _sign_gateway_request(
        method="GET",
        path="/creative/creativestudio/upload-proxy",
        params={"Action": "ApplyImageUpload", "Version": "2018-08-01"},
        token={
            "AccessKeyID": "access",
            "SecretAccessKey": "secret",
            "SessionToken": "session-token",
            "CurrentTime": "2026-08-02T00:00:00Z",
        },
        service="imagex",
    )
    assert path.endswith("Action=ApplyImageUpload&Version=2018-08-01")
    assert headers["X-Amz-Date"] == "20260802T000000Z"
    assert headers["x-amz-security-token"] == "session-token"
    assert "Credential=access/20260802/i18n/imagex/aws4_request" in headers["Authorization"]


@pytest.mark.asyncio
async def test_protocol_image_upload_apply_transfer_commit(tmp_path: Path) -> None:
    image = tmp_path / "reference.png"
    image.write_bytes(png_bytes())
    stages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/cue/upload/token"):
            stages.append("token")
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "AccessKeyID": "access",
                        "SecretAccessKey": "secret",
                        "SessionToken": "session-token",
                        "CurrentTime": "2026-08-02T00:00:00Z",
                    },
                },
            )
        if request.url.path.endswith("/upload-proxy") and request.method == "GET":
            stages.append("apply")
            assert request.url.params["Action"] == "ApplyImageUpload"
            assert request.headers["authorization"].startswith("AWS4-HMAC-SHA256")
            return httpx.Response(
                200,
                json={
                    "Result": {
                        "UploadAddress": {
                            "UploadHosts": ["upload.example.com"],
                            "SessionKey": "session-key",
                            "StoreInfos": [
                                {
                                    "StoreUri": "tos-sg/image-object",
                                    "Auth": "storage-signature",
                                }
                            ],
                        }
                    }
                },
            )
        if request.url.host == "upload.example.com":
            stages.append("transfer")
            assert request.headers["authorization"] == "storage-signature"
            assert len(request.headers["content-crc32"]) == 8
            return httpx.Response(200, json={"code": 2000, "data": {"crc32": "ok"}})
        if request.url.path.endswith("/upload-proxy") and request.method == "POST":
            stages.append("commit")
            assert request.url.params["Action"] == "CommitImageUpload"
            assert json.loads(request.content)["SessionKey"] == "session-key"
            return httpx.Response(
                200,
                json={"Result": {"Results": [{"ImageUri": "tos-sg/image-object"}]}},
            )
        raise AssertionError(f"Unexpected request {request.method} {request.url}")

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client.upload_media(StagedMedia(kind="image", path=str(image)))
    await client.close()
    assert stages == ["token", "apply", "transfer", "commit"]
    assert result.image_uri == "tos-sg/image-object"
    assert result.image_url and result.image_url.startswith("https://")


@pytest.mark.asyncio
async def test_protocol_upload_normalizes_connection_reset(tmp_path: Path) -> None:
    image = tmp_path / "reference.png"
    image.write_bytes(png_bytes())

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadError(
            "Recv failure: Connection reset by peer",
            request=request,
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client._upload_binary(
            "https://upload.example.com/upload/v1/image-object",
            image.read_bytes(),
            {
                "signature": "storage-signature",
                "headers": {},
            },
        )
    await client.close()

    assert error.value.code == "tiktok_transport_error"
    assert error.value.status_code == 503
    assert str(error.value) == "TikTok media upload temporarily failed"
    assert "Connection reset" not in str(error.value)
    assert error.value.context == {
        "operation": "media_upload",
        "request_method": "POST",
    }


@pytest.mark.asyncio
async def test_protocol_multipart_transfer_uses_isolated_parts_and_finish(
    tmp_path: Path,
) -> None:
    media = tmp_path / "large.mp4"
    media.write_bytes(b"m" * (2 * 1024 * 1024 + 123))
    phases: list[str] = []
    parts: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        phase = request.url.params.get("phase")
        if phase == "init":
            phases.append("init")
            return httpx.Response(
                200, json={"code": 2000, "data": {"uploadid": "upload-1"}}
            )
        if phase == "transfer":
            phases.append("transfer")
            parts.append(int(request.url.params["part_number"]))
            assert request.headers["authorization"] == "storage-signature"
            return httpx.Response(200, json={"code": 2000})
        if phase == "finish":
            phases.append("finish")
            body = request.content.decode()
            assert [item.split(":", 1)[0] for item in body.split(",")] == [
                "1",
                "2",
                "3",
            ]
            return httpx.Response(200, json={"code": 2000, "data": {"vid": "v1"}})
        raise AssertionError(f"Unexpected request {request.method} {request.url}")

    client = ProtocolTikTokClient(
        Settings(
            sd2api_protocol_direct_upload_bytes=256 * 1024,
            sd2api_protocol_slice_bytes=1024 * 1024,
        ),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    result = await client._transfer_file(
        media,
        {
            "host": "upload.example.com",
            "oid": "video-object",
            "signature": "storage-signature",
            "headers": {},
        },
    )
    await client.close()
    assert phases == ["init", "transfer", "transfer", "transfer", "finish"]
    assert parts == [1, 2, 3]
    assert result["data"]["vid"] == "v1"


@pytest.mark.asyncio
async def test_protocol_reference_request_uses_image_video_audio_mentions(
    tmp_path: Path,
) -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/i2v/gen_r2v_video"):
            captured.update(json.loads(request.content))
            return httpx.Response(200, json={"code": 0, "data": {"taskId": "r2v-task"}})
        raise AssertionError(f"Unexpected request {request.method} {request.url}")

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )
    uploaded = iter(
        [
            type("Media", (), {"kind": "image", "image_url": "https://img/1", "vid": None, "poster_url": None})(),
            type("Media", (), {"kind": "video", "image_url": None, "vid": "video-1", "poster_url": "https://poster/1"})(),
            type("Media", (), {"kind": "audio", "image_url": None, "vid": "audio-1", "poster_url": None})(),
        ]
    )

    async def fake_upload(media: StagedMedia):
        return next(uploaded)

    client.upload_media = fake_upload  # type: ignore[method-assign]
    task_id = await client.create_reference_video(
        prompt="Use all references",
        model="seedance-2.0",
        duration=5,
        media=[
            StagedMedia(kind="image", path=str(tmp_path / "a.png")),
            StagedMedia(kind="video", path=str(tmp_path / "b.mp4")),
            StagedMedia(kind="audio", path=str(tmp_path / "c.wav")),
        ],
    )
    await client.close()
    assert task_id == "r2v-task"
    assert captured["images"] == ["https://img/1"]
    assert captured["mentions"] == [
        {"type": 1, "id": "https://img/1"},
        {"type": 2, "id": "video-1"},
        {"type": 101, "id": "audio-1"},
    ]
    assert captured["model"] == "2000004"
    assert json.loads(captured["settings"])["aiModel"] == "2000004"


@pytest.mark.asyncio
async def test_protocol_fast_reference_request_accepts_video_only_and_persists_draft_id(
    tmp_path: Path,
) -> None:
    video = tmp_path / "reference.mp4"
    video.write_bytes(mp4_bytes())
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/i2v/gen_r2v_video"):
            assert request.method == "POST"
            captured.update(json.loads(request.content))
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "task_id": "fast-task",
                        "draft_infos": [{"id": "fast-draft"}],
                    },
                },
            )
        assert request.url.path.endswith("/history/task/detail")
        assert request.method == "GET"
        assert request.url.params["draftId"] == "fast-draft"
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "id": "fast-draft",
                    "taskId": "fast-foundry-task",
                    "AIOId": "123456789012",
                    "draftTaskStatus": 2,
                    "renderTaskStatus": 2,
                    "vid": "",
                    "extra": json.dumps(
                        {
                            "vg_async_task": {
                                "async_task_id": "fast-task",
                                "foundry_task_id": "fast-foundry-task",
                            }
                        }
                    ),
                },
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )

    async def fake_upload(item: StagedMedia) -> UploadedMedia:
        return UploadedMedia(
            kind=item.kind,
            vid="vid-fast-video",
            poster_url="https://cdn.example/poster.jpg",
        )

    client.upload_media = fake_upload  # type: ignore[method-assign]

    task_id = await client.create_reference_video(
        prompt="Single video reference",
        model="seedance-2.0-fast",
        duration=5,
        media=[StagedMedia(kind="video", path=str(video))],
    )
    draft_id = client.take_created_draft_id(task_id)
    assert client.take_created_draft_id(task_id) is None
    result = await client.check_task(task_id, draft_id=draft_id)
    await client.close()

    assert task_id == "fast-task"
    assert draft_id == "fast-draft"
    assert result.id == task_id
    assert result.draft_id == draft_id
    assert result.status == "running"
    assert captured["model"] == "2000012"
    assert captured["images"] == []
    assert captured["mentions"] == [{"type": 2, "id": "vid-fast-video"}]
    settings = json.loads(captured["settings"])
    assert settings["aiModel"] == "2000012"
    assert settings["images"] == [
        {
            "previewUrl": "https://cdn.example/poster.jpg",
            "fileType": "video",
            "vid": "vid-fast-video",
        }
    ]


@pytest.mark.asyncio
async def test_protocol_reference_request_rejects_empty_and_audio_only_media(
    tmp_path: Path,
) -> None:
    audio = tmp_path / "tone.wav"
    audio.write_bytes(wav_bytes())

    def fail_transport(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP transport must not be called for invalid R2V media")

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(fail_transport),
    )

    with pytest.raises(TikTokUpstreamError) as empty_error:
        await client.create_reference_video(
            prompt="No references",
            model="seedance-2.0-fast",
            duration=5,
            media=[],
        )
    assert empty_error.value.status_code == 422
    assert empty_error.value.code == "visual_reference_required"
    assert empty_error.value.context["empty_media"] is True
    assert empty_error.value.context["upstream_model_id"] == "2000012"
    assert empty_error.value.context["execution_path"] == "protocol_r2v"

    with pytest.raises(TikTokUpstreamError) as audio_error:
        await client.create_reference_video(
            prompt="Audio only",
            model="seedance-2.0-mini",
            duration=5,
            media=[StagedMedia(kind="audio", path=str(audio))],
        )
    await client.close()
    assert audio_error.value.status_code == 422
    assert audio_error.value.code == "visual_reference_required"
    assert audio_error.value.context["requested_media_counts"] == {
        "image": 0,
        "video": 0,
        "audio": 1,
        "total": 1,
    }


@pytest.mark.asyncio
async def test_protocol_reference_failure_attaches_sanitized_diagnostics_and_request_id(
    tmp_path: Path,
) -> None:
    image = tmp_path / "secret-image.png"
    image.write_bytes(png_bytes())
    audio = tmp_path / "secret-audio.wav"
    audio.write_bytes(wav_bytes())

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/i2v/gen_r2v_video")
        return httpx.Response(
            200,
            headers={"x-tt-logid": "20261202110000ABCDEF"},
            json={
                "code": 10040000,
                "message": "invalid durable pipeline request",
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )

    async def fake_upload(item: StagedMedia) -> UploadedMedia:
        if item.kind == "image":
            return UploadedMedia(
                kind="image",
                image_url="https://cdn.example/private-image-token.png",
            )
        return UploadedMedia(
            kind="audio",
            vid="vid-private-audio",
            poster_url="https://cdn.example/private-audio-poster.jpg",
        )

    client.upload_media = fake_upload  # type: ignore[method-assign]

    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_reference_video(
            prompt="Top secret prompt body",
            model="seedance-2.0-fast",
            duration=5,
            media=[
                StagedMedia(kind="image", path=str(image)),
                StagedMedia(kind="audio", path=str(audio)),
            ],
        )
    await client.close()

    assert error.value.code == "10040000"
    context = error.value.context
    assert context["upstream_model_id"] == "2000012"
    assert context["execution_path"] == "protocol_r2v"
    assert context["upstream_request_id"] == "20261202110000ABCDEF"
    assert context["requested_media_counts"] == {
        "image": 1,
        "video": 0,
        "audio": 1,
        "total": 2,
    }
    assert context["uploaded_media_counts"] == {
        "image": 1,
        "video": 0,
        "audio": 1,
        "total": 2,
    }
    assert context["settings_images_count"] == 2
    assert context["settings_image_types"] == ["image", "audio"]
    assert context["mentions_count"] == 2
    assert context["mention_types"] == [1, 101]
    assert context["top_level_images_count"] == 1
    assert context["empty_media"] is False
    serialized = json.dumps(context)
    assert "Top secret prompt" not in serialized
    assert "private-image-token" not in serialized
    assert "secret-image.png" not in serialized


@pytest.mark.asyncio
async def test_browser_reference_request_rejects_empty_media(tmp_path: Path) -> None:
    class EmptyReferenceClient(BrowserTikTokClient):
        async def start(self, *args: object, **kwargs: object) -> dict[str, object]:
            raise AssertionError("Browser must not start for invalid empty R2V media")

        async def status(self) -> dict[str, object]:
            return {"logged_in": True}

    client = EmptyReferenceClient(
        Settings(sd2api_browser_profile=str(tmp_path / "profile")),
        account_id="empty-reference",
    )

    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_reference_video(
            prompt="No references",
            model="seedance-2.0-mini",
            duration=5,
            media=[],
        )

    assert error.value.status_code == 422
    assert error.value.code == "visual_reference_required"
    assert error.value.context["execution_path"] == "browser_reference"
    assert error.value.context["empty_media"] is True


@pytest.mark.asyncio
async def test_protocol_mode_specific_model_ids(tmp_path: Path) -> None:
    image = tmp_path / "reference.png"
    image.write_bytes(png_bytes())
    requests: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        requests.append((request.url.path, body))
        return httpx.Response(200, json={"code": 0, "data": {"taskId": "task"}})

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )

    async def fake_upload(media: StagedMedia):
        return type(
            "Media",
            (),
            {
                "kind": media.kind,
                "image_url": "https://img/reference",
                "vid": None,
                "poster_url": None,
            },
        )()

    client.upload_media = fake_upload  # type: ignore[method-assign]
    await client.create_text_video(prompt="text", model="seedance-2.5", duration=5)
    await client.create_image_video(
        prompt="image", model="seedance-2.5", duration=5, image_path=str(image)
    )
    await client.create_reference_video(
        prompt="reference",
        model="seedance-2.5",
        duration=5,
        media=[StagedMedia(kind="image", path=str(image))],
    )
    await client.close()

    assert [body["model"] for _, body in requests] == [
        "5000007",
        "4000008",
        "2000008",
    ]
    assert [json.loads(body["settings"])["aiModel"] for _, body in requests] == [
        "5000007",
        "4000008",
        "2000008",
    ]
    display_only = {
        "ratio",
        "resolution",
        "size",
        "seed",
        "camera_fixed",
        "watermark",
        "generate_audio",
    }
    for _, body in requests:
        assert display_only.isdisjoint(body)
        assert display_only.isdisjoint(json.loads(body["settings"]))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "expected_internal"),
    [
        ("seedance-2.0-mini", "2000009"),
        ("seedance-2.0-fast", "2000012"),
    ],
)
async def test_protocol_supports_seedance_2_variants_for_reference_video(
    tmp_path: Path,
    model: str,
    expected_internal: str,
) -> None:
    image = tmp_path / "reference.png"
    image.write_bytes(png_bytes())
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured.update(json.loads(request.content))
        return httpx.Response(200, json={"code": 0, "data": {"taskId": "task"}})

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(handler),
    )

    async def fake_upload(media: StagedMedia):
        return type(
            "Media",
            (),
            {
                "kind": media.kind,
                "image_url": "https://img/reference",
                "vid": None,
                "poster_url": None,
            },
        )()

    client.upload_media = fake_upload  # type: ignore[method-assign]
    await client.create_reference_video(
        prompt="reference",
        model=model,
        duration=5,
        media=[StagedMedia(kind="image", path=str(image))],
    )
    await client.close()

    assert captured["model"] == expected_internal
    assert json.loads(captured["settings"])["aiModel"] == expected_internal


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["text", "image"])
async def test_protocol_rejects_seedance_2_mini_outside_reference_video(
    tmp_path: Path,
    mode: str,
) -> None:
    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="123456789012",
        transport=httpx.MockTransport(lambda _: httpx.Response(500)),
    )

    with pytest.raises(TikTokUpstreamError) as error:
        if mode == "text":
            await client.create_text_video(
                prompt="text", model="seedance-2.0-mini", duration=5
            )
        else:
            image = tmp_path / "first-frame.png"
            image.write_bytes(png_bytes())
            await client.create_image_video(
                prompt="image",
                model="seedance-2.0-mini",
                duration=5,
                image_path=str(image),
            )
    await client.close()

    assert error.value.status_code == 400
    assert error.value.code == "invalid_model"


@pytest.mark.asyncio
async def test_protocol_client_preserves_model_permission_denied_as_403() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            403,
            json={"code": 10001100, "message": "没有模型使用权限"},
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        advertiser_id="no-access-advertiser",
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_text_video(
            prompt="A red ball", model="seedance-2.0", duration=5
        )
    await client.close()
    assert error.value.status_code == 403
    assert error.value.code == "10001100"
    assert str(error.value) == "没有模型使用权限"


def test_parameter_schema_marks_display_only_fields_as_not_forwarded() -> None:
    seedance_schema = SeedanceCreateRequest.model_json_schema()["properties"]
    openai_schema = OpenAICreateVideoRequest.model_json_schema()["properties"]
    assert "not forwarded" in seedance_schema["ratio"]["description"]
    assert "not forwarded" in seedance_schema["resolution"]["description"]
    assert "not forwarded" in seedance_schema["seed"]["description"]
    assert "not forwarded" in openai_schema["size"]["description"]
    assert seedance_schema["duration"]["minimum"] == 4
    assert seedance_schema["duration"]["maximum"] == 15


def test_openapi_documents_video_parameters_and_both_openai_body_formats() -> None:
    import sd2api.main as main

    schema = main.app.openapi()
    seedance_operation = schema["paths"]["/api/v3/contents/generations/tasks"]["post"]
    assert seedance_operation["summary"] == "创建 Seedance 视频"
    assert "720 × 1280" in seedance_operation["description"]
    assert set(seedance_operation["requestBody"]["content"]["application/json"]["examples"]) == {
        "text_to_video",
        "image_to_video",
        "reference_to_video_mini",
        "reference_to_video_fast",
    }
    assert "seedance-2.0-mini" in seedance_operation["description"]
    assert "seedance-2.0-fast" in seedance_operation["description"]

    openai_operation = schema["paths"]["/v1/videos"]["post"]
    assert openai_operation["summary"] == "创建视频（OpenAI 兼容）"
    assert "720 × 1280" in openai_operation["description"]
    assert "403" in openai_operation["responses"]
    assert "403" in seedance_operation["responses"]
    content = openai_operation["requestBody"]["content"]
    assert set(content) == {"application/json", "multipart/form-data"}
    json_properties = content["application/json"]["schema"]["properties"]
    assert set(json_properties["model"]["enum"]) == {
        "sora-2",
        "seedance-2.0",
        "seedance-2.5",
        "seedance-2.0-mini",
        "seedance-2.0-fast",
    }
    assert json_properties["seconds"]["minimum"] == 4
    assert json_properties["seconds"]["maximum"] == 15
    assert "不会发送给 TikTok" in json_properties["size"]["description"]
    assert set(content["application/json"]["examples"]) == {
        "text_to_video",
        "image_to_video",
        "reference_to_video_mini",
        "reference_to_video_fast",
    }
    multipart_properties = content["multipart/form-data"]["schema"]["properties"]
    assert multipart_properties["input_reference"]["format"] == "binary"
    assert multipart_properties["reference_media"]["items"]["format"] == "binary"

    compatible_id_operations = [
        schema["paths"]["/v1/videos/{video_id}"]["get"],
        schema["paths"]["/v1/videos/{video_id}"]["delete"],
        schema["paths"]["/v1/videos/{video_id}/content"]["get"],
        schema["paths"]["/api/v3/contents/generations/tasks/{task_id}"]["get"],
        schema["paths"]["/api/v3/contents/generations/tasks/{task_id}"]["delete"],
    ]
    for operation in compatible_id_operations:
        assert "本地 `video_*` ID" in operation["description"]
        assert "TikTok 上游 task ID" in operation["description"]
        assert "响应体中的 `id`" in operation["description"]


def test_protocol_session_derives_device_id_from_browser_cookie() -> None:
    session = ProtocolSession.from_dict(
        {
            "cookies": [
                {
                    "name": "MONITOR_WEB_ID",
                    "value": "7612345678901234567",
                    "domain": ".tiktok.com",
                    "path": "/",
                }
            ],
            "user_agent": "Browser",
        }
    )
    assert session.device_id == "7612345678901234567"


@pytest.mark.asyncio
async def test_protocol_generation_rejects_session_without_fp_id() -> None:
    session = ProtocolSession.from_dict(
        {
            "cookies": [
                {
                    "name": "sessionid",
                    "value": "session-value",
                    "domain": ".tiktok.com",
                    "path": "/",
                }
            ],
            "user_agent": "Browser",
        }
    )
    client = ProtocolTikTokClient(
        Settings(), session, account_id="account-a", advertiser_id="advertiser-a"
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await client.create_text_video(
            prompt="text", model="seedance-2.0", duration=5
        )
    assert error.value.code == "protocol_fp_id_missing"


@pytest.mark.asyncio
async def test_pool_returns_403_when_online_accounts_have_no_seedance_access(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(Settings(), TaskStore(str(tmp_path / "no-access.db")))

    async def list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": "account-a",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "subaccounts": [
                    {
                        "advertiser_id": "advertiser-no-access",
                        "enabled": False,
                        "seedance_access": False,
                        "credits": 2000,
                    }
                ],
            }
        ]

    pool.list_accounts = list_accounts  # type: ignore[method-assign]
    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(
            prompt="A red ball", model="seedance-2.0", duration=5
        )
    assert error.value.status_code == 403
    assert error.value.code == "seedance_access_required"


@pytest.mark.asyncio
async def test_pool_keepalive_tracks_success_and_closes_browser(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "keepalive-pool.db"))
    now = 1_800_000_000
    store.create_account(account_id="due", name="due")
    store.update_account(
        "due",
        session_ciphertext="encrypted-due",
        session_updated_at=now - 21600,
        login_state="logged_in",
    )
    pool = BrowserPoolClient(
        Settings(
            sd2api_browser_profile=str(tmp_path / "profiles"),
            sd2api_session_keepalive_interval=21600,
        ),
        store,
    )
    pool._started_accounts.add("due")

    class Worker:
        load = 0
        stopped = 0

        async def renew_protocol_session(self):
            return {
                "url": IMAGE_STUDIO_URL,
                "account_info_status": 200,
                "core_cookie_count": 8,
                "rotated_cookie_names": ["sessionid_ads"],
            }

        async def stop(self):
            self.stopped += 1

    worker = Worker()
    pool._worker = lambda _account_id: worker  # type: ignore[method-assign]
    pool._protocol_session = lambda _account_id: ProtocolSession(  # type: ignore[method-assign]
        cookies=({"name": "sessionid_ads", "value": "old"},),
        device_id="device-12345678",
        user_agent="Mozilla/5.0",
        fp_id="fp-12345678",
    )

    async def capture(account_id, browser, **kwargs):
        assert account_id == "due"
        assert browser is worker
        assert kwargs == {
            "bootstrap_identity": False,
            "identity_fallback": pool._protocol_session(account_id),
            "validate": True,
        }
        store.update_account(account_id, session_updated_at=now)
        return pool._protocol_session(account_id)

    pool._capture_protocol_session = capture  # type: ignore[method-assign]

    await pool._run_session_keepalive_once(now=now)

    account = store.get_account("due")
    assert account is not None
    assert account["keepalive_state"] == "succeeded"
    assert account["keepalive_error"] is None
    assert worker.stopped == 1
    assert "due" not in pool._keepalive_accounts
    messages = [event.message for event in store.list_events(limit=10)]
    assert "Session keepalive started; Chromium profile is opening" in messages
    assert "Session keepalive completed and protocol validation passed" in messages


@pytest.mark.asyncio
async def test_pool_keepalive_auth_failure_invalidates_session_and_schedules_login(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "keepalive-failure.db"))
    store.create_account(
        account_id="due",
        name="Due",
        username="due@example.com",
        password_ciphertext="encrypted-password",
    )
    store.update_account(
        "due",
        session_ciphertext="encrypted-session",
        session_updated_at=1,
        login_state="logged_in",
    )
    pool = BrowserPoolClient(Settings(sd2api_session_keepalive_interval=3600), store)
    pool._started_accounts.add("due")

    class Worker:
        load = 0
        stopped = False

        async def renew_protocol_session(self):
            raise TikTokUpstreamError(
                "Profile signed out", status_code=401, code="browser_login_required"
            )

        async def stop(self):
            self.stopped = True

    worker = Worker()
    pool._worker = lambda _account_id: worker  # type: ignore[method-assign]
    pool._protocol_session = lambda _account_id: ProtocolSession(  # type: ignore[method-assign]
        cookies=({"name": "sessionid_ads", "value": "old"},),
        device_id="device-12345678",
        user_agent="Mozilla/5.0",
    )
    scheduled: list[str] = []
    pool._schedule_login = lambda account_id: scheduled.append(account_id)  # type: ignore[method-assign]

    await pool._run_session_keepalive_once(now=7201)

    account = store.get_account("due")
    assert scheduled == ["due"]
    assert worker.stopped is True
    assert account is not None and account["session_available"] is False
    assert account["login_state"] == "pending"
    assert account["last_error"] == (
        "TikTok session expired; the account must log in again"
    )
    assert account["keepalive_state"] == "failed"
    assert "Profile signed out" in account["keepalive_error"]


@pytest.mark.asyncio
async def test_all_login_sources_share_the_configured_concurrency_limit(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_pool_start_concurrency=2),
        TaskStore(str(tmp_path / "login-concurrency.db")),
    )
    active = 0
    maximum_active = 0
    two_started = asyncio.Event()
    release = asyncio.Event()

    async def login_with_slot(_account_id: str) -> None:
        nonlocal active, maximum_active
        active += 1
        maximum_active = max(maximum_active, active)
        if active == 2:
            two_started.set()
        try:
            await release.wait()
        finally:
            active -= 1

    pool._run_login_with_slot = login_with_slot  # type: ignore[method-assign]
    tasks = [
        asyncio.create_task(pool._run_login(f"account-{index}"))
        for index in range(3)
    ]
    await asyncio.wait_for(two_started.wait(), timeout=1)
    await asyncio.sleep(0)

    assert maximum_active == 2
    assert active == 2

    release.set()
    await asyncio.gather(*tasks)
    assert maximum_active == 2


@pytest.mark.asyncio
async def test_direct_account_starts_hold_browser_slot_until_stopped(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "browser-lifecycle-concurrency.db"))
    for account_id in ("account-a", "account-b"):
        store.create_account(account_id=account_id, name=account_id)
    pool = BrowserPoolClient(
        Settings(sd2api_auto_login=False, sd2api_pool_start_concurrency=1),
        store,
    )
    started: list[str] = []

    class Worker:
        load = 0

        def __init__(self, account_id: str) -> None:
            self.account_id = account_id

        async def start(self) -> None:
            started.append(self.account_id)

        async def stop(self) -> None:
            pass

    workers = {
        account_id: Worker(account_id) for account_id in ("account-a", "account-b")
    }
    pool._worker = lambda account_id: workers[account_id]  # type: ignore[method-assign]

    async def account_status(account_id: str) -> dict[str, Any]:
        return {"id": account_id, "logged_in": False}

    pool.account_status = account_status  # type: ignore[method-assign]

    await pool.start_account("account-a")
    second = asyncio.create_task(pool.start_account("account-b"))
    await asyncio.sleep(0)

    assert started == ["account-a"]
    assert not second.done()

    await pool.stop_account("account-a")
    await asyncio.wait_for(second, timeout=1)
    assert started == ["account-a", "account-b"]
    await pool.stop_account("account-b")
    await pool.stop()


@pytest.mark.asyncio
async def test_pool_start_queues_account_recovery_without_blocking_api_startup(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "nonblocking-pool-start.db"))
    for account_id in ("account-a", "account-b"):
        store.create_account(account_id=account_id, name=account_id)
    pool = BrowserPoolClient(Settings(), store)
    release = asyncio.Event()
    started: list[str] = []

    async def start_account(account_id: str) -> dict[str, Any]:
        started.append(account_id)
        await release.wait()
        return {"id": account_id}

    pool.start_account = start_account  # type: ignore[method-assign]

    result = await asyncio.wait_for(pool.start(), timeout=1)
    await asyncio.sleep(0)

    assert result["queued"] == ["account-a", "account-b"]
    assert started == ["account-a", "account-b"]
    assert len(pool._startup_tasks) == 2

    await pool.stop()
    assert not pool._startup_tasks


@pytest.mark.asyncio
async def test_cancelled_browser_open_releases_slot(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "browser-slot-cancellation.db"))
    for account_id in ("account-a", "account-b"):
        store.create_account(account_id=account_id, name=account_id)
    pool = BrowserPoolClient(
        Settings(sd2api_pool_start_concurrency=1),
        store,
    )
    first_opened = asyncio.Event()
    block_first = asyncio.Event()

    class Worker:
        load = 0

        def __init__(self, account_id: str) -> None:
            self.account_id = account_id
            self.stopped = False

        async def focus(self) -> None:
            if self.account_id == "account-a":
                first_opened.set()
                await block_first.wait()

        async def stop(self) -> None:
            self.stopped = True

    workers = {
        account_id: Worker(account_id) for account_id in ("account-a", "account-b")
    }
    pool._worker = lambda account_id: workers[account_id]  # type: ignore[method-assign]

    async def account_status(account_id: str) -> dict[str, Any]:
        return {"id": account_id}

    pool.account_status = account_status  # type: ignore[method-assign]

    first = asyncio.create_task(pool.focus_account("account-a"))
    await asyncio.wait_for(first_opened.wait(), timeout=1)
    second = asyncio.create_task(pool.focus_account("account-b"))
    await asyncio.sleep(0)
    assert not second.done()

    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await asyncio.wait_for(second, timeout=1)
    assert workers["account-a"].stopped is True
    await pool.stop_account("account-b")


@pytest.mark.asyncio
async def test_pool_stop_and_delete_cancel_login_tasks(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "cancel-login.db"))
    pool = BrowserPoolClient(Settings(), store)

    class Worker:
        load = 0

        def __init__(self) -> None:
            self.stopped = False

        async def stop(self) -> None:
            self.stopped = True

    async def start_fake_login(account_id: str) -> tuple[asyncio.Task[None], Worker]:
        store.create_account(account_id=account_id, name=account_id)
        store.update_account(account_id, login_state="logging_in")
        worker = Worker()
        task = asyncio.create_task(asyncio.sleep(3600))
        pool._workers[account_id] = worker  # type: ignore[assignment]
        pool._login_tasks[account_id] = task
        pool._started_accounts.add(account_id)
        await asyncio.sleep(0)
        return task, worker

    stop_task, stop_worker = await start_fake_login("stop-me")
    await pool.stop_account("stop-me")

    assert stop_task.cancelled()
    assert stop_worker.stopped is True
    assert "stop-me" not in pool._login_tasks
    assert "stop-me" not in pool._started_accounts
    stopped = store.get_account("stop-me")
    assert stopped is not None and stopped["login_state"] == "not_started"

    delete_task, delete_worker = await start_fake_login("delete-me")
    await pool.delete_account("delete-me")

    assert delete_task.cancelled()
    assert delete_worker.stopped is True
    assert store.get_account("delete-me") is None


@pytest.mark.asyncio
async def test_pool_force_stop_and_delete_fail_active_tasks(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "force-stop.db"))
    pool = BrowserPoolClient(Settings(sd2api_upload_dir=str(tmp_path)), store)

    for account_id in ("stop-me", "delete-me"):
        store.create_account(account_id=account_id, name=account_id)
        store.upsert_subaccounts(
            account_id,
            [{"advertiser_id": "advertiser-1", "name": "Advertiser"}],
        )
        store.create(
            task_id=f"task-{account_id}",
            api="openai",
            model="seedance-2.0",
            prompt="test",
            seconds=5,
            account_id=account_id,
            advertiser_id="advertiser-1",
        )
        source = tmp_path / f"{account_id}.png"
        source.write_bytes(png_bytes())
        store.update(
            f"task-{account_id}",
            status="running",
            submission_payload={
                "media": [{"source": "path", "kind": "image", "value": str(source)}]
            },
        )
        pool._started_accounts.add(account_id)

    await pool.stop_account("stop-me", force=True)
    stopped_task = store.get("task-stop-me")
    assert stopped_task is not None
    assert stopped_task.status == "failed"
    assert stopped_task.error_code == "account_stopped"
    assert stopped_task.submission_payload is None
    assert not (tmp_path / "stop-me.png").exists()
    assert (tmp_path / "delete-me.png").exists()
    assert "stop-me" not in pool._started_accounts

    await pool.delete_account("delete-me")
    deleted_task = store.get("task-delete-me")
    assert deleted_task is not None
    assert deleted_task.status == "failed"
    assert deleted_task.error_code == "account_stopped"
    assert deleted_task.submission_payload is None
    assert not (tmp_path / "delete-me.png").exists()
    assert store.get_account("delete-me") is None


@pytest.mark.asyncio
async def test_pool_schedules_concurrent_jobs_across_accounts(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "pool.db"))
    store.create_account(account_id="a", name="Account A")
    store.create_account(account_id="b", name="Account B")
    for account_id in ("a", "b"):
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": f"{account_id}-advertiser",
                    "name": f"Advertiser {account_id.upper()}",
                    "account_type": "partner",
                    "seedance_access": True,
                    "credits": 100,
                }
            ],
        )
        store.set_subaccount_enabled(account_id, f"{account_id}-advertiser", True)
    config = Settings(
        sd2api_browser_profile=str(tmp_path / "profiles"),
        sd2api_pool_max_pending=10,
    )
    pool = BrowserPoolClient(config, store)

    class FakeWorker:
        def __init__(self, account_id: str) -> None:
            self.account_id = account_id
            self.load = 0
            self.counter = 0
            self.reference_calls: list[dict[str, object]] = []

        async def status(self) -> dict[str, object]:
            return {
                "account_id": self.account_id,
                "running": True,
                "logged_in": True,
                "queued": self.load,
                "busy": self.load > 0,
                "url": "https://ads.tiktok.com/creative/creativestudio/image-to-video",
            }

        async def create_text_video(self, **kwargs: object) -> str:
            self.counter += 1
            self.load += 1
            return f"{self.account_id}-task-{self.counter}"

        async def create_reference_video(self, **kwargs: object) -> str:
            self.reference_calls.append(kwargs)
            self.counter += 1
            self.load += 1
            return f"{self.account_id}-reference-{self.counter}"

        async def check_task(self, task_id: str) -> UpstreamTask:
            return UpstreamTask(id=task_id, status="running", progress=10)

    worker_a = FakeWorker("a")
    worker_b = FakeWorker("b")
    pool._workers = {"a": worker_a, "b": worker_b}  # type: ignore[assignment]

    tasks = await asyncio.gather(
        *(
            pool.create_text_video(prompt=f"job-{index}", model="sora-2", duration=5)
            for index in range(4)
        )
    )

    assert [task.split("-", 1)[0] for task in tasks] == ["a", "b", "a", "b"]
    assert [pool.account_for_task(task) for task in tasks] == ["a", "b", "a", "b"]
    assert [pool.advertiser_for_task(task) for task in tasks] == [
        "a-advertiser",
        "b-advertiser",
        "a-advertiser",
        "b-advertiser",
    ]

    reference_task = await pool.create_reference_video(
        prompt="Use the supplied image and audio",
        model="seedance-2.0",
        duration=5,
        media=[
            StagedMedia(kind="image", path=str(tmp_path / "image.png")),
            StagedMedia(kind="audio", path=str(tmp_path / "audio.wav")),
        ],
    )
    assert reference_task.startswith("a-reference-")
    assert [item.kind for item in worker_a.reference_calls[0]["media"]] == [
        "image",
        "audio",
    ]
    assert worker_a.reference_calls[0]["advertiser_id"] == "a-advertiser"


@pytest.mark.asyncio
async def test_pool_request_waits_until_only_account_finishes_keepalive(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_database=str(tmp_path / "keepalive-wait.db")),
        TaskStore(str(tmp_path / "keepalive-wait.db")),
    )
    keepalive_active = True
    account = {
        "id": "login-a",
        "enabled": True,
        "running": True,
        "logged_in": True,
        "session_available": True,
        "subaccounts": [{
            "advertiser_id": "sub-a",
            "enabled": True,
            "seedance_access": True,
            "credits": 100,
        }],
    }

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [{**account, "keepalive_active": keepalive_active}]

    class FakeProtocol:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.load += 1
            return "sub-a-task"

    protocol = FakeProtocol()
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = lambda *_args, **_kwargs: protocol  # type: ignore[method-assign]

    request = asyncio.create_task(
        pool.create_text_video(prompt="wait", model="seedance-2.0", duration=5)
    )
    for _ in range(20):
        if pool._keepalive_waiters == 1:
            break
        await asyncio.sleep(0)

    assert pool._keepalive_waiters == 1
    assert request.done() is False

    keepalive_active = False
    await pool._notify_keepalive_finished()

    assert await asyncio.wait_for(request, timeout=1) == "sub-a-task"
    assert pool._keepalive_waiters == 0


@pytest.mark.asyncio
async def test_pool_request_waits_while_account_is_logging_in_or_capturing_session(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_database=str(tmp_path / "login-wait.db")),
        TaskStore(str(tmp_path / "login-wait.db")),
    )
    maintenance_active = True

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [{
            "id": "login-a",
            "enabled": True,
            "running": True,
            "logged_in": True,
            "session_available": False,
            "browser_maintenance_active": maintenance_active,
            "subaccounts": [{
                "advertiser_id": "sub-a",
                "enabled": True,
                "seedance_access": True,
                "credits": 100,
            }],
        }]

    class FakeBrowser:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            return "browser-safe-task"

    browser = FakeBrowser()
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._worker = lambda _account_id: browser  # type: ignore[method-assign]

    request = asyncio.create_task(
        pool.create_text_video(prompt="wait", model="seedance-2.0", duration=5)
    )
    for _ in range(20):
        if pool._keepalive_waiters == 1:
            break
        await asyncio.sleep(0)

    assert pool._keepalive_waiters == 1
    assert request.done() is False

    maintenance_active = False
    await pool._notify_keepalive_finished()

    assert await asyncio.wait_for(request, timeout=1) == "browser-safe-task"


@pytest.mark.asyncio
async def test_pool_rechecks_login_state_before_browser_fallback_submission(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_database=str(tmp_path / "login-race.db")),
        TaskStore(str(tmp_path / "login-race.db")),
    )
    maintenance_active = False
    list_calls = 0

    async def fake_list_accounts() -> list[dict[str, Any]]:
        nonlocal list_calls, maintenance_active
        list_calls += 1
        if list_calls == 1:
            asyncio.get_running_loop().call_soon(
                lambda: pool._session_capture_accounts.add("login-a")
            )
            await asyncio.sleep(0)
        return [{
            "id": "login-a",
            "enabled": True,
            "running": True,
            "logged_in": True,
            "session_available": False,
            "browser_maintenance_active": maintenance_active,
            "subaccounts": [{
                "advertiser_id": "sub-a",
                "enabled": True,
                "seedance_access": True,
                "credits": 100,
            }],
        }]

    class FakeBrowser:
        load = 0
        submissions = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.submissions += 1
            return "browser-race-task"

    browser = FakeBrowser()
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._worker = lambda _account_id: browser  # type: ignore[method-assign]

    request = asyncio.create_task(
        pool.create_text_video(prompt="wait", model="seedance-2.0", duration=5)
    )
    for _ in range(20):
        if pool._keepalive_waiters == 1:
            break
        await asyncio.sleep(0)

    assert request.done() is False
    assert browser.submissions == 0

    maintenance_active = False
    pool._session_capture_accounts.discard("login-a")
    await pool._notify_keepalive_finished()

    assert await asyncio.wait_for(request, timeout=1) == "browser-race-task"
    assert browser.submissions == 1


@pytest.mark.asyncio
async def test_pool_defers_browser_close_while_tasks_are_active(tmp_path: Path) -> None:
    store = TaskStore(str(tmp_path / "deferred-browser-close.db"))
    pool = BrowserPoolClient(Settings(), store)
    store.create_account(account_id="login-a", name="Login A")

    class Worker:
        load = 1
        stopped = False

        async def stop(self) -> None:
            self.stopped = True

    worker = Worker()
    pool._workers["login-a"] = worker  # type: ignore[assignment]
    await pool._acquire_browser_slot("login-a")

    store.create_submission(
        task_id="video-browser-active",
        model="seedance-2.0-mini",
        prompt="keep browser state alive",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    store.claim_submission("video-browser-active")
    store.complete_submission(
        "video-browser-active",
        upstream_task_id="browser_active",
        account_id="login-a",
        advertiser_id="aio-a",
    )

    assert await pool._stop_browser_worker("login-a", worker) is False
    assert pool._workers["login-a"] is worker
    assert worker.stopped is False
    assert "login-a" in pool._browser_slot_accounts
    event = store.list_events(category="account")[0]
    assert event.message == (
        "Chromium close deferred until browser tasks finish"
    )
    assert event.details == {
        "worker_load": 1,
        "persisted_task_ids": ["video-browser-active"],
    }

    worker.load = 0
    assert await pool._stop_browser_worker("login-a", worker) is False
    assert worker.stopped is False

    store.retry_submitted_task(
        "video-browser-active",
        expected_upstream_task_id="browser_active",
        payload={"mode": "text", "media": []},
    )
    assert await pool._stop_browser_worker("login-a", worker) is True
    assert worker.stopped is True
    assert "login-a" not in pool._workers
    assert "login-a" not in pool._browser_slot_accounts


@pytest.mark.asyncio
async def test_pool_uses_other_account_without_waiting_for_keepalive(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_database=str(tmp_path / "keepalive-failover.db")),
        TaskStore(str(tmp_path / "keepalive-failover.db")),
    )

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": "login-a",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "keepalive_active": True,
                "subaccounts": [{
                    "advertiser_id": "sub-a",
                    "enabled": True,
                    "seedance_access": True,
                    "credits": 100,
                }],
            },
            {
                "id": "login-b",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "keepalive_active": False,
                "subaccounts": [{
                    "advertiser_id": "sub-b",
                    "enabled": True,
                    "seedance_access": True,
                    "credits": 100,
                }],
            },
        ]

    class FakeProtocol:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.load += 1
            return "sub-b-task"

    protocol = FakeProtocol()
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = lambda *_args, **_kwargs: protocol  # type: ignore[method-assign]

    task_id = await asyncio.wait_for(
        pool.create_text_video(prompt="fail over", model="seedance-2.0", duration=5),
        timeout=1,
    )

    assert task_id == "sub-b-task"
    assert pool.account_for_task(task_id) == "login-b"
    assert pool._keepalive_waiters == 0


@pytest.mark.asyncio
async def test_protocol_pool_balances_concurrency_across_same_login_subaccounts(
    tmp_path: Path,
) -> None:
    pool = BrowserPoolClient(
        Settings(sd2api_database=str(tmp_path / "protocol-pool.db")),
        TaskStore(str(tmp_path / "protocol-pool.db")),
    )
    account = {
        "id": "login-a",
        "enabled": True,
        "running": True,
        "logged_in": True,
        "session_available": True,
        "queued": 0,
        "busy": False,
        "subaccounts": [
            {
                "advertiser_id": "sub-a",
                "enabled": True,
                "seedance_access": True,
                "credits": 100,
            },
            {
                "advertiser_id": "sub-b",
                "enabled": True,
                "seedance_access": True,
                "credits": 100,
            },
        ],
    }

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [account]

    class FakeProtocol:
        def __init__(self, advertiser_id: str) -> None:
            self.advertiser_id = advertiser_id
            self.load = 0
            self.calls = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.calls += 1
            self.load += 1
            return f"{self.advertiser_id}-task-{self.calls}"

    clients = {name: FakeProtocol(name) for name in ("sub-a", "sub-b")}
    pool._protocol_clients = {
        ("login-a", name): client for name, client in clients.items()
    }  # type: ignore[assignment]
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    tasks = await asyncio.gather(
        *(
            pool.create_text_video(
                prompt=f"same-login-{index}", model="seedance-2.0", duration=5
            )
            for index in range(4)
        )
    )

    assert [task.split("-task", 1)[0] for task in tasks] == [
        "sub-a",
        "sub-b",
        "sub-a",
        "sub-b",
    ]
    assert clients["sub-a"].load == clients["sub-b"].load == 2
    status = await pool.status()
    assert status["max_parallel"] == 496


@pytest.mark.asyncio
async def test_protocol_pool_allows_one_subaccount_until_global_limit(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "global-limit.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "Sub A",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 100,
            },
        ],
    )
    store.set_subaccount_enabled("login-a", "sub-a", True)
    pool = BrowserPoolClient(Settings(sd2api_pool_max_pending=7), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": "login-a",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    "login-a", store.list_subaccounts("login-a")
                ),
            }
        ]

    class FakeProtocol:
        def __init__(self, advertiser_id: str) -> None:
            self.advertiser_id = advertiser_id
            self.load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.load += 1
            return f"{self.advertiser_id}-task-{self.load}"

    clients = {"sub-a": FakeProtocol("sub-a")}
    pool._protocol_clients = {  # type: ignore[assignment]
        ("login-a", "sub-a"): clients["sub-a"]
    }
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    tasks = []
    for index in range(7):
        tasks.append(
            await pool.create_text_video(
                prompt=f"slot-{index}", model="seedance-2.0", duration=5
            )
        )
    assert len(tasks) == 7
    assert clients["sub-a"].load == 7
    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(
            prompt="overflow", model="seedance-2.0", duration=5
        )
    assert error.value.status_code == 429
    assert error.value.code == "pool_queue_full"


@pytest.mark.parametrize(
    ("upstream_error", "minimum_cooldown"),
    [
        (
            TikTokUpstreamError(
                "EndpointAccountRpmRateLimitExceeded",
                status_code=429,
                code="10043101",
            ),
            80,
        ),
        (
            TikTokUpstreamError(
                "User generation 5min limit",
                status_code=429,
                code="10001113",
            ),
            290,
        ),
        (
            TikTokUpstreamError(
                "Concurrent generation full: 5 videos are still processing",
                status_code=429,
                code="concurrency_full",
            ),
            0,
        ),
    ],
)
@pytest.mark.asyncio
async def test_protocol_pool_uses_upstream_limits_to_fail_over_subaccounts(
    tmp_path: Path,
    upstream_error: TikTokUpstreamError,
    minimum_cooldown: int,
) -> None:
    store = TaskStore(str(tmp_path / f"response-limit-{minimum_cooldown}.db"))
    for account_id, advertiser_id in (("a", "sub-a"), ("b", "sub-b")):
        store.create_account(account_id=account_id, name=account_id)
        store.upsert_subaccounts(
            account_id,
            [{
                "advertiser_id": advertiser_id,
                "name": advertiser_id,
                "account_type": "partner",
                "seedance_access": True,
                "credits": 100,
            }],
        )
        store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, store.list_subaccounts(account_id)
                ),
            }
            for account_id in ("a", "b")
        ]

    class LimitedClient:
        load = 0
        requested_models: list[str] = []

        async def create_text_video(self, **kwargs: Any) -> str:
            self.requested_models.append(kwargs["model"])
            if upstream_error.code == "10001113" and kwargs["model"] != "seedance-2.0":
                self.load += 1
                return "other-model-task"
            raise upstream_error

    class HealthyClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.load += 1
            return "healthy-task"

    clients = {"sub-a": LimitedClient(), "sub-b": HealthyClient()}
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    assert await pool.create_text_video(
        prompt="response-driven failover", model="seedance-2.0", duration=5
    ) == "healthy-task"
    limited = store.list_subaccounts("a")[0]
    if upstream_error.code == "10001113":
        model_limit = store.list_subaccount_model_limits("a", "sub-a")[0]
        remaining = int(model_limit.get("rate_limited_until") or 0) - int(time.time())
        assert model_limit["model"] == "seedance-2.0"
        assert limited["rate_limited_until"] is None
    else:
        remaining = int(limited.get("rate_limited_until") or 0) - int(time.time())
    if minimum_cooldown:
        assert remaining >= minimum_cooldown
        if upstream_error.code == "10001113":
            assert model_limit["rate_limit_reason"] == str(upstream_error)
        else:
            assert limited["rate_limit_reason"] == str(upstream_error)
    else:
        assert limited["rate_limited_until"] is None
        assert limited["rate_limit_reason"] is None

    if upstream_error.code in {"10043101", "10001113"}:
        other_model_task = await pool.create_text_video(
            prompt="other model", model="seedance-2.5", duration=5
        )
        if upstream_error.code == "10001113":
            assert other_model_task == "other-model-task"
            assert pool.account_for_task(other_model_task) == "a"
        else:
            assert other_model_task == "healthy-task"
            assert clients["sub-a"].requested_models == ["seedance-2.0"]
            assert pool.account_for_task(other_model_task) == "b"


@pytest.mark.parametrize(
    ("quota_message", "quota_code"),
    [
        ("User Generation Day Limit: limit_level=STRATEGY", "10040104"),
        ("InsufficientCredits", "10044200"),
        ("CREDIT_INSUFFICIENT: insufficient credits", "10044200"),
        ("CREDIT_INSUFFICIENT: insufficient credits", "10049999"),
    ],
)
@pytest.mark.asyncio
async def test_pool_fails_over_when_subaccount_hits_daily_quota(
    tmp_path: Path, quota_message: str, quota_code: str
) -> None:
    store = TaskStore(str(tmp_path / "quota-failover.db"))
    for account_id, advertiser_id in (("a", "sub-a"), ("b", "sub-b")):
        store.create_account(account_id=account_id, name=account_id)
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "partner",
                    "seedance_access": True,
                    "credits": 100,
                }
            ],
        )
        store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, store.list_subaccounts(account_id)
                ),
            }
            for account_id in ("a", "b")
        ]

    class QuotaClient:
        load = 0
        requested_models: list[str] = []

        async def create_text_video(self, **kwargs: Any) -> str:
            self.requested_models.append(kwargs["model"])
            if kwargs["model"] == "seedance-2.0":
                raise TikTokUpstreamError(
                    quota_message,
                    status_code=502,
                    code=quota_code,
                )
            self.load += 1
            return "other-model-task"

    class HealthyClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.load += 1
            return "healthy-task"

    clients = {"sub-a": QuotaClient(), "sub-b": HealthyClient()}
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    task_id = await pool.create_text_video(
        prompt="fail over", model="seedance-2.0", duration=5
    )
    assert task_id == "healthy-task"
    blocked = store.list_subaccount_model_limits("a", "sub-a")[0]
    remaining = blocked["quota_blocked_until"] - int(time.time())
    assert 0 < remaining <= 86400
    assert blocked["quota_blocked_until"] % 86400 == 0
    assert blocked["quota_reason"] == quota_message
    assert blocked["model"] == "seedance-2.0"
    assert store.list_subaccounts("a")[0]["credits"] == 100
    assert pool.account_for_task(task_id) == "b"

    other_model_task = await pool.create_text_video(
        prompt="other model remains available", model="seedance-2.5", duration=5
    )
    assert other_model_task == "other-model-task"
    assert pool.account_for_task(other_model_task) == "a"

    same_model_task = await pool.create_text_video(
        prompt="blocked model changes account", model="seedance-2.0", duration=5
    )
    assert same_model_task == "healthy-task"
    assert clients["sub-a"].requested_models == ["seedance-2.0", "seedance-2.5"]
    assert pool.account_for_task(same_model_task) == "b"


@pytest.mark.asyncio
async def test_pool_disables_frozen_credit_account_and_fails_over(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "frozen-credit-account.db"))
    for account_id, advertiser_id in (("frozen", "frozen-a"), ("healthy", "healthy-a")):
        store.create_account(account_id=account_id, name=account_id)
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "partner",
                    "seedance_access": True,
                    "credits": 3455,
                }
            ],
        )
        store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, store.list_subaccounts(account_id)
                ),
            }
            for account_id in ("frozen", "healthy")
        ]

    class FrozenClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            raise TikTokUpstreamError(
                "CreditAccountFrozen",
                status_code=502,
                code="10044103",
            )

    class HealthyClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            return "healthy-task"

    clients = {"frozen-a": FrozenClient(), "healthy-a": HealthyClient()}
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    task_id = await pool.create_text_video(
        prompt="fail over frozen credit account",
        model="seedance-2.0",
        duration=5,
    )

    assert task_id == "healthy-task"
    frozen = store.list_subaccounts("frozen")[0]
    assert frozen["enabled"] is False
    assert frozen["credits"] == 3455
    assert frozen["last_error"] == "CreditAccountFrozen"
    assert frozen["quota_blocked_until"] is None
    assert store.list_subaccount_model_limits("frozen", "frozen-a") == []
    assert pool.account_for_task(task_id) == "healthy"

    other_model_task = await pool.create_text_video(
        prompt="disabled account stays disabled",
        model="seedance-2.5",
        duration=5,
    )
    assert other_model_task == "healthy-task"

    store.upsert_subaccounts(
        "frozen",
        [
            {
                "advertiser_id": "frozen-a",
                "name": "frozen-a-refreshed",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 3400,
                "credit_frozen": True,
                "credit_frozen_reason": "cue_credit_frozen_reason_1",
                "last_error": None,
            }
        ],
    )
    refreshed = store.list_subaccounts("frozen")[0]
    assert refreshed["enabled"] is False
    assert refreshed["credits"] == 3400
    assert refreshed["name"] == "frozen-a-refreshed"
    assert refreshed["last_error"] == "CreditAccountFrozen"


def test_daily_pool_boundaries_use_utc_midnight() -> None:
    assert BrowserPoolClient._utc_today_start(1_756_684_799) == 1_756_598_400
    assert BrowserPoolClient._utc_today_start(1_756_684_800) == 1_756_684_800
    assert BrowserPoolClient._next_utc_day_start(1_756_684_799) == 1_756_684_800
    assert BrowserPoolClient._next_utc_day_start(1_756_684_800) == 1_756_771_200


def test_rpm_limit_detection_requires_rpm_provider_semantics() -> None:
    assert is_tiktok_rpm_rate_limit(
        "10043101",
        "provider_code=EndpointAccountRpmRateLimitExceeded "
        "provider_message=RPM (Requests Per Minute) limit exceeded",
    )
    assert not is_tiktok_rpm_rate_limit(
        "10043101", "User Generation Day Limit: limit_level=STRATEGY"
    )


def test_dispatch_ticket_expired_detection() -> None:
    assert is_tiktok_dispatch_ticket_expired(" 10040266 ")
    assert is_tiktok_dispatch_ticket_expired(
        None, "DISPATCH_TICKET_EXPIRED: dispatch ticket 13207215 ended: MAX_WAIT_EXCEEDED "
    )
    assert is_tiktok_dispatch_ticket_expired(None, "DISPATCH_TICKET_EXPIRED")
    assert is_tiktok_dispatch_ticket_expired(
        None, "Dispatch Ticket 13207215 ended: MAX_WAIT_EXCEEDED"
    )
    assert not is_tiktok_dispatch_ticket_expired("10001303", "MAX_WAIT_EXCEEDED")
    assert not is_tiktok_dispatch_ticket_expired("10040209", "ResourceUnavailable")
    assert not is_tiktok_dispatch_ticket_expired(None, "dispatch ticket cancelled")


def test_resource_unavailable_detection_requires_gateway_failure() -> None:
    message = (
        "ResourceUnavailable: provider_code= provider_message=<html>"
        "<h1>504 Gateway Time-out</h1><center>TLB</center></html>"
    )
    assert is_tiktok_resource_unavailable("10040209", message)
    assert not is_tiktok_resource_unavailable("10040209", "Invalid resource")
    assert not is_tiktok_resource_unavailable("50000", message)


def test_pool_normalizes_model_aliases_for_cooldowns() -> None:
    assert BrowserPoolClient._model_key("sora-2") == "seedance-2.0"
    assert BrowserPoolClient._model_key("Dreamina_Seedance_2-5") == "seedance-2.5"
    assert BrowserPoolClient._model_key("seedance-2-0-mini") == "seedance-2.0-mini"


@pytest.mark.parametrize(
    ("error_code", "error_message", "failures"),
    [
        (
            "50000",
            "biz error: remote or network error[remote]: "
            "THRIFT_EGRESS request timeout connect_timeout=50ms",
            2,
        ),
        ("10001200", "Face check timed out", 2),
        (
            "10040209",
            "ResourceUnavailable: provider_message="
            "<h1>504 Gateway Time-out</h1><center>TLB</center>",
            3,
        ),
        (
            "tiktok_transport_error",
            "TikTok media upload temporarily failed",
            3,
        ),
    ],
)
@pytest.mark.asyncio
async def test_pool_retries_transient_submission_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    error_code: str,
    error_message: str,
    failures: int,
) -> None:
    store = TaskStore(str(tmp_path / "submission-retry.db"))
    store.create_account(account_id="a", name="a")
    store.upsert_subaccounts(
        "a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "sub-a",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 100,
            }
        ],
    )
    store.set_subaccount_enabled("a", "sub-a", True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": "a",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    "a", store.list_subaccounts("a")
                ),
            }
        ]

    class TransientClient:
        load = 0
        attempts = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.attempts += 1
            if self.attempts <= failures:
                raise TikTokUpstreamError(
                    error_message,
                    status_code=502,
                    code=error_code,
                )
            return "retried-task"

    async def no_sleep(_delay: float) -> None:
        return None

    client = TransientClient()
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: client
    )
    monkeypatch.setattr(asyncio, "sleep", no_sleep)

    assert await pool.create_text_video(
        prompt="retry timeout", model="seedance-2.0", duration=5
    ) == "retried-task"
    assert client.attempts == failures + 1
    retry_events = [
        event
        for event in store.list_events()
        if event.message == "Retrying task submission after transient upstream error"
    ]
    assert len(retry_events) == failures
    failure_events = [
        event
        for event in store.list_events()
        if event.message == "Subaccount task submission failed"
    ]
    assert len(failure_events) == failures
    assert failure_events[0].account_id == "a"
    assert failure_events[0].details == {
        "advertiser_id": "sub-a",
        "model": "seedance-2.0",
        "operation": "text",
        "protocol_mode": True,
        "upstream_code": error_code,
        "upstream_message": error_message,
        "account_id": "a",
    }


@pytest.fixture
async def subaccount_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[BrowserPoolClient]:
    store = TaskStore(str(tmp_path / "subaccounts.db"))
    store.create_account(
        account_id="parent",
        name="Parent",
        username="parent@example.com",
        password_ciphertext="stored-password",
    )
    store.update_account(
        "parent",
        session_ciphertext="stored-session",
        session_updated_at=int(time.time()),
        login_state="logged_in",
    )
    store.upsert_subaccounts(
        "parent",
        [
            {
                "advertiser_id": key,
                "name": name,
                "seedance_access": True,
                "credits": 100,
            }
            for key, name in (("sub-a", "Sub A"), ("sub-b", "Sub B"))
        ],
    )
    pool = BrowserPoolClient(Settings(sd2api_auto_login=True), store)
    pool._started_accounts.add("parent")
    monkeypatch.setattr(
        pool, "_schedule_login", lambda _: pytest.fail("unexpected login")
    )

    def invalid_account(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401, json={"code": 10001106, "message": "Invalid Account"}
        )

    for advertiser_id in (None, "sub-a", "sub-b"):
        if advertiser_id:
            store.set_subaccount_enabled("parent", advertiser_id, True)
        pool._protocol_clients[("parent", advertiser_id)] = ProtocolTikTokClient(
            pool.settings,
            protocol_session(),
            account_id="parent",
            advertiser_id=advertiser_id,
            transport=httpx.MockTransport(invalid_account),
        )
    yield pool
    await pool._close_protocol_clients()


@pytest.mark.asyncio
async def test_pool_invalid_subaccount_fails_over_within_parent(
    subaccount_pool: BrowserPoolClient,
) -> None:
    pool = subaccount_pool
    first = await pool._protocol_client("parent", "sub-a")._get_client()
    second = pool._protocol_client("parent", "sub-b")
    second.transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"data": {"task_id": "healthy-task"}})
    )

    task_id = await pool.create_text_video(
        prompt="test", model="seedance-2.0", duration=5
    )

    assert task_id == "healthy-task"
    assert pool.account_for_task(task_id) == "parent"
    assert pool.advertiser_for_task(task_id) == "sub-b"
    assert first.is_closed
    assert ("parent", "sub-a") not in pool._protocol_clients
    assert pool._protocol_clients[("parent", "sub-b")] is second
    assert ("parent", None) in pool._protocol_clients
    assert pool.store.account_session("parent") == "stored-session"
    assert pool.store.get_account("parent")["login_state"] == "logged_in"
    invalid, healthy = pool.store.list_subaccounts("parent")
    assert invalid["enabled"] is False
    assert invalid["last_error"] == "Invalid Account"
    assert healthy["enabled"] is True
    assert healthy["last_error"] is None
    (event,) = pool.store.list_events(category="account", level="warning")
    assert event.message == (
        "Subaccount is no longer valid in TikTok and has been disabled"
    )
    assert event.details["advertiser_id"] == "sub-a"


@pytest.mark.asyncio
async def test_pool_all_invalid_subaccounts_return_unavailable(
    subaccount_pool: BrowserPoolClient,
) -> None:
    pool = subaccount_pool
    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(prompt="test", model="seedance-2.0", duration=5)
    assert error.value.status_code == 503
    assert error.value.code == "account_pool_unavailable"
    assert "invalid subaccounts" in str(error.value)
    assert pool.store.account_session("parent") == "stored-session"
    assert pool.store.get_account("parent")["login_state"] == "logged_in"
    assert set(pool._protocol_clients) == {("parent", None)}
    assert all(not item["enabled"] for item in pool.store.list_subaccounts("parent"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "message", "expected_code"),
    [
        (10040104, "User Generation Day Limit", "subaccount_daily_quota_exhausted"),
        (10001113, "User Generation 5min Limit", "subaccount_rate_limited"),
    ],
)
async def test_pool_invalid_subaccount_does_not_mask_remaining_limit(
    subaccount_pool: BrowserPoolClient, code: int, message: str, expected_code: str
) -> None:
    pool = subaccount_pool
    pool._protocol_client("parent", "sub-b").transport = httpx.MockTransport(
        lambda request: httpx.Response(429, json={"code": code, "message": message})
    )
    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(prompt="test", model="seedance-2.0", duration=5)

    assert error.value.status_code == 429
    assert error.value.code == expected_code
    assert pool.store.account_session("parent") == "stored-session"
    invalid, limited = pool.store.list_subaccounts("parent")
    assert invalid["enabled"] is False
    assert invalid["last_error"] == "Invalid Account"
    assert limited["enabled"] is True


@pytest.mark.asyncio
async def test_pool_fails_over_to_another_login_when_session_expires(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "authentication-failover.db"))
    for account_id, advertiser_ids in (
        ("expired", ("expired-a", "expired-b")),
        ("healthy", ("healthy-a",)),
    ):
        store.create_account(account_id=account_id, name=account_id)
        store.update_account(
            account_id,
            session_ciphertext=f"{account_id}-session",
            session_updated_at=int(time.time()),
            login_state="logged_in",
        )
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "partner",
                    "seedance_access": True,
                    "credits": 100,
                }
                for advertiser_id in advertiser_ids
            ],
        )
        for advertiser_id in advertiser_ids:
            store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, store.list_subaccounts(account_id)
                ),
            }
            for account_id in ("expired", "healthy")
        ]

    class ExpiredClient:
        load = 0

        def __init__(self) -> None:
            self.calls = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            self.calls += 1
            raise TikTokUpstreamError(
                "InvalidLogin",
                status_code=502,
                code="38001001",
            )

    class HealthyClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            return "healthy-task"

    expired_clients = {
        advertiser_id: ExpiredClient()
        for advertiser_id in ("expired-a", "expired-b")
    }
    clients: dict[str, Any] = {
        **expired_clients,
        "healthy-a": HealthyClient(),
    }
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    task_id = await pool.create_text_video(
        prompt="fail over after logout", model="seedance-2.0", duration=5
    )

    assert task_id == "healthy-task"
    assert sum(client.calls for client in expired_clients.values()) == 1
    assert pool.account_for_task(task_id) == "healthy"
    expired_account = store.get_account("expired")
    assert expired_account is not None
    assert expired_account["login_state"] == "pending"
    assert expired_account["session_available"] is False
    assert expired_account["last_error"] == (
        "TikTok session expired; the account must log in again"
    )


@pytest.mark.asyncio
async def test_pool_returns_authentication_error_only_after_all_logins_expire(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "all-authentication-expired.db"))
    for account_id in ("a", "b"):
        advertiser_id = f"sub-{account_id}"
        store.create_account(account_id=account_id, name=account_id)
        store.update_account(
            account_id,
            session_ciphertext=f"{account_id}-session",
            session_updated_at=int(time.time()),
            login_state="logged_in",
        )
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "account_type": "partner",
                    "seedance_access": True,
                    "credits": 100,
                }
            ],
        )
        store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": account_id,
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    account_id, store.list_subaccounts(account_id)
                ),
            }
            for account_id in ("a", "b")
        ]

    class ExpiredClient:
        load = 0

        async def create_text_video(self, **kwargs: Any) -> str:
            raise TikTokUpstreamError(
                "TikTok session expired; the account must log in again",
                status_code=401,
                code="tiktok_authentication_error",
            )

    clients = {f"sub-{account_id}": ExpiredClient() for account_id in ("a", "b")}
    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(
            prompt="all logged out", model="seedance-2.0", duration=5
        )

    assert error.value.status_code == 401
    assert error.value.code == "tiktok_authentication_error"
    for account_id in ("a", "b"):
        account = store.get_account(account_id)
        assert account is not None
        assert account["login_state"] == "pending"
        assert account["session_available"] is False


@pytest.mark.asyncio
async def test_pool_returns_429_when_every_selected_subaccount_is_quota_blocked(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "all-quota-blocked.db"))
    store.create_account(account_id="a", name="A")
    store.upsert_subaccounts(
        "a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "Sub A",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 100,
            }
        ],
    )
    store.set_subaccount_enabled("a", "sub-a", True)
    store.update_subaccount_model_limit(
        "a",
        "sub-a",
        "seedance-2.0",
        quota_blocked_until=int(time.time()) + 600,
        quota_reason="Daily generation limit reached",
        quota_updated_at=int(time.time()),
    )
    pool = BrowserPoolClient(Settings(), store)

    async def fake_list_accounts() -> list[dict[str, Any]]:
        return [
            {
                "id": "a",
                "enabled": True,
                "running": True,
                "logged_in": True,
                "session_available": True,
                "subaccounts": pool._decorate_subaccounts(
                    "a", store.list_subaccounts("a")
                ),
            }
        ]

    pool.list_accounts = fake_list_accounts  # type: ignore[method-assign]
    with pytest.raises(TikTokUpstreamError) as error:
        await pool.create_text_video(
            prompt="blocked", model="seedance-2.0", duration=5
        )
    assert error.value.status_code == 429
    assert error.value.code == "subaccount_daily_quota_exhausted"


@pytest.mark.asyncio
async def test_refresh_subaccounts_prunes_missing_subaccounts_and_limits(
    subaccount_pool: BrowserPoolClient,
) -> None:
    pool = subaccount_pool
    store = pool.store
    store.create_account(account_id="other", name="Other")
    store.upsert_subaccounts("other", [{"advertiser_id": "sub-a"}])
    for owner, key in (("parent", "sub-a"), ("parent", "sub-b"), ("other", "sub-a")):
        store.update_subaccount_model_limit(
            owner, key, "seedance-2.0", quota_blocked_until=123
        )
    store.update_subaccount_model_limit(
        "parent", "sub-a", "seedance-2.5", rate_limited_until=456
    )
    root = pool._protocol_client("parent")
    root.transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, json={"accounts": [{"aioClientID": "sub-b", "profileName": "Sub B"}]}
        )
    )
    removed = await pool._protocol_client("parent", "sub-a")._get_client()
    retained = await pool._protocol_client("parent", "sub-b")._get_client()
    other = ProtocolTikTokClient(
        pool.settings, protocol_session(), account_id="other", advertiser_id="sub-a"
    )
    pool._protocol_clients[("other", "sub-a")] = other

    result = await pool.refresh_subaccounts("parent", check_access=False)

    (remaining,) = result["subaccounts"]
    assert remaining["advertiser_id"] == "sub-b"
    assert remaining["enabled"] is True
    assert remaining["seedance_access"] is True
    assert remaining["credits"] == 100
    assert store.list_subaccount_model_limits("parent", "sub-a") == []
    assert len(store.list_subaccount_model_limits("parent", "sub-b")) == 1
    assert len(store.list_subaccounts("other")) == 1
    assert len(store.list_subaccount_model_limits("other", "sub-a")) == 1
    assert removed.is_closed and not retained.is_closed
    assert ("parent", "sub-a") not in pool._protocol_clients
    assert pool._protocol_clients[("parent", None)] is root
    assert pool._protocol_clients[("other", "sub-a")] is other
    (event,) = store.list_events(category="account", level="warning")
    assert event.account_id == "parent"
    assert event.details == {
        "removed_subaccounts": [{"advertiser_id": "sub-a", "name": "Sub A"}]
    }


@pytest.mark.asyncio
async def test_refresh_subaccounts_no_valid_ids_preserves_existing_rows(
    subaccount_pool: BrowserPoolClient,
) -> None:
    pool = subaccount_pool
    before = pool.store.list_subaccounts("parent")
    pool._protocol_client("parent").transport = httpx.MockTransport(
        lambda request: httpx.Response(200, json={"accounts": [{}]})
    )
    await pool.refresh_subaccounts("parent")
    assert pool.store.list_subaccounts("parent") == before
    assert not pool.store.list_events(category="account", level="warning")


@pytest.mark.asyncio
async def test_refresh_subaccounts_disables_invalid_capability_context(
    subaccount_pool: BrowserPoolClient,
) -> None:
    pool = subaccount_pool
    pool._protocol_client("parent").transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200, json={"accounts": [{"aioClientID": "sub-a"}, {"aioClientID": "sub-b"}]}
        )
    )
    pool._protocol_client("parent", "sub-b").transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            json={
                "account": {"aioClientID": "sub-b"},
                "credits": 80,
                "userSegmentTier": "T1",
            },
        )
    )
    result = await pool.refresh_subaccounts("parent")
    invalid, healthy = result["subaccounts"]
    assert invalid["enabled"] is False
    assert invalid["seedance_access"] is False
    assert invalid["credits"] is None
    assert invalid["last_error"] == "Invalid Account"
    assert healthy["enabled"] is True
    assert healthy["seedance_access"] is True
    assert healthy["credits"] == 80
    assert pool.store.account_session("parent") == "stored-session"
    assert ("parent", "sub-a") not in pool._protocol_clients


@pytest.mark.asyncio
async def test_refresh_subaccounts_is_allowed_while_generation_is_active(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "refresh-active.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.create(
        task_id="active-task",
        api="openai",
        model="seedance-2.0",
        prompt="active",
        seconds=5,
        account_id="login-a",
        advertiser_id="sub-a",
    )
    pool = BrowserPoolClient(Settings(), store)

    class RootClient:
        async def discover_subaccounts(self) -> list[dict[str, Any]]:
            return [
                {
                    "advertiser_id": "sub-a",
                    "name": "Sub A",
                    "account_type": "partner",
                }
            ]

    class SubClient:
        async def account_capabilities(self) -> dict[str, Any]:
            return {
                "advertiser_id": "sub-a",
                "credits": 95,
                "seedance_access": True,
            }

    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: (
            SubClient() if advertiser_id else RootClient()
        )
    )
    result = await pool.refresh_subaccounts("login-a", check_access=True)
    assert result["subaccounts"][0]["credits"] == 95


@pytest.mark.asyncio
async def test_refresh_subaccounts_tracks_credit_frozen_state_without_auto_enabling(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "refresh-credit-frozen.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "Sub A",
                "seedance_access": True,
                "credits": 3455,
            }
        ],
    )
    store.set_subaccount_enabled("login-a", "sub-a", True)
    pool = BrowserPoolClient(Settings(), store)

    class RootClient:
        async def discover_subaccounts(self) -> list[dict[str, Any]]:
            return [
                {
                    "advertiser_id": "sub-a",
                    "name": "Sub A",
                    "account_type": "client",
                }
            ]

    class SubClient:
        frozen = True

        async def account_capabilities(self) -> dict[str, Any]:
            return {
                "advertiser_id": "sub-a",
                "credits": 3455,
                "credit_frozen": self.frozen,
                "credit_frozen_reason": (
                    "cue_credit_frozen_reason_1" if self.frozen else None
                ),
                "seedance_access": True,
            }

    sub_client = SubClient()
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: (
            sub_client if advertiser_id else RootClient()
        )
    )

    frozen_result = await pool.refresh_subaccounts("login-a", check_access=True)
    frozen = frozen_result["subaccounts"][0]
    assert frozen["enabled"] is False
    assert frozen["credit_frozen"] is True
    assert frozen["credit_frozen_reason"] == "cue_credit_frozen_reason_1"
    assert frozen["credits"] == 3455
    assert frozen["last_error"] == (
        "CreditAccountFrozen: cue_credit_frozen_reason_1"
    )

    sub_client.frozen = False
    recovered_result = await pool.refresh_subaccounts("login-a", check_access=True)
    recovered = recovered_result["subaccounts"][0]
    assert recovered["enabled"] is False
    assert recovered["credit_frozen"] is False
    assert recovered["credit_frozen_reason"] is None
    assert recovered["last_error"] is None


@pytest.mark.asyncio
async def test_refresh_subaccounts_preserves_last_good_capabilities_after_retries_fail(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "refresh-preserve.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "Sub A",
                "seedance_access": True,
                "credits": 400,
            }
        ],
    )
    store.set_subaccount_enabled("login-a", "sub-a", True)
    pool = BrowserPoolClient(Settings(), store)

    class RootClient:
        async def discover_subaccounts(self) -> list[dict[str, Any]]:
            return [
                {
                    "advertiser_id": "sub-a",
                    "name": "Sub A",
                    "account_type": "client",
                }
            ]

    class SubClient:
        async def account_capabilities(self) -> dict[str, Any]:
            raise TikTokUpstreamError(
                "Error 5: Out of memory (Needed 8384576 bytes)",
                code="5",
            )

    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: SubClient() if advertiser_id else RootClient()
    )

    result = await pool.refresh_subaccounts("login-a", check_access=True)
    subaccount = result["subaccounts"][0]
    assert subaccount["enabled"] is True
    assert subaccount["seedance_access"] is True
    assert subaccount["credits"] == 400
    assert subaccount["last_error"].startswith(SUBACCOUNT_REFRESH_ERROR_PREFIX)
    event = store.list_events(level="error", category="account")[0]
    assert event.message == SUBACCOUNT_REFRESH_ERROR_PREFIX
    assert event.details == {
        "advertiser_id": "sub-a",
        "subaccount_name": "Sub A",
        "upstream_code": "5",
        "upstream_message": "Error 5: Out of memory (Needed 8384576 bytes)",
    }


@pytest.mark.asyncio
async def test_scheduled_subaccount_refresh_only_runs_for_started_sessions(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "scheduled-refresh.db"))
    for account_id in ("ready", "stopped", "disabled"):
        store.create_account(account_id=account_id, name=account_id)
        store.update_account(
            account_id,
            session_ciphertext="stored-session",
            session_updated_at=int(time.time()),
            login_state="logged_in",
            enabled=account_id != "disabled",
        )
    pool = BrowserPoolClient(Settings(), store)
    pool._started_accounts.update({"ready", "disabled"})
    refreshed: list[str] = []

    async def refresh(account_id: str, *, check_access: bool = True) -> dict[str, Any]:
        assert check_access is True
        refreshed.append(account_id)
        return {}

    pool.refresh_subaccounts = refresh  # type: ignore[method-assign]
    await pool._run_subaccount_refresh_once()

    assert refreshed == ["ready"]


@pytest.mark.asyncio
async def test_protocol_pool_refreshes_subaccount_credits_after_terminal_task(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "credit-pool.db"))
    pool = BrowserPoolClient(Settings(), store)
    pool._task_accounts["task-1"] = "login-a"
    pool._task_advertisers["task-1"] = "sub-a"
    updates: dict[str, Any] = {}

    class FakeProtocol:
        async def check_task(self, task_id: str) -> UpstreamTask:
            return UpstreamTask(
                id=task_id,
                status="succeeded",
                progress=100,
                video_id="vid",
                video_url="https://cdn.example/video.mp4",
            )

        async def account_capabilities(self) -> dict[str, Any]:
            return {"credits": 95}

    store.get_account = (  # type: ignore[method-assign]
        lambda _account_id: {"session_available": True}
    )

    def capture_update(_account_id: str, _advertiser_id: str, **changes: Any):
        updates.update(changes)

    store.update_subaccount = capture_update  # type: ignore[method-assign]
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, _advertiser_id=None: FakeProtocol()
    )

    task = await pool.check_task("task-1")
    assert task.status == "succeeded"
    assert updates["credits"] == 95
    assert isinstance(updates["last_checked_at"], int)


@pytest.mark.asyncio
async def test_pool_does_not_fall_back_to_browser_for_persisted_protocol_task(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "protocol-status-routing.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.create(
        task_id="video-local",
        api="openai",
        model="seedance-2.0-mini",
        prompt="test",
        seconds=15,
        account_id="login-a",
        advertiser_id="sub-a",
    )
    store.update(
        "video-local",
        status="running",
        progress=50,
        upstream_task_id="7688642324226408454",
        submission_status="submitted",
    )
    pool = BrowserPoolClient(Settings(), store)

    class UnexpectedBrowser:
        async def check_task(self, _task_id: str) -> UpstreamTask:
            raise AssertionError("protocol tasks must not use browser memory")

    pool._worker = lambda _account_id: UnexpectedBrowser()  # type: ignore[method-assign]

    with pytest.raises(TikTokUpstreamError) as error:
        await pool.check_task("7688642324226408454")

    assert error.value.status_code == 503
    assert error.value.code == "protocol_session_unavailable"


@pytest.mark.asyncio
async def test_refresh_keeps_protocol_task_status_while_session_is_unavailable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "protocol-status-cache.db"))
    task_store.create_account(account_id="login-a", name="Login A")
    task_store.create(
        task_id="video-local",
        api="openai",
        model="seedance-2.0-mini",
        prompt="test",
        seconds=15,
        account_id="login-a",
        advertiser_id="sub-a",
    )
    record = task_store.update(
        "video-local",
        status="running",
        progress=50,
        upstream_task_id="7688642324226408454",
        submission_status="submitted",
    )
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "client", BrowserPoolClient(Settings(), task_store))

    refreshed = await main.refresh(record)

    assert refreshed.status == "running"
    assert refreshed.progress == 50
    assert task_store.get("video-local") == record


@pytest.mark.parametrize(
    "endpoint", ["generate-task/check", "history/task/detail", "history/tasks"]
)
@pytest.mark.asyncio
async def test_pool_check_task_invalid_subaccount_preserves_parent(
    subaccount_pool: BrowserPoolClient, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    pool = subaccount_pool
    store = pool.store
    store.create(
        task_id="video-local",
        api="openai",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        account_id="parent",
        advertiser_id="sub-a",
    )
    record = store.update(
        "video-local",
        status="running",
        upstream_task_id="upstream-task",
        draft_id="draft" if endpoint == "history/task/detail" else None,
        submission_status="submitted",
    )
    client = pool._protocol_client("parent", "sub-a")
    if endpoint == "history/tasks":
        store.prune_missing_subaccounts("parent", ["sub-b"])

        def history(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("generate-task/check"):
                return httpx.Response(200, json={"data": {}})
            return httpx.Response(
                401, json={"code": 10001106, "message": "Invalid Account"}
            )

        client.transport = httpx.MockTransport(history)
    raw = await client._get_client()
    monkeypatch.setattr(main, "client", pool)
    monkeypatch.setattr(main, "store", store)
    with pytest.raises(TikTokUpstreamError) as error:
        if endpoint == "generate-task/check":
            await pool.check_task("upstream-task")
        else:
            await main.refresh(record)
    assert error.value.code == SUBACCOUNT_INVALID_CODE
    assert error.value.status_code == 403
    assert error.value.context["request_path"].endswith(endpoint)
    assert raw.is_closed
    assert set(pool._protocol_clients) == {("parent", None), ("parent", "sub-b")}
    assert store.account_session("parent") == "stored-session"
    assert store.get_account("parent")["login_state"] == "logged_in"
    by_id = {item["advertiser_id"]: item for item in store.list_subaccounts("parent")}
    assert by_id["sub-b"]["enabled"] is True
    if endpoint == "history/tasks":
        assert "sub-a" not in by_id
    else:
        assert by_id["sub-a"]["enabled"] is False
        assert by_id["sub-a"]["last_error"] == "Invalid Account"


@pytest.mark.asyncio
async def test_pool_check_task_expires_session_after_authentication_failure(
    tmp_path: Path,
) -> None:
    task_store = TaskStore(str(tmp_path / "poll-auth-account.db"))
    task_store.create_account(account_id="login-a", name="Login A")
    task_store.update_account(
        "login-a",
        session_ciphertext="encrypted-session",
        session_updated_at=int(time.time()),
        login_state="logged_in",
    )
    task_store.create_submission(
        task_id="video-local",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    task_store.claim_submission("video-local")
    task_store.complete_submission(
        "video-local",
        upstream_task_id="tiktok-task-123",
        account_id="login-a",
        advertiser_id="sub-a",
    )
    pool = BrowserPoolClient(Settings(sd2api_auto_login=False), task_store)

    class ExpiredClient:
        async def check_task(self, _task_id: str) -> UpstreamTask:
            raise TikTokUpstreamError(
                "InvalidLogin",
                status_code=502,
                code="38001001",
            )

    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, _advertiser_id=None: ExpiredClient()
    )

    with pytest.raises(TikTokUpstreamError) as error:
        await pool.check_task("tiktok-task-123")

    assert error.value.status_code == 401
    assert error.value.code == "tiktok_authentication_error"
    account = task_store.get_account("login-a")
    assert account is not None
    assert account["login_state"] == "pending"
    assert account["session_available"] is False
    assert account["last_error"] == (
        "TikTok session expired; the account must log in again"
    )
    record = task_store.get("video-local")
    assert record is not None
    assert record.upstream_task_id == "tiktok-task-123"
    assert record.submission_status == "submitted"


def test_admin_account_routes_without_starting_browser(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    pool_store = TaskStore(str(tmp_path / "admin.db"))
    pool = BrowserPoolClient(
        Settings(
            sd2api_browser_profile=str(tmp_path / "profiles"),
            sd2api_admin_key="test-admin-key-at-least-16-characters",
        ),
        pool_store,
    )
    monkeypatch.setattr(main, "store", pool_store)
    monkeypatch.setattr(main, "client", pool)
    api = TestClient(main.app)
    headers = {
        "Authorization": f"Bearer {main.settings.sd2api_admin_key or main.settings.sd2api_api_key}"
    }

    created = api.post(
        "/admin/accounts",
        headers=headers,
        json={
            "username": "primary@example.com",
            "password": "primary-password",
            "start": False,
        },
    )
    listed = api.get("/admin/accounts", headers=headers)
    status = api.get("/admin/pool/status", headers=headers)
    dashboard = api.get("/admin")
    version = api.get("/admin/version")
    styles = api.get("/admin/assets/admin.css")
    script = api.get("/admin/assets/admin.js")
    logs = api.get("/admin/logs", headers=headers)
    paged_logs = api.get("/admin/logs?limit=50&page=1", headers=headers)
    paged_tasks = api.get("/admin/tasks?limit=50&page=1", headers=headers)
    secured = api.post(
        "/admin/accounts",
        headers=headers,
        json={
            "id": "account_secure",
            "name": "Secure account",
            "username": "login@example.com",
            "password": "not-stored-in-plain-text",
            "start": False,
        },
    )

    assert created.status_code == 200
    assert created.json()["id"].startswith("account_")
    assert created.json()["name"] == "primary@example.com"
    assert created.json()["running"] is False
    assert listed.json()["data"][0]["name"] == "primary@example.com"
    assert status.json()["max_parallel"] == 0
    assert dashboard.status_code == 200
    assert version.json() == {"version": "1.2.1"}
    assert 'id="appVersion"' in dashboard.text
    assert 'href="https://github.com/usdfan/sd2api"' in dashboard.text
    assert "sd2api 控制台" in dashboard.text
    assert 'id="vToday"' in dashboard.text
    assert 'id="vWeek"' in dashboard.text
    assert 'id="vWeekSucceeded"' in dashboard.text
    assert "本周任务数量" in dashboard.text
    assert "本周成功数量" in dashboard.text
    assert "本周生成数量" not in dashboard.text
    assert '<option value="nonterminal">非终态</option>' in dashboard.text
    assert all(label in dashboard.text for label in ("生视频", "号池管理", "日志", "视频管理", "系统配置"))
    assert 'name="email_address"' not in dashboard.text
    assert styles.status_code == 200
    assert ".sidebar" in styles.text
    assert ".sidebar-foot { margin-top: auto;" in styles.text
    assert script.status_code == 200
    assert "refreshVideos" in script.text
    assert '$("vToday").textContent = summary.today || 0' in script.text
    assert '$("vWeek").textContent = summary.week || 0' in script.text
    assert '$("vWeekSucceeded").textContent = summary.week_succeeded || 0' in script.text
    assert "state.refreshQueued = true" in script.text
    assert "if (state.refreshQueued)" in script.text
    assert 'refresh_pending: refreshPending' in script.text
    assert "state.skipVideoPendingRefresh = true" in script.text
    assert "部分模型冷却" in script.text
    assert "模型限额：" in script.text
    assert "admin.css?v=15" in dashboard.text
    assert "admin.js?v=23" in dashboard.text
    assert 'id="collapseAllAccounts"' in dashboard.text
    assert "data-account-collapse" in script.text
    assert "sd2api_collapsed_subaccounts" in script.text
    assert ".subaccount-toggle" in styles.text
    assert "/admin/version" in script.text
    assert "ttoh" not in dashboard.text.lower()
    assert "ttoh" not in styles.text.lower()
    assert "ttoh" not in script.text.lower()
    assert 'class="switch-track"' in script.text
    assert "加入调度" in script.text
    assert "待调度" not in script.text
    assert '<span class="pill info">当前</span>' not in script.text
    assert logs.status_code == 200
    assert paged_logs.json()["pagination"]["page_size"] == 50
    assert paged_logs.json()["pagination"]["total"] >= 1
    assert paged_tasks.json()["pagination"] == {"page": 1, "page_size": 50, "total": 0}
    assert 'id="logPagination"' in dashboard.text
    assert 'id="videoPagination"' in dashboard.text
    assert "[50, 100, 200, 500]" in script.text
    assert any(item["message"] == "账号已加入号池" for item in logs.json()["data"])
    assert secured.status_code == 200
    assert secured.json()["credentials_configured"] is True
    assert "password_ciphertext" not in secured.json()
    stored = pool_store.get_account("account_secure", include_secret=True)
    assert stored is not None
    assert stored["password_ciphertext"] != "not-stored-in-plain-text"
    assert stored["email_address"] == "login@example.com"

    pool_store.upsert_subaccounts(
        "account_secure",
        [
            {
                "advertiser_id": "7668593711596617729",
                "name": "Partner account",
                "account_type": "partner",
                "seedance_access": True,
                "credits": 2000,
            }
        ],
    )
    selected = api.patch(
        "/admin/accounts/account_secure/subaccounts/7668593711596617729",
        headers=headers,
        json={"enabled": True},
    )
    assert selected.status_code == 200
    assert selected.json()["enabled"] is True
    assert selected.json()["credits"] == 2000


def test_runtime_config_file_round_trip_and_admin_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main
    from sd2api.config import RuntimeConfig, load_runtime_config, save_runtime_config

    path = tmp_path / "config.json"
    original = RuntimeConfig(
        database=str(tmp_path / "runtime.db"),
        browser_profile=str(tmp_path / "profiles"),
        upload_dir=str(tmp_path / "uploads"),
        pool_max_pending=500,
    )
    save_runtime_config(original, path)
    loaded, source = load_runtime_config(path)
    assert source == "file"
    assert loaded == original
    assert "pool_quota_cooldown" not in RuntimeConfig.model_validate(
        {"pool_quota_cooldown": 86400}
    ).model_dump()

    monkeypatch.setattr(main, "CONFIG_PATH", path)
    previous_runtime, previous_source = main.settings.runtime, main.settings.config_source
    main.settings.replace_runtime(original)
    monkeypatch.setattr(main.settings, "sd2api_admin_key", "admin-key")
    api = TestClient(main.app)
    headers = {"Authorization": "Bearer admin-key"}

    read = api.get("/admin/config", headers=headers)
    assert read.status_code == 200
    assert read.json()["config"]["pool_max_pending"] == 500
    assert read.json()["config"]["novnc_public_port"] == 6080
    assert "temp_mail_base_url" not in read.json()["config"]
    assert "auto_accept_terms" not in read.json()["config"]
    assert "sd2api_api_key" not in read.text
    updated = original.model_copy(
        update={
            "pool_max_pending": 700,
            "temp_mail_poll_seconds": 4.0,
        }
    )
    response = api.put(
        "/admin/config", headers=headers, json=updated.model_dump(mode="json")
    )
    assert response.status_code == 200
    assert response.json()["restart_required"] is False
    assert set(response.json()["changed"]) == {
        "pool_max_pending",
        "temp_mail_poll_seconds",
    }
    persisted, _ = load_runtime_config(path)
    assert persisted.pool_max_pending == 700
    assert persisted.temp_mail_poll_seconds == 4.0
    assert main.settings.sd2api_pool_max_pending == 700
    main.settings.replace_runtime(previous_runtime, source=previous_source)


def test_runtime_config_save_falls_back_for_bind_mounted_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sd2api.config import RuntimeConfig, load_runtime_config, save_runtime_config

    path = tmp_path / "config.json"
    path.write_text("{}\n", encoding="utf-8")
    original_replace = Path.replace

    def bind_mount_replace(source: Path, target: Path) -> Path:
        if source == path.with_suffix(".json.tmp"):
            raise OSError(errno.EBUSY, "Device or resource busy")
        return original_replace(source, target)

    monkeypatch.setattr(Path, "replace", bind_mount_replace)
    expected = RuntimeConfig(feishu_instance_name="Mounted instance")
    save_runtime_config(expected, path)

    loaded, source = load_runtime_config(path)
    assert source == "file"
    assert loaded == expected
    assert not path.with_suffix(".json.tmp").exists()


def test_admin_feishu_config_hides_and_preserves_secret_and_can_send_test(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    path = tmp_path / "config.json"
    original = RuntimeConfig(
        feishu_app_id="cli_test",
        feishu_app_secret="very-secret-value",
        feishu_receive_id_type="chat_id",
        feishu_receive_id="oc_chat",
    )
    previous_runtime, previous_source = main.settings.runtime, main.settings.config_source
    monkeypatch.setattr(main, "CONFIG_PATH", path)
    monkeypatch.setattr(main.settings, "sd2api_admin_key", "admin-key")
    main.settings.replace_runtime(original)

    async def send_test() -> str:
        return "om_test_message"

    monkeypatch.setattr(main.feishu_notifier, "send_test", send_test)
    api = TestClient(main.app)
    headers = {"Authorization": "Bearer admin-key"}
    read = api.get("/admin/config", headers=headers)
    assert read.status_code == 200
    assert read.json()["config"]["feishu_app_secret"] == ""
    assert read.json()["feishu_secret_configured"] is True
    assert "very-secret-value" not in read.text

    update = original.model_copy(
        update={"feishu_app_secret": "", "feishu_instance_name": "Instance A"}
    )
    saved = api.put("/admin/config", headers=headers, json=update.model_dump(mode="json"))
    assert saved.status_code == 200
    persisted, _ = load_runtime_config(path)
    assert persisted.feishu_app_secret == "very-secret-value"
    assert saved.json()["config"]["feishu_app_secret"] == ""

    tested = api.post("/admin/notifications/feishu/test", headers=headers)
    assert tested.status_code == 200
    assert tested.json() == {
        "sent": True,
        "message_id": "om_test_message",
        "notifications_enabled": False,
        "manual_action_enabled": True,
    }
    main.settings.replace_runtime(previous_runtime, source=previous_source)


def test_admin_can_manage_multiple_api_keys_and_tasks_record_masked_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeClient:
        async def create_text_video(self, **kwargs: object) -> str:
            return "managed-key-task"

    task_store = TaskStore(str(tmp_path / "managed-keys.db"))
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "client", FakeClient())
    monkeypatch.setattr(main.settings, "sd2api_admin_key", "admin-key-for-api-key-management")
    monkeypatch.setattr(main.settings, "sd2api_api_key", "legacy-api-key-for-compatibility")
    api = TestClient(main.app)
    admin_headers = {"Authorization": "Bearer admin-key-for-api-key-management"}

    created = api.post(
        "/admin/api-keys",
        headers=admin_headers,
        json={"name": "Render worker", "key": "worker-api-key-1234567890"},
    )
    assert created.status_code == 200
    assert created.json()["key"] == "worker-api-key-1234567890"
    assert created.json()["masked_key"] == "wo***90"

    listed = api.get("/admin/api-keys", headers=admin_headers)
    assert listed.status_code == 200
    assert [item["masked_key"] for item in listed.json()["data"]] == [
        "le***ty",
        "wo***90",
    ]
    assert "worker-api-key-1234567890" not in listed.text

    generated = api.post(
        "/v1/videos",
        headers={"Authorization": "Bearer worker-api-key-1234567890"},
        json={"model": "seedance-2.0", "prompt": "A calm lake", "seconds": 5},
    )
    assert generated.status_code == 202
    stored = task_store.get(generated.json()["id"])
    assert stored is not None
    assert stored.api_key_mask == "wo***90"

    admin_tasks = api.get("/admin/tasks", headers=admin_headers)
    assert admin_tasks.json()["data"][0]["api_key"] == "wo***90"
    assert "worker-api-key-1234567890" not in admin_tasks.text

    deleted = api.delete(
        f"/admin/api-keys/{created.json()['id']}", headers=admin_headers
    )
    assert deleted.status_code == 200
    denied = api.post(
        "/v1/videos",
        headers={"Authorization": "Bearer worker-api-key-1234567890"},
        json={"model": "seedance-2.0", "prompt": "A calm lake", "seconds": 5},
    )
    assert denied.status_code == 401


def test_runtime_config_migrates_old_dotenv_when_file_is_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sd2api.config import load_runtime_config

    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "SD2API_MODE=browser\nSD2API_POOL_SUBACCOUNT_CONCURRENCY=8\n",
        encoding="utf-8",
    )
    config, source = load_runtime_config(tmp_path / "missing.json")
    assert source == "legacy_env"
    assert config.mode == "browser"
    assert "pool_subaccount_concurrency" not in config.model_dump()
    assert config.browser_renderer_process_limit == 8


def test_temp_mail_base_url_is_loaded_from_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sd2api.config import Settings

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SD2API_TEMP_MAIL_BASE_URL", "https://mail.example.com")
    configured = Settings()

    assert configured.sd2api_temp_mail_base_url == "https://mail.example.com"
    assert "temp_mail_base_url" not in configured.runtime.model_dump()


def test_runtime_config_admin_marks_path_changes_for_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main
    from sd2api.config import RuntimeConfig

    path = tmp_path / "config.json"
    current = RuntimeConfig()
    monkeypatch.setattr(main, "CONFIG_PATH", path)
    previous_runtime, previous_source = main.settings.runtime, main.settings.config_source
    main.settings.replace_runtime(current, source="defaults")
    monkeypatch.setattr(main.settings, "sd2api_admin_key", "admin-key")
    api = TestClient(main.app)
    changed = current.model_copy(update={"database": str(tmp_path / "new.db")})
    response = api.put(
        "/admin/config",
        headers={"Authorization": "Bearer admin-key"},
        json=changed.model_dump(mode="json"),
    )
    assert response.status_code == 200
    assert response.json()["restart_required"] is True
    assert response.json()["changed"] == ["database"]
    main.settings.replace_runtime(previous_runtime, source=previous_source)


def test_admin_tasks_refresh_pending_records_and_expose_actual_model(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeClient:
        async def check_task(self, task_id: str) -> UpstreamTask:
            assert task_id == "task-refresh"
            return UpstreamTask(
                id=task_id,
                status="succeeded",
                progress=100,
                video_url="https://cdn.example/video.mp4",
            )

    task_store = TaskStore(str(tmp_path / "task-refresh.db"))
    task_store.create(
        task_id="task-refresh",
        api="openai",
        model="sora-2",
        prompt="A portrait",
        seconds=5,
    )
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "client", FakeClient())
    api = TestClient(main.app)
    headers = {
        "Authorization": f"Bearer {main.settings.sd2api_admin_key or main.settings.sd2api_api_key}"
    }

    response = api.get(
        "/admin/tasks?refresh_pending=true&search=portrait", headers=headers
    )
    assert response.status_code == 200
    task = response.json()["data"][0]
    assert task["status"] == "succeeded"
    assert task["downloadable"] is True
    assert task["model"] == "sora-2"
    assert task["upstream_model"] == "seedance-2.0"
    assert response.json()["summary"]["succeeded"] == 1
    assert any(
        event.message == "视频生成完成" for event in task_store.list_events()
    )


def test_admin_tasks_and_logs_support_pagination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "pagination.db"))
    task_store.create_account(
        account_id="account-a",
        name="Account A",
        email_address="account@example.com",
    )
    for index in range(3):
        task_store.create(
            task_id=f"task-{index}",
            api="openai",
            model="sora-2",
            prompt=f"Prompt {index}",
            seconds=5,
            account_id="account-a",
        )
        task_store.add_event(
            level="info", category="video", message=f"Event {index}"
        )
    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(
        task_store,
        "get_account",
        lambda *args, **kwargs: pytest.fail("admin list must batch account lookups"),
    )
    api = TestClient(main.app)
    headers = {
        "Authorization": f"Bearer {main.settings.sd2api_admin_key or main.settings.sd2api_api_key}"
    }

    tasks = api.get(
        "/admin/tasks?limit=2&page=2&timezone_offset=480", headers=headers
    )
    logs = api.get("/admin/logs?limit=2&page=2", headers=headers)

    assert tasks.status_code == 200
    assert len(tasks.json()["data"]) == 1
    assert tasks.json()["data"][0]["account_email"] == "account@example.com"
    assert tasks.json()["pagination"] == {
        "page": 2, "page_size": 2, "total": 3
    }
    assert tasks.json()["summary"]["today"] == 3
    assert logs.status_code == 200
    assert len(logs.json()["data"]) == 1
    assert logs.json()["pagination"] == {
        "page": 2, "page_size": 2, "total": 3
    }


def test_admin_tasks_support_weekly_summary_and_nonterminal_filter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    # 2026-09-04 12:00:00 UTC; the week starts Monday in the requested timezone.
    now = 1_788_523_200
    task_store = TaskStore(str(tmp_path / "weekly-tasks.db"))
    for task_id, status in [
        ("last-week", "succeeded"),
        ("queued-this-week", "queued"),
        ("running-this-week", "running"),
        ("done-this-week", "succeeded"),
    ]:
        task_store.create(
            task_id=task_id,
            api="openai",
            model="sora-2",
            prompt=task_id,
            seconds=5,
        )
        task_store.update(task_id, status=status)

    local_week_start = int(
        (
            datetime.fromtimestamp(now, tz=timezone.utc)
            - timedelta(days=datetime.fromtimestamp(now, tz=timezone.utc).weekday())
        )
        .replace(hour=0, minute=0, second=0, microsecond=0)
        .timestamp()
    )
    with task_store._connect() as connection:
        connection.execute(
            "UPDATE tasks SET created_at = ? WHERE id = ?",
            (local_week_start - 1, "last-week"),
        )
        connection.execute(
            "UPDATE tasks SET created_at = ? WHERE id != ?",
            (local_week_start + 1, "last-week"),
        )

    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main.time, "time", lambda: now)
    api = TestClient(main.app)
    headers = {
        "Authorization": f"Bearer {main.settings.sd2api_admin_key or main.settings.sd2api_api_key}"
    }

    response = api.get(
        "/admin/tasks?status=nonterminal&timezone_offset=0", headers=headers
    )

    assert response.status_code == 200
    payload = response.json()
    assert {task["id"] for task in payload["data"]} == {
        "queued-this-week",
        "running-this-week",
    }
    assert payload["pagination"]["total"] == 2
    assert payload["summary"]["week"] == 3
    assert payload["summary"]["week_succeeded"] == 1


def test_admin_duration_analytics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "analytics.db"))
    now = int(time.time())
    # Use the previous complete local day so the test is stable before 14:00.
    local_day_start = now - ((now + 8 * 3600) % 86400) - 86400
    for task_id, status, created_at, duration in [
        ("fast", "succeeded", local_day_start + 2 * 3600, 300),
        ("slow", "succeeded", local_day_start + 14 * 3600, 7200),
        ("failed", "failed", local_day_start + 14 * 3600 + 600, 600),
    ]:
        task_store.create(
            task_id=task_id,
            api="openai",
            model="sora-2",
            prompt=task_id,
            seconds=5,
            account_id="account-a",
        )
        with task_store._connect() as connection:
            connection.execute(
                """
                UPDATE tasks
                SET status = ?, progress = 100, created_at = ?, updated_at = ?, completed_at = ?
                WHERE id = ?
                """,
                (status, created_at, created_at + duration, created_at + duration, task_id),
            )

    monkeypatch.setattr(main, "store", task_store)
    api = TestClient(main.app)
    headers = {
        "Authorization": f"Bearer {main.settings.sd2api_admin_key or main.settings.sd2api_api_key}"
    }
    response = api.get(
        "/admin/analytics/durations?range=7d&timezone_offset=480",
        headers=headers,
    )
    assert response.status_code == 200
    data = response.json()
    assert data["completed_samples"] == 2
    assert data["hourly"][2] == {
        "hour": 2,
        "average_seconds": 300,
        "sample_count": 1,
        "level": "recommended",
        "confidence": "low",
    }
    assert data["hourly"][14]["average_seconds"] == 7200
    assert data["hourly"][14]["level"] == "busy"
    assert data["recommended_hours"] == [2]
    assert data["busy_hours"] == [14]
    assert sum(hour["sample_count"] for day in data["heatmap"] for hour in day["hours"]) == 2


def test_duration_level_uses_thirty_minutes_as_recommended_cutoff() -> None:
    from sd2api.main import duration_level

    assert duration_level(30 * 60) == "recommended"
    assert duration_level(30 * 60 + 1) == "normal"
    assert duration_level(60 * 60) == "normal"
    assert duration_level(60 * 60 + 1) == "busy"


def test_admin_key_can_submit_openai_compatible_video(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class FakeClient:
        async def create_text_video(self, **kwargs: object) -> str:
            assert kwargs["model"] == "seedance-2.0"
            return "admin-created-task"

    monkeypatch.setattr(main.settings, "sd2api_api_key", "separate-api-key")
    monkeypatch.setattr(main.settings, "sd2api_admin_key", "separate-admin-key")
    monkeypatch.setattr(main, "client", FakeClient())
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "admin-generate.db")))
    api = TestClient(main.app)

    response = api.post(
        "/v1/videos",
        headers={"Authorization": "Bearer separate-admin-key"},
        json={
            "model": "seedance-2.0",
            "prompt": "A quiet portrait",
            "seconds": 5,
        },
    )
    assert response.status_code == 202
    assert response.json()["id"].startswith("video_")
    assert main.store.get(response.json()["id"]).submission_status == "queued"


def test_video_api_records_upstream_model_permission_error_as_failed_task(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sd2api.main as main

    class DeniedClient:
        async def create_text_video(self, **kwargs: object) -> str:
            raise TikTokUpstreamError(
                "没有模型使用权限",
                status_code=403,
                code="10001100",
            ).with_context(
                account_id="account-a",
                advertiser_id="advertiser-a",
                request_method="POST",
                request_path="/creative/create",
                upstream_status=403,
                response_excerpt='{"code":10001100}',
            )

    monkeypatch.setattr(main, "client", DeniedClient())
    monkeypatch.setattr(main, "store", TaskStore(str(tmp_path / "denied.db")))
    api = TestClient(main.app)
    headers = {"Authorization": f"Bearer {main.settings.sd2api_api_key}"}

    response = api.post(
        "/v1/videos",
        headers=headers,
        json={
            "model": "seedance-2.0",
            "prompt": "A red ball",
            "seconds": 5,
        },
    )
    assert response.status_code == 202
    task_id = response.json()["id"]
    audit_calls: list[dict[str, Any]] = []

    def capture_audit(*args: Any, **kwargs: Any) -> None:
        audit_calls.append({"args": args, **kwargs})

    dispatcher = VideoSubmissionDispatcher(
        store=main.store,
        uploads=main.uploads,
        client=main.client,
        concurrency=1,
        audit=capture_audit,
    )
    asyncio.run(dispatcher._submit(task_id))
    failed = main.store.get(task_id)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error_code == "10001100"
    assert failed.error_message == "没有模型使用权限"
    failure_event = audit_calls[-1]
    assert failure_event["account_id"] == "account-a"
    assert failure_event["task_id"] == task_id
    assert failure_event["details"] == {
        "error_code": "10001100",
        "error_message": "没有模型使用权限",
        "mode": "text",
        "model": "seedance-2.0",
        "duration": 5,
        "requested_media_counts": {"image": 0, "video": 0, "audio": 0, "total": 0},
        "staged_media_counts": {"image": 0, "video": 0, "audio": 0, "total": 0},
        "media_sources": {"path": 0, "url": 0},
        "empty_media": True,
        "execution_path": "submission_text",
        "account_id": "account-a",
        "advertiser_id": "advertiser-a",
        "request_method": "POST",
        "request_path": "/creative/create",
        "upstream_status": 403,
        "response_excerpt": '{"code":10001100}',
    }
    retrieved = api.get(f"/v1/videos/{task_id}", headers=headers)
    assert retrieved.status_code == 200
    assert retrieved.json()["status"] == "failed"
    assert retrieved.json()["error"] == {
        "code": "10001100",
        "message": "没有模型使用权限",
    }


@pytest.mark.asyncio
async def test_task_maintenance_expires_three_day_tasks_and_cleans_media(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 2_000_000_000
    expiry = 3 * 24 * 60 * 60
    database = tmp_path / "maintenance.db"
    upload_dir = tmp_path / "uploads"
    upload_dir.mkdir()
    stale_media = upload_dir / "stale.png"
    stale_media.write_bytes(png_bytes())
    store = TaskStore(str(database))
    monkeypatch.setattr("sd2api.store.time.time", lambda: now - expiry - 1)
    stale = store.create_submission(
        task_id="video_stale",
        model="seedance-2.0",
        prompt="stale",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={
            "mode": "image",
            "media": [
                {"kind": "image", "source": "path", "value": str(stale_media)}
            ],
        },
    )
    store.complete_submission(
        stale.id,
        upstream_task_id="upstream-stale",
        account_id="account-a",
        advertiser_id="sub-a",
    )
    monkeypatch.setattr("sd2api.store.time.time", lambda: now - expiry)
    recent = store.create_submission(
        task_id="video_boundary",
        model="seedance-2.0",
        prompt="boundary",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    audits: list[dict[str, Any]] = []

    async def refresh(record: Any) -> Any:
        return record

    maintenance = TaskMaintenance(
        store=store,
        uploads=UploadManager(Settings(sd2api_upload_dir=str(upload_dir))),
        refresh=refresh,
        audit=lambda *args, **kwargs: audits.append({"args": args, **kwargs}),
        expiry_seconds=expiry,
        reconcile_interval=60,
        reconcile_concurrency=2,
    )
    expired = maintenance.expire_tasks(now=now)

    assert [record.id for record in expired] == [stale.id]
    stale_result = store.get(stale.id)
    assert stale_result is not None
    assert stale_result.status == "failed"
    assert stale_result.error_code == "task_expired"
    assert stale_result.submission_payload is None
    assert not stale_media.exists()
    assert store.get(recent.id).status == "queued"  # type: ignore[union-attr]
    assert audits[-1]["details"] == {
        "expired_tasks": 1,
        "expiry_seconds": expiry,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True], ids=["cached", "forced"])
@pytest.mark.parametrize(
    "expire_during_check", [False, True], ids=["already-expired", "expires-during-check"]
)
async def test_refresh_preserves_expired_submitted_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    force: bool,
    expire_during_check: bool,
) -> None:
    import sd2api.main as main

    task_store = TaskStore(str(tmp_path / "expired-status.db"))
    task = task_store.create_submission(
        task_id="video_expired",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    submitted = task_store.complete_submission(
        task.id,
        upstream_task_id="upstream_expired",
        account_id="account-a",
        advertiser_id="sub-a",
    )
    expiry = 3 * 24 * 60 * 60
    maintenance = TaskMaintenance(
        store=task_store,
        uploads=UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
        refresh=main.refresh,
        audit=lambda *args, **kwargs: None,
        expiry_seconds=expiry,
        reconcile_interval=60,
        reconcile_concurrency=4,
    )
    checked: list[str] = []

    class FakeClient:
        async def check_task(self, task_id: str) -> UpstreamTask:
            checked.append(task_id)
            if expire_during_check:
                maintenance.expire_tasks(now=task.created_at + expiry + 1)
            return UpstreamTask(
                id=task_id, status="queued", progress=0, raw={"draftInfos": []}
            )

    monkeypatch.setattr(main, "store", task_store)
    monkeypatch.setattr(main, "client", FakeClient())

    if not expire_during_check:
        maintenance.expire_tasks(now=task.created_at + expiry + 1)
        record = task_store.get(task.id)
        assert record is not None
    else:
        record = submitted

    refreshed = await main.refresh(record, force=force)

    assert checked == (["upstream_expired"] if expire_during_check else [])
    assert refreshed.status == "failed"
    assert refreshed.error_code == "task_expired"
    assert refreshed.progress == 100
    assert refreshed.completed_at is not None
    assert task_store.get(task.id) == refreshed


def test_retry_submitted_task_preserves_expiry(tmp_path: Path) -> None:
    task_store = TaskStore(str(tmp_path / "expired-retry.db"))
    payload = {"mode": "text", "media": []}
    task = task_store.create_submission(
        task_id="video_expired",
        model="seedance-2.0",
        prompt="test",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload=payload,
    )
    task_store.complete_submission(
        task.id,
        upstream_task_id="upstream_expired",
        account_id="account-a",
        advertiser_id="sub-a",
    )
    task_store.expire_active_tasks(
        created_before=task.created_at + 1,
        error_code="task_expired",
        error_message="Task expired",
    )
    expired = task_store.get(task.id)
    assert expired is not None
    assert expired.status == "failed"
    assert expired.error_code == "task_expired"

    assert task_store.retry_submitted_task(
        task.id, expected_upstream_task_id="upstream_expired", payload=payload
    ) is None
    assert task_store.get(task.id) == expired


@pytest.mark.asyncio
async def test_task_maintenance_reconciles_recent_submitted_tasks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 2_000_000_000
    store = TaskStore(str(tmp_path / "reconcile.db"))
    monkeypatch.setattr("sd2api.store.time.time", lambda: now - 120)
    record = store.create_submission(
        task_id="video_pending",
        model="seedance-2.0",
        prompt="pending",
        seconds=5,
        size="720x1280",
        api_key_mask=None,
        idempotency_key_hash=None,
        payload={"mode": "text", "media": []},
    )
    store.complete_submission(
        record.id,
        upstream_task_id="upstream-pending",
        account_id="account-a",
        advertiser_id="sub-a",
    )
    refreshed: list[str] = []

    async def refresh(pending: Any) -> Any:
        refreshed.append(pending.id)
        return pending

    maintenance = TaskMaintenance(
        store=store,
        uploads=UploadManager(Settings(sd2api_upload_dir=str(tmp_path / "uploads"))),
        refresh=refresh,
        audit=lambda *args, **kwargs: None,
        expiry_seconds=3 * 24 * 60 * 60,
        reconcile_interval=60,
        reconcile_concurrency=2,
    )

    assert await maintenance.run_once(now=now) == 1
    assert refreshed == [record.id]


def test_expired_tasks_are_excluded_from_active_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 2_000_000_000
    expiry = 3 * 24 * 60 * 60
    store = TaskStore(str(tmp_path / "active-load.db"))
    monkeypatch.setattr("sd2api.store.time.time", lambda: now - expiry - 1)
    store.create(
        task_id="stale",
        api="openai",
        model="seedance-2.0",
        prompt="stale",
        seconds=5,
        account_id="account-a",
        advertiser_id="sub-a",
    )
    monkeypatch.setattr("sd2api.store.time.time", lambda: now - expiry)
    store.create(
        task_id="boundary",
        api="openai",
        model="seedance-2.0",
        prompt="boundary",
        seconds=5,
        account_id="account-a",
        advertiser_id="sub-a",
    )

    assert store.active_task_ids(
        "account-a", "sub-a", created_after=now - expiry
    ) == ["boundary"]
    assert store.count_tasks(
        status=("queued", "running"), created_after=now - expiry
    ) == 1


@pytest.mark.asyncio
async def test_protocol_client_recycles_only_when_idle() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        entered.set()
        await release.wait()
        return httpx.Response(200, json={"BaseResp": {"StatusCode": 0}})

    client = ProtocolTikTokClient(
        Settings(),
        ProtocolSession(cookies=(), device_id="device", user_agent="test"),
        account_id="account-a",
        transport=httpx.MockTransport(handler),
    )
    request = asyncio.create_task(client._request("GET", "/test"))
    await entered.wait()
    assert await client.recycle_if_idle(300, now=time.monotonic() + 301) is False
    release.set()
    await request
    underlying = await client._get_client()
    assert await client.recycle_if_idle(300, now=time.monotonic() + 301) is True
    assert isinstance(underlying, httpx.AsyncClient)
    assert underlying.is_closed


@pytest.mark.asyncio
async def test_protocol_root_validate_uses_account_list_without_client_context_cookie() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("ClientGetAccountInfo"):
            return httpx.Response(
                200,
                json={
                    "BaseResp": {
                        "StatusCode": 10001,
                        "StatusMessage": "client permission check failure",
                    }
                },
            )
        assert request.url.path.endswith("ClientGetAccountList")
        assert "s_aio_client_id" not in request.headers.get("cookie", "")
        return httpx.Response(
            200,
            json={
                "BaseResp": {"StatusCode": 0},
                "accounts": [
                    {
                        "aioClientID": "7668593711596617729",
                        "profileName": "Partner",
                        "accountType": 3,
                    }
                ],
            },
        )

    client = ProtocolTikTokClient(
        Settings(),
        protocol_session(),
        account_id="account-a",
        transport=httpx.MockTransport(handler),
    )
    payload = await client.validate()
    await client.close()

    assert len(requests) == 1
    assert requests[0].url.path == "/CreativeOne/Client/ClientGetAccountList"
    assert payload["accounts"][0]["aioClientID"] == "7668593711596617729"


@pytest.mark.asyncio
async def test_protocol_discover_subaccounts_succeeds_without_client_account_info() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path.endswith("ClientGetAccountInfo"):
            return httpx.Response(
                200,
                json={
                    "BaseResp": {
                        "StatusCode": 10001,
                        "StatusMessage": "client permission check failure",
                    }
                },
            )
        assert request.url.path.endswith("ClientGetAccountList")
        assert "s_aio_client_id" not in request.headers.get("cookie", "")
        return httpx.Response(
            200,
            json={
                "BaseResp": {"StatusCode": 0},
                "accounts": [
                    {
                        "aioClientID": "7668593711596617729",
                        "profileName": "Partner",
                        "accountType": 3,
                    },
                    {
                        "aioClientID": "7668491362075033608",
                        "profileName": "Client",
                        "accountType": 1,
                    },
                ],
            },
        )

    session = ProtocolSession.from_dict(
        {
            "version": 3,
            "captured_at": 1,
            "device_id": "device-123",
            "fp_id": "0123456789abcdef0123456789abcdef",
            "user_agent": "Protocol Test Browser",
            "cookies": [
                {
                    "name": "sessionid_ads",
                    "value": "session-value",
                    "domain": ".tiktok.com",
                    "path": "/",
                },
                {
                    "name": "s_aio_client_id",
                    "value": "7668593711596617729",
                    "domain": ".tiktok.com",
                    "path": "/",
                },
            ],
        }
    )
    client = ProtocolTikTokClient(
        Settings(),
        session,
        account_id="account-a",
        transport=httpx.MockTransport(handler),
    )
    discovered = await client.discover_subaccounts()
    await client.close()

    assert [req.url.path for req in requests] == [
        "/CreativeOne/Client/ClientGetAccountList"
    ]
    assert discovered == [
        {
            "advertiser_id": "7668593711596617729",
            "name": "Partner",
            "account_type": "partner",
            "active": True,
        },
        {
            "advertiser_id": "7668491362075033608",
            "name": "Client",
            "account_type": "client",
            "active": False,
        },
    ]


@pytest.mark.asyncio
async def test_pool_capture_protocol_session_succeeds_without_s_aio_client_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = TaskStore(str(tmp_path / "capture-no-client-cookie.db"))
    pool = BrowserPoolClient(
        Settings(sd2api_admin_key="test-admin-key-at-least-16-characters"),
        store,
    )
    account = await pool.add_account(
        account_id=None,
        name="Fresh Login",
        username="fresh@example.com",
        password="secret-password",
        start=False,
    )

    class Worker:
        async def export_protocol_session(self, *, bootstrap_identity: bool = True):
            return {
                "version": 3,
                "captured_at": 1,
                "device_id": "device-123",
                "fp_id": "0123456789abcdef0123456789abcdef",
                "user_agent": "Protocol Test Browser",
                "cookies": [
                    {
                        "name": "sessionid_ads",
                        "value": "session-value",
                        "domain": ".tiktok.com",
                        "path": "/",
                    }
                ],
            }

    seen_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path.endswith("ClientGetAccountInfo"):
            return httpx.Response(
                200,
                json={
                    "BaseResp": {
                        "StatusCode": 10001,
                        "StatusMessage": "client permission check failure",
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "BaseResp": {"StatusCode": 0},
                "accounts": [
                    {
                        "aioClientID": "7668593711596617729",
                        "profileName": "Partner",
                        "accountType": 3,
                    }
                ],
            },
        )

    original_cls = ProtocolTikTokClient
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        "sd2api.browser_pool.ProtocolTikTokClient",
        lambda settings, session, *, account_id, advertiser_id=None: original_cls(
            settings,
            session,
            account_id=account_id,
            advertiser_id=advertiser_id,
            transport=transport,
        ),
    )

    session = await pool._capture_protocol_session(
        account["id"], Worker(), validate=True  # type: ignore[arg-type]
    )

    assert session.cookie_value("sessionid_ads") == "session-value"
    assert seen_paths == ["/CreativeOne/Client/ClientGetAccountList"]
    updated = store.get_account(account["id"])
    assert updated is not None
    assert updated["session_available"] is True
    assert updated["last_error"] is None


@pytest.mark.asyncio
async def test_browser_discover_subaccounts_ignores_client_permission_error_on_account_info(
    tmp_path: Path,
) -> None:
    class Page:
        url = "https://ads.tiktok.com/creative/creativestudio/image-to-video"

        @staticmethod
        def is_closed() -> bool:
            return False

    class PermissionFailureClient(BrowserTikTokClient):
        async def _api_json(self, method, path, *, data=None):
            if path.endswith("ClientGetAccountList"):
                return {
                    "accounts": [
                        {
                            "aioClientID": "7668593711596617729",
                            "profileName": "Partner",
                            "accountType": 3,
                        }
                    ]
                }
            if path.endswith("ClientGetAccountInfo"):
                raise TikTokUpstreamError(
                    "client permission check failure",
                    status_code=502,
                    code="tiktok_control_api_error",
                )
            raise AssertionError(path)

    client = PermissionFailureClient(
        Settings(sd2api_browser_profile=str(tmp_path / "perm-fail")),
        account_id="perm-fail",
    )
    discovered = await client._discover_subaccounts(Page())  # type: ignore[arg-type]
    assert discovered == [
        {
            "advertiser_id": "7668593711596617729",
            "name": "Partner",
            "account_type": "partner",
            "active": False,
        }
    ]


@pytest.mark.asyncio
async def test_refresh_subaccounts_disables_guideline_blocked_subaccount_and_recovers(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "refresh-account-blocked.db"))
    store.create_account(account_id="login-a", name="Login A")
    store.upsert_subaccounts(
        "login-a",
        [
            {
                "advertiser_id": "sub-a",
                "name": "Sub A",
                "seedance_access": True,
                "credits": 1200,
            }
        ],
    )
    store.set_subaccount_enabled("login-a", "sub-a", True)
    pool = BrowserPoolClient(Settings(), store)
    blocked_message = (
        "Account has been blocked for excessive community guideline violations. "
        "Please check your email for more details."
    )

    class RootClient:
        async def discover_subaccounts(self) -> list[dict[str, Any]]:
            return [
                {
                    "advertiser_id": "sub-a",
                    "name": "Sub A",
                    "account_type": "client",
                }
            ]

    class SubClient:
        blocked = True

        async def account_capabilities(self) -> dict[str, Any]:
            if self.blocked:
                raise TikTokUpstreamError(blocked_message, status_code=403, code="403")
            return {
                "advertiser_id": "sub-a",
                "credits": 1200,
                "credit_frozen": False,
                "credit_frozen_reason": None,
                "seedance_access": True,
            }

    sub_client = SubClient()
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: (
            sub_client if advertiser_id else RootClient()
        )
    )

    blocked_result = await pool.refresh_subaccounts("login-a", check_access=True)
    blocked = blocked_result["subaccounts"][0]
    assert blocked["enabled"] is False
    assert blocked["account_blocked"] is True
    assert blocked["account_blocked_reason"] == blocked_message
    assert blocked["last_error"] == blocked_message
    assert SUBACCOUNT_REFRESH_ERROR_PREFIX not in blocked["last_error"]
    assert store.list_events(level="error", category="account") == []
    warnings = store.list_events(level="warning", category="account")
    assert len(warnings) == 1
    assert warnings[0].message == "Subaccount blocked by TikTok and disabled"

    # A repeat refresh while still blocked should not duplicate warning events.
    await pool.refresh_subaccounts("login-a", check_access=True)
    assert len(store.list_events(level="warning", category="account")) == 1

    with pytest.raises(TikTokUpstreamError) as enable_error:
        await pool.set_subaccount_enabled("login-a", "sub-a", enabled=True)
    assert enable_error.value.code == "subaccount_blocked"

    # If TikTok later unblocks the account, status clears without auto-enabling.
    sub_client.blocked = False
    recovered_result = await pool.refresh_subaccounts("login-a", check_access=True)
    recovered = recovered_result["subaccounts"][0]
    assert recovered["enabled"] is False
    assert recovered["account_blocked"] is False
    assert recovered["account_blocked_reason"] is None
    assert recovered["last_error"] is None


@pytest.mark.asyncio
async def test_pool_fails_over_and_disables_guideline_blocked_subaccount_on_submission(
    tmp_path: Path,
) -> None:
    store = TaskStore(str(tmp_path / "submit-account-blocked.db"))
    for account_id, advertiser_id in (("blocked", "sub-blocked"), ("healthy", "sub-healthy")):
        store.create_account(account_id=account_id, name=account_id)
        store.update_account(
            account_id,
            session_ciphertext="session",
            session_updated_at=int(time.time()),
            login_state="logged_in",
        )
        store.upsert_subaccounts(
            account_id,
            [
                {
                    "advertiser_id": advertiser_id,
                    "name": advertiser_id,
                    "seedance_access": True,
                    "credits": 500,
                }
            ],
        )
        store.set_subaccount_enabled(account_id, advertiser_id, True)
    pool = BrowserPoolClient(Settings(), store)
    pool._started_accounts.update({"blocked", "healthy"})
    blocked_message = (
        "Account has been blocked for excessive community guideline violations. "
        "Please check your email for more details."
    )

    class SubClient:
        def __init__(self, advertiser_id: str) -> None:
            self.advertiser_id = advertiser_id
            self.load = 0

        async def create_text_video(self, *, prompt: str, model: str, duration: int) -> str:
            if self.advertiser_id == "sub-blocked":
                raise TikTokUpstreamError(blocked_message, status_code=403, code="403")
            return "task-healthy"

        def take_created_draft_id(self, task_id: str) -> str | None:
            return None

    clients = {
        "sub-blocked": SubClient("sub-blocked"),
        "sub-healthy": SubClient("sub-healthy"),
    }
    pool._protocol_client = (  # type: ignore[method-assign]
        lambda _account_id, advertiser_id=None: clients[str(advertiser_id)]
    )

    task_id = await pool.create_text_video(
        prompt="a sunset over the ocean", model="seedance-2.0", duration=5
    )

    assert task_id == "task-healthy"
    blocked_sub = store.list_subaccounts("blocked")[0]
    assert blocked_sub["enabled"] is False
    assert blocked_sub["account_blocked"] is True
    assert blocked_sub["account_blocked_reason"] == blocked_message
    assert blocked_sub["last_error"] == blocked_message
    assert pool._subaccount_eligible(blocked_sub) is False

    # Single-prompt policy rejections must not be classified as account blocks.
    from sd2api.tiktok import is_tiktok_account_blocked

    assert is_tiktok_account_blocked(
        TikTokUpstreamError("Prompt violates community guidelines", status_code=400)
    ) is False


@pytest.mark.asyncio
async def test_feishu_notifies_newly_blocked_subaccount_once() -> None:
    sent: list[str] = []

    class FakeFeishuClient:
        async def send_text(self, text: str) -> str:
            sent.append(text)
            return "msg-id"

    settings = Settings(
        sd2api_feishu_enabled=True,
        sd2api_feishu_instance_name="prod-sd2api",
    )
    notifier = FeishuNotifier(settings, feishu_client=FakeFeishuClient())  # type: ignore[arg-type]
    blocked_reason = (
        "Account has been blocked for excessive community guideline violations. "
        "Please check your email for more details."
    )

    baseline = [
        {
            "id": "acc-1",
            "name": "Account 1",
            "enabled": True,
            "subaccounts": [
                {
                    "advertiser_id": "sub-old",
                    "name": "Old Blocked",
                    "account_blocked": True,
                    "account_blocked_reason": blocked_reason,
                    "last_error": blocked_reason,
                },
                {
                    "advertiser_id": "sub-new",
                    "name": "Newly Blocked",
                    "credits": 880,
                    "account_blocked": False,
                    "account_blocked_reason": None,
                    "last_error": None,
                },
            ],
        }
    ]
    await notifier.check_accounts(baseline)
    assert sent == []

    baseline[0]["subaccounts"][1].update(
        account_blocked=True,
        account_blocked_reason=blocked_reason,
        last_error=blocked_reason,
    )
    await notifier.check_accounts(baseline)
    assert len(sent) == 1
    assert "[sd2api] 子账号因违规被封禁" in sent[0]
    assert "AIO：sub-new" in sent[0]
    assert "已自动移出调度" in sent[0]
    assert "子账号刷新连续失败" not in sent[0]

    await notifier.check_accounts(baseline)
    assert len(sent) == 1
