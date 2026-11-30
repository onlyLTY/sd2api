from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from .browser_pool import SUBACCOUNT_REFRESH_ERROR_PREFIX
from .config import Settings
from .tiktok import is_tiktok_authentication_error

logger = logging.getLogger("sd2api.feishu")
FEISHU_BASE_URL = "https://open.feishu.cn"
MANUAL_ACTION_STATES = {
    "captcha_required",
    "waiting_email_code_manual",
    "browser_error",
    "login_failed",
    "not_configured",
}
AUTO_LOGIN_STATES = {
    "pending",
    "logging_in",
    "entering_credentials",
    "submitting_email_code",
    "waiting_email_code",
    "waiting_for_login",
    "recovering_browser",
}


class FeishuError(RuntimeError):
    pass


class FeishuClient:
    def __init__(
        self,
        settings: Settings,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.settings = settings
        self.transport = transport
        self._token = ""
        self._token_expires_at = 0.0
        self._token_credentials: tuple[str, str] | None = None

    def _credentials(self) -> tuple[str, str]:
        app_id = self.settings.sd2api_feishu_app_id.strip()
        app_secret = self.settings.sd2api_feishu_app_secret.strip()
        if not app_id or not app_secret:
            raise FeishuError("飞书 App ID 和 App Secret 尚未配置")
        return app_id, app_secret

    def _configuration(self) -> tuple[str, str, str, str]:
        app_id, app_secret = self._credentials()
        receive_id_type = self.settings.sd2api_feishu_receive_id_type.strip()
        receive_id = self.settings.sd2api_feishu_receive_id.strip()
        if not receive_id:
            raise FeishuError("尚未选择飞书接收对象")
        return app_id, app_secret, receive_id_type, receive_id

    @staticmethod
    def _response_payload(response: httpx.Response, action: str) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            if response.is_error:
                raise FeishuError(f"{action}: HTTP {response.status_code}") from exc
            raise FeishuError(f"{action}: 飞书返回了无效的 JSON") from exc
        if response.is_error or payload.get("code") != 0:
            code = payload.get("code")
            message = payload.get("msg") or payload.get("message") or response.reason_phrase
            suffix = f" (code={code})" if code is not None else ""
            raise FeishuError(f"{action}: {message}{suffix}")
        return payload

    async def _tenant_token(self, app_id: str, app_secret: str) -> str:
        credentials = (app_id, app_secret)
        if (
            self._token
            and self._token_credentials == credentials
            and self._token_expires_at > time.monotonic() + 60
        ):
            return self._token
        async with httpx.AsyncClient(
            base_url=FEISHU_BASE_URL,
            timeout=self.settings.sd2api_request_timeout,
            transport=self.transport,
        ) as client:
            try:
                response = await client.post(
                    "/open-apis/auth/v3/tenant_access_token/internal",
                    json={"app_id": app_id, "app_secret": app_secret},
                )
            except httpx.HTTPError as exc:
                raise FeishuError(f"获取飞书 tenant token 失败: {exc}") from exc
        payload = self._response_payload(response, "获取飞书 tenant token 失败")
        if not payload.get("tenant_access_token"):
            raise FeishuError("获取飞书 tenant token 失败: 响应中没有 token")
        self._token = str(payload["tenant_access_token"])
        self._token_credentials = credentials
        self._token_expires_at = time.monotonic() + max(
            60, int(payload.get("expire") or 7200)
        )
        return self._token

    async def send_text(self, text: str) -> str:
        app_id, app_secret, receive_id_type, receive_id = self._configuration()
        token = await self._tenant_token(app_id, app_secret)
        async with httpx.AsyncClient(
            base_url=FEISHU_BASE_URL,
            timeout=self.settings.sd2api_request_timeout,
            transport=self.transport,
        ) as client:
            try:
                response = await client.post(
                    "/open-apis/im/v1/messages",
                    params={"receive_id_type": receive_id_type},
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "receive_id": receive_id,
                        "msg_type": "text",
                        "content": json.dumps({"text": text}, ensure_ascii=False),
                    },
                )
            except httpx.HTTPError as exc:
                raise FeishuError(f"发送飞书消息失败: {exc}") from exc
        payload = self._response_payload(response, "发送飞书消息失败")
        return str((payload.get("data") or {}).get("message_id") or "")

    async def list_targets(self, receive_id_type: str) -> list[dict[str, str]]:
        app_id, app_secret = self._credentials()
        token = await self._tenant_token(app_id, app_secret)
        if receive_id_type not in {"chat_id", "open_id"}:
            raise FeishuError("通讯录选择仅支持个人或群聊")
        async with httpx.AsyncClient(
            base_url=FEISHU_BASE_URL,
            timeout=self.settings.sd2api_request_timeout,
            transport=self.transport,
        ) as client:
            if receive_id_type == "chat_id":
                results = await self._list_chats(client, token)
            else:
                results = await self._list_authorized_users(client, token)
        return sorted(results, key=lambda item: item["name"].casefold())

    async def _get(
        self,
        client: httpx.AsyncClient,
        token: str,
        path: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        try:
            response = await client.get(
                path,
                params=params,
                headers={"Authorization": f"Bearer {token}"},
            )
        except httpx.HTTPError as exc:
            raise FeishuError(f"读取飞书通讯录失败: {exc}") from exc
        return self._response_payload(response, "读取飞书通讯录失败")

    async def _list_chats(
        self, client: httpx.AsyncClient, token: str
    ) -> list[dict[str, str]]:
        results: dict[str, str] = {}
        page_token = ""
        while True:
            params: dict[str, Any] = {"page_size": 100}
            if page_token:
                params["page_token"] = page_token
            payload = await self._get(client, token, "/open-apis/im/v1/chats", params)
            data = payload.get("data") or {}
            for item in data.get("items") or []:
                if item.get("chat_id"):
                    results[str(item["chat_id"])] = str(item.get("name") or item["chat_id"])
            if not data.get("has_more") or not data.get("page_token"):
                break
            page_token = str(data["page_token"])
        return [{"id": target_id, "name": name} for target_id, name in results.items()]

    async def _list_authorized_users(
        self, client: httpx.AsyncClient, token: str
    ) -> list[dict[str, str]]:
        user_ids: set[str] = set()
        department_ids: set[str] = set()
        page_token = ""
        while True:
            params: dict[str, Any] = {
                "user_id_type": "open_id",
                "department_id_type": "open_department_id",
                "page_size": 100,
            }
            if page_token:
                params["page_token"] = page_token
            payload = await self._get(
                client, token, "/open-apis/contact/v3/scopes", params
            )
            data = payload.get("data") or {}
            user_ids.update(str(value) for value in data.get("user_ids") or [])
            department_ids.update(
                str(value) for value in data.get("department_ids") or []
            )
            if not data.get("has_more") or not data.get("page_token"):
                break
            page_token = str(data["page_token"])

        results: dict[str, str] = {}
        for department_id in department_ids:
            page_token = ""
            while True:
                params = {
                    "department_id": department_id,
                    "department_id_type": "open_department_id",
                    "fetch_child": True,
                    "page_size": 50,
                    "user_id_type": "open_id",
                }
                if page_token:
                    params["page_token"] = page_token
                payload = await self._get(
                    client,
                    token,
                    "/open-apis/contact/v3/users/find_by_department",
                    params,
                )
                data = payload.get("data") or {}
                for user in data.get("items") or []:
                    if user.get("open_id"):
                        results[str(user["open_id"])] = str(
                            user.get("name") or user["open_id"]
                        )
                if not data.get("has_more") or not data.get("page_token"):
                    break
                page_token = str(data["page_token"])

        semaphore = asyncio.Semaphore(10)

        async def load_user(user_id: str) -> tuple[str, str]:
            async with semaphore:
                payload = await self._get(
                    client,
                    token,
                    f"/open-apis/contact/v3/users/{user_id}",
                    {"user_id_type": "open_id"},
                )
            user = (payload.get("data") or {}).get("user") or {}
            return user_id, str(user.get("name") or user_id)

        direct_users = await asyncio.gather(
            *(load_user(user_id) for user_id in user_ids if user_id not in results)
        )
        results.update(direct_users)
        return [{"id": target_id, "name": name} for target_id, name in results.items()]


class FeishuNotifier:
    def __init__(
        self,
        settings: Settings,
        *,
        feishu_client: FeishuClient | None = None,
        poll_seconds: float = 5.0,
    ) -> None:
        self.settings = settings
        self.client = feishu_client or FeishuClient(settings)
        self.poll_seconds = poll_seconds
        self._active_incidents: dict[str, tuple[str, str]] = {}
        self._active_refresh_incidents: dict[str, str] = {}
        self._active_frozen_subaccounts: set[str] = set()
        self._frozen_baseline_initialized = False
        self._active_blocked_subaccounts: set[str] = set()
        self._blocked_baseline_initialized = False

    def _needs_manual_action(self, account: dict[str, Any]) -> bool:
        state = str(account.get("login_state") or "")
        if state in MANUAL_ACTION_STATES:
            return True
        error = "\n".join(
            str(value)
            for value in (
                account.get("login_error"),
                account.get("last_error"),
                account.get("keepalive_error"),
            )
            if value
        )
        authentication_failed = bool(error) and (
            is_tiktok_authentication_error(RuntimeError(error))
            or any(marker in error.lower() for marker in ("re-login", "重新登录"))
        )
        if not authentication_failed:
            return False
        auto_recovering = (
            self.settings.sd2api_auto_login
            and account.get("auto_login")
            and account.get("credentials_configured")
            and state in AUTO_LOGIN_STATES
        )
        return not auto_recovering

    @staticmethod
    def _incident_fingerprint(account: dict[str, Any]) -> tuple[str, str]:
        state = str(account.get("login_state") or "")
        error = str(
            account.get("login_error")
            or account.get("last_error")
            or account.get("keepalive_error")
            or ""
        )
        return state, error

    def _manual_action_message(self, account: dict[str, Any]) -> str:
        state = str(account.get("login_state") or "unknown")
        error = str(
            account.get("login_error")
            or account.get("last_error")
            or account.get("keepalive_error")
            or "无"
        )
        lines = [
            "[sd2api] 账号需要人工操作",
            f"实例：{self.settings.sd2api_feishu_instance_name or 'sd2api'}",
            f"账号：{account.get('name') or account.get('username') or account.get('id')}",
            f"状态：{state}",
            f"原因：{error}",
            f"时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
        ]
        if self.settings.sd2api_feishu_novnc_url.strip():
            lines.append(f"noVNC：{self.settings.sd2api_feishu_novnc_url.strip()}")
        return "\n".join(lines)

    async def check_accounts(self, accounts: list[dict[str, Any]]) -> None:
        current = {
            str(account["id"]): self._incident_fingerprint(account)
            for account in accounts
            if account.get("enabled", True) and self._needs_manual_action(account)
        }
        self._active_incidents = {
            account_id: fingerprint
            for account_id, fingerprint in self._active_incidents.items()
            if account_id in current
        }
        if (
            self.settings.sd2api_feishu_enabled
            and self.settings.sd2api_feishu_notify_manual_action
        ):
            for account in accounts:
                account_id = str(account.get("id") or "")
                if (
                    account_id not in current
                    or self._active_incidents.get(account_id) == current[account_id]
                ):
                    continue
                await self.client.send_text(self._manual_action_message(account))
                self._active_incidents[account_id] = current[account_id]

        refresh_incidents = {
            f"{account.get('id')}:{subaccount.get('advertiser_id')}": str(
                subaccount.get("last_error")
            )
            for account in accounts
            if account.get("enabled", True)
            for subaccount in account.get("subaccounts", [])
            if SUBACCOUNT_REFRESH_ERROR_PREFIX
            in str(subaccount.get("last_error") or "")
        }
        refresh_incidents.update(
            {
                f"{account.get('id')}:*": str(
                    account.get("login_error") or account.get("last_error")
                )
                for account in accounts
                if account.get("enabled", True)
                and SUBACCOUNT_REFRESH_ERROR_PREFIX
                in str(account.get("login_error") or account.get("last_error") or "")
            }
        )
        self._active_refresh_incidents = {
            key: fingerprint
            for key, fingerprint in self._active_refresh_incidents.items()
            if key in refresh_incidents
        }
        if not self.settings.sd2api_feishu_enabled:
            return
        frozen_subaccounts = {
            f"{account.get('id')}:{subaccount.get('advertiser_id')}"
            for account in accounts
            if account.get("enabled", True)
            for subaccount in account.get("subaccounts", [])
            if subaccount.get("credit_frozen")
        }
        if not self._frozen_baseline_initialized:
            self._active_frozen_subaccounts = frozen_subaccounts
            self._frozen_baseline_initialized = True
        else:
            for account in accounts:
                for subaccount in account.get("subaccounts", []):
                    key = f"{account.get('id')}:{subaccount.get('advertiser_id')}"
                    if (
                        key not in frozen_subaccounts
                        or key in self._active_frozen_subaccounts
                    ):
                        continue
                    await self.client.send_text(
                        self._credit_frozen_message(account, subaccount)
                    )
            self._active_frozen_subaccounts = frozen_subaccounts
        blocked_subaccounts = {
            f"{account.get('id')}:{subaccount.get('advertiser_id')}"
            for account in accounts
            if account.get("enabled", True)
            for subaccount in account.get("subaccounts", [])
            if subaccount.get("account_blocked")
        }
        if not self._blocked_baseline_initialized:
            self._active_blocked_subaccounts = blocked_subaccounts
            self._blocked_baseline_initialized = True
        else:
            for account in accounts:
                for subaccount in account.get("subaccounts", []):
                    key = f"{account.get('id')}:{subaccount.get('advertiser_id')}"
                    if (
                        key not in blocked_subaccounts
                        or key in self._active_blocked_subaccounts
                    ):
                        continue
                    await self.client.send_text(
                        self._account_blocked_message(account, subaccount)
                    )
            self._active_blocked_subaccounts = blocked_subaccounts
        for account in accounts:
            account_key = f"{account.get('id')}:*"
            account_fingerprint = refresh_incidents.get(account_key)
            if (
                account_fingerprint
                and self._active_refresh_incidents.get(account_key)
                != account_fingerprint
            ):
                await self.client.send_text(
                    self._subaccount_refresh_failure_message(
                        account, None, account_fingerprint
                    )
                )
                self._active_refresh_incidents[account_key] = account_fingerprint
            for subaccount in account.get("subaccounts", []):
                key = f"{account.get('id')}:{subaccount.get('advertiser_id')}"
                fingerprint = refresh_incidents.get(key)
                if (
                    not fingerprint
                    or self._active_refresh_incidents.get(key) == fingerprint
                ):
                    continue
                await self.client.send_text(
                    self._subaccount_refresh_failure_message(
                        account, subaccount, fingerprint
                    )
                )
                self._active_refresh_incidents[key] = fingerprint

    def _credit_frozen_message(
        self, account: dict[str, Any], subaccount: dict[str, Any]
    ) -> str:
        return "\n".join(
            [
                "[sd2api] 子账号积分账户被冻结",
                f"实例：{self.settings.sd2api_feishu_instance_name or 'sd2api'}",
                f"账号：{account.get('name') or account.get('username') or account.get('id')}",
                f"子账号：{subaccount.get('name') or subaccount.get('advertiser_id')}",
                f"AIO：{subaccount.get('advertiser_id')}",
                f"剩余积分：{subaccount.get('credits') if subaccount.get('credits') is not None else '未知'}",
                f"冻结原因：{subaccount.get('credit_frozen_reason') or subaccount.get('last_error') or 'CreditAccountFrozen'}",
                "处理：已自动移出调度，不会继续接收新任务。",
                f"时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
            ]
        )

    def _account_blocked_message(
        self, account: dict[str, Any], subaccount: dict[str, Any]
    ) -> str:
        return "\n".join(
            [
                "[sd2api] 子账号因违规被封禁",
                f"实例：{self.settings.sd2api_feishu_instance_name or 'sd2api'}",
                f"账号：{account.get('name') or account.get('username') or account.get('id')}",
                f"子账号：{subaccount.get('name') or subaccount.get('advertiser_id')}",
                f"AIO：{subaccount.get('advertiser_id')}",
                f"剩余积分：{subaccount.get('credits') if subaccount.get('credits') is not None else '未知'}",
                f"封禁原因：{subaccount.get('account_blocked_reason') or subaccount.get('last_error') or 'AccountBlocked'}",
                "处理：已自动移出调度，不会继续接收新任务。",
                f"时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
            ]
        )

    def _subaccount_refresh_failure_message(
        self,
        account: dict[str, Any],
        subaccount: dict[str, Any] | None,
        error: str,
    ) -> str:
        lines = [
            "[sd2api] 子账号刷新连续失败",
            f"实例：{self.settings.sd2api_feishu_instance_name or 'sd2api'}",
            f"账号：{account.get('name') or account.get('username') or account.get('id')}",
        ]
        if subaccount is not None:
            lines.extend(
                [
                    f"子账号：{subaccount.get('name') or subaccount.get('advertiser_id')}",
                    f"AIO：{subaccount.get('advertiser_id')}",
                ]
            )
        lines.extend(
            [
                f"原因：{error}",
                "处理：已保留上次有效状态，账号不会因本次刷新失败退出调度。",
                f"时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
            ]
        )
        return "\n".join(lines)

    async def run(
        self, account_loader: Callable[[], Awaitable[list[dict[str, Any]]]]
    ) -> None:
        while True:
            try:
                await self.check_accounts(await account_loader())
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Feishu manual-action notification failed")
            await asyncio.sleep(self.poll_seconds)

    async def send_test(self) -> str:
        name = self.settings.sd2api_feishu_instance_name or "sd2api"
        return await self.client.send_text(
            f"[sd2api] 飞书通知测试成功\n实例：{name}\n"
            f"时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}"
        )
