from __future__ import annotations

import asyncio
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
from typing import Any, Literal

import httpx
from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.responses import FileResponse
from pydantic import ValidationError
from starlette.datastructures import UploadFile

from .browser_client import BrowserTikTokClient
from .browser_pool import BrowserPoolClient
from .config import CONFIG_PATH, RuntimeConfig, save_runtime_config, settings
from .feishu import FeishuError, FeishuNotifier
from .maintenance import TaskMaintenance
from .models import (
    AccountCreateRequest,
    AccountLoginRequest,
    AccountUpdateRequest,
    ApiKeyCreateRequest,
    AudioURLContent,
    ImageURLContent,
    OpenAICreateVideoRequest,
    SeedanceCreateRequest,
    SubaccountRefreshRequest,
    SubaccountUpdateRequest,
    VideoURLContent,
)
from .store import TASK_EXPIRED_CODE, TaskRecord, TaskStore
from .submissions import VideoSubmissionDispatcher
from .tiktok import (
    REFERENCE_ONLY_MODELS,
    TikTokClient,
    TikTokUpstreamError,
    UPSTREAM_UNAVAILABLE_CODE,
    UPSTREAM_UNAVAILABLE_MESSAGE,
    is_reference_only_model,
    is_tiktok_authentication_error,
    is_tiktok_dispatch_ticket_expired,
    is_tiktok_resource_unavailable,
    is_tiktok_rpm_rate_limit,
    is_tiktok_transient_error,
    summarize_media_kinds,
    validate_reference_media_kinds,
)
from .uploads import StagedMedia, UploadManager
from . import __version__


logger = logging.getLogger("sd2api")
TERMINAL_RPM_MAX_RETRIES = 2
TERMINAL_DAILY_QUOTA_MAX_RETRIES = 2
TERMINAL_CREDIT_INSUFFICIENT_MAX_RETRIES = 3
TERMINAL_RESOURCE_UNAVAILABLE_MAX_RETRIES = 3
TERMINAL_DISPATCH_TICKET_EXPIRED_MAX_RETRIES = 2
BROWSER_TASK_RECOVERY_MAX_RETRIES = 3
store = TaskStore(settings.sd2api_database)
uploads = UploadManager(settings)
admin_static_dir = Path(__file__).with_name("static")
client: TikTokClient | BrowserTikTokClient | BrowserPoolClient
if settings.sd2api_mode.lower() == "browser_pool":
    client = BrowserPoolClient(settings, store)
elif settings.sd2api_mode.lower() == "browser":
    client = BrowserTikTokClient(settings)
else:
    client = TikTokClient(settings)
feishu_notifier = FeishuNotifier(settings)
submission_dispatcher: VideoSubmissionDispatcher | None = None
task_maintenance: TaskMaintenance | None = None


def public_runtime_config(config: RuntimeConfig) -> dict[str, Any]:
    payload = config.model_dump(mode="json")
    payload["feishu_app_secret"] = ""
    return payload


def audit_event(
    level: str,
    category: str,
    message: str,
    *,
    account_id: str | None = None,
    task_id: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    try:
        store.add_event(
            level=level,
            category=category,
            message=message,
            account_id=account_id,
            task_id=task_id,
            details=details,
        )
    except Exception:
        logger.exception("Could not persist admin event")


@asynccontextmanager
async def lifespan(_: FastAPI):
    global submission_dispatcher, task_maintenance
    audit_event("info", "system", "sd2api 服务已启动")
    if isinstance(client, (BrowserTikTokClient, BrowserPoolClient)) and settings.sd2api_browser_autostart:
        try:
            await client.start()
        except Exception:
            logger.exception("Could not auto-start the persistent browser")
    notification_task: asyncio.Task[None] | None = None
    if isinstance(client, BrowserPoolClient):
        notification_task = asyncio.create_task(
            feishu_notifier.run(client.list_accounts),
            name="sd2api-feishu-notifications",
        )
    task_maintenance = TaskMaintenance(
        store=store,
        uploads=uploads,
        refresh=refresh,
        audit=audit_event,
        expiry_seconds=settings.sd2api_task_expiry_seconds,
        reconcile_interval=settings.sd2api_task_reconcile_interval,
        reconcile_concurrency=settings.sd2api_task_reconcile_concurrency,
    )
    await task_maintenance.start()
    submission_dispatcher = VideoSubmissionDispatcher(
        store=store,
        uploads=uploads,
        client=client,
        concurrency=settings.sd2api_submission_concurrency,
        audit=audit_event,
    )
    await submission_dispatcher.start()
    try:
        yield
    finally:
        await task_maintenance.stop()
        task_maintenance = None
        await submission_dispatcher.stop()
        submission_dispatcher = None
        if notification_task:
            notification_task.cancel()
            await asyncio.gather(notification_task, return_exceptions=True)
        if isinstance(client, (BrowserTikTokClient, BrowserPoolClient)):
            await client.stop()
        audit_event("info", "system", "sd2api 服务已停止")


app = FastAPI(
    title="sd2api",
    version=__version__,
    description=(
        "TikTok Symphony Seedance adapter with Seedance and OpenAI-compatible video APIs. "
        "支持 Seedance 2.0、2.5，以及仅用于 Reference to video 的 2.0 Mini 和 Fast。"
        "当前 TikTok 网页协议只有 4–15 秒时长会真实生效；size、ratio、resolution "
        "等兼容字段不会改变上游输出。"
    ),
    lifespan=lifespan,
)


SEEDANCE_CREATE_DESCRIPTION = """
创建 TikTok Seedance 视频任务，支持文生视频、单首帧图生视频和多模态 Reference to video。

### 参数能力

| 参数 | 当前行为 |
|---|---|
| `model` | T2V / I2V 支持 `seedance-2.0`、`seedance-2.5`；R2V 还支持 `seedance-2.0-mini`、`seedance-2.0-fast`（仅参考生视频，至少需要 1 张图片或 1 个视频）。 |
| `duration` | **真实生效**；支持 4–15 秒的任意整数。Credits 按 TikTok 的当前模型定价计算。 |
| `ratio` / `resolution` | 仅兼容记录和回显，**不会发送给 TikTok**，不能改变实际画幅或分辨率。 |
| `seed` / `camera_fixed` / `watermark` / `generate_audio` | 仅兼容接收，**不会发送给 TikTok**。 |

T2V、I2V、R2V 的成功任务当前均实测为竖屏 `720 × 1280`。单首帧可用；严格的首帧+尾帧模式尚未实现，会返回 HTTP 501。
"""


OPENAI_CREATE_DESCRIPTION = """
以 OpenAI Videos 风格创建 TikTok Seedance 视频。既接受 `application/json`，也接受上传文件用的 `multipart/form-data`。

请求完成校验和本地持久化后立即返回 HTTP 202 与本地任务 ID。素材上传到 TikTok 和创建上游任务由后台执行；使用 `GET /v1/videos/{video_id}` 轮询同一个本地任务 ID。

- `seconds` 是唯一可控的视频规格参数：支持 **4–15 秒**的任意整数。
- `size` 只为 OpenAI SDK 兼容而保存和回显，**不会发送给 TikTok**；当前实测输出固定为竖屏 `720 × 1280`。
- `sora-2` 是本服务映射到 Dreamina Seedance 2.0 的兼容别名，并非 OpenAI Sora。
- T2V / I2V 支持 `seedance-2.0`、`seedance-2.5`；`seedance-2.0-mini` / `seedance-2.0-fast` 仅支持 R2V，必须提供至少 1 张图片或 1 个视频参考（纯文本请显式使用 `seedance-2.0` 或 `sora-2`）。
- JSON 的 `input_reference` 或 multipart 的同名文件用于单首帧 I2V。
- JSON 的 `references` 或 multipart 的 `reference_media` 用于 R2V；最多 9 张图片、3 个视频、3 段音频，且必须至少包含 1 张图片或 1 个视频（音频仅可附加）。
- 若已提交的生成任务返回明确的账号 RPM 限制，服务会短时冷却该子账号并自动换号重提，最多两次；本地 `video_*` ID 保持不变。
"""


TASK_ID_COMPAT_DESCRIPTION = """
路径参数同时接受 sd2api 创建接口返回的本地 `video_*` ID（推荐）和 TikTok 上游 task ID。

使用 TikTok task ID 访问新异步任务时，服务会解析到对应的本地任务记录，响应体中的 `id` 仍为该记录的本地 ID。历史上直接以 TikTok task ID 作为主 ID 保存的任务继续兼容。
"""


OPENAI_JSON_REFERENCE_ITEM_SCHEMA: dict[str, Any] = {
    "oneOf": [
        {
            "type": "object",
            "required": ["type", "image_url"],
            "properties": {
                "type": {"type": "string", "const": "image_url"},
                "image_url": {
                    "oneOf": [
                        {"type": "string", "format": "uri"},
                        {
                            "type": "object",
                            "required": ["url"],
                            "properties": {"url": {"type": "string", "format": "uri"}},
                        },
                    ]
                },
                "role": {
                    "type": "string",
                    "enum": ["first_frame", "last_frame", "reference_image"],
                },
            },
        },
        {
            "type": "object",
            "required": ["type", "video_url"],
            "properties": {
                "type": {"type": "string", "const": "video_url"},
                "video_url": {
                    "oneOf": [
                        {"type": "string", "format": "uri"},
                        {
                            "type": "object",
                            "required": ["url"],
                            "properties": {"url": {"type": "string", "format": "uri"}},
                        },
                    ]
                },
                "role": {"type": "string", "const": "reference_video"},
            },
        },
        {
            "type": "object",
            "required": ["type", "audio_url"],
            "properties": {
                "type": {"type": "string", "const": "audio_url"},
                "audio_url": {
                    "oneOf": [
                        {"type": "string", "format": "uri"},
                        {
                            "type": "object",
                            "required": ["url"],
                            "properties": {"url": {"type": "string", "format": "uri"}},
                        },
                    ]
                },
                "role": {"type": "string", "const": "reference_audio"},
            },
        },
    ]
}


OPENAI_JSON_CREATE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["prompt"],
    "additionalProperties": False,
    "properties": {
        "prompt": {
            "type": "string",
            "minLength": 1,
            "maxLength": 32000,
            "description": "视频提示词。",
        },
        "model": {
            "type": "string",
            "default": "sora-2",
            "enum": [
                "sora-2",
                "seedance-2.0",
                "seedance-2.5",
                "seedance-2.0-mini",
                "seedance-2.0-fast",
            ],
            "description": "模型名。Mini 和 Fast 仅支持 R2V，需至少提供 1 张图片或 1 个视频参考；纯文本请使用 seedance-2.0 或 sora-2。",
        },
        "seconds": {
            "type": "integer",
            "minimum": 4,
            "maximum": 15,
            "default": 4,
            "description": "真实生效的视频时长，支持 4–15 秒的任意整数。",
        },
        "size": {
            "type": "string",
            "enum": ["720x1280", "1280x720", "1024x1792", "1792x1024"],
            "default": "720x1280",
            "description": "仅兼容记录和回显，不会发送给 TikTok，也不会改变实际输出尺寸。",
        },
        "input_reference": {
            "type": "object",
            "description": "单首帧 I2V。仅 image_url 可用；file_id 尚未实现。",
            "properties": {
                "image_url": {"type": "string", "format": "uri"},
                "file_id": {
                    "type": "string",
                    "description": "尚未实现；提交后返回 HTTP 501。",
                },
            },
        },
        "references": {
            "type": "array",
            "description": "R2V 多模态参考素材。最多 9 图、3 视频、3 音频。",
            "items": OPENAI_JSON_REFERENCE_ITEM_SCHEMA,
        },
    },
}


OPENAI_MULTIPART_CREATE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["prompt"],
    "properties": {
        "prompt": {"type": "string", "description": "视频提示词。"},
        "model": {
            "type": "string",
            "default": "sora-2",
            "enum": [
                "sora-2",
                "seedance-2.0",
                "seedance-2.5",
                "seedance-2.0-mini",
                "seedance-2.0-fast",
            ],
            "description": "Mini 和 Fast 仅支持 R2V，需至少上传 1 张图片或 1 个视频参考；纯文本请使用 seedance-2.0 或 sora-2。",
        },
        "seconds": {
            "type": "integer",
            "minimum": 4,
            "maximum": 15,
            "default": 4,
            "description": "真实生效的视频时长。",
        },
        "size": {
            "type": "string",
            "enum": ["720x1280", "1280x720", "1024x1792", "1792x1024"],
            "default": "720x1280",
            "description": "仅兼容记录和回显，不控制 TikTok 输出。",
        },
        "input_reference": {
            "type": "string",
            "format": "binary",
            "description": "单张首帧图片；不能和 reference_media 同时使用。",
        },
        "reference_media": {
            "type": "array",
            "items": {"type": "string", "format": "binary"},
            "description": "R2V 混合参考文件；最多 9 图、3 视频、3 音频。",
        },
        "reference_image": {
            "type": "array",
            "items": {"type": "string", "format": "binary"},
            "description": "可重复提交的 R2V 图片文件字段。",
        },
        "reference_video": {
            "type": "array",
            "items": {"type": "string", "format": "binary"},
            "description": "可重复提交的 R2V 视频文件字段。",
        },
        "reference_audio": {
            "type": "array",
            "items": {"type": "string", "format": "binary"},
            "description": "可重复提交的 R2V 音频文件字段。",
        },
        "references": {
            "type": "string",
            "description": "可选的 JSON 字符串形式 references 数组。",
        },
    },
}


def mask_api_key(api_key: str) -> str:
    return f"{api_key[:2]}***{api_key[-2:]}" if len(api_key) >= 4 else "***"


def supplied_bearer(request: Request) -> str:
    authorization = request.headers.get("authorization", "")
    return authorization[7:] if authorization.lower().startswith("bearer ") else ""


def require_api_key(request: Request) -> str | None:
    supplied = supplied_bearer(request)
    expected = settings.sd2api_api_key
    managed_mask = store.api_key_mask_for(supplied) if supplied else None
    if not expected and not settings.sd2api_admin_key and not store.list_api_keys():
        request.state.api_key_mask = None
        return
    candidates = [expected] if expected else []
    if settings.sd2api_admin_key and settings.sd2api_admin_key != expected:
        candidates.append(settings.sd2api_admin_key)
    if not managed_mask and (not supplied or not any(
        secrets.compare_digest(supplied, candidate) for candidate in candidates
    )):
        raise HTTPException(status_code=401, detail="Invalid API key")
    matched_mask = managed_mask or mask_api_key(supplied)
    request.state.api_key_mask = matched_mask
    return matched_mask


def require_admin_key(request: Request) -> None:
    expected = settings.sd2api_admin_key or settings.sd2api_api_key
    supplied = supplied_bearer(request)
    managed_mask = store.api_key_mask_for(supplied) if supplied and not settings.sd2api_admin_key else None
    if not expected and not store.list_api_keys():
        return
    if not managed_mask and (not supplied or not expected or not secrets.compare_digest(supplied, expected)):
        raise HTTPException(status_code=401, detail="Invalid admin API key")


@app.exception_handler(TikTokUpstreamError)
async def handle_upstream_error(request: Request, exc: TikTokUpstreamError) -> JSONResponse:
    audit_event(
        "error",
        "system",
        "TikTok 上游请求失败",
        details={"code": exc.code, "message": str(exc), "path": request.url.path},
    )
    public_code = exc.code
    public_message = str(exc)
    public_status = exc.status_code
    if is_tiktok_resource_unavailable(exc.code, str(exc)):
        public_code = UPSTREAM_UNAVAILABLE_CODE
        public_message = UPSTREAM_UNAVAILABLE_MESSAGE
        public_status = 502
    return JSONResponse(
        status_code=public_status,
        content={
            "error": {
                "message": public_message,
                "type": "upstream_error",
                "param": None,
                "code": public_code,
            }
        },
    )


@app.exception_handler(RequestValidationError)
async def handle_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
    first = exc.errors()[0] if exc.errors() else {}
    location = first.get("loc", [])
    parameter = ".".join(str(item) for item in location if item not in {"body", "query"}) or None
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "message": first.get("msg", "Invalid request"),
                "type": "invalid_request_error",
                "param": parameter,
                "code": "validation_error",
            }
        },
    )


def not_found(task_id: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"Video task {task_id!r} was not found")


def find_task(task_id: str) -> TaskRecord | None:
    return store.get(task_id) or store.get_by_upstream_task_id(task_id)


def cleanup_submission_payload(payload: dict[str, Any] | None) -> None:
    uploads.cleanup_submission_payload(payload)


async def _delete_video_task(task_id: str) -> TaskRecord:
    record = find_task(task_id)
    if record is None:
        raise not_found(task_id)
    if record.submission_payload is not None:
        if submission_dispatcher is not None:
            await submission_dispatcher.cancel(record.id)
        else:
            cleanup_submission_payload(record.submission_payload)
    if not store.delete(record.id):
        raise not_found(task_id)
    return record


@dataclass
class _RefreshLock:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0
    refreshed: bool = False


_refresh_locks: dict[str, _RefreshLock] = {}


@asynccontextmanager
async def _task_refresh_lock(task_id: str) -> AsyncIterator[_RefreshLock]:
    entry = _refresh_locks.get(task_id)
    if entry is None:
        entry = _refresh_locks[task_id] = _RefreshLock()
    entry.users += 1
    try:
        async with entry.lock:
            yield entry
    finally:
        entry.users -= 1
        if entry.users == 0:
            del _refresh_locks[task_id]


async def refresh(record: TaskRecord, *, force: bool = False) -> TaskRecord:
    async with _task_refresh_lock(record.id) as entry:
        current = store.get(record.id) or record
        # Never poll a replacement attempt on behalf of a stale request.
        if current.upstream_task_id != record.upstream_task_id:
            return current
        # Overlapping non-forced requests share a poll even if it was still running.
        if entry.refreshed and not force:
            return current
        updated = await _refresh_locked(current, force=force)
        entry.refreshed = True
        return updated


async def _refresh_locked(record: TaskRecord, *, force: bool) -> TaskRecord:
    if record.submission_status == "failed" or record.error_code == TASK_EXPIRED_CODE:
        return record
    if not force and (
        record.status == "failed" or (record.status == "succeeded" and record.video_url)
    ):
        return record
    if (
        record.status == "failed"
        and not is_tiktok_dispatch_ticket_expired(
            record.error_code, record.error_message
        )
        and isinstance(client, BrowserPoolClient)
        and (
            client.is_terminal_daily_quota_error(
                record.error_code, record.error_message
            )
            or client.is_terminal_credit_insufficient_error(
                record.error_code, record.error_message
            )
        )
    ):
        return record
    if record.submission_status in {"queued", "submitting"}:
        return record
    try:
        upstream_id = record.upstream_task_id or record.id
        if record.draft_id and isinstance(client, TikTokClient):
            upstream = await client.check_task(upstream_id, draft_id=record.draft_id)
        else:
            upstream = await client.check_task(upstream_id)
    except TikTokUpstreamError as exc:
        if (
            is_tiktok_authentication_error(exc)
            and record.submission_status == "submitted"
            and record.upstream_task_id is not None
        ):
            audit_event(
                "warning",
                "video",
                "TikTok 任务查询认证失效，保留上次任务状态",
                account_id=record.account_id,
                task_id=record.id,
                details={
                    "advertiser_id": record.advertiser_id,
                    "upstream_task_id": record.upstream_task_id,
                    "error_code": exc.code,
                    "error": str(exc),
                },
            )
            return store.get(record.id) or record
        if (
            exc.code == "task_not_found"
            and record.status in {"queued", "running"}
            and record.upstream_task_id is not None
            and record.upstream_task_id.startswith("browser_")
            and record.submission_payload is not None
        ):
            payload = dict(record.submission_payload)
            retry_count = int(payload.get("browser_task_recovery_retries") or 0)
            audit_event(
                "warning",
                "video",
                "浏览器任务状态丢失",
                account_id=record.account_id,
                task_id=record.id,
                details={
                    "advertiser_id": record.advertiser_id,
                    "upstream_task_id": record.upstream_task_id,
                    "retry": retry_count,
                    "max_retries": BROWSER_TASK_RECOVERY_MAX_RETRIES,
                    "error": str(exc),
                },
            )
            if retry_count < BROWSER_TASK_RECOVERY_MAX_RETRIES:
                payload["browser_task_recovery_retries"] = retry_count + 1
                retried = store.retry_submitted_task(
                    record.id,
                    expected_upstream_task_id=record.upstream_task_id,
                    payload=payload,
                )
                if retried is not None:
                    audit_event(
                        "warning",
                        "video",
                        "浏览器任务状态丢失，已用原任务 ID 重新排队",
                        account_id=record.account_id,
                        task_id=record.id,
                        details={
                            "retry": retry_count + 1,
                            "max_retries": BROWSER_TASK_RECOVERY_MAX_RETRIES,
                            "lost_upstream_task_id": record.upstream_task_id,
                        },
                    )
                    if submission_dispatcher is not None:
                        submission_dispatcher.wake()
                    return retried
                return store.get(record.id) or record
            return _apply_refresh(
                record,
                status="failed",
                progress=100,
                error_code="browser_task_lost",
                error_message=(
                    "The browser task state was lost before a durable upstream "
                    "task ID was captured"
                ),
            )
        if not is_tiktok_transient_error(exc):
            raise
        audit_event(
            "warning",
            "video",
            "TikTok 状态查询暂时不可用，保留上次任务状态",
            account_id=record.account_id,
            task_id=record.id,
            details={"error_code": exc.code},
        )
        return store.get(record.id) or record
    dispatch_expired = upstream.status == "failed" and is_tiktok_dispatch_ticket_expired(
        upstream.error_code, upstream.error_message
    )
    if dispatch_expired and record.status in {"queued", "running"}:
        payload = dict(record.submission_payload or {})
        retry_count = int(payload.get("terminal_dispatch_ticket_expired_retries") or 0)
        details = {
            "advertiser_id": record.advertiser_id,
            "upstream_task_id": record.upstream_task_id,
            "retry": retry_count,
            "max_retries": TERMINAL_DISPATCH_TICKET_EXPIRED_MAX_RETRIES,
            "upstream_code": upstream.error_code,
            "upstream_message": upstream.error_message,
        }
        audit_event(
            "warning",
            "video",
            "TikTok 调度排队超时",
            account_id=record.account_id,
            task_id=record.id,
            details=details,
        )
        if (
            record.submission_payload is not None
            and record.upstream_task_id is not None
            and retry_count < TERMINAL_DISPATCH_TICKET_EXPIRED_MAX_RETRIES
        ):
            payload["terminal_dispatch_ticket_expired_retries"] = retry_count + 1
            retried = store.retry_submitted_task(
                record.id,
                expected_upstream_task_id=record.upstream_task_id,
                payload=payload,
            )
            if retried is not None:
                audit_event(
                    "warning",
                    "video",
                    "TikTok 调度排队超时，已重新排队提交",
                    account_id=record.account_id,
                    task_id=record.id,
                    details={**details, "retry": retry_count + 1},
                )
                if submission_dispatcher is not None:
                    submission_dispatcher.wake()
                return retried
            current = store.get(record.id)
            if current is not None:
                return current

    # A dispatch timeout must retain its upstream error and never penalize the account.
    other_terminal_failure = upstream.status == "failed" and not dispatch_expired
    if (
        other_terminal_failure
        and record.status in {"queued", "running"}
        and is_tiktok_resource_unavailable(upstream.error_code, upstream.error_message)
    ):
        payload = dict(record.submission_payload or {})
        retry_count = int(payload.get("terminal_resource_unavailable_retries") or 0)
        audit_event(
            "warning",
            "video",
            "Seedance 生成节点暂时不可用",
            account_id=record.account_id,
            task_id=record.id,
            details={
                "advertiser_id": record.advertiser_id,
                "upstream_task_id": record.upstream_task_id,
                "retry": retry_count,
                "max_retries": TERMINAL_RESOURCE_UNAVAILABLE_MAX_RETRIES,
                "upstream_code": upstream.error_code,
                "upstream_message": upstream.error_message,
            },
        )
        if (
            record.submission_payload is not None
            and record.upstream_task_id is not None
            and retry_count < TERMINAL_RESOURCE_UNAVAILABLE_MAX_RETRIES
        ):
            payload["terminal_resource_unavailable_retries"] = retry_count + 1
            retried = store.retry_submitted_task(
                record.id,
                expected_upstream_task_id=record.upstream_task_id,
                payload=payload,
            )
            if retried is not None:
                audit_event(
                    "warning",
                    "video",
                    "Seedance 生成节点超时，已重新排队提交",
                    account_id=record.account_id,
                    task_id=record.id,
                    details={
                        "advertiser_id": record.advertiser_id,
                        "retry": retry_count + 1,
                        "max_retries": TERMINAL_RESOURCE_UNAVAILABLE_MAX_RETRIES,
                        "upstream_code": upstream.error_code,
                    },
                )
                if submission_dispatcher is not None:
                    submission_dispatcher.wake()
                return retried
            current = store.get(record.id)
            if current is not None:
                return current
        upstream.error_code = UPSTREAM_UNAVAILABLE_CODE
        upstream.error_message = UPSTREAM_UNAVAILABLE_MESSAGE

    if (
        other_terminal_failure
        and record.status in {"queued", "running"}
        and isinstance(client, BrowserPoolClient)
        and client.is_terminal_credit_insufficient_error(
            upstream.error_code, upstream.error_message
        )
    ):
        retried = await client.retry_task_after_credit_insufficient(
            record,
            reason=upstream.error_message
            or upstream.error_code
            or "CREDIT_INSUFFICIENT: insufficient credits",
            max_retries=TERMINAL_CREDIT_INSUFFICIENT_MAX_RETRIES,
        )
        if retried is not None:
            audit_event(
                "warning",
                "video",
                "生成阶段子账号 Credits 不足，已重新排队换号",
                account_id=record.account_id,
                task_id=record.id,
                details={
                    "advertiser_id": record.advertiser_id,
                    "upstream_task_id": record.upstream_task_id,
                    "model": record.model,
                    "retry": (retried.submission_payload or {}).get(
                        "terminal_credit_insufficient_retries"
                    ),
                    "max_retries": TERMINAL_CREDIT_INSUFFICIENT_MAX_RETRIES,
                    "error_code": upstream.error_code,
                    "error_message": upstream.error_message,
                },
            )
            if submission_dispatcher is not None:
                submission_dispatcher.wake()
            return retried
        current = store.get(record.id)
        if current is not None and (
            current.status not in {"queued", "running"}
            or current.upstream_task_id != record.upstream_task_id
        ):
            return current

    if (
        other_terminal_failure
        and record.status in {"queued", "running"}
        and isinstance(client, BrowserPoolClient)
        and client.is_terminal_daily_quota_error(upstream.error_code, upstream.error_message)
    ):
        retried = await client.retry_task_after_daily_quota(
            record,
            reason=upstream.error_message or upstream.error_code or "Daily generation limit",
            max_retries=TERMINAL_DAILY_QUOTA_MAX_RETRIES,
        )
        if retried is not None:
            audit_event(
                "warning",
                "video",
                "生成阶段触发日限额，已重新排队换号",
                account_id=record.account_id,
                task_id=record.id,
                details={
                    "advertiser_id": record.advertiser_id,
                    "upstream_task_id": record.upstream_task_id,
                    "model": record.model,
                    "retry": (retried.submission_payload or {}).get(
                        "terminal_daily_quota_retries"
                    ),
                    "max_retries": TERMINAL_DAILY_QUOTA_MAX_RETRIES,
                    "error_code": upstream.error_code,
                },
            )
            if submission_dispatcher is not None:
                submission_dispatcher.wake()
            return retried
        current = store.get(record.id)
        if current is not None and (
            current.status not in {"queued", "running"}
            or current.upstream_task_id != record.upstream_task_id
        ):
            return current

    if (
        other_terminal_failure
        and record.status in {"queued", "running"}
        and record.submission_payload is not None
        and record.upstream_task_id is not None
        and record.account_id is not None
        and record.advertiser_id is not None
        and is_tiktok_rpm_rate_limit(upstream.error_code, upstream.error_message)
    ):
        payload = dict(record.submission_payload)
        retry_count = int(payload.get("terminal_rpm_retries") or 0)
        if retry_count < TERMINAL_RPM_MAX_RETRIES:
            payload["terminal_rpm_retries"] = retry_count + 1
            retried = store.retry_submitted_task(
                record.id,
                expected_upstream_task_id=record.upstream_task_id,
                payload=payload,
            )
            if retried is not None:
                now = int(time.time())
                blocked_until = now + settings.sd2api_pool_rate_limit_cooldown
                reason = upstream.error_message or upstream.error_code or "RPM limit"
                try:
                    store.update_subaccount(
                        record.account_id,
                        record.advertiser_id,
                        rate_limited_until=blocked_until,
                        rate_limit_reason=reason,
                        rate_limit_updated_at=now,
                        last_error=reason,
                    )
                except KeyError:
                    # A pruned subaccount can no longer be selected for the retry.
                    pass
                audit_event(
                    "warning",
                    "video",
                    "生成阶段触发 RPM 限制，已换号重新提交",
                    account_id=record.account_id,
                    task_id=record.id,
                    details={
                        "advertiser_id": record.advertiser_id,
                        "retry": retry_count + 1,
                        "max_retries": TERMINAL_RPM_MAX_RETRIES,
                        "blocked_until": blocked_until,
                        "error_code": upstream.error_code,
                    },
                )
                if submission_dispatcher is not None:
                    submission_dispatcher.wake()
                return retried
            current = store.get(record.id)
            if current is not None:
                return current

    changes: dict[str, Any] = {
        "status": upstream.status,
        "progress": upstream.progress,
        "video_id": upstream.video_id,
        "video_url": upstream.video_url,
        "poster_url": upstream.poster_url,
        "error_code": upstream.error_code,
        "error_message": upstream.error_message,
        "raw": upstream.raw,
    }
    if upstream.draft_id:
        changes["draft_id"] = upstream.draft_id
    return _apply_refresh(record, **changes)


def _apply_refresh(record: TaskRecord, **changes: Any) -> TaskRecord:
    terminal = changes["status"] in {"succeeded", "failed"}
    if terminal and changes["status"] != record.status:
        changes["submission_payload"] = None
    updated = store.try_update(
        record.id,
        expected_upstream_task_id=record.upstream_task_id,
        expected_status=record.status,
        **changes,
    )
    if updated is None:
        return store.get(record.id) or record
    if (
        updated.status in {"succeeded", "failed"}
        and updated.submission_payload is None
        and updated.upstream_task_id == record.upstream_task_id
        and record.submission_payload is not None
    ):
        cleanup_submission_payload(record.submission_payload)
    if updated.status != record.status:
        if updated.status == "succeeded":
            audit_event(
                "success",
                "video",
                "视频生成完成",
                account_id=updated.account_id,
                task_id=updated.id,
            )
        elif updated.status == "failed":
            audit_event(
                "error",
                "video",
                "视频生成失败",
                account_id=updated.account_id,
                task_id=updated.id,
                details={
                    "error_code": updated.error_code,
                    "error_message": updated.error_message,
                },
            )
        elif updated.status == "running":
            audit_event(
                "info",
                "video",
                "视频开始生成",
                account_id=updated.account_id,
                task_id=updated.id,
            )
    return updated


def upstream_model_name(model: str) -> str:
    normalized = model.strip().lower().replace("_", "-")
    if normalized in {
        "sora-2",
        "sora2",
        "seedance-2.0",
        "seedance-2-0",
        "dreamina-seedance-2.0",
        "dreamina-seedance-2-0",
    }:
        return "seedance-2.0"
    if normalized in {
        "seedance-2.5",
        "seedance-2-5",
        "dreamina-seedance-2.5",
        "dreamina-seedance-2-5",
    }:
        return "seedance-2.5"
    if normalized in {
        "seedance-2.0-mini",
        "seedance-2-0-mini",
        "dreamina-seedance-2.0-mini",
        "dreamina-seedance-2-0-mini",
    }:
        return "seedance-2.0-mini"
    if normalized in {
        "seedance-2.0-fast",
        "seedance-2-0-fast",
        "dreamina-seedance-2.0-fast",
        "dreamina-seedance-2-0-fast",
    }:
        return "seedance-2.0-fast"
    return model


def openai_status(status: str) -> str:
    return {
        "queued": "queued",
        "running": "in_progress",
        "succeeded": "completed",
        "failed": "failed",
    }[status]


def openai_video(record: TaskRecord) -> dict[str, Any]:
    error = None
    if record.status == "failed":
        error = {
            "code": record.error_code or "generation_failed",
            "message": record.error_message or "TikTok video generation failed",
        }
    return {
        "id": record.id,
        "object": "video",
        "model": record.model,
        "status": openai_status(record.status),
        "progress": record.progress,
        "created_at": record.created_at,
        "completed_at": record.completed_at,
        "expires_at": None,
        "prompt": record.prompt,
        "seconds": str(record.seconds),
        "size": record.size,
        "error": error,
    }


def seedance_task(record: TaskRecord) -> dict[str, Any]:
    content = None
    if record.video_url:
        content = {"video_url": record.video_url, "poster_url": record.poster_url}
    return {
        "id": record.id,
        "model": record.model,
        "status": record.status,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "content": content,
        "duration": record.seconds,
        "ratio": record.ratio,
        "resolution": record.resolution,
        "error": (
            None
            if record.status != "failed"
            else {
                "code": record.error_code or "generation_failed",
                "message": record.error_message or "TikTok video generation failed",
            }
        ),
    }


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/admin", include_in_schema=False)
async def admin_dashboard() -> FileResponse:
    return FileResponse(admin_static_dir / "admin.html")


@app.get("/admin/version", include_in_schema=False)
async def admin_version() -> dict[str, str]:
    return {"version": __version__}


@app.get("/admin/assets/admin.css", include_in_schema=False)
async def admin_styles() -> FileResponse:
    return FileResponse(admin_static_dir / "admin.css", media_type="text/css")


@app.get("/admin/assets/admin.js", include_in_schema=False)
async def admin_script() -> FileResponse:
    return FileResponse(
        admin_static_dir / "admin.js", media_type="application/javascript"
    )


@app.post("/browser/start", dependencies=[Depends(require_admin_key)])
async def start_browser() -> dict[str, Any]:
    if not isinstance(client, (BrowserTikTokClient, BrowserPoolClient)):
        raise HTTPException(status_code=409, detail="SD2API_MODE is not browser")
    return await client.start()


@app.get("/browser/status", dependencies=[Depends(require_admin_key)])
async def browser_status() -> dict[str, Any]:
    if not isinstance(client, (BrowserTikTokClient, BrowserPoolClient)):
        return {"running": False, "logged_in": False, "mode": settings.sd2api_mode}
    result = await client.status()
    result.setdefault("mode", "browser")
    return result


@app.post("/browser/stop", dependencies=[Depends(require_admin_key)])
async def stop_browser() -> dict[str, bool]:
    if isinstance(client, (BrowserTikTokClient, BrowserPoolClient)):
        await client.stop()
    return {"stopped": True}


@app.get("/browser/diagnostics", dependencies=[Depends(require_admin_key)])
async def browser_diagnostics(
    account_id: str | None = None,
    open_generation_menu: bool = False,
    open_subaccount_menu: bool = False,
    click_subaccount_id: str | None = None,
) -> dict[str, Any]:
    if isinstance(client, BrowserPoolClient):
        return await client.diagnostics(
            account_id=account_id,
            open_generation_menu=open_generation_menu,
            open_subaccount_menu=open_subaccount_menu,
            click_subaccount_id=click_subaccount_id,
        )
    if isinstance(client, BrowserTikTokClient):
        return await client.diagnostics(
            open_generation_menu=open_generation_menu,
            open_subaccount_menu=open_subaccount_menu,
            click_subaccount_id=click_subaccount_id,
        )
    raise HTTPException(status_code=409, detail="SD2API_MODE is not browser")


def require_pool() -> BrowserPoolClient:
    if not isinstance(client, BrowserPoolClient):
        raise HTTPException(status_code=409, detail="SD2API_MODE is not browser_pool")
    return client


@app.get("/admin/accounts", dependencies=[Depends(require_admin_key)])
async def list_pool_accounts() -> dict[str, Any]:
    pool = require_pool()
    return {"data": await pool.list_accounts()}


@app.post("/admin/accounts", dependencies=[Depends(require_admin_key)])
async def add_pool_account(body: AccountCreateRequest) -> dict[str, Any]:
    result = await require_pool().add_account(
        account_id=body.id,
        name=body.name,
        start=body.start,
        username=body.username,
        password=body.password.get_secret_value(),
        auto_login=body.auto_login,
    )
    audit_event(
        "info",
        "account",
        "账号已加入号池",
        account_id=result.get("id"),
        details={"start": body.start, "auto_login": body.auto_login},
    )
    return result


@app.get("/admin/accounts/{account_id}", dependencies=[Depends(require_admin_key)])
async def get_pool_account(account_id: str) -> dict[str, Any]:
    return await require_pool().account_status(account_id)


@app.patch("/admin/accounts/{account_id}", dependencies=[Depends(require_admin_key)])
async def update_pool_account(account_id: str, body: AccountUpdateRequest) -> dict[str, Any]:
    result = await require_pool().update_account(
        account_id,
        name=body.name,
        enabled=body.enabled,
        username=body.username,
        password=body.password.get_secret_value() if body.password else None,
        auto_login=body.auto_login,
    )
    audit_event("info", "account", "账号设置已更新", account_id=account_id)
    return result


@app.delete("/admin/accounts/{account_id}", dependencies=[Depends(require_admin_key)])
async def delete_pool_account(account_id: str) -> dict[str, Any]:
    await require_pool().delete_account(account_id)
    audit_event("warning", "account", "账号已从号池移除", account_id=account_id)
    return {
        "id": account_id,
        "deleted": True,
        "profile_retained": True,
    }


@app.post("/admin/accounts/{account_id}/start", dependencies=[Depends(require_admin_key)])
async def start_pool_account(account_id: str) -> dict[str, Any]:
    result = await require_pool().start_account(account_id)
    audit_event("info", "account", "账号已启动", account_id=account_id)
    return result


@app.post("/admin/accounts/{account_id}/stop", dependencies=[Depends(require_admin_key)])
async def stop_pool_account(account_id: str) -> dict[str, bool]:
    await require_pool().stop_account(account_id, force=True)
    audit_event("warning", "account", "账号已停止", account_id=account_id)
    return {"stopped": True}


@app.post("/admin/accounts/{account_id}/focus", dependencies=[Depends(require_admin_key)])
async def focus_pool_account(account_id: str) -> dict[str, Any]:
    return await require_pool().focus_account(account_id)


@app.post(
    "/admin/accounts/{account_id}/login",
    dependencies=[Depends(require_admin_key)],
)
async def login_pool_account(
    account_id: str, body: AccountLoginRequest
) -> dict[str, Any]:
    result = await require_pool().login_account(account_id, wait=body.wait)
    audit_event("info", "login", "账号登录流程已启动", account_id=account_id)
    return result


@app.post(
    "/admin/accounts/{account_id}/subaccounts/refresh",
    dependencies=[Depends(require_admin_key)],
)
async def refresh_pool_subaccounts(
    account_id: str, body: SubaccountRefreshRequest
) -> dict[str, Any]:
    result = await require_pool().refresh_subaccounts(
        account_id, check_access=body.check_access
    )
    audit_event(
        "info",
        "account",
        "子账号与 Credits 已刷新",
        account_id=account_id,
    )
    return result


@app.patch(
    "/admin/accounts/{account_id}/subaccounts/{advertiser_id}",
    dependencies=[Depends(require_admin_key)],
)
async def update_pool_subaccount(
    account_id: str,
    advertiser_id: str,
    body: SubaccountUpdateRequest,
) -> dict[str, Any]:
    result = await require_pool().set_subaccount_enabled(
        account_id, advertiser_id, enabled=body.enabled
    )
    audit_event(
        "info",
        "account",
        "子账号已启用" if body.enabled else "子账号已停用",
        account_id=account_id,
        details={"advertiser_id": advertiser_id},
    )
    return result


@app.get("/admin/config/status", dependencies=[Depends(require_admin_key)])
async def admin_config_status() -> dict[str, Any]:
    return {
        "version": __version__,
        "mode": settings.sd2api_mode,
        "auto_login": settings.sd2api_auto_login,
        "credential_encryption": bool(settings.credential_master_key),
        "temp_mail_configured": bool(
            settings.sd2api_temp_mail_base_url and settings.sd2api_temp_mail_api_key
        ),
        "temp_mail_base_url": settings.sd2api_temp_mail_base_url,
        "login_timeout": settings.sd2api_login_timeout,
        "relogin_interval": settings.sd2api_relogin_interval,
        "session_keepalive_interval": settings.sd2api_session_keepalive_interval,
        "subaccount_refresh_interval": settings.sd2api_subaccount_refresh_interval,
        "subaccount_refresh_concurrency": settings.sd2api_subaccount_refresh_concurrency,
        "feishu_enabled": settings.sd2api_feishu_enabled,
        "feishu_configured": bool(
            settings.sd2api_feishu_app_id
            and settings.sd2api_feishu_app_secret
            and settings.sd2api_feishu_receive_id
        ),
        "novnc_public_port": settings.sd2api_novnc_public_port,
        "protocol_transport": "curl_cffi/chrome",
        "protocol_upload_concurrency": settings.sd2api_protocol_upload_concurrency,
        "protocol_session_idle_seconds": settings.sd2api_protocol_session_idle_seconds,
        "submission_concurrency": settings.sd2api_submission_concurrency,
        "task_expiry_seconds": settings.sd2api_task_expiry_seconds,
        "task_reconcile_interval": settings.sd2api_task_reconcile_interval,
        "task_reconcile_concurrency": settings.sd2api_task_reconcile_concurrency,
        "submission_staging_max_bytes": (
            settings.sd2api_submission_staging_max_bytes
        ),
        "rate_limit_cooldown": settings.sd2api_pool_rate_limit_cooldown,
        "generation_limit_cooldown": settings.sd2api_pool_generation_limit_cooldown,
        "daily_quota_codes": settings.sd2api_pool_daily_quota_codes,
        "config_file": str(CONFIG_PATH.resolve()),
        "config_source": settings.config_source,
    }


@app.get("/admin/config", dependencies=[Depends(require_admin_key)])
async def admin_runtime_config() -> dict[str, Any]:
    return {
        "config": public_runtime_config(settings.runtime),
        "feishu_secret_configured": bool(settings.sd2api_feishu_app_secret),
        "path": str(CONFIG_PATH.resolve()),
        "source": settings.config_source,
        "restart_required": False,
    }


@app.get("/admin/api-keys", dependencies=[Depends(require_admin_key)])
async def list_admin_api_keys() -> dict[str, Any]:
    data = store.list_api_keys()
    if settings.sd2api_api_key:
        data.insert(
            0,
            {
                "id": "legacy-environment-key",
                "name": "环境变量 API Key",
                "masked_key": mask_api_key(settings.sd2api_api_key),
                "created_at": None,
                "managed": False,
            },
        )
    return {"data": data}


@app.post("/admin/api-keys", dependencies=[Depends(require_admin_key)])
async def create_admin_api_key(body: ApiKeyCreateRequest) -> dict[str, Any]:
    api_key = body.key.get_secret_value().strip() if body.key else secrets.token_urlsafe(32)
    if len(api_key) < 16:
        raise HTTPException(status_code=422, detail="API key must contain at least 16 characters")
    fixed_keys = [settings.sd2api_api_key, settings.sd2api_admin_key]
    if any(candidate and secrets.compare_digest(api_key, candidate) for candidate in fixed_keys):
        raise HTTPException(status_code=409, detail="API key already exists")
    try:
        item = store.create_api_key(
            key_id=f"key_{secrets.token_hex(8)}",
            name=body.name.strip(),
            api_key=api_key,
            key_mask=mask_api_key(api_key),
        )
    except Exception as exc:
        if "UNIQUE constraint failed" in str(exc):
            raise HTTPException(status_code=409, detail="API key already exists") from exc
        raise
    audit_event("info", "system", "API Key 已添加", details={"key": item["masked_key"]})
    return {**item, "key": api_key}


@app.delete("/admin/api-keys/{key_id}", dependencies=[Depends(require_admin_key)])
async def delete_admin_api_key(key_id: str) -> dict[str, Any]:
    managed_keys = store.list_api_keys()
    if not any(item["id"] == key_id for item in managed_keys):
        raise HTTPException(status_code=404, detail="API key not found")
    if (
        len(managed_keys) == 1
        and not settings.sd2api_api_key
        and not settings.sd2api_admin_key
    ):
        raise HTTPException(
            status_code=409,
            detail="Cannot delete the last API key while no environment key is configured",
        )
    store.delete_api_key(key_id)
    audit_event("warning", "system", "API Key 已删除")
    return {"id": key_id, "deleted": True}


@app.put("/admin/config", dependencies=[Depends(require_admin_key)])
async def update_admin_runtime_config(body: RuntimeConfig) -> dict[str, Any]:
    previous = settings.runtime
    if not body.feishu_app_secret.strip() and previous.feishu_app_secret:
        body = body.model_copy(update={"feishu_app_secret": previous.feishu_app_secret})
    save_runtime_config(body, CONFIG_PATH)
    settings.replace_runtime(body)
    changed = sorted(
        name
        for name in RuntimeConfig.model_fields
        if getattr(previous, name) != getattr(body, name)
    )
    restart_fields = {
        "tiktok_base_url",
        "tiktok_user_agent",
        "database",
        "request_timeout",
        "mode",
        "browser_profile",
        "browser_channel",
        "browser_headless",
        "browser_renderer_process_limit",
        "browser_autostart",
        "pool_start_concurrency",
        "subaccount_refresh_interval",
        "subaccount_refresh_concurrency",
        "submission_concurrency",
        "task_expiry_seconds",
        "task_reconcile_interval",
        "task_reconcile_concurrency",
        "submission_staging_max_bytes",
        "protocol_upload_concurrency",
        "protocol_session_idle_seconds",
        "upload_dir",
    }
    restart_required = bool(restart_fields.intersection(changed))
    audit_event(
        "warning" if restart_required else "info",
        "system",
        "运行配置已更新",
        details={
            "changed": changed,
            "restart_required": restart_required,
            "path": str(CONFIG_PATH.resolve()),
        },
    )
    return {
        "config": public_runtime_config(body),
        "feishu_secret_configured": bool(body.feishu_app_secret),
        "path": str(CONFIG_PATH.resolve()),
        "source": "file",
        "changed": changed,
        "restart_required": restart_required,
    }


@app.post("/admin/notifications/feishu/test", dependencies=[Depends(require_admin_key)])
async def test_feishu_notification() -> dict[str, Any]:
    try:
        message_id = await feishu_notifier.send_test()
    except FeishuError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    audit_event("info", "system", "飞书测试消息已发送")
    return {
        "sent": True,
        "message_id": message_id,
        "notifications_enabled": settings.sd2api_feishu_enabled,
        "manual_action_enabled": settings.sd2api_feishu_notify_manual_action,
    }


@app.get("/admin/notifications/feishu/targets", dependencies=[Depends(require_admin_key)])
async def list_feishu_targets(
    receive_id_type: Literal["chat_id", "open_id"] = Query(...),
) -> dict[str, Any]:
    try:
        targets = await feishu_notifier.client.list_targets(receive_id_type)
    except FeishuError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"data": targets, "receive_id_type": receive_id_type}


@app.get("/admin/pool/status", dependencies=[Depends(require_admin_key)])
async def pool_status() -> dict[str, Any]:
    return await require_pool().status()


def admin_task(record: TaskRecord, account_names: dict[str, str]) -> dict[str, Any]:
    return {
        "id": record.id,
        "api": record.api,
        "account_email": account_names.get(record.account_id or ""),
        "advertiser_id": record.advertiser_id,
        "api_key": record.api_key_mask,
        "status": record.status,
        "progress": record.progress,
        "model": record.model,
        "upstream_model": upstream_model_name(record.model),
        "prompt": record.prompt,
        "seconds": record.seconds,
        "size": record.size,
        "ratio": record.ratio,
        "resolution": record.resolution,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "completed_at": record.completed_at,
        "downloadable": record.status == "succeeded" and bool(record.video_url),
        "error_code": record.error_code,
        "error_message": record.error_message,
    }


def duration_level(seconds: int | None) -> str:
    if seconds is None:
        return "unknown"
    if seconds <= 30 * 60:
        return "recommended"
    if seconds <= 60 * 60:
        return "normal"
    return "busy"


def hourly_duration_profile(
    rows: list[dict[str, Any]], timezone_offset_minutes: int
) -> list[dict[str, Any]]:
    timezone_shift = timezone_offset_minutes * 60
    hourly = [{"hour": hour, "durations": []} for hour in range(24)]
    for row in rows:
        if row["status"] != "succeeded" or row["completed_at"] is None:
            continue
        created_at = int(row["created_at"])
        hour = ((created_at + timezone_shift) // 3600) % 24
        hourly[hour]["durations"].append(
            max(0, int(row["completed_at"]) - created_at)
        )
    result = []
    for bucket in hourly:
        durations = bucket["durations"]
        average = round(sum(durations) / len(durations)) if durations else None
        count = len(durations)
        result.append({
            "hour": bucket["hour"],
            "average_seconds": average,
            "sample_count": count,
            "level": duration_level(average),
            "confidence": "high" if count >= 5 else "medium" if count >= 2 else "low" if count else "none",
        })
    return result


def daily_hour_heatmap(
    rows: list[dict[str, Any]], timezone_offset_minutes: int
) -> list[dict[str, Any]]:
    from datetime import datetime, timezone

    timezone_shift = timezone_offset_minutes * 60
    days: dict[str, list[list[int]]] = {}
    for row in rows:
        if row["status"] != "succeeded" or row["completed_at"] is None:
            continue
        created_at = int(row["created_at"])
        local_timestamp = created_at + timezone_shift
        date = datetime.fromtimestamp(local_timestamp, tz=timezone.utc).strftime("%Y-%m-%d")
        hour = (local_timestamp // 3600) % 24
        days.setdefault(date, [[] for _ in range(24)])[hour].append(
            max(0, int(row["completed_at"]) - created_at)
        )
    return [
        {
            "date": date,
            "hours": [
                {
                    "hour": hour,
                    "average_seconds": round(sum(values) / len(values)) if values else None,
                    "sample_count": len(values),
                    "level": duration_level(round(sum(values) / len(values)) if values else None),
                }
                for hour, values in enumerate(hour_values)
            ],
        }
        for date, hour_values in sorted(days.items())
    ]


@app.get("/admin/tasks", dependencies=[Depends(require_admin_key)])
async def list_admin_tasks(
    limit: int = Query(default=50, ge=1, le=1000),
    page: int = Query(default=1, ge=1),
    account_id: str | None = None,
    status: Literal[
        "all", "nonterminal", "queued", "running", "succeeded", "failed"
    ] = "all",
    search: str | None = Query(default=None, max_length=256),
    refresh_pending: bool = False,
    timezone_offset: int = Query(default=480, ge=-720, le=840),
) -> dict[str, Any]:
    selected_status: str | tuple[str, ...] | None
    if status == "all":
        selected_status = None
    elif status == "nonterminal":
        selected_status = ("queued", "running")
    else:
        selected_status = status
    records = store.list(
        limit=limit,
        offset=(page - 1) * limit,
        account_id=account_id,
        status=selected_status,
        search=search,
        include_large_fields=False,
    )
    if refresh_pending:
        pending = [record for record in records if record.status in {"queued", "running"}]
        semaphore = asyncio.Semaphore(4)

        async def refresh_one(record: TaskRecord) -> None:
            async with semaphore:
                try:
                    current = store.get(record.id)
                    if current is not None:
                        await refresh(current)
                except Exception as exc:
                    logger.warning("Could not refresh task %s: %s", record.id, exc)

        await asyncio.gather(*(refresh_one(record) for record in pending))
        records = store.list(
            limit=limit,
            offset=(page - 1) * limit,
            account_id=account_id,
            status=selected_status,
            search=search,
            include_large_fields=False,
        )
    account_names = store.account_names(
        {record.account_id for record in records if record.account_id}
    )
    now = int(time.time())
    timezone_shift = timezone_offset * 60
    today_since = now - ((now + timezone_shift) % 86400)
    local_now = datetime.fromtimestamp(
        now, tz=timezone(timedelta(minutes=timezone_offset))
    )
    week_since = int(
        (local_now - timedelta(days=local_now.weekday()))
        .replace(hour=0, minute=0, second=0, microsecond=0)
        .timestamp()
    )
    return {
        "data": [admin_task(record, account_names) for record in records],
        "summary": store.task_counts(
            created_since=today_since, week_since=week_since
        ),
        "pagination": {
            "page": page,
            "page_size": limit,
            "total": store.count_tasks(
                account_id=account_id, status=selected_status, search=search
            ),
        },
    }


@app.get("/admin/analytics/durations", dependencies=[Depends(require_admin_key)])
async def admin_duration_analytics(
    range: Literal["7d", "30d", "90d"] = "30d",
    timezone_offset: int = Query(default=480, ge=-720, le=840),
) -> dict[str, Any]:
    now = int(time.time())
    range_seconds = {"7d": 7 * 86400, "30d": 30 * 86400, "90d": 90 * 86400}[range]
    since = now - range_seconds
    rows = store.duration_analytics_rows(since=since, until=now)
    hourly = hourly_duration_profile(rows, timezone_offset)
    return {
        "range": range,
        "since": since,
        "until": now,
        "hourly": hourly,
        "heatmap": daily_hour_heatmap(rows, timezone_offset),
        "recommended_hours": [item["hour"] for item in hourly if item["level"] == "recommended"],
        "busy_hours": [item["hour"] for item in hourly if item["level"] == "busy"],
        "completed_samples": sum(item["sample_count"] for item in hourly),
    }


@app.get("/admin/logs", dependencies=[Depends(require_admin_key)])
async def list_admin_logs(
    limit: int = Query(default=50, ge=1, le=1000),
    page: int = Query(default=1, ge=1),
    level: Literal["all", "info", "success", "warning", "error"] = "all",
    category: Literal["all", "system", "account", "login", "video"] = "all",
    search: str | None = Query(default=None, max_length=256),
) -> dict[str, Any]:
    events = store.list_events(
        limit=limit,
        offset=(page - 1) * limit,
        level=None if level == "all" else level,
        category=None if category == "all" else category,
        search=search,
    )
    selected_level = None if level == "all" else level
    selected_category = None if category == "all" else category
    account_emails = {
        account["id"]: account.get("email_address") or account.get("username")
        for account in store.list_accounts()
    }
    return {
        "data": [
            {
                "id": event.id,
                "created_at": event.created_at,
                "level": event.level,
                "category": event.category,
                "message": event.message,
                "account_email": account_emails.get(event.account_id),
                "task_id": event.task_id,
                "details": event.details,
            }
            for event in events
        ],
        "pagination": {
            "page": page,
            "page_size": limit,
            "total": store.count_events(
                level=selected_level, category=selected_category, search=search
            ),
        },
    }


@app.post(
    "/api/v3/contents/generations/tasks",
    dependencies=[Depends(require_api_key)],
    summary="创建 Seedance 视频",
    description=SEEDANCE_CREATE_DESCRIPTION,
    responses={
        403: {
            "description": "TikTok 子账号没有所请求模型的使用权限",
        }
    },
)
async def create_seedance_video(
    request: Request,
    body: SeedanceCreateRequest = Body(
        openapi_examples={
            "text_to_video": {
                "summary": "文生视频（T2V）",
                "value": {
                    "model": "seedance-2.0",
                    "content": [{"type": "text", "text": "一颗红球在白色桌面上缓慢滚动"}],
                    "duration": 5,
                },
            },
            "image_to_video": {
                "summary": "单首帧图生视频（I2V）",
                "value": {
                    "model": "seedance-2.0",
                    "content": [
                        {"type": "text", "text": "让画面中的云朵缓慢移动"},
                        {
                            "type": "image_url",
                            "image_url": {"url": "https://example.com/first-frame.png"},
                            "role": "first_frame",
                        },
                    ],
                    "duration": 5,
                },
            },
            "reference_to_video_mini": {
                "summary": "Seedance 2.0 Mini 参考生视频（R2V）",
                "value": {
                    "model": "seedance-2.0-mini",
                    "content": [
                        {"type": "text", "text": "参考图片主体和音频节奏生成视频"},
                        {
                            "type": "image_url",
                            "image_url": {"url": "https://example.com/reference.png"},
                            "role": "reference_image",
                        },
                        {
                            "type": "audio_url",
                            "audio_url": {"url": "https://example.com/reference.mp3"},
                            "role": "reference_audio",
                        },
                    ],
                    "duration": 5,
                },
            },
            "reference_to_video_fast": {
                "summary": "Seedance 2.0 Fast 参考生视频（R2V）",
                "value": {
                    "model": "seedance-2.0-fast",
                    "content": [
                        {"type": "text", "text": "参考图片主体生成一段节奏紧凑的视频"},
                        {
                            "type": "image_url",
                            "image_url": {"url": "https://example.com/reference.png"},
                            "role": "reference_image",
                        },
                    ],
                    "duration": 5,
                },
            },
        }
    ),
) -> dict[str, Any]:
    mode = body.generation_mode
    if mode == "text" and is_reference_only_model(body.model):
        mode = "reference"
    if mode == "first_last":
        raise HTTPException(
            status_code=501,
            detail="Strict first-and-last-frame mode is not implemented yet; use role=reference_image for Reference to video",
        )
    media_kinds = [kind for kind, _url, _role in body.media]
    if mode == "reference":
        ensure_reference_media_kinds(media_kinds, model=body.model)
    if mode != "text" and not isinstance(client, (BrowserTikTokClient, BrowserPoolClient)):
        raise HTTPException(
            status_code=501,
            detail="Image and reference video modes require SD2API_MODE=browser or browser_pool",
        )

    staged: list[StagedMedia] = []
    try:
        for kind, url, _role in body.media:
            staged.append(await uploads.save_media_url(url, kind=kind))
        if mode == "image":
            task_id = await client.create_image_video(
                prompt=body.prompt,
                model=body.model,
                duration=body.duration,
                image_path=staged[0].path,
            )
        elif mode == "reference":
            task_id = await client.create_reference_video(
                prompt=body.prompt,
                model=body.model,
                duration=body.duration,
                media=staged,
            )
        else:
            task_id = await client.create_text_video(
                prompt=body.prompt,
                model=body.model,
                duration=body.duration,
            )
    except Exception:
        uploads.cleanup(staged)
        raise
    record = store.create(
        task_id=task_id,
        api="seedance",
        model=body.model,
        prompt=body.prompt,
        seconds=body.duration,
        ratio=body.ratio,
        resolution=body.resolution,
        api_key_mask=getattr(request.state, "api_key_mask", None),
        account_id=client.account_for_task(task_id) if isinstance(client, BrowserPoolClient) else None,
        advertiser_id=(
            client.advertiser_for_task(task_id)
            if isinstance(client, BrowserPoolClient)
            else None
        ),
        draft_id=(
            client.take_created_draft_id(task_id)
            if isinstance(client, (BrowserPoolClient, TikTokClient))
            else None
        ),
    )
    requested_media_counts = summarize_media_kinds(media_kinds)
    audit_event(
        "info",
        "video",
        "视频任务已提交",
        account_id=record.account_id,
        task_id=record.id,
        details={
            "mode": mode,
            "model": upstream_model_name(record.model),
            "duration": record.seconds,
            "requested_media_counts": requested_media_counts,
            "empty_media": requested_media_counts["total"] == 0,
        },
    )
    return seedance_task(record)


@app.get(
    "/api/v3/contents/generations/tasks/{task_id}",
    dependencies=[Depends(require_api_key)],
    summary="查询 Seedance 视频任务",
    description=TASK_ID_COMPAT_DESCRIPTION,
)
async def retrieve_seedance_video(task_id: str) -> dict[str, Any]:
    record = find_task(task_id)
    if record is None:
        raise not_found(task_id)
    return seedance_task(await refresh(record))


@app.get("/api/v3/contents/generations/tasks", dependencies=[Depends(require_api_key)])
async def list_seedance_videos(
    limit: int = Query(default=20, ge=1, le=100),
    after: str | None = None,
    order: str = Query(default="desc", pattern="^(asc|desc)$"),
) -> dict[str, Any]:
    records = store.list(limit=limit, after=after, order=order)
    return {"items": [seedance_task(record) for record in records], "has_more": len(records) == limit}


@app.delete(
    "/api/v3/contents/generations/tasks/{task_id}",
    dependencies=[Depends(require_api_key)],
    summary="删除 Seedance 视频任务",
    description=TASK_ID_COMPAT_DESCRIPTION,
)
async def delete_seedance_video(task_id: str) -> dict[str, Any]:
    record = await _delete_video_task(task_id)
    return {"id": record.id, "deleted": True}


async def parse_openai_create_request(
    request: Request,
) -> tuple[OpenAICreateVideoRequest, StagedMedia | None, list[StagedMedia]]:
    input_image: StagedMedia | None = None
    reference_media: list[StagedMedia] = []
    content_type = request.headers.get("content-type", "").lower()
    if "application/json" in content_type:
        try:
            data: dict[str, Any] = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Request body is not valid JSON") from exc
    elif "multipart/form-data" in content_type or "application/x-www-form-urlencoded" in content_type:
        form = await request.form()
        upload = form.get("input_reference")
        if isinstance(upload, UploadFile):
            input_image = await uploads.save_media_upload(upload, expected_kind="image")
        data = {
            key: value
            for key in ("prompt", "model", "seconds", "size")
            if (value := form.get(key)) is not None
        }
        if upload is not None and not isinstance(upload, UploadFile):
            try:
                import json

                data["input_reference"] = json.loads(str(upload))
            except ValueError as exc:
                raise HTTPException(
                    status_code=422,
                    detail="input_reference must be a file or JSON object",
                ) from exc
        references_value = form.get("references")
        if references_value is not None:
            if isinstance(references_value, UploadFile):
                if input_image:
                    uploads.cleanup([input_image])
                raise HTTPException(
                    status_code=422,
                    detail="Upload reference files with the reference_media field",
                )
            try:
                import json

                data["references"] = json.loads(str(references_value))
            except ValueError as exc:
                if input_image:
                    uploads.cleanup([input_image])
                raise HTTPException(
                    status_code=422,
                    detail="references must be a JSON array",
                ) from exc

        reference_fields = {
            "reference_media": None,
            "reference_image": "image",
            "reference_video": "video",
            "reference_audio": "audio",
        }
        try:
            for field, expected_kind in reference_fields.items():
                for value in form.getlist(field):
                    if not isinstance(value, UploadFile):
                        raise HTTPException(
                            status_code=422,
                            detail=f"{field} must contain uploaded files",
                        )
                    reference_media.append(
                        await uploads.save_media_upload(value, expected_kind=expected_kind)
                    )
        except Exception:
            uploads.cleanup(reference_media)
            if input_image:
                uploads.cleanup([input_image])
            raise
    else:
        raise HTTPException(
            status_code=415,
            detail="Use application/json or multipart/form-data",
        )
    try:
        return OpenAICreateVideoRequest.model_validate(data), input_image, reference_media
    except ValidationError as exc:
        uploads.cleanup(reference_media)
        if input_image:
            uploads.cleanup([input_image])
        raise RequestValidationError(exc.errors()) from exc


def reference_content_url(item: ImageURLContent | VideoURLContent | AudioURLContent) -> str:
    if isinstance(item, ImageURLContent):
        return item.image_url if isinstance(item.image_url, str) else item.image_url.url
    if isinstance(item, VideoURLContent):
        return item.video_url if isinstance(item.video_url, str) else item.video_url.url
    return item.audio_url if isinstance(item.audio_url, str) else item.audio_url.url


def reference_content_kind(
    item: ImageURLContent | VideoURLContent | AudioURLContent,
) -> Literal["image", "video", "audio"]:
    if isinstance(item, ImageURLContent):
        return "image"
    if isinstance(item, VideoURLContent):
        return "video"
    return "audio"


def ensure_reference_media_kinds(
    kinds: list[str], *, model: str | None = None
) -> dict[str, int]:
    try:
        return validate_reference_media_kinds(kinds, model=model)
    except TikTokUpstreamError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


def validate_reference_media(media: list[StagedMedia]) -> None:
    ensure_reference_media_kinds([item.kind for item in media])


@app.post(
    "/v1/videos",
    dependencies=[Depends(require_api_key)],
    summary="创建视频（OpenAI 兼容）",
    status_code=202,
    description=OPENAI_CREATE_DESCRIPTION,
    responses={
        403: {
            "description": "TikTok 子账号没有所请求模型的使用权限",
        }
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": OPENAI_JSON_CREATE_SCHEMA,
                    "examples": {
                        "text_to_video": {
                            "summary": "文生视频（T2V）",
                            "value": {
                                "model": "sora-2",
                                "prompt": "一颗红球在白色桌面上缓慢滚动",
                                "seconds": 5,
                                "size": "720x1280",
                            },
                        },
                        "image_to_video": {
                            "summary": "图片 URL 单首帧（I2V）",
                            "value": {
                                "model": "sora-2",
                                "prompt": "让画面中的云朵缓慢移动",
                                "seconds": 5,
                                "input_reference": {
                                    "image_url": "https://example.com/first-frame.png"
                                },
                            },
                        },
                        "reference_to_video_mini": {
                            "summary": "Seedance 2.0 Mini 多模态参考（R2V）",
                            "value": {
                                "model": "seedance-2.0-mini",
                                "prompt": "参考图片主体和音频节奏生成视频",
                                "seconds": 5,
                                "references": [
                                    {
                                        "type": "image_url",
                                        "image_url": "https://example.com/reference.png",
                                        "role": "reference_image",
                                    },
                                    {
                                        "type": "audio_url",
                                        "audio_url": "https://example.com/reference.mp3",
                                        "role": "reference_audio",
                                    },
                                ],
                            },
                        },
                        "reference_to_video_fast": {
                            "summary": "Seedance 2.0 Fast 图片参考（R2V）",
                            "value": {
                                "model": "seedance-2.0-fast",
                                "prompt": "参考图片主体生成一段节奏紧凑的视频",
                                "seconds": 5,
                                "references": [
                                    {
                                        "type": "image_url",
                                        "image_url": "https://example.com/reference.png",
                                        "role": "reference_image",
                                    }
                                ],
                            },
                        },
                    },
                },
                "multipart/form-data": {"schema": OPENAI_MULTIPART_CREATE_SCHEMA},
            },
        }
    },
)
async def create_openai_video(request: Request) -> dict[str, Any]:
    idempotency_key = request.headers.get("idempotency-key", "").strip()
    idempotency_key_hash = (
        store.api_key_hash(f"{supplied_bearer(request)}\0{idempotency_key}")
        if idempotency_key
        else None
    )
    if idempotency_key_hash:
        existing = store.get_by_idempotency_key_hash(idempotency_key_hash)
        if existing is not None:
            return openai_video(existing)
    body, input_image, reference_media = await parse_openai_create_request(request)
    staged = ([input_image] if input_image else []) + reference_media
    try:
        if body.input_reference is not None and body.input_reference.file_id:
            raise HTTPException(
                status_code=501,
                detail="OpenAI file_id references are not supported; upload the image as multipart or use image_url",
            )
        if (input_image or body.input_reference) and (
            reference_media or body.references
        ):
            raise HTTPException(
                status_code=422,
                detail="input_reference and references/reference_media are mutually exclusive",
            )
        has_input_image = bool(input_image or body.input_reference)
        reference_kinds = [item.kind for item in reference_media] + [
            reference_content_kind(item) for item in body.references
        ]
        all_media_kinds = (["image"] if has_input_image else []) + reference_kinds
        has_media = bool(all_media_kinds)
        mode = (
            "reference"
            if reference_kinds or is_reference_only_model(body.model)
            else "image"
            if has_input_image
            else "text"
        )
        if mode == "reference":
            ensure_reference_media_kinds(all_media_kinds, model=body.model)
        if (has_media or mode == "reference") and not isinstance(
            client, (BrowserTikTokClient, BrowserPoolClient)
        ):
            raise HTTPException(
                status_code=501,
                detail="Image and reference video modes require SD2API_MODE=browser or browser_pool",
            )
        if (
            store.count_tasks(
                status=("queued", "running"),
                created_after=int(time.time()) - settings.sd2api_task_expiry_seconds,
            )
            >= settings.sd2api_pool_max_pending
        ):
            raise TikTokUpstreamError(
                "The video submission queue is full",
                status_code=429,
                code="pool_queue_full",
            )
        if has_media:
            uploads.ensure_staging_capacity()
    except Exception:
        uploads.cleanup(staged)
        raise

    seconds = int(body.seconds)
    media_payload = [
        {"kind": item.kind, "source": "path", "value": item.path}
        for item in staged
    ]
    if body.input_reference is not None:
        media_payload.append(
            {
                "kind": "image",
                "source": "url",
                "value": body.input_reference.image_url,
            }
        )
    media_payload.extend(
        {
            "kind": reference_content_kind(item),
            "source": "url",
            "value": reference_content_url(item),
        }
        for item in body.references
    )
    requested_media_counts = summarize_media_kinds(all_media_kinds)
    try:
        record = store.create_submission(
            task_id="video_" + secrets.token_hex(16),
            model=body.model,
            prompt=body.prompt,
            seconds=seconds,
            size=body.size,
            api_key_mask=getattr(request.state, "api_key_mask", None),
            idempotency_key_hash=idempotency_key_hash,
            payload={"mode": mode, "media": media_payload},
        )
    except sqlite3.IntegrityError:
        uploads.cleanup(staged)
        existing = (
            store.get_by_idempotency_key_hash(idempotency_key_hash)
            if idempotency_key_hash
            else None
        )
        if existing is not None:
            return openai_video(existing)
        raise
    except Exception:
        uploads.cleanup(staged)
        raise
    if submission_dispatcher is not None:
        submission_dispatcher.wake()
    audit_event(
        "info",
        "video",
        "视频任务已受理",
        task_id=record.id,
        details={
            "mode": mode,
            "model": upstream_model_name(record.model),
            "duration": record.seconds,
            "requested_media_counts": requested_media_counts,
            "empty_media": requested_media_counts["total"] == 0,
        },
    )
    return openai_video(record)


@app.get(
    "/v1/videos/{video_id}",
    dependencies=[Depends(require_api_key)],
    summary="查询视频任务",
    description=TASK_ID_COMPAT_DESCRIPTION,
)
async def retrieve_openai_video(video_id: str) -> dict[str, Any]:
    record = find_task(video_id)
    if record is None:
        raise not_found(video_id)
    return openai_video(await refresh(record))


@app.get("/v1/videos", dependencies=[Depends(require_api_key)])
async def list_openai_videos(
    limit: int = Query(default=20, ge=1, le=100),
    after: str | None = None,
    order: str = Query(default="desc", pattern="^(asc|desc)$"),
) -> dict[str, Any]:
    records = store.list(limit=limit, after=after, order=order)
    return {
        "object": "list",
        "data": [openai_video(record) for record in records],
        "has_more": len(records) == limit,
    }


@app.delete(
    "/v1/videos/{video_id}",
    dependencies=[Depends(require_api_key)],
    summary="删除视频任务",
    description=TASK_ID_COMPAT_DESCRIPTION,
)
async def delete_openai_video(video_id: str) -> dict[str, Any]:
    record = await _delete_video_task(video_id)
    return {"id": record.id, "object": "video.deleted", "deleted": True}


@app.get(
    "/v1/videos/{video_id}/content",
    dependencies=[Depends(require_api_key)],
    summary="下载视频内容",
    description=TASK_ID_COMPAT_DESCRIPTION,
)
async def download_openai_video(video_id: str) -> Response:
    record = find_task(video_id)
    if record is None:
        raise not_found(video_id)
    record = await refresh(
        record,
        force=isinstance(client, BrowserPoolClient)
        and not record.id.startswith("browser_"),
    )
    if record.status != "succeeded":
        raise HTTPException(status_code=409, detail=f"Video is {openai_status(record.status)}")
    if not record.video_url:
        raise TikTokUpstreamError("TikTok marked the task complete without a video URL")

    if isinstance(client, BrowserPoolClient):
        body, content_type = await client.fetch_video(record.video_url, record.account_id)
        return Response(
            content=body,
            media_type=content_type,
            headers={"content-disposition": f'attachment; filename="{video_id}.mp4"'},
        )

    if isinstance(client, BrowserTikTokClient):
        body, content_type = await client.fetch_video(record.video_url)
        return Response(
            content=body,
            media_type=content_type,
            headers={"content-disposition": f'attachment; filename="{video_id}.mp4"'},
        )

    download_client = httpx.AsyncClient(timeout=None, follow_redirects=True)
    response = await download_client.send(
        download_client.build_request("GET", record.video_url), stream=True
    )
    if response.status_code >= 400:
        await response.aclose()
        await download_client.aclose()
        raise TikTokUpstreamError(f"TikTok CDN returned HTTP {response.status_code}")

    async def stream() -> AsyncIterator[bytes]:
        try:
            async for chunk in response.aiter_bytes():
                yield chunk
        finally:
            await response.aclose()
            await download_client.aclose()

    headers = {"content-disposition": f'attachment; filename="{video_id}.mp4"'}
    if response.headers.get("content-length"):
        headers["content-length"] = response.headers["content-length"]
    return StreamingResponse(stream(), media_type="video/mp4", headers=headers)
