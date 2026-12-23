from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

import httpx

from .config import Settings
from .models import UpstreamTask


T2V_MODELS: dict[str, str] = {
    "seedance-2.0": "5000005",
    "seedance-2-0": "5000005",
    "dreamina-seedance-2.0": "5000005",
    "dreamina-seedance-2-0": "5000005",
    "sora-2": "5000005",
    "sora2": "5000005",
    "seedance-2.5": "5000007",
    "seedance-2-5": "5000007",
    "dreamina-seedance-2.5": "5000007",
}

I2V_MODELS: dict[str, str] = {
    alias: "4000008" if internal == "5000007" else "4000005"
    for alias, internal in T2V_MODELS.items()
}

R2V_MODELS: dict[str, str] = {
    **{
        alias: "2000008" if internal == "5000007" else "2000004"
        for alias, internal in T2V_MODELS.items()
    },
    "seedance-2.0-mini": "2000009",
    "seedance-2-0-mini": "2000009",
    "dreamina-seedance-2.0-mini": "2000009",
    "dreamina-seedance-2-0-mini": "2000009",
    "seedance-2.0-fast": "2000012",
    "seedance-2-0-fast": "2000012",
    "dreamina-seedance-2.0-fast": "2000012",
    "dreamina-seedance-2-0-fast": "2000012",
}

REFERENCE_ONLY_MODELS = frozenset(R2V_MODELS).difference(T2V_MODELS)
DRAFT_DETAIL_PATH = "/creative_bff_i18n/api/cue/history/task/detail"


def is_reference_only_model(model: str) -> bool:
    return model.strip().lower() in REFERENCE_ONLY_MODELS


def summarize_media_kinds(kinds: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {"image": 0, "video": 0, "audio": 0, "total": 0}
    for raw_kind in kinds:
        kind = str(raw_kind or "").strip().lower()
        counts["total"] += 1
        if kind in ("image", "video", "audio"):
            counts[kind] += 1
        elif kind:
            counts[kind] = counts.get(kind, 0) + 1
    return counts


def validate_reference_media_kinds(
    kinds: Iterable[str], *, model: str | None = None
) -> dict[str, int]:
    counts = summarize_media_kinds(kinds)
    images = counts["image"]
    videos = counts["video"]
    audios = counts["audio"]
    if not (images or videos):
        if model and is_reference_only_model(model):
            message = (
                f"Model {model!r} is reference-to-video only and requires at least "
                "one image or video; use seedance-2.0 or sora-2 for text-to-video"
            )
        else:
            message = "Reference-to-video requires at least one image or video"
        raise TikTokUpstreamError(
            message,
            status_code=422,
            code="visual_reference_required",
        )
    if images > 9 or videos > 3 or audios > 3:
        raise TikTokUpstreamError(
            "Reference limits are 9 images, 3 videos, and 3 audio clips",
            status_code=422,
            code="too_many_references",
        )
    return counts

MODEL_PERMISSION_CODES = {"10001100"}
SUBACCOUNT_INVALID_CODE = "tiktok_subaccount_invalid"
SUBACCOUNT_INVALID_MARKER = "invalid account"
AUTHENTICATION_ERROR_CODES = {
    "browser_login_required",
    "tiktok_authentication_error",
    "invalidlogin",
    "38001001",
}
AUTHENTICATION_ERROR_MARKERS = (
    "invalidlogin",
    "invalid login",
    "not logged in",
    "no longer logged in",
    "logged out",
    "signed out",
    "login required",
    "session expired",
    "log in again",
)
RPM_RATE_LIMIT_MARKERS = (
    "endpointaccountrpmratelimitexceeded",
    "requests per minute",
)
ACCOUNT_BLOCKED_MARKERS = (
    "account has been blocked",
    "account is blocked",
    "account has been suspended",
    "account has been banned",
    "excessive community guideline violations",
)


class TikTokUpstreamError(RuntimeError):
    def __init__(self, message: str, *, status_code: int = 502, code: str = "upstream_error") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.context: dict[str, Any] = {}

    def with_context(self, **values: Any) -> TikTokUpstreamError:
        self.context.update(
            {key: value for key, value in values.items() if value is not None}
        )
        return self


UPSTREAM_UNAVAILABLE_CODE = "upstream_unavailable"
UPSTREAM_UNAVAILABLE_MESSAGE = (
    "Video generation service is temporarily unavailable. Please retry later."
)
UPSTREAM_CAPACITY_CODE = "tiktok_capacity_unavailable"
UPSTREAM_CAPACITY_MESSAGE = (
    "TikTok generation capacity is temporarily unavailable. Please retry later."
)


def tiktok_capacity_rejection_details(
    exc: BaseException,
) -> dict[str, Any] | None:
    """Return details only for an explicit, safe-to-retry capacity rejection."""
    if str(getattr(exc, "code", "") or "").strip().lower() != "tiktok_http_500":
        return None
    context = getattr(exc, "context", None)
    excerpt = context.get("response_excerpt") if isinstance(context, dict) else None
    if not isinstance(excerpt, str) or not excerpt.strip():
        return None
    try:
        payload = json.loads(excerpt)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    if str(payload.get("error_code") or "").strip().lower() != (
        "reached_max_replica_limit"
    ):
        return None
    return {
        "capacity_errno": payload.get("errno"),
        "capacity_error_code": "reached_max_replica_limit",
        "capacity_error_message": payload.get("error_message"),
        "capacity_request_id": payload.get("request_id"),
    }


def is_tiktok_dispatch_ticket_expired(
    error_code: str | None, error_message: str | None = None
) -> bool:
    """Recognize tasks that timed out waiting for TikTok to dispatch them."""
    code = str(error_code or "").strip()
    message = str(error_message or "").lower()
    return (
        code == "10040266"
        or "dispatch_ticket_expired" in message
        or ("dispatch ticket" in message and "max_wait_exceeded" in message)
    )


def is_tiktok_resource_unavailable(
    error_code: str | None, error_message: str | None = None
) -> bool:
    """Recognize provider gateway failures wrapped as terminal task errors."""
    code = str(error_code or "").strip().lower()
    message = str(error_message or "").strip().lower()
    if code != "10040209":
        return False
    return any(
        marker in message
        for marker in (
            "resourceunavailable",
            "resource unavailable",
            "504 gateway",
            "gateway time-out",
            "gateway timeout",
            "<center>tlb</center>",
        )
    )


def is_tiktok_subaccount_invalid(exc: BaseException) -> bool:
    return (
        getattr(exc, "code", None) == SUBACCOUNT_INVALID_CODE
        or SUBACCOUNT_INVALID_MARKER in str(exc).lower()
    )


def is_tiktok_authentication_error(exc: BaseException) -> bool:
    """Recognize HTTP auth failures and TikTok's HTTP-200 login errors."""
    if is_tiktok_subaccount_invalid(exc):
        return False
    code = str(getattr(exc, "code", "") or "").strip().lower()
    message = str(exc).strip().lower()
    if int(getattr(exc, "status_code", 0) or 0) == 401:
        return True
    if code in AUTHENTICATION_ERROR_CODES:
        return True
    return any(marker in code or marker in message for marker in AUTHENTICATION_ERROR_MARKERS)


def is_tiktok_account_blocked(exc: BaseException) -> bool:
    """Recognize subaccounts blocked by TikTok for guideline/policy violations."""
    message = str(exc).strip().lower()
    return any(marker in message for marker in ACCOUNT_BLOCKED_MARKERS)


def is_tiktok_rpm_rate_limit(
    error_code: str | None, error_message: str | None = None
) -> bool:
    """Recognize account RPM limits by provider semantics, not overloaded codes."""
    text = f"{error_code or ''} {error_message or ''}".strip().lower()
    return any(marker in text for marker in RPM_RATE_LIMIT_MARKERS) or (
        "rpm" in text and ("limit" in text or "exceeded" in text)
    )


def is_tiktok_transient_error(exc: BaseException) -> bool:
    """Recognize transport and upstream RPC failures that are safe to retry."""
    code = str(getattr(exc, "code", "") or "").strip().lower()
    message = str(exc).strip().lower()
    if is_tiktok_rpm_rate_limit(code, message):
        return True
    if is_tiktok_resource_unavailable(code, message):
        return True
    if code in {"tiktok_transport_error", "protocol_session_unavailable"}:
        return True
    if code.startswith("tiktok_http_"):
        try:
            return 500 <= int(code.removeprefix("tiktok_http_")) < 600
        except ValueError:
            return False
    if code == "5" and "out of memory" in message:
        return True
    if code != "50000":
        return False
    return any(
        marker in message
        for marker in (
            "remote or network error",
            "request timeout",
            "connect_timeout",
            "thrift_egress",
            "error_code=1204",
        )
    )


def tiktok_subaccount_invalid_error(
    message: str | None = None,
) -> TikTokUpstreamError:
    return TikTokUpstreamError(
        message or "TikTok rejected the subaccount as invalid",
        status_code=403,
        code=SUBACCOUNT_INVALID_CODE,
    )


def tiktok_authentication_error() -> TikTokUpstreamError:
    return TikTokUpstreamError(
        "TikTok session expired; the account must log in again",
        status_code=401,
        code="tiktok_authentication_error",
    )


def _first(mapping: dict[str, Any], names: Iterable[str]) -> Any:
    for name in names:
        value = mapping.get(name)
        if value is not None and value != "":
            return value
    return None


def _deep_find(value: Any, names: set[str]) -> Any:
    if isinstance(value, dict):
        for key, child in value.items():
            if key in names and child is not None:
                return child
        for child in value.values():
            found = _deep_find(child, names)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _deep_find(child, names)
            if found is not None:
                return found
    return None


def _identifier(value: Any) -> str | None:
    if isinstance(value, str):
        return value.strip() or None
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return None


def _draft_id(draft: dict[str, Any]) -> str | None:
    return _identifier(_first(draft, ("id", "draftId", "draft_id")))


def _draft_task_ids(draft: dict[str, Any]) -> set[str]:
    ids = [_first(draft, ("taskId", "task_id", "TaskId"))]
    extra = draft.get("extra")
    if isinstance(extra, str):
        try:
            extra = json.loads(extra)
        except ValueError:
            extra = None
    generation = extra.get("vg_async_task") if isinstance(extra, dict) else None
    if isinstance(generation, dict):
        ids.extend((generation.get("async_task_id"), generation.get("foundry_task_id")))
    return {result for value in ids if (result := _identifier(value)) is not None}


def _created_task_ids(payload: dict[str, Any]) -> tuple[str, str | None]:
    task_keys = ("task_id", "taskId", "TaskId")
    data = payload.get("data")
    task_id = _identifier(_first(data, task_keys)) if isinstance(data, dict) else None
    if task_id is None:
        task_id = _identifier(_first(payload, task_keys)) or _identifier(
            _deep_find(payload, set(task_keys))
        )
    if task_id is None:
        task_id = _identifier(data)
    if task_id is None:
        raise TikTokUpstreamError("TikTok accepted the request but did not return a task ID")

    drafts = _deep_find(payload, {"draft_infos", "draftInfos"})
    draft = drafts[0] if isinstance(drafts, list) and drafts else None
    return task_id, _draft_id(draft) if isinstance(draft, dict) else None


class TikTokClient:
    create_path = "/creative_bff_i18n/api/cue/t2v/create_generate_task"
    check_path = "/creative_bff_i18n/api/cue/generate-task/check"
    bind_path = "/creative_bff_i18n/api/cue/lego/bind_videos"
    video_info_paths = (
        "/creative_bff_i18n/api/cue/lego/get_video_info",
        "/creative_bff_i18n/api/cue/video_info",
    )

    def __init__(self, settings: Settings, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.settings = settings
        self.transport = transport
        self._created_draft_ids: dict[str, str] = {}

    def take_created_draft_id(self, task_id: str) -> str | None:
        return self._created_draft_ids.pop(task_id, None)

    @property
    def params(self) -> dict[str, str]:
        params = {
            "aid": "585599",
            "app_name": "creative_aio_client",
            "device_platform": "web",
        }
        device_id = self.settings.session_device_id
        if device_id:
            params.update({"did": device_id, "device_id": device_id})
        return params

    @property
    def headers(self) -> dict[str, str]:
        headers = {
            "accept": "application/json, text/plain, */*",
            "content-type": "application/json",
            "cookie": self.settings.tiktok_cookie,
            "origin": self.settings.tiktok_base_url.rstrip("/"),
            "referer": self.settings.tiktok_base_url.rstrip("/") + "/creative/creativestudio/image-to-video",
            "user-agent": self.settings.tiktok_user_agent,
            "x-creative-source": "cue/p2v",
            "agw-js-conv": "str",
        }
        if self.settings.csrf_token:
            headers["x-csrftoken"] = self.settings.csrf_token
        if self.settings.creative_csrf_token:
            headers["x-creative-csrf-token"] = self.settings.creative_csrf_token
        if self.settings.tiktok_fp_id:
            headers["x-fp-id"] = self.settings.tiktok_fp_id
        return headers

    async def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        self.settings.validate_tiktok_auth()
        async with httpx.AsyncClient(
            base_url=self.settings.tiktok_base_url,
            headers=self.headers,
            params=self.params,
            timeout=self.settings.sd2api_request_timeout,
            follow_redirects=True,
            transport=self.transport,
        ) as client:
            try:
                response = await client.request(method, path, **kwargs)
            except httpx.HTTPError as exc:
                raise TikTokUpstreamError(f"TikTok request failed: {exc.__class__.__name__}") from exc
        if response.status_code == 401:
            raise TikTokUpstreamError(
                "TikTok session is expired or rejected; refresh TIKTOK_COOKIE and CSRF values",
                status_code=401,
                code="tiktok_authentication_error",
            )
        if response.status_code == 403:
            try:
                forbidden = response.json()
            except ValueError:
                forbidden = {}
            code = _first(forbidden, ("code", "status_code", "statusCode")) if isinstance(forbidden, dict) else None
            message = (
                _first(forbidden, ("message", "msg", "status_message"))
                if isinstance(forbidden, dict)
                else None
            )
            raise TikTokUpstreamError(
                str(message or "TikTok denied access to this model or operation"),
                status_code=403,
                code=str(code or "tiktok_permission_denied"),
            )
        if response.status_code >= 400:
            raise TikTokUpstreamError(
                f"TikTok returned HTTP {response.status_code}",
                status_code=502,
                code="tiktok_http_error",
            ).with_context(http_status=response.status_code)
        try:
            payload = response.json()
        except ValueError as exc:
            raise TikTokUpstreamError("TikTok returned a non-JSON response") from exc
        if not isinstance(payload, dict):
            raise TikTokUpstreamError("TikTok returned an unexpected response shape")
        code = _first(payload, ("code", "status_code", "statusCode"))
        if code not in (None, 0, "0", 200, "200"):
            message = _first(payload, ("message", "msg", "status_message")) or "TikTok rejected the request"
            raise TikTokUpstreamError(
                str(message),
                status_code=403 if str(code) in MODEL_PERMISSION_CODES else 502,
                code=str(code),
            )
        return payload

    async def create_text_video(self, *, prompt: str, model: str, duration: int) -> str:
        internal_model = T2V_MODELS.get(model.lower())
        if not internal_model:
            raise TikTokUpstreamError(
                f"Unsupported model {model!r}. Supported aliases: {', '.join(sorted(T2V_MODELS))}",
                status_code=400,
                code="invalid_model",
            )
        settings = {
            "aiModel": internal_model,
            "duration": duration,
            "prompt": prompt,
            "useEnhancePrompt": False,
            "useReferencePrompt": False,
        }
        payload = await self._request(
            "POST",
            self.create_path,
            json={
                "prompt": prompt,
                "gokuModel": internal_model,
                "model": internal_model,
                "duration": duration,
                "settings": json.dumps(settings, ensure_ascii=False, separators=(",", ":")),
            },
        )
        task_id, draft_id = _created_task_ids(payload)
        if draft_id is not None:
            self._created_draft_ids[task_id] = draft_id
        return task_id

    async def check_task(self, task_id: str, *, draft_id: str | None = None) -> UpstreamTask:
        if draft_id is not None:
            try:
                detail = await self._request(
                    "GET", DRAFT_DETAIL_PATH, params={"draftId": draft_id}
                )
            except TikTokUpstreamError as exc:
                if is_tiktok_authentication_error(exc) or (
                    exc.code != "10001001" and exc.context.get("http_status") != 404
                ):
                    raise
            else:
                draft = detail.get("data")
                if isinstance(draft, dict) and _draft_id(draft) == draft_id:
                    task_ids = _draft_task_ids(draft)
                    if not task_ids or task_id in task_ids:
                        return await self._task_from_draft(
                            task_id, draft, detail, draft_id=draft_id
                        )

        payload = await self._request("POST", self.check_path, json={"taskId": task_id})
        drafts = _deep_find(payload, {"draft_infos", "draftInfos"})
        if not isinstance(drafts, list) or not drafts:
            return UpstreamTask(id=task_id, status="queued", progress=0, raw=payload)

        draft = next(
            (
                item
                for item in drafts
                if isinstance(item, dict) and task_id in _draft_task_ids(item)
            ),
            drafts[0],
        )
        if not isinstance(draft, dict):
            raise TikTokUpstreamError("TikTok returned an invalid task record")

        return await self._task_from_draft(
            task_id,
            draft,
            payload,
            draft_id=_draft_id(draft) if task_id in _draft_task_ids(draft) else None,
        )

    async def _task_from_draft(
        self,
        task_id: str,
        draft: dict[str, Any],
        payload: dict[str, Any],
        *,
        draft_id: str | None,
    ) -> UpstreamTask:
        draft_status = _first(draft, ("draftTaskStatus", "draft_task_status"))
        render_status = _first(draft, ("renderTaskStatus", "render_task_status"))
        video_id = _first(draft, ("vid", "videoId", "video_id", "watermarkVid"))
        video_url = self._extract_video_url(draft)
        poster_url = self._extract_poster_url(draft)
        error_code = _first(draft, ("generateErrorCode", "renderErrorCode", "errorCode"))
        error_message = _first(
            draft,
            ("generateErrorMessage", "renderErrorMessage", "errorMessage", "message"),
        )
        failed_values = {-1, "-1", 3, "3", "FAILED", "failed", "FAIL", "fail"}
        failed = (
            error_code not in (None, "", 0, "0")
            or bool(error_message)
            or draft_status in failed_values
            or render_status in failed_values
        )
        succeeded = (
            draft_status in (0, "0", "SUCCESS", "success")
            and render_status in (0, "0", "SUCCESS", "success")
            and bool(video_id)
        )
        if failed:
            status, progress = "failed", 100
        elif succeeded:
            status, progress = "succeeded", 100
        elif draft_status is None and render_status is None:
            status, progress = "queued", 0
        else:
            status, progress = "running", 50

        result = UpstreamTask(
            id=task_id,
            status=status,
            progress=progress,
            draft_id=draft_id,
            video_id=str(video_id) if video_id is not None else None,
            video_url=video_url,
            poster_url=poster_url,
            error_code=str(error_code) if error_code is not None else None,
            error_message=str(error_message) if error_message is not None else None,
            raw=payload,
        )
        if result.status == "succeeded" and result.video_id and not result.video_url:
            enriched = await self._get_video_info(result.video_id)
            result.video_url = self._extract_video_url(enriched)
            result.poster_url = result.poster_url or self._extract_poster_url(enriched)
        return result

    async def _get_video_info(self, video_id: str) -> dict[str, Any]:
        try:
            await self._request("POST", self.bind_path, json={"vids": [video_id]})
        except TikTokUpstreamError:
            pass
        last_error: TikTokUpstreamError | None = None
        for path in self.video_info_paths:
            for params in ({"vid": video_id}, {"vids": video_id}):
                try:
                    return await self._request("GET", path, params=params)
                except TikTokUpstreamError as exc:
                    last_error = exc
        if last_error:
            raise last_error
        return {}

    @staticmethod
    def _extract_video_url(value: Any) -> str | None:
        keys = (
            "MainUrl", "mainUrl", "MainHTTPUrl", "mainHTTPUrl", "BackupUrl",
            "backupUrl", "BackupHTTPUrl", "backupHTTPUrl", "video_url",
            "videoUrl", "previewLink", "encode_url", "src",
        )

        def find_http(node: Any) -> str | None:
            if isinstance(node, dict):
                for key in keys:
                    candidate = node.get(key)
                    if isinstance(candidate, str) and candidate.startswith("http"):
                        return candidate
                for child in node.values():
                    if result := find_http(child):
                        return result
            elif isinstance(node, list):
                for child in node:
                    if result := find_http(child):
                        return result
            return None

        return find_http(value)

    @staticmethod
    def _extract_poster_url(value: Any) -> str | None:
        candidate = _deep_find(value, {"PosterUrl", "posterUrl", "coverImage", "cover_image"})
        return str(candidate) if isinstance(candidate, str) and candidate.startswith("http") else None
