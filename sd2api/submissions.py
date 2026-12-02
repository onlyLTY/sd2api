from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from .browser_pool import BrowserPoolClient
from .store import TaskRecord, TaskStore
from .tiktok import (
    TikTokClient,
    TikTokUpstreamError,
    UPSTREAM_UNAVAILABLE_CODE,
    UPSTREAM_UNAVAILABLE_MESSAGE,
    is_reference_only_model,
    is_tiktok_resource_unavailable,
    summarize_media_kinds,
    validate_reference_media_kinds,
)
from .uploads import StagedMedia, UploadManager


class VideoSubmissionDispatcher:
    def __init__(
        self,
        *,
        store: TaskStore,
        uploads: UploadManager,
        client: Any,
        concurrency: int,
        audit: Callable[..., None],
    ) -> None:
        self.store = store
        self.uploads = uploads
        self.client = client
        self.concurrency = concurrency
        self.audit = audit
        self._wake = asyncio.Event()
        self._workers: list[asyncio.Task[None]] = []
        self._active: dict[str, asyncio.Task[None]] = {}

    async def start(self) -> None:
        for record in self.store.interrupted_submissions():
            self._cleanup_payload(record.submission_payload)
            self.store.fail_submission(
                record.id,
                error_code="submission_interrupted",
                error_message=(
                    "The service restarted while submitting this task; the result is "
                    "unknown, so it was not retried to avoid duplicate generation"
                ),
            )
        self._workers = [
            asyncio.create_task(self._run_worker(), name=f"video-submission-{index + 1}")
            for index in range(self.concurrency)
        ]
        self.wake()

    async def stop(self) -> None:
        for worker in self._workers:
            worker.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()

    def wake(self) -> None:
        self._wake.set()

    async def cancel(self, task_id: str) -> None:
        active = self._active.get(task_id)
        if active is not None:
            active.cancel()
            await asyncio.gather(active, return_exceptions=True)
        record = self.store.get(task_id)
        if record is not None:
            self._cleanup_payload(record.submission_payload)

    async def _run_worker(self) -> None:
        while True:
            task_id = next(iter(self.store.queued_submission_ids()), None)
            if task_id is None:
                self._wake.clear()
                if self.store.queued_submission_ids():
                    continue
                await self._wake.wait()
                continue
            submission = asyncio.create_task(
                self._submit(task_id), name=f"submit-{task_id}"
            )
            self._active[task_id] = submission
            try:
                await submission
            except asyncio.CancelledError:
                if asyncio.current_task() and asyncio.current_task().cancelling():
                    raise
            finally:
                self._active.pop(task_id, None)

    async def _submit(self, task_id: str) -> None:
        record = self.store.claim_submission(task_id)
        if record is None:
            return
        payload = record.submission_payload or {}
        raw_media = payload.get("media")
        payload_media = [item for item in raw_media if isinstance(item, dict)] if isinstance(raw_media, list) else []
        mode = str(payload.get("mode") or "text")
        requested_media_counts = summarize_media_kinds(
            item.get("kind", "") for item in payload_media
        )
        media_sources = {
            "path": sum(1 for item in payload_media if item.get("source") == "path"),
            "url": sum(1 for item in payload_media if item.get("source") == "url"),
        }
        media: list[StagedMedia] = []
        try:
            if mode == "reference" or is_reference_only_model(record.model):
                validate_reference_media_kinds(
                    (item.get("kind", "") for item in payload_media),
                    model=record.model,
                )
            for item in payload_media:
                kind = item["kind"]
                if item["source"] == "url":
                    self.uploads.ensure_staging_capacity(kind=kind)
                    media.append(await self.uploads.save_media_url(item["value"], kind=kind))
                else:
                    media.append(
                        self.uploads.clone_staged_media(
                            StagedMedia(kind=kind, path=item["value"])
                        )
                    )

            if mode == "reference":
                validate_reference_media_kinds(
                    (item.kind for item in media),
                    model=record.model,
                )
                upstream_task_id = await self.client.create_reference_video(
                    prompt=record.prompt,
                    model=record.model,
                    duration=record.seconds,
                    media=media,
                )
            elif mode == "image":
                upstream_task_id = await self.client.create_image_video(
                    prompt=record.prompt,
                    model=record.model,
                    duration=record.seconds,
                    image_path=media[0].path,
                )
            else:
                upstream_task_id = await self.client.create_text_video(
                    prompt=record.prompt,
                    model=record.model,
                    duration=record.seconds,
                )
            account_id = (
                self.client.account_for_task(upstream_task_id)
                if isinstance(self.client, BrowserPoolClient)
                else None
            )
            advertiser_id = (
                self.client.advertiser_for_task(upstream_task_id)
                if isinstance(self.client, BrowserPoolClient)
                else None
            )
            submitted = self.store.complete_submission(
                record.id,
                upstream_task_id=upstream_task_id,
                account_id=account_id,
                advertiser_id=advertiser_id,
                draft_id=(
                    self.client.take_created_draft_id(upstream_task_id)
                    if isinstance(self.client, (BrowserPoolClient, TikTokClient))
                    else None
                ),
            )
            self.audit(
                "info",
                "video",
                "视频任务已提交到上游",
                account_id=submitted.account_id,
                task_id=submitted.id,
                details={
                    "upstream_task_id": upstream_task_id,
                    "mode": mode,
                    "model": submitted.model,
                    "duration": submitted.seconds,
                    "requested_media_counts": requested_media_counts,
                    "empty_media": requested_media_counts["total"] == 0,
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raw_code = (
                str(exc.code)
                if isinstance(exc, TikTokUpstreamError) and exc.code
                else "submission_failed"
            )
            raw_message = str(exc)
            resource_unavailable = isinstance(
                exc, TikTokUpstreamError
            ) and is_tiktok_resource_unavailable(raw_code, raw_message)
            code = (
                UPSTREAM_UNAVAILABLE_CODE if resource_unavailable else raw_code
            )
            message = (
                UPSTREAM_UNAVAILABLE_MESSAGE if resource_unavailable else raw_message
            )
            staged_media_counts = summarize_media_kinds(item.kind for item in media)
            context = (
                dict(exc.context)
                if isinstance(exc, TikTokUpstreamError)
                else {}
            )
            submission_diagnostics = {
                "mode": mode,
                "model": record.model,
                "duration": record.seconds,
                "requested_media_counts": requested_media_counts,
                "staged_media_counts": staged_media_counts,
                "media_sources": media_sources,
                "empty_media": requested_media_counts["total"] == 0,
                "execution_path": (
                    "submission_validation"
                    if raw_code in {"visual_reference_required", "too_many_references"}
                    else f"submission_{mode}"
                ),
            }
            try:
                failed = self.store.fail_submission(
                    record.id,
                    error_code=code,
                    error_message=message,
                )
            except KeyError:
                return
            self._cleanup_payload(record.submission_payload)
            self.audit(
                "error",
                "video",
                "视频任务提交失败",
                account_id=context.get("account_id") or failed.account_id,
                task_id=failed.id,
                details={
                    "error_code": raw_code,
                    "error_message": raw_message,
                    **(
                        {"public_error_code": code}
                        if code != raw_code
                        else {}
                    ),
                    **submission_diagnostics,
                    **context,
                },
            )
        finally:
            self.uploads.cleanup(media)

    def _cleanup_payload(self, payload: dict[str, Any] | None) -> None:
        media = [
            StagedMedia(kind=item["kind"], path=item["value"])
            for item in (payload or {}).get("media", [])
            if item.get("source") == "path"
        ]
        self.uploads.cleanup(media)
