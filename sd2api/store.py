from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


TASK_EXPIRED_CODE = "task_expired"


@dataclass(slots=True)
class TaskRecord:
    id: str
    api: str
    model: str
    prompt: str
    seconds: int
    size: str
    ratio: str
    resolution: str
    status: str
    progress: int
    created_at: int
    updated_at: int
    api_key_mask: str | None = None
    account_id: str | None = None
    advertiser_id: str | None = None
    completed_at: int | None = None
    video_id: str | None = None
    video_url: str | None = None
    poster_url: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    raw: dict[str, Any] | None = None
    upstream_task_id: str | None = None
    draft_id: str | None = None
    submission_status: str | None = None
    submission_payload: dict[str, Any] | None = None
    idempotency_key_hash: str | None = None


@dataclass(slots=True)
class EventRecord:
    id: int
    created_at: int
    level: str
    category: str
    message: str
    account_id: str | None = None
    task_id: str | None = None
    details: dict[str, Any] | None = None


@dataclass(slots=True)
class ExpiredTask:
    id: str
    account_id: str | None
    submission_payload: dict[str, Any] | None


class TaskStore:
    def __init__(self, path: str) -> None:
        self.path = str(Path(path))
        self._lock = threading.RLock()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            with connection as managed:
                yield managed
        finally:
            connection.close()

    def _initialize(self) -> None:
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    api TEXT NOT NULL,
                    model TEXT NOT NULL,
                    prompt TEXT NOT NULL,
                    seconds INTEGER NOT NULL,
                    size TEXT NOT NULL,
                    ratio TEXT NOT NULL,
                    resolution TEXT NOT NULL,
                    status TEXT NOT NULL,
                    progress INTEGER NOT NULL,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    api_key_mask TEXT,
                    account_id TEXT,
                    advertiser_id TEXT,
                    completed_at INTEGER,
                    video_id TEXT,
                    video_url TEXT,
                    poster_url TEXT,
                    error_code TEXT,
                    error_message TEXT,
                    raw TEXT,
                    upstream_task_id TEXT,
                    draft_id TEXT,
                    submission_status TEXT,
                    submission_payload TEXT,
                    idempotency_key_hash TEXT
                )
                """
            )
            columns = {
                row[1] for row in connection.execute("PRAGMA table_info(tasks)").fetchall()
            }
            if "account_id" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN account_id TEXT")
            if "advertiser_id" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN advertiser_id TEXT")
            if "api_key_mask" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN api_key_mask TEXT")
            if "upstream_task_id" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN upstream_task_id TEXT")
            if "draft_id" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN draft_id TEXT")
            if "submission_status" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN submission_status TEXT")
            if "submission_payload" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN submission_payload TEXT")
            if "idempotency_key_hash" not in columns:
                connection.execute("ALTER TABLE tasks ADD COLUMN idempotency_key_hash TEXT")
            connection.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS tasks_upstream_task_id_idx "
                "ON tasks(upstream_task_id) WHERE upstream_task_id IS NOT NULL"
            )
            connection.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS tasks_idempotency_key_hash_idx "
                "ON tasks(idempotency_key_hash) WHERE idempotency_key_hash IS NOT NULL"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS tasks_account_advertiser_created_idx "
                "ON tasks(account_id, advertiser_id, created_at, id)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS tasks_status_created_idx "
                "ON tasks(status, created_at, id)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS tasks_created_idx "
                "ON tasks(created_at, id)"
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS api_keys (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    key_hash TEXT NOT NULL UNIQUE,
                    key_mask TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    last_error TEXT,
                    username TEXT,
                    password_ciphertext TEXT,
                    email_address TEXT,
                    auto_login INTEGER NOT NULL DEFAULT 1,
                    login_state TEXT NOT NULL DEFAULT 'not_configured',
                    last_login_at INTEGER,
                    last_login_attempt INTEGER,
                    session_ciphertext TEXT,
                    session_updated_at INTEGER,
                    keepalive_state TEXT NOT NULL DEFAULT 'idle',
                    keepalive_started_at INTEGER,
                    keepalive_finished_at INTEGER,
                    keepalive_next_at INTEGER,
                    keepalive_error TEXT
                )
                """
            )
            account_columns = {
                row[1] for row in connection.execute("PRAGMA table_info(accounts)").fetchall()
            }
            migrations = {
                "username": "TEXT",
                "password_ciphertext": "TEXT",
                "email_address": "TEXT",
                "auto_login": "INTEGER NOT NULL DEFAULT 1",
                "login_state": "TEXT NOT NULL DEFAULT 'not_configured'",
                "last_login_at": "INTEGER",
                "last_login_attempt": "INTEGER",
                "session_ciphertext": "TEXT",
                "session_updated_at": "INTEGER",
                "keepalive_state": "TEXT NOT NULL DEFAULT 'idle'",
                "keepalive_started_at": "INTEGER",
                "keepalive_finished_at": "INTEGER",
                "keepalive_next_at": "INTEGER",
                "keepalive_error": "TEXT",
            }
            for name, declaration in migrations.items():
                if name not in account_columns:
                    connection.execute(
                        f"ALTER TABLE accounts ADD COLUMN {name} {declaration}"
                    )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS subaccounts (
                    account_id TEXT NOT NULL,
                    advertiser_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    account_type TEXT NOT NULL DEFAULT 'unknown',
                    enabled INTEGER NOT NULL DEFAULT 0,
                    seedance_access INTEGER,
                    credits INTEGER,
                    credit_frozen INTEGER NOT NULL DEFAULT 0,
                    credit_frozen_reason TEXT,
                    account_blocked INTEGER NOT NULL DEFAULT 0,
                    account_blocked_reason TEXT,
                    active INTEGER NOT NULL DEFAULT 0,
                    last_checked_at INTEGER,
                    last_error TEXT,
                    quota_blocked_until INTEGER,
                    quota_reason TEXT,
                    quota_updated_at INTEGER,
                    rate_limited_until INTEGER,
                    rate_limit_reason TEXT,
                    rate_limit_updated_at INTEGER,
                    PRIMARY KEY (account_id, advertiser_id)
                )
                """
            )
            subaccount_columns = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(subaccounts)"
                ).fetchall()
            }
            subaccount_migrations = {
                "credit_frozen": "INTEGER NOT NULL DEFAULT 0",
                "credit_frozen_reason": "TEXT",
                "account_blocked": "INTEGER NOT NULL DEFAULT 0",
                "account_blocked_reason": "TEXT",
                "quota_blocked_until": "INTEGER",
                "quota_reason": "TEXT",
                "quota_updated_at": "INTEGER",
                "rate_limited_until": "INTEGER",
                "rate_limit_reason": "TEXT",
                "rate_limit_updated_at": "INTEGER",
            }
            for name, declaration in subaccount_migrations.items():
                if name not in subaccount_columns:
                    connection.execute(
                        f"ALTER TABLE subaccounts ADD COLUMN {name} {declaration}"
                    )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS subaccount_model_limits (
                    account_id TEXT NOT NULL,
                    advertiser_id TEXT NOT NULL,
                    model TEXT NOT NULL,
                    quota_blocked_until INTEGER,
                    quota_reason TEXT,
                    quota_updated_at INTEGER,
                    rate_limited_until INTEGER,
                    rate_limit_reason TEXT,
                    rate_limit_updated_at INTEGER,
                    PRIMARY KEY (account_id, advertiser_id, model)
                )
                """
            )
            connection.execute(
                """
                UPDATE subaccounts
                SET last_error = CASE
                        WHEN last_error = quota_reason THEN NULL
                        ELSE last_error
                    END,
                    quota_blocked_until = NULL,
                    quota_reason = NULL,
                    quota_updated_at = NULL
                WHERE quota_blocked_until IS NOT NULL
                   OR quota_reason IS NOT NULL
                   OR quota_updated_at IS NOT NULL
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at INTEGER NOT NULL,
                    level TEXT NOT NULL,
                    category TEXT NOT NULL,
                    message TEXT NOT NULL,
                    account_id TEXT,
                    task_id TEXT,
                    details TEXT
                )
                """
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS events_created_at_idx "
                "ON events(created_at DESC, id DESC)"
            )

    @staticmethod
    def _decode(row: sqlite3.Row) -> TaskRecord:
        values = dict(row)
        values["raw"] = json.loads(values["raw"]) if values.get("raw") else None
        values["submission_payload"] = (
            json.loads(values["submission_payload"])
            if values.get("submission_payload")
            else None
        )
        return TaskRecord(**values)

    @staticmethod
    def _decode_event(row: sqlite3.Row) -> EventRecord:
        values = dict(row)
        values["details"] = json.loads(values["details"]) if values.get("details") else None
        return EventRecord(**values)

    def create(
        self,
        *,
        task_id: str,
        api: str,
        model: str,
        prompt: str,
        seconds: int,
        size: str = "720x1280",
        ratio: str = "adaptive",
        resolution: str = "720p",
        api_key_mask: str | None = None,
        account_id: str | None = None,
        advertiser_id: str | None = None,
        draft_id: str | None = None,
    ) -> TaskRecord:
        now = int(time.time())
        record = TaskRecord(
            id=task_id,
            api=api,
            model=model,
            prompt=prompt,
            seconds=seconds,
            size=size,
            ratio=ratio,
            resolution=resolution,
            status="queued",
            progress=0,
            created_at=now,
            updated_at=now,
            api_key_mask=api_key_mask,
            account_id=account_id,
            advertiser_id=advertiser_id,
            draft_id=draft_id,
        )
        values = asdict(record)
        values["raw"] = None
        with self._lock, self._connection() as connection:
            connection.execute(
                """
                INSERT INTO tasks (
                    id, api, model, prompt, seconds, size, ratio, resolution,
                    status, progress, created_at, updated_at, api_key_mask, account_id, advertiser_id, completed_at,
                    video_id, video_url, poster_url, error_code, error_message, raw,
                    upstream_task_id, draft_id, submission_status, submission_payload
                ) VALUES (
                    :id, :api, :model, :prompt, :seconds, :size, :ratio, :resolution,
                    :status, :progress, :created_at, :updated_at, :api_key_mask, :account_id, :advertiser_id, :completed_at,
                    :video_id, :video_url, :poster_url, :error_code, :error_message, :raw,
                    :upstream_task_id, :draft_id, :submission_status, :submission_payload
                )
                """,
                values,
            )
        return record

    def create_submission(
        self,
        *,
        task_id: str,
        model: str,
        prompt: str,
        seconds: int,
        size: str,
        api_key_mask: str | None,
        idempotency_key_hash: str | None,
        payload: dict[str, Any],
    ) -> TaskRecord:
        now = int(time.time())
        record = TaskRecord(
            id=task_id,
            api="openai",
            model=model,
            prompt=prompt,
            seconds=seconds,
            size=size,
            ratio="adaptive",
            resolution="720p",
            status="queued",
            progress=0,
            created_at=now,
            updated_at=now,
            api_key_mask=api_key_mask,
            idempotency_key_hash=idempotency_key_hash,
            submission_status="queued",
            submission_payload=payload,
        )
        values = asdict(record)
        values["raw"] = None
        values["submission_payload"] = json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        )
        with self._lock, self._connection() as connection:
            connection.execute(
                """
                INSERT INTO tasks (
                    id, api, model, prompt, seconds, size, ratio, resolution,
                    status, progress, created_at, updated_at, api_key_mask,
                    account_id, advertiser_id, completed_at, video_id, video_url,
                    poster_url, error_code, error_message, raw, upstream_task_id,
                    submission_status, submission_payload, idempotency_key_hash
                ) VALUES (
                    :id, :api, :model, :prompt, :seconds, :size, :ratio, :resolution,
                    :status, :progress, :created_at, :updated_at, :api_key_mask,
                    :account_id, :advertiser_id, :completed_at, :video_id, :video_url,
                    :poster_url, :error_code, :error_message, :raw, :upstream_task_id,
                    :submission_status, :submission_payload, :idempotency_key_hash
                )
                """,
                values,
            )
        return record

    def claim_submission(self, task_id: str) -> TaskRecord | None:
        now = int(time.time())
        with self._lock, self._connection() as connection:
            result = connection.execute(
                """
                UPDATE tasks
                SET submission_status = 'submitting', updated_at = ?
                WHERE id = ? AND status = 'queued' AND submission_status = 'queued'
                """,
                (now, task_id),
            )
            if result.rowcount == 0:
                return None
            row = connection.execute(
                "SELECT * FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
        return self._decode(row) if row else None

    def queued_submission_ids(self) -> list[str]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                """
                SELECT id FROM tasks
                WHERE status = 'queued' AND submission_status = 'queued'
                ORDER BY created_at, id
                """
            ).fetchall()
        return [str(row["id"]) for row in rows]

    def interrupted_submissions(self) -> list[TaskRecord]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                "SELECT * FROM tasks WHERE submission_status = 'submitting'"
            ).fetchall()
        return [self._decode(row) for row in rows]

    def complete_submission(
        self,
        task_id: str,
        *,
        upstream_task_id: str,
        account_id: str | None,
        advertiser_id: str | None,
        draft_id: str | None = None,
    ) -> TaskRecord:
        now = int(time.time())
        with self._lock, self._connection() as connection:
            connection.execute(
                """
                UPDATE tasks
                SET upstream_task_id = ?, submission_status = 'submitted',
                    account_id = ?, advertiser_id = ?, draft_id = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (upstream_task_id, account_id, advertiser_id, draft_id, now, task_id),
            )
        record = self.get(task_id)
        if record is None:
            raise KeyError(task_id)
        return record

    def retry_submitted_task(
        self,
        task_id: str,
        *,
        expected_upstream_task_id: str,
        payload: dict[str, Any],
    ) -> TaskRecord | None:
        now = int(time.time())
        encoded_payload = json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        )
        with self._lock, self._connection() as connection:
            result = connection.execute(
                """
                UPDATE tasks
                SET status = 'queued', progress = 0, completed_at = NULL,
                    video_id = NULL, video_url = NULL, poster_url = NULL,
                    error_code = NULL, error_message = NULL, raw = NULL,
                    upstream_task_id = NULL, draft_id = NULL, submission_status = 'queued',
                    submission_payload = ?, account_id = NULL,
                    advertiser_id = NULL, updated_at = ?
                WHERE id = ? AND upstream_task_id = ?
                    AND submission_status = 'submitted'
                    AND status IN ('queued', 'running')
                    AND error_code IS NOT ?
                """,
                (
                    encoded_payload,
                    now,
                    task_id,
                    expected_upstream_task_id,
                    TASK_EXPIRED_CODE,
                ),
            )
            if result.rowcount == 0:
                return None
            row = connection.execute(
                "SELECT * FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
        return self._decode(row) if row else None

    def fail_submission(
        self, task_id: str, *, error_code: str, error_message: str
    ) -> TaskRecord:
        now = int(time.time())
        with self._lock, self._connection() as connection:
            connection.execute(
                """
                UPDATE tasks
                SET status = 'failed', submission_status = 'failed',
                    submission_payload = NULL, error_code = ?, error_message = ?,
                    completed_at = ?, updated_at = ?
                WHERE id = ?
                """,
                (error_code, error_message, now, now, task_id),
            )
        record = self.get(task_id)
        if record is None:
            raise KeyError(task_id)
        return record

    def get(self, task_id: str) -> TaskRecord | None:
        with self._lock, self._connection() as connection:
            row = connection.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return self._decode(row) if row else None

    def get_by_upstream_task_id(self, task_id: str) -> TaskRecord | None:
        with self._lock, self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM tasks WHERE upstream_task_id = ?", (task_id,)
            ).fetchone()
        return self._decode(row) if row else None

    def get_by_idempotency_key_hash(self, key_hash: str) -> TaskRecord | None:
        with self._lock, self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM tasks WHERE idempotency_key_hash = ?", (key_hash,)
            ).fetchone()
        return self._decode(row) if row else None

    def update(
        self,
        task_id: str,
        *,
        expected_upstream_task_id: str | None = None,
        require_active: bool = False,
        **changes: Any,
    ) -> TaskRecord:
        record = self.try_update(
            task_id,
            expected_upstream_task_id=expected_upstream_task_id,
            require_active=require_active,
            **changes,
        ) or self.get(task_id)
        if record is None:
            raise KeyError(task_id)
        return record

    def try_update(
        self,
        task_id: str,
        *,
        expected_upstream_task_id: str | None = None,
        expected_status: str | None = None,
        require_active: bool = False,
        **changes: Any,
    ) -> TaskRecord | None:
        """Return the row written by this update, or None if the predicate failed."""
        allowed = {
            "status",
            "progress",
            "updated_at",
            "completed_at",
            "video_id",
            "video_url",
            "poster_url",
            "error_code",
            "error_message",
            "raw",
            "account_id",
            "advertiser_id",
            "upstream_task_id",
            "draft_id",
            "submission_status",
            "submission_payload",
        }
        invalid = set(changes) - allowed
        if invalid:
            raise ValueError(f"Unsupported task fields: {sorted(invalid)}")
        changes["updated_at"] = int(time.time())
        if changes.get("status") in {"succeeded", "failed"}:
            changes.setdefault("completed_at", changes["updated_at"])
        encoded = dict(changes)
        if "raw" in encoded:
            encoded["raw"] = json.dumps(encoded["raw"], ensure_ascii=False)
        if "submission_payload" in encoded:
            encoded["submission_payload"] = (
                json.dumps(
                    encoded["submission_payload"],
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                if encoded["submission_payload"] is not None
                else None
            )
        assignments = ", ".join(f"{name} = :{name}" for name in encoded)
        encoded["id"] = task_id
        encoded["expired_code"] = TASK_EXPIRED_CODE
        predicate = "id = :id AND error_code IS NOT :expired_code"
        if expected_status is not None:
            predicate += " AND status = :expected_status"
            encoded["expected_status"] = expected_status
        # A refresh also checks the attempt for legacy tasks with a NULL upstream ID.
        if expected_upstream_task_id is not None or expected_status is not None:
            predicate += " AND upstream_task_id IS :expected_upstream_task_id"
            encoded["expected_upstream_task_id"] = expected_upstream_task_id
        if require_active:
            predicate += " AND status IN ('queued', 'running')"
        with self._lock, self._connection() as connection:
            # A task can expire or switch to another submission during a status check.
            result = connection.execute(
                f"UPDATE tasks SET {assignments} WHERE {predicate}",
                encoded,
            )
            if result.rowcount == 0:
                return None
            row = connection.execute(
                "SELECT * FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
        return self._decode(row) if row else None

    def list(
        self,
        *,
        limit: int = 20,
        offset: int = 0,
        after: str | None = None,
        order: str = "desc",
        account_id: str | None = None,
        status: str | tuple[str, ...] | None = None,
        search: str | None = None,
        include_large_fields: bool = True,
    ) -> list[TaskRecord]:
        direction = "ASC" if order == "asc" else "DESC"
        params: list[Any] = []
        conditions: list[str] = []
        if after:
            cursor = self.get(after)
            if cursor:
                operator = ">" if direction == "ASC" else "<"
                conditions.append(f"created_at {operator} ?")
                params.append(cursor.created_at)
        if account_id:
            conditions.append("account_id = ?")
            params.append(account_id)
        if isinstance(status, tuple):
            if status:
                placeholders = ", ".join("?" for _ in status)
                conditions.append(f"status IN ({placeholders})")
                params.extend(status)
        elif status:
            conditions.append("status = ?")
            params.append(status)
        if search:
            conditions.append(
                "(id LIKE ? OR prompt LIKE ? OR model LIKE ? OR api_key_mask LIKE ? "
                "OR account_id LIKE ? OR advertiser_id LIKE ?)"
            )
            pattern = f"%{search}%"
            params.extend([pattern] * 6)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        columns = "*"
        if not include_large_fields:
            columns = (
                "id, api, model, prompt, seconds, size, ratio, resolution, status, "
                "progress, created_at, updated_at, api_key_mask, account_id, "
                "advertiser_id, completed_at, video_id, video_url, poster_url, "
                "error_code, error_message, NULL AS raw, upstream_task_id, draft_id, "
                "submission_status, NULL AS submission_payload, idempotency_key_hash"
            )
        params.extend([limit, offset])
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                f"SELECT {columns} FROM tasks {where} "
                f"ORDER BY created_at {direction}, id {direction} LIMIT ? OFFSET ?",
                params,
            ).fetchall()
        return [self._decode(row) for row in rows]

    def account_names(self, account_ids: set[str]) -> dict[str, str]:
        if not account_ids:
            return {}
        result: dict[str, str] = {}
        values = sorted(account_ids)
        with self._lock, self._connection() as connection:
            for start in range(0, len(values), 900):
                chunk = values[start : start + 900]
                placeholders = ", ".join("?" for _ in chunk)
                rows = connection.execute(
                    f"SELECT id, email_address, username FROM accounts "
                    f"WHERE id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for row in rows:
                    result[str(row["id"])] = str(
                        row["email_address"] or row["username"] or ""
                    )
        return result

    def count_tasks(
        self,
        *,
        account_id: str | None = None,
        status: str | tuple[str, ...] | None = None,
        search: str | None = None,
        created_after: int | None = None,
    ) -> int:
        conditions: list[str] = []
        params: list[Any] = []
        if account_id:
            conditions.append("account_id = ?")
            params.append(account_id)
        if isinstance(status, tuple):
            if status:
                placeholders = ", ".join("?" for _ in status)
                conditions.append(f"status IN ({placeholders})")
                params.extend(status)
        elif status:
            conditions.append("status = ?")
            params.append(status)
        if search:
            conditions.append(
                "(id LIKE ? OR prompt LIKE ? OR model LIKE ? OR api_key_mask LIKE ? "
                "OR account_id LIKE ? OR advertiser_id LIKE ?)"
            )
            pattern = f"%{search}%"
            params.extend([pattern] * 6)
        if created_after is not None:
            conditions.append("created_at >= ?")
            params.append(created_after)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        with self._lock, self._connection() as connection:
            row = connection.execute(
                f"SELECT COUNT(*) AS count FROM tasks {where}", params
            ).fetchone()
        return int(row["count"] if row else 0)

    def add_event(
        self,
        *,
        level: str,
        category: str,
        message: str,
        account_id: str | None = None,
        task_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> EventRecord:
        created_at = int(time.time())
        encoded_details = (
            json.dumps(details, ensure_ascii=False, separators=(",", ":"))
            if details
            else None
        )
        with self._lock, self._connection() as connection:
            cursor = connection.execute(
                """
                INSERT INTO events (
                    created_at, level, category, message, account_id, task_id, details
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    created_at,
                    level,
                    category,
                    message,
                    account_id,
                    task_id,
                    encoded_details,
                ),
            )
            event_id = int(cursor.lastrowid)
            row = connection.execute(
                "SELECT * FROM events WHERE id = ?", (event_id,)
            ).fetchone()
        if row is None:
            raise RuntimeError("Could not read the event after insertion")
        return self._decode_event(row)

    def task_counts(
        self,
        *,
        created_since: int | None = None,
        week_since: int | None = None,
    ) -> dict[str, int]:
        counts = {"total": 0, "queued": 0, "running": 0, "succeeded": 0, "failed": 0}
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                "SELECT status, COUNT(*) AS count FROM tasks GROUP BY status"
            ).fetchall()
            recent_row = (
                connection.execute(
                    "SELECT COUNT(*) AS count FROM tasks WHERE created_at >= ?",
                    (created_since,),
                ).fetchone()
                if created_since is not None
                else None
            )
            week_row = (
                connection.execute(
                    "SELECT COUNT(*) AS count FROM tasks WHERE created_at >= ?",
                    (week_since,),
                ).fetchone()
                if week_since is not None
                else None
            )
            week_succeeded_row = (
                connection.execute(
                    "SELECT COUNT(*) AS count FROM tasks "
                    "WHERE created_at >= ? AND status = 'succeeded'",
                    (week_since,),
                ).fetchone()
                if week_since is not None
                else None
            )
        for row in rows:
            status = str(row["status"])
            value = int(row["count"])
            counts[status] = value
            counts["total"] += value
        if recent_row is not None:
            counts["today"] = int(recent_row["count"])
        if week_row is not None:
            counts["week"] = int(week_row["count"])
        if week_succeeded_row is not None:
            counts["week_succeeded"] = int(week_succeeded_row["count"])
        return counts

    def duration_analytics_rows(
        self,
        *,
        since: int,
        until: int,
    ) -> list[dict[str, Any]]:
        """Return the small task projection needed by the admin duration dashboard."""
        conditions = ["created_at >= ?", "created_at < ?"]
        params: list[Any] = [since, until]
        where = " AND ".join(conditions)
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT status, model, account_id, created_at, completed_at
                FROM tasks
                WHERE {where}
                ORDER BY created_at ASC
                """,
                params,
            ).fetchall()
        return [dict(row) for row in rows]

    def active_task_ids(
        self,
        account_id: str,
        advertiser_id: str,
        *,
        created_after: int | None = None,
    ) -> list[str]:
        conditions = [
            "account_id = ?",
            "advertiser_id = ?",
            "status IN ('queued', 'running')",
        ]
        params: list[Any] = [account_id, advertiser_id]
        if created_after is not None:
            conditions.append("created_at >= ?")
            params.append(created_after)
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                "SELECT id FROM tasks WHERE "
                + " AND ".join(conditions)
                + " ORDER BY created_at, id",
                params,
            ).fetchall()
        return [str(row["id"]) for row in rows]

    def active_browser_task_ids(self, account_id: str) -> list[str]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                """
                SELECT id FROM tasks
                WHERE account_id = ?
                    AND status IN ('queued', 'running')
                    AND upstream_task_id LIKE 'browser_%'
                ORDER BY created_at ASC, id ASC
                """,
                (account_id,),
            ).fetchall()
        return [str(row["id"]) for row in rows]

    def reconcilable_tasks(
        self,
        *,
        created_after: int,
        updated_before: int,
        limit: int,
    ) -> list[TaskRecord]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM tasks
                WHERE status IN ('queued', 'running')
                  AND (
                    (submission_status = 'submitted' AND upstream_task_id IS NOT NULL)
                    OR (
                        submission_status IS NULL AND api = 'seedance'
                        AND account_id IS NOT NULL AND advertiser_id IS NOT NULL
                        AND id NOT GLOB 'browser_*'
                    )
                  )
                  AND created_at >= ? AND updated_at <= ?
                ORDER BY updated_at, created_at, id
                LIMIT ?
                """,
                (created_after, updated_before, limit),
            ).fetchall()
        return [self._decode(row) for row in rows]

    def expire_active_tasks(
        self,
        *,
        created_before: int,
        error_code: str,
        error_message: str,
    ) -> list[ExpiredTask]:
        now = int(time.time())
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                """
                SELECT id, account_id, submission_payload FROM tasks
                WHERE status IN ('queued', 'running') AND created_at < ?
                ORDER BY created_at, id
                """,
                (created_before,),
            ).fetchall()
            if rows:
                connection.execute(
                    """
                    UPDATE tasks
                    SET status = 'failed', progress = 100,
                        submission_status = CASE
                            WHEN submission_status IS NULL
                              OR submission_status IN ('queued', 'submitting')
                            THEN 'failed'
                            ELSE submission_status
                        END,
                        submission_payload = NULL,
                        error_code = ?, error_message = ?,
                        completed_at = ?, updated_at = ?
                    WHERE status IN ('queued', 'running') AND created_at < ?
                    """,
                    (error_code, error_message, now, now, created_before),
                )
        return [
            ExpiredTask(
                id=str(row["id"]),
                account_id=row["account_id"],
                submission_payload=(
                    json.loads(row["submission_payload"])
                    if row["submission_payload"]
                    else None
                ),
            )
            for row in rows
        ]

    def fail_active_tasks_for_account(
        self,
        account_id: str,
        *,
        error_code: str,
        error_message: str,
        cleanup_payload: Callable[[dict[str, Any]], None] | None = None,
    ) -> int:
        now = int(time.time())
        active = "account_id = ? AND status IN ('queued', 'running')"
        with self._lock, self._connection() as connection:
            # Keep the cleanup set identical to the rows failed, even across processes.
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                f"SELECT submission_payload FROM tasks WHERE {active} "
                "AND submission_payload IS NOT NULL",
                (account_id,),
            ).fetchall()
            cursor = connection.execute(
                f"""
                UPDATE tasks
                SET status = 'failed', updated_at = ?, completed_at = ?,
                    error_code = ?, error_message = ?, submission_payload = NULL
                WHERE {active}
                """,
                (now, now, error_code, error_message, account_id),
            )
        if cleanup_payload is not None:
            for row in rows:
                cleanup_payload(json.loads(row["submission_payload"]))
        return cursor.rowcount

    def task_count_since(
        self, account_id: str, advertiser_id: str, since: int
    ) -> int:
        with self._lock, self._connection() as connection:
            row = connection.execute(
                """
                SELECT COUNT(*) AS count FROM tasks
                WHERE account_id = ? AND advertiser_id = ? AND created_at >= ?
                """,
                (account_id, advertiser_id, since),
            ).fetchone()
        return int(row["count"] if row else 0)

    def list_events(
        self,
        *,
        limit: int = 200,
        offset: int = 0,
        level: str | None = None,
        category: str | None = None,
        search: str | None = None,
    ) -> list[EventRecord]:
        conditions: list[str] = []
        params: list[Any] = []
        if level:
            conditions.append("level = ?")
            params.append(level)
        if category:
            conditions.append("category = ?")
            params.append(category)
        if search:
            conditions.append(
                "(message LIKE ? OR account_id LIKE ? OR task_id LIKE ? OR details LIKE ?)"
            )
            pattern = f"%{search}%"
            params.extend([pattern] * 4)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        params.extend([limit, offset])
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                f"SELECT * FROM events {where} ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
        return [self._decode_event(row) for row in rows]

    def count_events(
        self,
        *,
        level: str | None = None,
        category: str | None = None,
        search: str | None = None,
    ) -> int:
        conditions: list[str] = []
        params: list[Any] = []
        if level:
            conditions.append("level = ?")
            params.append(level)
        if category:
            conditions.append("category = ?")
            params.append(category)
        if search:
            conditions.append(
                "(message LIKE ? OR account_id LIKE ? OR task_id LIKE ? OR details LIKE ?)"
            )
            pattern = f"%{search}%"
            params.extend([pattern] * 4)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        with self._lock, self._connection() as connection:
            row = connection.execute(
                f"SELECT COUNT(*) AS count FROM events {where}", params
            ).fetchone()
        return int(row["count"] if row else 0)

    def delete(self, task_id: str) -> bool:
        with self._lock, self._connection() as connection:
            result = connection.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        return result.rowcount > 0

    @staticmethod
    def api_key_hash(api_key: str) -> str:
        return hashlib.sha256(api_key.encode("utf-8")).hexdigest()

    def create_api_key(
        self, *, key_id: str, name: str, api_key: str, key_mask: str
    ) -> dict[str, Any]:
        created_at = int(time.time())
        with self._lock, self._connection() as connection:
            connection.execute(
                "INSERT INTO api_keys (id, name, key_hash, key_mask, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (key_id, name, self.api_key_hash(api_key), key_mask, created_at),
            )
        return {
            "id": key_id,
            "name": name,
            "masked_key": key_mask,
            "created_at": created_at,
            "managed": True,
        }

    def list_api_keys(self) -> list[dict[str, Any]]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                "SELECT id, name, key_mask, created_at FROM api_keys "
                "ORDER BY created_at ASC, id ASC"
            ).fetchall()
        return [
            {
                "id": row["id"],
                "name": row["name"],
                "masked_key": row["key_mask"],
                "created_at": row["created_at"],
                "managed": True,
            }
            for row in rows
        ]

    def api_key_mask_for(self, api_key: str) -> str | None:
        with self._lock, self._connection() as connection:
            row = connection.execute(
                "SELECT key_mask FROM api_keys WHERE key_hash = ?",
                (self.api_key_hash(api_key),),
            ).fetchone()
        return str(row["key_mask"]) if row else None

    def delete_api_key(self, key_id: str) -> bool:
        with self._lock, self._connection() as connection:
            result = connection.execute("DELETE FROM api_keys WHERE id = ?", (key_id,))
        return result.rowcount > 0

    def create_account(
        self,
        *,
        account_id: str,
        name: str,
        username: str | None = None,
        password_ciphertext: str | None = None,
        email_address: str | None = None,
        auto_login: bool = True,
    ) -> dict[str, Any]:
        now = int(time.time())
        login_state = "pending" if username and password_ciphertext else "not_configured"
        with self._lock, self._connection() as connection:
            connection.execute(
                """
                INSERT INTO accounts (
                    id, name, enabled, created_at, updated_at, username,
                    password_ciphertext, email_address, auto_login, login_state
                ) VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    account_id,
                    name,
                    now,
                    now,
                    username,
                    password_ciphertext,
                    email_address,
                    int(auto_login),
                    login_state,
                ),
            )
        account = self.get_account(account_id)
        if account is None:
            raise RuntimeError("Failed to create account")
        return account

    @staticmethod
    def _decode_account(row: sqlite3.Row, *, include_secret: bool = False) -> dict[str, Any]:
        result = dict(row)
        result["enabled"] = bool(result["enabled"])
        result["auto_login"] = bool(result.get("auto_login", 1))
        result["credentials_configured"] = bool(
            result.get("username") and result.get("password_ciphertext")
        )
        result["session_available"] = bool(result.get("session_ciphertext"))
        if not include_secret:
            result.pop("password_ciphertext", None)
            result.pop("session_ciphertext", None)
        return result

    def get_account(
        self, account_id: str, *, include_secret: bool = False
    ) -> dict[str, Any] | None:
        with self._lock, self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM accounts WHERE id = ?", (account_id,)
            ).fetchone()
        if row is None:
            return None
        return self._decode_account(row, include_secret=include_secret)

    def list_accounts(self) -> list[dict[str, Any]]:
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                "SELECT * FROM accounts ORDER BY created_at ASC, id ASC"
            ).fetchall()
        return [self._decode_account(row) for row in rows]

    def update_account(self, account_id: str, **changes: Any) -> dict[str, Any]:
        allowed = {
            "name",
            "enabled",
            "last_error",
            "username",
            "password_ciphertext",
            "email_address",
            "auto_login",
            "login_state",
            "last_login_at",
            "last_login_attempt",
            "session_ciphertext",
            "session_updated_at",
            "keepalive_state",
            "keepalive_started_at",
            "keepalive_finished_at",
            "keepalive_next_at",
            "keepalive_error",
        }
        invalid = set(changes) - allowed
        if invalid:
            raise ValueError(f"Unsupported account fields: {sorted(invalid)}")
        if "enabled" in changes:
            changes["enabled"] = int(bool(changes["enabled"]))
        if "auto_login" in changes:
            changes["auto_login"] = int(bool(changes["auto_login"]))
        changes["updated_at"] = int(time.time())
        encoded = dict(changes)
        encoded["id"] = account_id
        assignments = ", ".join(f"{name} = :{name}" for name in changes)
        with self._lock, self._connection() as connection:
            result = connection.execute(
                f"UPDATE accounts SET {assignments} WHERE id = :id", encoded
            )
        if result.rowcount == 0:
            raise KeyError(account_id)
        account = self.get_account(account_id)
        if account is None:
            raise KeyError(account_id)
        return account

    def account_credentials(self, account_id: str) -> dict[str, str] | None:
        account = self.get_account(account_id, include_secret=True)
        if not account or not account.get("username") or not account.get("password_ciphertext"):
            return None
        return {
            "username": str(account["username"]),
            "password_ciphertext": str(account["password_ciphertext"]),
            "email_address": str(account.get("email_address") or account["username"]),
        }

    def account_session(self, account_id: str) -> str | None:
        account = self.get_account(account_id, include_secret=True)
        if not account or not account.get("session_ciphertext"):
            return None
        return str(account["session_ciphertext"])

    def delete_account(self, account_id: str) -> bool:
        with self._lock, self._connection() as connection:
            connection.execute(
                "DELETE FROM subaccount_model_limits WHERE account_id = ?",
                (account_id,),
            )
            connection.execute("DELETE FROM subaccounts WHERE account_id = ?", (account_id,))
            result = connection.execute("DELETE FROM accounts WHERE id = ?", (account_id,))
        return result.rowcount > 0

    @staticmethod
    def _decode_subaccount(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["enabled"] = bool(result["enabled"])
        result["active"] = bool(result["active"])
        if result.get("seedance_access") is not None:
            result["seedance_access"] = bool(result["seedance_access"])
        result["credit_frozen"] = bool(result.get("credit_frozen"))
        result["account_blocked"] = bool(result.get("account_blocked"))
        return result

    def list_subaccounts(self, account_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock, self._connection() as connection:
            if account_id is None:
                rows = connection.execute(
                    "SELECT * FROM subaccounts ORDER BY account_id, account_type, name, advertiser_id"
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT * FROM subaccounts
                    WHERE account_id = ?
                    ORDER BY account_type, name, advertiser_id
                    """,
                    (account_id,),
                ).fetchall()
        return [self._decode_subaccount(row) for row in rows]

    def upsert_subaccounts(
        self, account_id: str, subaccounts: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        now = int(time.time())
        with self._lock, self._connection() as connection:
            connection.execute(
                "UPDATE subaccounts SET active = 0 WHERE account_id = ?", (account_id,)
            )
            for item in subaccounts:
                seedance_access = item.get("seedance_access")
                account_blocked_specified = item.get("account_blocked") is not None
                connection.execute(
                    """
                    INSERT INTO subaccounts (
                        account_id, advertiser_id, name, account_type, enabled,
                        seedance_access, credits, credit_frozen,
                        credit_frozen_reason, account_blocked,
                        account_blocked_reason, active, last_checked_at,
                        last_error
                    ) VALUES (
                        :account_id, :advertiser_id, :name, :account_type, 0,
                        :seedance_access, :credits, :credit_frozen,
                        :credit_frozen_reason, :account_blocked,
                        :account_blocked_reason, :active, :last_checked_at,
                        :last_error
                    )
                    ON CONFLICT(account_id, advertiser_id) DO UPDATE SET
                        name = excluded.name,
                        account_type = excluded.account_type,
                        seedance_access = COALESCE(
                            excluded.seedance_access, subaccounts.seedance_access
                        ),
                        credits = CASE
                            WHEN :invalid = 1 THEN NULL
                            ELSE COALESCE(excluded.credits, subaccounts.credits)
                        END,
                        credit_frozen = excluded.credit_frozen,
                        credit_frozen_reason = excluded.credit_frozen_reason,
                        account_blocked = CASE
                            WHEN :account_blocked_specified = 1 THEN excluded.account_blocked
                            ELSE subaccounts.account_blocked
                        END,
                        account_blocked_reason = CASE
                            WHEN :account_blocked_specified = 1 THEN excluded.account_blocked_reason
                            ELSE subaccounts.account_blocked_reason
                        END,
                        active = excluded.active,
                        last_checked_at = excluded.last_checked_at,
                        last_error = CASE
                            WHEN excluded.credit_frozen = 1
                                AND subaccounts.enabled = 0
                                AND (
                                    subaccounts.last_error LIKE '%10044103%'
                                    OR lower(subaccounts.last_error) LIKE '%creditaccountfrozen%'
                                )
                            THEN subaccounts.last_error
                            ELSE excluded.last_error
                        END
                    """,
                    {
                        "account_id": account_id,
                        "advertiser_id": str(item["advertiser_id"]),
                        "name": str(item.get("name") or item["advertiser_id"]),
                        "account_type": str(item.get("account_type") or "unknown"),
                        "seedance_access": (
                            None
                            if seedance_access is None
                            else int(bool(seedance_access))
                        ),
                        "credits": item.get("credits"),
                        "invalid": int(bool(item.get("invalid"))),
                        "credit_frozen": int(bool(item.get("credit_frozen"))),
                        "credit_frozen_reason": item.get("credit_frozen_reason"),
                        "account_blocked": int(bool(item.get("account_blocked"))),
                        "account_blocked_reason": item.get("account_blocked_reason"),
                        "account_blocked_specified": int(account_blocked_specified),
                        "active": int(bool(item.get("active"))),
                        "last_checked_at": int(item.get("last_checked_at") or now),
                        "last_error": item.get("last_error"),
                    },
                )
        return self.list_subaccounts(account_id)

    def prune_missing_subaccounts(
        self, account_id: str, present_advertiser_ids: Iterable[str]
    ) -> list[dict[str, Any]]:
        """Remove missing subaccounts and their model limits after a full scan."""
        present = {str(value) for value in present_advertiser_ids if value}
        if not present:
            return []
        with self._lock, self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            removed = [
                dict(row)
                for row in connection.execute(
                    "SELECT advertiser_id, name FROM subaccounts WHERE account_id = ?",
                    (account_id,),
                )
                if row["advertiser_id"] not in present
            ]
            if not removed:
                return []
            keys = [(account_id, item["advertiser_id"]) for item in removed]
            connection.executemany(
                "DELETE FROM subaccount_model_limits "
                "WHERE account_id = ? AND advertiser_id = ?",
                keys,
            )
            connection.executemany(
                "DELETE FROM subaccounts WHERE account_id = ? AND advertiser_id = ?",
                keys,
            )
        return removed

    def set_subaccount_enabled(
        self, account_id: str, advertiser_id: str, enabled: bool
    ) -> dict[str, Any]:
        with self._lock, self._connection() as connection:
            result = connection.execute(
                """
                UPDATE subaccounts SET enabled = ?
                WHERE account_id = ? AND advertiser_id = ?
                """,
                (int(enabled), account_id, advertiser_id),
            )
        if result.rowcount == 0:
            raise KeyError((account_id, advertiser_id))
        return next(
            item
            for item in self.list_subaccounts(account_id)
            if item["advertiser_id"] == advertiser_id
        )

    def update_subaccount(
        self, account_id: str, advertiser_id: str, **changes: Any
    ) -> dict[str, Any]:
        allowed = {
            "name",
            "account_type",
            "seedance_access",
            "credits",
            "credit_frozen",
            "credit_frozen_reason",
            "account_blocked",
            "account_blocked_reason",
            "active",
            "last_checked_at",
            "last_error",
            "quota_blocked_until",
            "quota_reason",
            "quota_updated_at",
            "rate_limited_until",
            "rate_limit_reason",
            "rate_limit_updated_at",
        }
        invalid = set(changes) - allowed
        if invalid:
            raise ValueError(f"Unsupported subaccount fields: {sorted(invalid)}")
        for key in ("seedance_access", "credit_frozen", "account_blocked", "active"):
            if key in changes and changes[key] is not None:
                changes[key] = int(bool(changes[key]))
        assignments = ", ".join(f"{name} = :{name}" for name in changes)
        encoded = {**changes, "account_id": account_id, "advertiser_id": advertiser_id}
        with self._lock, self._connection() as connection:
            result = connection.execute(
                f"""
                UPDATE subaccounts SET {assignments}
                WHERE account_id = :account_id AND advertiser_id = :advertiser_id
                """,
                encoded,
            )
        if result.rowcount == 0:
            raise KeyError((account_id, advertiser_id))
        return next(
            item
            for item in self.list_subaccounts(account_id)
            if item["advertiser_id"] == advertiser_id
        )

    def list_subaccount_model_limits(
        self,
        account_id: str | None = None,
        advertiser_id: str | None = None,
    ) -> list[dict[str, Any]]:
        conditions: list[str] = []
        params: list[str] = []
        if account_id is not None:
            conditions.append("account_id = ?")
            params.append(account_id)
        if advertiser_id is not None:
            conditions.append("advertiser_id = ?")
            params.append(advertiser_id)
        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        with self._lock, self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT * FROM subaccount_model_limits
                {where}
                ORDER BY account_id, advertiser_id, model
                """,
                params,
            ).fetchall()
        return [dict(row) for row in rows]

    def update_subaccount_model_limit(
        self,
        account_id: str,
        advertiser_id: str,
        model: str,
        **changes: Any,
    ) -> dict[str, Any]:
        allowed = {
            "quota_blocked_until",
            "quota_reason",
            "quota_updated_at",
            "rate_limited_until",
            "rate_limit_reason",
            "rate_limit_updated_at",
        }
        invalid = set(changes) - allowed
        if invalid:
            raise ValueError(f"Unsupported model limit fields: {sorted(invalid)}")
        if not changes:
            raise ValueError("At least one model limit field is required")
        values = {
            "account_id": account_id,
            "advertiser_id": advertiser_id,
            "model": model,
            **changes,
        }
        columns = ", ".join(changes)
        placeholders = ", ".join(f":{name}" for name in changes)
        assignments = ", ".join(
            f"{name} = excluded.{name}" for name in changes
        )
        with self._lock, self._connection() as connection:
            connection.execute(
                f"""
                INSERT INTO subaccount_model_limits (
                    account_id, advertiser_id, model, {columns}
                ) VALUES (
                    :account_id, :advertiser_id, :model, {placeholders}
                )
                ON CONFLICT(account_id, advertiser_id, model) DO UPDATE SET
                    {assignments}
                """,
                values,
            )
            row = connection.execute(
                """
                SELECT * FROM subaccount_model_limits
                WHERE account_id = ? AND advertiser_id = ? AND model = ?
                """,
                (account_id, advertiser_id, model),
            ).fetchone()
        if row is None:
            raise RuntimeError("Could not read model limit after update")
        return dict(row)

    def clear_subaccount_model_limit(
        self, account_id: str, advertiser_id: str, model: str
    ) -> bool:
        with self._lock, self._connection() as connection:
            result = connection.execute(
                """
                DELETE FROM subaccount_model_limits
                WHERE account_id = ? AND advertiser_id = ? AND model = ?
                """,
                (account_id, advertiser_id, model),
            )
        return result.rowcount > 0
