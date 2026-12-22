from __future__ import annotations

import asyncio
import logging
from contextlib import suppress

from postgres_queue.config import Settings
from postgres_queue.db import Database

logger = logging.getLogger(__name__)

MAINTENANCE_LOCK_SQL = (
    "SELECT pg_try_advisory_xact_lock(hashtextextended('postgres_queue:maintenance', 0))"
)


class Maintenance:
    """Bounded background cleanup of expired, purged, and deleted messages."""

    def __init__(self, database: Database, settings: Settings) -> None:
        self._db = database
        self._settings = settings
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="postgres-queue-maintenance")

    async def stop(self) -> None:
        task = self._task
        self._task = None
        if task is None:
            return
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    async def _run(self) -> None:
        while True:
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("maintenance pass failed")
            await asyncio.sleep(self._settings.maintenance_interval_seconds)

    async def run_once(self, max_batches: int = 20) -> int:
        total_deleted = 0
        for _ in range(max_batches):
            deleted = await self._cleanup_messages_batch()
            total_deleted += deleted
            if deleted < self._settings.maintenance_batch_size:
                break
        await self._cleanup_deleted_queues()
        return total_deleted

    async def _cleanup_messages_batch(self) -> int:
        batch_size = self._settings.maintenance_batch_size
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(MAINTENANCE_LOCK_SQL)
                row = await cursor.fetchone()
                if row is None or not row["pg_try_advisory_xact_lock"]:
                    return 0
                cursor = await connection.execute(
                    """
                    WITH doomed AS (
                        SELECT m.id
                        FROM messages m
                        JOIN queues q ON q.id = m.queue_id
                        WHERE m.expires_at <= clock_timestamp()
                           OR q.state = 'deleted'
                           OR m.generation <> q.generation
                        ORDER BY m.expires_at
                        LIMIT %s
                        FOR UPDATE OF m SKIP LOCKED
                    )
                    DELETE FROM messages m
                    USING doomed
                    WHERE m.id = doomed.id
                    """,
                    (batch_size,),
                )
                return cursor.rowcount if cursor.rowcount is not None else 0

    async def _cleanup_deleted_queues(self) -> None:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(MAINTENANCE_LOCK_SQL)
                row = await cursor.fetchone()
                if row is None or not row["pg_try_advisory_xact_lock"]:
                    return
                await connection.execute(
                    """
                    UPDATE queues AS source
                    SET redrive_target_queue_id = NULL,
                        redrive_target_arn = NULL,
                        max_receive_count = NULL
                    WHERE source.state = 'deleted'
                      AND source.redrive_target_queue_id IN (
                          SELECT id FROM queues WHERE state = 'deleted'
                      )
                    """
                )
                await connection.execute(
                    """
                    DELETE FROM queues q
                    WHERE q.state = 'deleted'
                      AND NOT EXISTS (
                          SELECT 1 FROM messages m WHERE m.queue_id = q.id
                      )
                    """
                )
