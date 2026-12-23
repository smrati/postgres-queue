from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import cast

from postgres_queue.db import Database

ADMIN_STATEMENT_TIMEOUT_MS = 3000
ADMIN_LOCK_TIMEOUT_MS = 500

OVERVIEW_SQL = """
WITH snapshot AS (
    SELECT clock_timestamp() AS now
),
live AS (
    SELECT m.queue_id, m.generation, m.sent_at, m.visible_at, m.receipt_hash
    FROM messages m
    CROSS JOIN snapshot s
    WHERE m.expires_at > s.now
)
SELECT
    q.name,
    q.visibility_timeout,
    q.max_receive_count,
    target.name AS redrive_target,
    s.now AS generated_at,
    count(l.queue_id) FILTER (WHERE l.visible_at <= s.now) AS available,
    count(l.queue_id) FILTER (
        WHERE l.receipt_hash IS NOT NULL AND l.visible_at > s.now
    ) AS in_flight,
    count(l.queue_id) FILTER (
        WHERE l.receipt_hash IS NULL AND l.visible_at > s.now
    ) AS delayed,
    min(l.sent_at) FILTER (WHERE l.visible_at <= s.now) AS oldest_available_sent_at
FROM queues q
CROSS JOIN snapshot s
LEFT JOIN queues target
    ON target.id = q.redrive_target_queue_id AND target.state = 'active'
LEFT JOIN live l
    ON l.queue_id = q.id AND l.generation = q.generation
WHERE q.state = 'active'
GROUP BY q.id, q.name, q.visibility_timeout, q.max_receive_count, target.name, s.now
ORDER BY q.name
"""


@dataclass(frozen=True)
class QueueOverview:
    name: str
    available: int
    in_flight: int
    delayed: int
    oldest_available_age_seconds: int | None
    visibility_timeout: int
    max_receive_count: int | None
    redrive_target: str | None
    dead_letter_sources: tuple[str, ...]


@dataclass(frozen=True)
class OverviewSnapshot:
    generated_at: datetime
    queues: tuple[QueueOverview, ...]


async def fetch_overview(database: Database) -> OverviewSnapshot:
    """Read a point-in-time health snapshot without touching queue state."""
    async with database.connection() as connection:
        async with connection.transaction():
            await connection.execute("SET TRANSACTION READ ONLY")
            await connection.execute(f"SET LOCAL statement_timeout = {ADMIN_STATEMENT_TIMEOUT_MS}")
            await connection.execute(f"SET LOCAL lock_timeout = {ADMIN_LOCK_TIMEOUT_MS}")
            cursor = await connection.execute(OVERVIEW_SQL)
            rows = await cursor.fetchall()
            generated_at: datetime | None = None
            if not rows:
                cursor = await connection.execute("SELECT clock_timestamp() AS now")
                now_row = await cursor.fetchone()
                assert now_row is not None
                generated_at = cast(datetime, now_row["now"])

    sources_by_target: dict[str, list[str]] = {}
    for row in rows:
        target = row["redrive_target"]
        if target is not None:
            sources_by_target.setdefault(cast(str, target), []).append(cast(str, row["name"]))

    queues: list[QueueOverview] = []
    for row in rows:
        row_generated_at = cast(datetime, row["generated_at"])
        generated_at = row_generated_at
        oldest = cast(datetime | None, row["oldest_available_sent_at"])
        age_seconds = (
            max(0, int((row_generated_at - oldest).total_seconds())) if oldest is not None else None
        )
        name = cast(str, row["name"])
        queues.append(
            QueueOverview(
                name=name,
                available=cast(int, row["available"]),
                in_flight=cast(int, row["in_flight"]),
                delayed=cast(int, row["delayed"]),
                oldest_available_age_seconds=age_seconds,
                visibility_timeout=cast(int, row["visibility_timeout"]),
                max_receive_count=cast(int | None, row["max_receive_count"]),
                redrive_target=cast(str | None, row["redrive_target"]),
                dead_letter_sources=tuple(sources_by_target.get(name, ())),
            )
        )

    assert generated_at is not None
    return OverviewSnapshot(generated_at=generated_at, queues=tuple(queues))
