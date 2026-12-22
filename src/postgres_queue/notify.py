from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from contextlib import suppress

import psycopg

logger = logging.getLogger(__name__)

NOTIFICATION_CHANNEL = "queue_events"


class SignalHub:
    """In-process state used to wake consumers waiting on a particular queue."""

    def __init__(self) -> None:
        self._versions: defaultdict[int, int] = defaultdict(int)
        self._events: dict[int, asyncio.Event] = {}

    def version(self, queue_id: int) -> int:
        return self._versions[queue_id]

    def notify(self, queue_id: int) -> None:
        self._versions[queue_id] += 1
        event = self._events.get(queue_id)
        if event is not None:
            event.set()
        self._events[queue_id] = asyncio.Event()

    async def wait(self, queue_id: int, seen_version: int, wait_seconds: float) -> None:
        if self._versions[queue_id] != seen_version:
            return
        event = self._events.setdefault(queue_id, asyncio.Event())
        if self._versions[queue_id] != seen_version:
            return
        with suppress(TimeoutError):
            await asyncio.wait_for(event.wait(), timeout=wait_seconds)


class Notifier:
    """Maintains one LISTEN connection and forwards notifications to the hub."""

    def __init__(self, database_url: str, hub: SignalHub) -> None:
        self._database_url = database_url
        self._hub = hub
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="postgres-queue-notifier")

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
                async with await psycopg.AsyncConnection.connect(
                    self._database_url, autocommit=True
                ) as connection:
                    await connection.execute(f"LISTEN {NOTIFICATION_CHANNEL}")
                    async for notification in connection.notifies():
                        self._dispatch(notification.payload)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("notification listener failed; reconnecting")
                await asyncio.sleep(0.5)

    def _dispatch(self, payload: str) -> None:
        try:
            self._hub.notify(int(payload))
        except ValueError:
            logger.warning("ignoring notification with invalid payload")
