from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from postgres_queue.config import Settings

# Keep this in sync with the latest Alembic revision in migrations/versions.
SCHEMA_REVISION = "0001_initial"


class Database:
    """Owns the psycopg connection pool."""

    def __init__(
        self,
        settings: Settings,
        *,
        min_size: int | None = None,
        max_size: int | None = None,
    ) -> None:
        self._settings = settings
        self.pool: AsyncConnectionPool[psycopg.AsyncConnection[dict[str, object]]] = (
            AsyncConnectionPool(
                conninfo=settings.database_url,
                min_size=settings.db_pool_min_size if min_size is None else min_size,
                max_size=settings.db_pool_max_size if max_size is None else max_size,
                open=False,
                kwargs={"row_factory": dict_row},
            )
        )

    async def open(self) -> None:
        await self.pool.open(wait=True)

    async def close(self) -> None:
        await self.pool.close()

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[psycopg.AsyncConnection[dict[str, object]]]:
        async with self.pool.connection() as connection:
            yield connection

    async def ping(self) -> bool:
        try:
            async with self.pool.connection(timeout=2) as connection:
                cursor = await connection.execute("SELECT version_num FROM alembic_version")
                row = await cursor.fetchone()
        except Exception:
            return False
        return row is not None and row.get("version_num") == SCHEMA_REVISION
