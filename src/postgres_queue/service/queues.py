from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import secrets
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, cast
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from postgres_queue.checksums import md5_of_attributes, md5_of_body
from postgres_queue.config import QUEUE_NAME_RE, Settings
from postgres_queue.db import Database
from postgres_queue.errors import (
    InternalError,
    InvalidAttributeValue,
    InvalidParameterValue,
    QueueDoesNotExist,
    QueueNameExists,
    ReceiptHandleIsInvalid,
    SqsError,
)
from postgres_queue.models import (
    DEFAULT_DELAY_SECONDS,
    DEFAULT_MAX_MESSAGE_SIZE,
    DEFAULT_RETENTION_SECONDS,
    DEFAULT_VISIBILITY_TIMEOUT,
    DEFAULT_WAIT_TIME_SECONDS,
    BatchSendOutcome,
    MessageInput,
    MessageRecord,
    QueueConfig,
    QueueConfigPatch,
    QueueCounts,
    QueueRecord,
    SentMessage,
)
from postgres_queue.notify import NOTIFICATION_CHANNEL, SignalHub

QUEUE_ROW_FIELDS = """
    id, name, generation, visibility_timeout, delay_seconds,
    message_retention_period, receive_wait_time_seconds, maximum_message_size,
    redrive_target_arn, max_receive_count, redrive_target_queue_id,
    created_at, modified_at
"""


def _queue_from_row(row: Mapping[str, Any]) -> QueueRecord:
    config = QueueConfig(
        visibility_timeout=cast(int, row["visibility_timeout"]),
        delay_seconds=cast(int, row["delay_seconds"]),
        message_retention_period=cast(int, row["message_retention_period"]),
        receive_wait_time_seconds=cast(int, row["receive_wait_time_seconds"]),
        maximum_message_size=cast(int, row["maximum_message_size"]),
        redrive_target_arn=cast(str | None, row["redrive_target_arn"]),
        max_receive_count=cast(int | None, row["max_receive_count"]),
    )
    return QueueRecord(
        id=cast(int, row["id"]),
        name=cast(str, row["name"]),
        generation=cast(int, row["generation"]),
        config=config,
        redrive_target_queue_id=cast(int | None, row["redrive_target_queue_id"]),
        created_at=cast(datetime, row["created_at"]),
        modified_at=cast(datetime, row["modified_at"]),
    )


def _receipt_hash(receipt_handle: str) -> bytes:
    return hashlib.sha256(receipt_handle.encode("utf-8")).digest()


def _message_size(body: str, attributes: Mapping[str, Any]) -> int:
    size = len(body.encode("utf-8"))
    for name, value in attributes.items():
        size += len(name.encode("utf-8"))
        size += len(str(value["DataType"]).encode("utf-8"))
        if "StringValue" in value:
            size += len(str(value["StringValue"]).encode("utf-8"))
        elif "BinaryValue" in value:
            size += len(base64.b64decode(value["BinaryValue"]))
    return size


def _configs_match(
    existing: QueueRecord, requested: QueueConfig, requested_target_id: int | None
) -> bool:
    return (
        existing.config.visibility_timeout == requested.visibility_timeout
        and existing.config.delay_seconds == requested.delay_seconds
        and existing.config.message_retention_period == requested.message_retention_period
        and existing.config.receive_wait_time_seconds == requested.receive_wait_time_seconds
        and existing.config.maximum_message_size == requested.maximum_message_size
        and existing.config.max_receive_count == requested.max_receive_count
        and existing.redrive_target_queue_id == requested_target_id
    )


class QueueService:
    def __init__(
        self,
        database: Database,
        settings: Settings,
        hub: SignalHub | None = None,
    ) -> None:
        self._db = database
        self._settings = settings
        self._hub = hub

    # ------------------------------------------------------------------
    # Queue management
    # ------------------------------------------------------------------

    async def _resolve_redrive_target(
        self,
        connection: Any,
        target_arn: str,
        *,
        source_id: int | None = None,
    ) -> tuple[int, str]:
        prefix = f"arn:aws:sqs:{self._settings.region}:{self._settings.account_id}:"
        if not target_arn.startswith(prefix):
            raise InvalidAttributeValue("deadLetterTargetArn is not a queue in this service.")
        name = target_arn.removeprefix(prefix)
        if not QUEUE_NAME_RE.fullmatch(name):
            raise InvalidAttributeValue("deadLetterTargetArn is not a valid queue ARN.")
        cursor = await connection.execute(
            "SELECT id, name FROM queues WHERE name = %s AND state = 'active' FOR SHARE",
            (name,),
        )
        row = await cursor.fetchone()
        if row is None:
            raise InvalidAttributeValue("The dead-letter queue does not exist.")
        target_id = cast(int, row["id"])
        if source_id is not None and target_id == source_id:
            raise InvalidAttributeValue("A queue cannot use itself as its dead-letter queue.")
        return target_id, self._settings.queue_arn(cast(str, row["name"]))

    async def create_queue(self, name: str, patch: QueueConfigPatch) -> QueueRecord:
        async with self._db.connection() as connection:
            async with connection.transaction():
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (f"queue:{name}",),
                )
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (name,),
                )
                existing_row = await cursor.fetchone()
                if existing_row is not None:
                    existing = _queue_from_row(existing_row)
                    requested = self._default_config(patch)
                    requested_target_id: int | None = None
                    if requested.redrive_target_arn is not None:
                        requested_target_id, canonical_arn = await self._resolve_redrive_target(
                            connection, requested.redrive_target_arn, source_id=existing.id
                        )
                        requested = QueueConfig(
                            **{**requested.__dict__, "redrive_target_arn": canonical_arn}
                        )
                    if _configs_match(existing, requested, requested_target_id):
                        return existing
                    raise QueueNameExists()

                requested = self._default_config(patch)
                target_id: int | None = None
                if requested.redrive_target_arn is not None:
                    target_id, canonical_arn = await self._resolve_redrive_target(
                        connection, requested.redrive_target_arn
                    )
                    requested = QueueConfig(
                        **{**requested.__dict__, "redrive_target_arn": canonical_arn}
                    )

                cursor = await connection.execute(
                    f"""
                    INSERT INTO queues (
                        name, visibility_timeout, delay_seconds,
                        message_retention_period, receive_wait_time_seconds,
                        maximum_message_size, redrive_target_queue_id,
                        redrive_target_arn, max_receive_count
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING {QUEUE_ROW_FIELDS}
                    """,
                    (
                        name,
                        requested.visibility_timeout,
                        requested.delay_seconds,
                        requested.message_retention_period,
                        requested.receive_wait_time_seconds,
                        requested.maximum_message_size,
                        target_id,
                        requested.redrive_target_arn,
                        requested.max_receive_count,
                    ),
                )
                row = await cursor.fetchone()
                assert row is not None
                return _queue_from_row(row)

    @staticmethod
    def _default_config(patch: QueueConfigPatch) -> QueueConfig:
        redrive_arn = patch.redrive_target_arn if patch.redrive_policy_set else None
        max_receive_count = patch.max_receive_count if patch.redrive_policy_set else None
        if redrive_arn is None:
            max_receive_count = None
        return QueueConfig(
            visibility_timeout=(
                patch.visibility_timeout
                if patch.visibility_timeout is not None
                else DEFAULT_VISIBILITY_TIMEOUT
            ),
            delay_seconds=(
                patch.delay_seconds if patch.delay_seconds is not None else DEFAULT_DELAY_SECONDS
            ),
            message_retention_period=(
                patch.message_retention_period
                if patch.message_retention_period is not None
                else DEFAULT_RETENTION_SECONDS
            ),
            receive_wait_time_seconds=(
                patch.receive_wait_time_seconds
                if patch.receive_wait_time_seconds is not None
                else DEFAULT_WAIT_TIME_SECONDS
            ),
            maximum_message_size=(
                patch.maximum_message_size
                if patch.maximum_message_size is not None
                else DEFAULT_MAX_MESSAGE_SIZE
            ),
            redrive_target_arn=redrive_arn,
            max_receive_count=max_receive_count,
        )

    async def get_queue(self, name: str) -> QueueRecord:
        async with self._db.connection() as connection:
            cursor = await connection.execute(
                f"SELECT {QUEUE_ROW_FIELDS} FROM queues WHERE name = %s AND state = 'active'",
                (name,),
            )
            row = await cursor.fetchone()
            if row is None:
                raise QueueDoesNotExist()
            return _queue_from_row(row)

    async def set_queue_attributes(self, name: str, patch: QueueConfigPatch) -> QueueRecord:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues "
                    "WHERE name = %s AND state = 'active' FOR UPDATE",
                    (name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                current = _queue_from_row(row)
                config = current.config

                if patch.redrive_policy_set:
                    if patch.redrive_target_arn is None:
                        target_id: int | None = None
                        target_arn: str | None = None
                        max_receive_count: int | None = None
                    else:
                        target_id, target_arn = await self._resolve_redrive_target(
                            connection, patch.redrive_target_arn, source_id=current.id
                        )
                        max_receive_count = patch.max_receive_count
                else:
                    target_id = current.redrive_target_queue_id
                    target_arn = config.redrive_target_arn
                    max_receive_count = config.max_receive_count

                new_config = QueueConfig(
                    visibility_timeout=(
                        patch.visibility_timeout
                        if patch.visibility_timeout is not None
                        else config.visibility_timeout
                    ),
                    delay_seconds=(
                        patch.delay_seconds
                        if patch.delay_seconds is not None
                        else config.delay_seconds
                    ),
                    message_retention_period=(
                        patch.message_retention_period
                        if patch.message_retention_period is not None
                        else config.message_retention_period
                    ),
                    receive_wait_time_seconds=(
                        patch.receive_wait_time_seconds
                        if patch.receive_wait_time_seconds is not None
                        else config.receive_wait_time_seconds
                    ),
                    maximum_message_size=(
                        patch.maximum_message_size
                        if patch.maximum_message_size is not None
                        else config.maximum_message_size
                    ),
                    redrive_target_arn=target_arn,
                    max_receive_count=max_receive_count,
                )
                cursor = await connection.execute(
                    f"""
                    UPDATE queues
                    SET visibility_timeout = %s,
                        delay_seconds = %s,
                        message_retention_period = %s,
                        receive_wait_time_seconds = %s,
                        maximum_message_size = %s,
                        redrive_target_queue_id = %s,
                        redrive_target_arn = %s,
                        max_receive_count = %s,
                        modified_at = clock_timestamp()
                    WHERE id = %s AND state = 'active'
                    RETURNING {QUEUE_ROW_FIELDS}
                    """,
                    (
                        new_config.visibility_timeout,
                        new_config.delay_seconds,
                        new_config.message_retention_period,
                        new_config.receive_wait_time_seconds,
                        new_config.maximum_message_size,
                        target_id,
                        target_arn,
                        max_receive_count,
                        current.id,
                    ),
                )
                updated_row = await cursor.fetchone()
                assert updated_row is not None

                if new_config.message_retention_period != config.message_retention_period:
                    await connection.execute(
                        """
                        UPDATE messages
                        SET expires_at = sent_at + (%s * INTERVAL '1 second')
                        WHERE queue_id = %s
                        """,
                        (new_config.message_retention_period, current.id),
                    )
                return _queue_from_row(updated_row)

    async def delete_queue(self, name: str) -> None:
        async with self._db.connection() as connection:
            async with connection.transaction():
                await connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (f"queue:{name}",),
                )
                cursor = await connection.execute(
                    "SELECT id FROM queues WHERE name = %s AND state = 'active' FOR UPDATE",
                    (name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                queue_id = cast(int, row["id"])
                cursor = await connection.execute(
                    "SELECT name FROM queues WHERE state = 'active' "
                    "AND redrive_target_queue_id = %s LIMIT 1",
                    (queue_id,),
                )
                source = await cursor.fetchone()
                if source is not None:
                    raise InvalidParameterValue(
                        f"Queue is the dead-letter queue for active queue {source['name']}."
                    )
                await connection.execute(
                    """
                    UPDATE queues
                    SET state = 'deleted', deleted_at = clock_timestamp(),
                        modified_at = clock_timestamp()
                    WHERE id = %s
                    """,
                    (queue_id,),
                )

    async def purge_queue(self, name: str) -> QueueRecord:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"""
                    UPDATE queues
                    SET generation = generation + 1, modified_at = clock_timestamp()
                    WHERE name = %s AND state = 'active'
                    RETURNING {QUEUE_ROW_FIELDS}
                    """,
                    (name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                return _queue_from_row(row)

    async def get_queue_with_counts(self, name: str) -> tuple[QueueRecord, QueueCounts]:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues WHERE name = %s AND state = 'active'",
                    (name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                queue = _queue_from_row(row)
                cursor = await connection.execute(
                    """
                    SELECT
                        count(*) FILTER (WHERE m.visible_at <= t.now) AS visible,
                        count(*) FILTER (
                            WHERE m.receipt_hash IS NOT NULL AND m.visible_at > t.now
                        ) AS not_visible,
                        count(*) FILTER (
                            WHERE m.receipt_hash IS NULL AND m.visible_at > t.now
                        ) AS delayed
                    FROM messages m
                    CROSS JOIN (SELECT clock_timestamp() AS now) t
                    WHERE m.queue_id = %s AND m.generation = %s AND m.expires_at > t.now
                    """,
                    (queue.id, queue.generation),
                )
                counts = await cursor.fetchone()
                assert counts is not None
                return queue, QueueCounts(
                    visible=cast(int, counts["visible"]),
                    not_visible=cast(int, counts["not_visible"]),
                    delayed=cast(int, counts["delayed"]),
                )

    async def list_queues(
        self,
        prefix: str | None = None,
        *,
        after: str | None = None,
        max_results: int = 1000,
    ) -> tuple[list[str], str | None]:
        conditions = ["state = 'active'"]
        parameters: list[Any] = []
        if prefix:
            escaped = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            conditions.append("name LIKE %s ESCAPE '\\'")
            parameters.append(escaped + "%")
        if after is not None:
            conditions.append("name > %s")
            parameters.append(after)
        parameters.append(max_results + 1)
        query = (
            "SELECT name FROM queues WHERE " + " AND ".join(conditions) + " ORDER BY name LIMIT %s"
        )
        async with self._db.connection() as connection:
            cursor = await connection.execute(query, parameters)
            rows = await cursor.fetchall()
        names = [cast(str, row["name"]) for row in rows]
        next_cursor = None
        if len(names) > max_results:
            names = names[:max_results]
            next_cursor = names[-1]
        return names, next_cursor

    async def list_dead_letter_source_queues(
        self,
        name: str,
        *,
        after: str | None = None,
        max_results: int = 1000,
    ) -> tuple[list[str], str | None]:
        async with self._db.connection() as connection:
            cursor = await connection.execute(
                "SELECT id FROM queues WHERE name = %s AND state = 'active'",
                (name,),
            )
            target = await cursor.fetchone()
            if target is None:
                raise QueueDoesNotExist()
            conditions = ["state = 'active'", "redrive_target_queue_id = %s"]
            parameters: list[Any] = [cast(int, target["id"])]
            if after is not None:
                conditions.append("name > %s")
                parameters.append(after)
            parameters.append(max_results + 1)
            cursor = await connection.execute(
                "SELECT name FROM queues WHERE "
                + " AND ".join(conditions)
                + " ORDER BY name LIMIT %s",
                parameters,
            )
            rows = await cursor.fetchall()
        names = [cast(str, row["name"]) for row in rows]
        next_cursor = None
        if len(names) > max_results:
            names = names[:max_results]
            next_cursor = names[-1]
        return names, next_cursor

    # ------------------------------------------------------------------
    # Messages
    # ------------------------------------------------------------------

    async def send_message(self, queue_name: str, message: MessageInput) -> SentMessage:
        attributes = message.attributes
        md5_attributes = md5_of_attributes(attributes)
        md5_body = md5_of_body(message.body)
        message_id = uuid4()

        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                queue = _queue_from_row(row)
                if _message_size(message.body, attributes) > queue.config.maximum_message_size:
                    raise InvalidParameterValue(
                        "The message exceeds the maximum message size for the queue."
                    )
                delay = (
                    message.delay_seconds
                    if message.delay_seconds is not None
                    else queue.config.delay_seconds
                )
                cursor = await connection.execute(
                    """
                    WITH t AS (SELECT clock_timestamp() AS now)
                    INSERT INTO messages (
                        id, queue_id, generation, body, attributes, sent_at,
                        visible_at, expires_at, sender_id
                    )
                    SELECT %s, %s, %s, %s, %s, t.now,
                           t.now + (%s * INTERVAL '1 second'),
                           t.now + (%s * INTERVAL '1 second'), %s
                    FROM t
                    RETURNING sent_at
                    """,
                    (
                        message_id,
                        queue.id,
                        queue.generation,
                        message.body,
                        Jsonb(attributes),
                        delay,
                        queue.config.message_retention_period,
                        message.sender_id,
                    ),
                )
                sent = await cursor.fetchone()
                assert sent is not None
                if delay == 0:
                    await connection.execute(
                        "SELECT pg_notify(%s, %s)",
                        (NOTIFICATION_CHANNEL, str(queue.id)),
                    )
        return SentMessage(
            id=message_id,
            md5_of_body=md5_body,
            md5_of_attributes=md5_attributes,
        )

    async def receive_messages(
        self,
        queue_name: str,
        *,
        max_messages: int = 1,
        visibility_timeout: int | None = None,
        wait_seconds: int | None = None,
    ) -> list[MessageRecord]:
        queue = await self.get_queue(queue_name)
        queue_id = queue.id
        effective_wait = (
            queue.config.receive_wait_time_seconds if wait_seconds is None else wait_seconds
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + effective_wait

        while True:
            seen_version = self._hub.version(queue_id) if self._hub is not None else 0
            messages = await self._claim_once(
                queue_id,
                max_messages=max_messages,
                visibility_timeout=visibility_timeout,
            )
            if messages:
                return messages
            remaining = deadline - loop.time()
            if remaining <= 0:
                return []
            sleep_for = min(self._settings.poll_interval_seconds, remaining)
            if self._hub is not None:
                await self._hub.wait(queue_id, seen_version, wait_seconds=sleep_for)
            else:
                await asyncio.sleep(sleep_for)

    async def _claim_once(
        self,
        queue_id: int,
        *,
        max_messages: int,
        visibility_timeout: int | None,
    ) -> list[MessageRecord]:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues "
                    "WHERE id = %s AND state = 'active' FOR SHARE",
                    (queue_id,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                queue = _queue_from_row(row)
                visibility = (
                    visibility_timeout
                    if visibility_timeout is not None
                    else queue.config.visibility_timeout
                )
                received: list[MessageRecord] = []

                # Examine at most max_messages due rows. Messages moved to a DLQ
                # count towards that bound, so one receive cannot move an
                # unbounded backlog in a single transaction.
                cursor = await connection.execute(
                    """
                    SELECT id, body, attributes, sent_at, receive_count,
                           first_received_at, sender_id
                    FROM messages
                    WHERE queue_id = %s AND generation = %s
                      AND visible_at <= clock_timestamp()
                      AND expires_at > clock_timestamp()
                    ORDER BY visible_at, id
                    FOR UPDATE SKIP LOCKED
                    LIMIT %s
                    """,
                    (queue.id, queue.generation, max_messages),
                )
                due_rows = await cursor.fetchall()

                for candidate in due_rows:
                    receive_count = cast(int, candidate["receive_count"])
                    if (
                        queue.redrive_target_queue_id is not None
                        and queue.config.max_receive_count is not None
                        and receive_count >= queue.config.max_receive_count
                    ):
                        await self._move_to_dead_letter_queue(connection, candidate, queue)
                        continue

                    receipt_handle = secrets.token_urlsafe(32)
                    cursor = await connection.execute(
                        """
                        UPDATE messages
                        SET receipt_hash = %s,
                            receipt_issued_at = clock_timestamp(),
                            visible_at = clock_timestamp()
                                + (%s * INTERVAL '1 second'),
                            receive_count = receive_count + 1,
                            first_received_at = COALESCE(
                                first_received_at, clock_timestamp()
                            )
                        WHERE id = %s
                        RETURNING id, body, attributes, sent_at, receive_count,
                                  first_received_at, sender_id
                        """,
                        (
                            _receipt_hash(receipt_handle),
                            visibility,
                            cast(UUID, candidate["id"]),
                        ),
                    )
                    updated = await cursor.fetchone()
                    assert updated is not None
                    received.append(
                        MessageRecord(
                            id=cast(UUID, updated["id"]),
                            body=cast(str, updated["body"]),
                            attributes=cast(dict[str, Any], updated["attributes"]),
                            sent_at=cast(datetime, updated["sent_at"]),
                            first_received_at=cast(datetime | None, updated["first_received_at"]),
                            receive_count=cast(int, updated["receive_count"]),
                            sender_id=cast(str, updated["sender_id"]),
                            receipt_handle=receipt_handle,
                        )
                    )

                return received

    async def _move_to_dead_letter_queue(
        self,
        connection: Any,
        candidate: Mapping[str, Any],
        source: QueueRecord,
    ) -> None:
        target_id = source.redrive_target_queue_id
        assert target_id is not None
        cursor = await connection.execute(
            f"SELECT {QUEUE_ROW_FIELDS} FROM queues WHERE id = %s AND state = 'active' FOR SHARE",
            (target_id,),
        )
        target_row = await cursor.fetchone()
        if target_row is None:
            raise InternalError("The configured dead-letter queue no longer exists.")
        target = _queue_from_row(target_row)
        await connection.execute(
            """
            UPDATE messages
            SET queue_id = %s,
                generation = %s,
                visible_at = clock_timestamp(),
                expires_at = sent_at + (%s * INTERVAL '1 second'),
                receive_count = 0,
                first_received_at = NULL,
                receipt_hash = NULL,
                receipt_issued_at = NULL
            WHERE id = %s
            """,
            (
                target.id,
                target.generation,
                target.config.message_retention_period,
                cast(UUID, candidate["id"]),
            ),
        )
        await connection.execute(
            "SELECT pg_notify(%s, %s)",
            (NOTIFICATION_CHANNEL, str(target.id)),
        )

    async def delete_message(self, queue_name: str, receipt_handle: str) -> None:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    "SELECT id, generation FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                queue = await cursor.fetchone()
                if queue is None:
                    raise QueueDoesNotExist()
                cursor = await connection.execute(
                    """
                    DELETE FROM messages
                    WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
                    RETURNING id
                    """,
                    (
                        cast(int, queue["id"]),
                        cast(int, queue["generation"]),
                        _receipt_hash(receipt_handle),
                    ),
                )
                deleted = await cursor.fetchone()
                if deleted is None:
                    raise ReceiptHandleIsInvalid()

    async def change_message_visibility(
        self,
        queue_name: str,
        receipt_handle: str,
        visibility_timeout: int,
    ) -> None:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    "SELECT id, generation FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                queue = await cursor.fetchone()
                if queue is None:
                    raise QueueDoesNotExist()
                queue_id = cast(int, queue["id"])
                cursor = await connection.execute(
                    """
                    UPDATE messages
                    SET visible_at = clock_timestamp() + (%s * INTERVAL '1 second')
                    WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
                    RETURNING visible_at <= clock_timestamp() AS became_visible
                    """,
                    (
                        visibility_timeout,
                        queue_id,
                        cast(int, queue["generation"]),
                        _receipt_hash(receipt_handle),
                    ),
                )
                updated = await cursor.fetchone()
                if updated is None:
                    raise ReceiptHandleIsInvalid()
                if updated["became_visible"]:
                    await connection.execute(
                        "SELECT pg_notify(%s, %s)",
                        (NOTIFICATION_CHANNEL, str(queue_id)),
                    )

    async def send_message_batch(
        self,
        queue_name: str,
        messages: Sequence[MessageInput],
    ) -> list[BatchSendOutcome]:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    f"SELECT {QUEUE_ROW_FIELDS} FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                row = await cursor.fetchone()
                if row is None:
                    raise QueueDoesNotExist()
                queue = _queue_from_row(row)

                outcomes: list[BatchSendOutcome] = []
                message_ids: list[UUID] = []
                bodies: list[str] = []
                attributes: list[str] = []
                delays: list[int] = []
                senders: list[str] = []
                notify = False
                for message in messages:
                    md5_attributes = md5_of_attributes(message.attributes)
                    md5_body = md5_of_body(message.body)
                    if _message_size(message.body, message.attributes) > (
                        queue.config.maximum_message_size
                    ):
                        outcomes.append(
                            BatchSendOutcome(
                                error=InvalidParameterValue(
                                    "The message exceeds the maximum message size for the queue."
                                )
                            )
                        )
                        continue
                    delay = (
                        message.delay_seconds
                        if message.delay_seconds is not None
                        else queue.config.delay_seconds
                    )
                    message_id = uuid4()
                    message_ids.append(message_id)
                    bodies.append(message.body)
                    attributes.append(json.dumps(message.attributes))
                    delays.append(delay)
                    senders.append(message.sender_id)
                    if delay == 0:
                        notify = True
                    outcomes.append(
                        BatchSendOutcome(
                            sent=SentMessage(
                                id=message_id,
                                md5_of_body=md5_body,
                                md5_of_attributes=md5_attributes,
                            )
                        )
                    )

                if message_ids:
                    await connection.execute(
                        """
                        INSERT INTO messages (
                            id, queue_id, generation, body, attributes, sent_at,
                            visible_at, expires_at, sender_id
                        )
                        SELECT v.id, %s, %s, v.body, v.attributes::jsonb, t.now,
                               t.now + (v.delay_seconds * INTERVAL '1 second'),
                               t.now + (%s * INTERVAL '1 second'),
                               v.sender_id
                        FROM unnest(
                            %s::uuid[], %s::text[], %s::text[], %s::integer[], %s::text[]
                        ) AS v(id, body, attributes, delay_seconds, sender_id)
                        CROSS JOIN (SELECT clock_timestamp() AS now) t
                        """,
                        (
                            queue.id,
                            queue.generation,
                            queue.config.message_retention_period,
                            message_ids,
                            bodies,
                            attributes,
                            delays,
                            senders,
                        ),
                    )
                if notify:
                    await connection.execute(
                        "SELECT pg_notify(%s, %s)",
                        (NOTIFICATION_CHANNEL, str(queue.id)),
                    )
                return outcomes

    async def delete_message_batch(
        self,
        queue_name: str,
        receipt_handles: Sequence[str],
    ) -> list[SqsError | None]:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    "SELECT id, generation FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                queue = await cursor.fetchone()
                if queue is None:
                    raise QueueDoesNotExist()
                queue_id = cast(int, queue["id"])
                generation = cast(int, queue["generation"])
                outcomes: list[SqsError | None] = []
                for receipt_handle in receipt_handles:
                    cursor = await connection.execute(
                        """
                        DELETE FROM messages
                        WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
                        RETURNING id
                        """,
                        (queue_id, generation, _receipt_hash(receipt_handle)),
                    )
                    deleted = await cursor.fetchone()
                    if deleted is None:
                        outcomes.append(ReceiptHandleIsInvalid())
                    else:
                        outcomes.append(None)
                return outcomes

    async def change_message_visibility_batch(
        self,
        queue_name: str,
        entries: Sequence[tuple[str, int]],
    ) -> list[SqsError | None]:
        async with self._db.connection() as connection:
            async with connection.transaction():
                cursor = await connection.execute(
                    "SELECT id, generation FROM queues "
                    "WHERE name = %s AND state = 'active' FOR SHARE",
                    (queue_name,),
                )
                queue = await cursor.fetchone()
                if queue is None:
                    raise QueueDoesNotExist()
                queue_id = cast(int, queue["id"])
                generation = cast(int, queue["generation"])
                outcomes: list[SqsError | None] = []
                notify = False
                for receipt_handle, visibility_timeout in entries:
                    cursor = await connection.execute(
                        """
                        UPDATE messages
                        SET visible_at = clock_timestamp() + (%s * INTERVAL '1 second')
                        WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
                        RETURNING visible_at <= clock_timestamp() AS became_visible
                        """,
                        (
                            visibility_timeout,
                            queue_id,
                            generation,
                            _receipt_hash(receipt_handle),
                        ),
                    )
                    updated = await cursor.fetchone()
                    if updated is None:
                        outcomes.append(ReceiptHandleIsInvalid())
                    else:
                        outcomes.append(None)
                        if updated["became_visible"]:
                            notify = True
                if notify:
                    await connection.execute(
                        "SELECT pg_notify(%s, %s)",
                        (NOTIFICATION_CHANNEL, str(queue_id)),
                    )
                return outcomes
