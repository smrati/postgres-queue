from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from postgres_queue.errors import SqsError

DEFAULT_VISIBILITY_TIMEOUT = 30
DEFAULT_DELAY_SECONDS = 0
DEFAULT_RETENTION_SECONDS = 345_600
DEFAULT_WAIT_TIME_SECONDS = 0
DEFAULT_MAX_MESSAGE_SIZE = 1_048_576


@dataclass(frozen=True)
class QueueConfig:
    visibility_timeout: int = DEFAULT_VISIBILITY_TIMEOUT
    delay_seconds: int = DEFAULT_DELAY_SECONDS
    message_retention_period: int = DEFAULT_RETENTION_SECONDS
    receive_wait_time_seconds: int = DEFAULT_WAIT_TIME_SECONDS
    maximum_message_size: int = DEFAULT_MAX_MESSAGE_SIZE
    redrive_target_arn: str | None = None
    max_receive_count: int | None = None


@dataclass(frozen=True)
class QueueConfigPatch:
    """A partial update to queue configuration; None means leave unchanged."""

    visibility_timeout: int | None = None
    delay_seconds: int | None = None
    message_retention_period: int | None = None
    receive_wait_time_seconds: int | None = None
    maximum_message_size: int | None = None
    redrive_policy_set: bool = False
    redrive_target_arn: str | None = None
    max_receive_count: int | None = None


@dataclass(frozen=True)
class QueueRecord:
    id: int
    name: str
    generation: int
    config: QueueConfig
    redrive_target_queue_id: int | None
    created_at: datetime
    modified_at: datetime

    def with_config(self, config: QueueConfig, target_id: int | None) -> QueueRecord:
        return QueueRecord(
            id=self.id,
            name=self.name,
            generation=self.generation,
            config=config,
            redrive_target_queue_id=target_id,
            created_at=self.created_at,
            modified_at=self.modified_at,
        )


@dataclass(frozen=True)
class QueueCounts:
    visible: int
    not_visible: int
    delayed: int


@dataclass(frozen=True)
class MessageRecord:
    id: UUID
    body: str
    attributes: dict[str, Any] = field(default_factory=dict)
    sent_at: datetime = field(default_factory=datetime.now)
    first_received_at: datetime | None = None
    receive_count: int = 0
    sender_id: str = ""
    receipt_handle: str | None = None


@dataclass(frozen=True)
class SentMessage:
    id: UUID
    md5_of_body: str
    md5_of_attributes: str | None


@dataclass(frozen=True)
class BatchSendOutcome:
    sent: SentMessage | None = None
    error: SqsError | None = None


@dataclass(frozen=True)
class MessageInput:
    body: str
    attributes: dict[str, Any]
    delay_seconds: int | None
    sender_id: str
