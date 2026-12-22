from __future__ import annotations

import asyncio

import pytest

from postgres_queue.errors import (
    InvalidAttributeValue,
    InvalidParameterValue,
    QueueDoesNotExist,
    QueueNameExists,
)
from postgres_queue.maintenance import Maintenance
from postgres_queue.models import MessageInput, QueueConfigPatch
from postgres_queue.service.queues import QueueService


async def test_create_queue_defaults_idempotence_and_conflict(service: QueueService) -> None:
    queue = await service.create_queue("alpha", QueueConfigPatch())
    assert queue.name == "alpha"
    assert queue.config.visibility_timeout == 30
    assert queue.config.message_retention_period == 345600
    assert queue.config.redrive_target_arn is None

    again = await service.create_queue("alpha", QueueConfigPatch())
    assert again.id == queue.id

    with pytest.raises(QueueNameExists):
        await service.create_queue("alpha", QueueConfigPatch(visibility_timeout=31))

    await service.delete_queue("alpha")
    recreated = await service.create_queue("alpha", QueueConfigPatch())
    assert recreated.id != queue.id


async def test_update_queue_attributes_and_counts(service: QueueService) -> None:
    created = await service.create_queue(
        "attrs",
        QueueConfigPatch(visibility_timeout=10, message_retention_period=60),
    )
    updated = await service.set_queue_attributes(
        "attrs",
        QueueConfigPatch(
            visibility_timeout=15,
            delay_seconds=2,
            receive_wait_time_seconds=5,
            maximum_message_size=2048,
        ),
    )
    assert updated.id == created.id
    assert updated.config.visibility_timeout == 15
    assert updated.config.delay_seconds == 2
    assert updated.config.receive_wait_time_seconds == 5
    assert updated.config.maximum_message_size == 2048
    assert updated.config.message_retention_period == 60

    queue, counts = await service.get_queue_with_counts("attrs")
    assert queue.config.visibility_timeout == 15
    assert counts.visible == counts.not_visible == counts.delayed == 0


async def test_redrive_policy_validation(service: QueueService) -> None:
    await service.create_queue("dlq", QueueConfigPatch())
    arn = "arn:aws:sqs:local:000000000000:dlq"
    created = await service.create_queue(
        "source",
        QueueConfigPatch(
            redrive_policy_set=True,
            redrive_target_arn=arn,
            max_receive_count=3,
        ),
    )
    assert created.redrive_target_queue_id is not None
    assert created.config.redrive_target_arn == arn
    assert created.config.max_receive_count == 3

    updated = await service.set_queue_attributes(
        "source",
        QueueConfigPatch(redrive_policy_set=True, redrive_target_arn=None),
    )
    assert updated.config.redrive_target_arn is None
    assert updated.redrive_target_queue_id is None

    with pytest.raises(InvalidAttributeValue):
        await service.set_queue_attributes(
            "source",
            QueueConfigPatch(
                redrive_policy_set=True,
                redrive_target_arn="arn:aws:sqs:local:000000000000:missing",
                max_receive_count=3,
            ),
        )

    with pytest.raises(InvalidAttributeValue):
        await service.set_queue_attributes(
            "source",
            QueueConfigPatch(
                redrive_policy_set=True,
                redrive_target_arn="arn:aws:sqs:local:000000000000:source",
                max_receive_count=3,
            ),
        )

    await service.set_queue_attributes(
        "source",
        QueueConfigPatch(
            redrive_policy_set=True,
            redrive_target_arn=arn,
            max_receive_count=2,
        ),
    )
    with pytest.raises(InvalidParameterValue):
        await service.delete_queue("dlq")


async def test_list_queues_prefix_and_cursor(service: QueueService) -> None:
    for name in ["b_two", "a_one", "a_two", "a_three", "ab_three"]:
        await service.create_queue(name, QueueConfigPatch())
    await service.create_queue("a_deleted", QueueConfigPatch())
    await service.delete_queue("a_deleted")

    first, cursor = await service.list_queues("a_", max_results=2)
    assert len(first) == 2
    assert cursor == first[-1]
    second, cursor = await service.list_queues("a_", after=cursor, max_results=2)
    assert len(second) == 1
    assert set(first + second) == {"a_one", "a_two", "a_three"}
    assert cursor is None
    all_queues, _ = await service.list_queues("a")
    assert set(all_queues) == {"a_one", "a_two", "a_three", "ab_three"}


async def test_dead_letter_sources_listing(service: QueueService) -> None:
    await service.create_queue("dlq", QueueConfigPatch())
    arn = "arn:aws:sqs:local:000000000000:dlq"
    for name in ["source_b", "source_a"]:
        await service.create_queue(
            name,
            QueueConfigPatch(
                redrive_policy_set=True,
                redrive_target_arn=arn,
                max_receive_count=2,
            ),
        )
    sources, _ = await service.list_dead_letter_source_queues("dlq")
    assert sources == ["source_a", "source_b"]
    with pytest.raises(QueueDoesNotExist):
        await service.list_dead_letter_source_queues("missing")


async def test_maintenance_removes_purged_and_deleted_data(
    service: QueueService, database, settings
) -> None:
    await service.create_queue("cleanup", QueueConfigPatch())
    for index in range(5):
        await service.send_message(
            "cleanup",
            MessageInput(
                body=f"message-{index}",
                attributes={},
                delay_seconds=None,
                sender_id="test",
            ),
        )
    await service.purge_queue("cleanup")
    worker = Maintenance(database, settings)
    deleted = await worker.run_once()
    assert deleted == 5

    await service.send_message(
        "cleanup",
        MessageInput(
            body="after-purge",
            attributes={},
            delay_seconds=None,
            sender_id="test",
        ),
    )
    await service.delete_queue("cleanup")
    deleted = await worker.run_once()
    assert deleted == 1
    assert await service.list_queues("cleanup") == ([], None)


async def test_concurrent_create_is_idempotent(service: QueueService) -> None:
    results = await asyncio.gather(
        *(service.create_queue("race", QueueConfigPatch()) for _ in range(8))
    )
    assert len({result.id for result in results}) == 1
