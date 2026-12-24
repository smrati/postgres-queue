from __future__ import annotations

import asyncio

import pytest

from postgres_queue.db import Database
from postgres_queue.errors import ReceiptHandleIsInvalid
from postgres_queue.models import MessageInput, QueueConfigPatch
from postgres_queue.notify import Notifier, SignalHub
from postgres_queue.service.queues import QueueService


def _message(body: str, delay: int | None = None, attributes=None) -> MessageInput:
    return MessageInput(
        body=body,
        attributes=attributes or {},
        delay_seconds=delay,
        sender_id="tester",
    )


async def test_receive_visibility_expiry_and_receipt_fencing(service: QueueService) -> None:
    await service.create_queue(
        "work", QueueConfigPatch(visibility_timeout=1, receive_wait_time_seconds=0)
    )
    sent = await service.send_message("work", _message("hello"))
    first = await service.receive_messages("work")
    assert len(first) == 1
    assert first[0].id == sent.id
    assert first[0].body == "hello"
    assert first[0].receive_count == 1
    assert first[0].first_received_at is not None
    old_handle = first[0].receipt_handle
    assert old_handle is not None

    assert await service.receive_messages("work") == []
    _, counts = await service.get_queue_with_counts("work")
    assert counts.not_visible == 1

    await asyncio.sleep(1.05)
    second = await service.receive_messages("work")
    assert len(second) == 1
    assert second[0].id == sent.id
    assert second[0].receive_count == 2
    new_handle = second[0].receipt_handle
    assert new_handle and new_handle != old_handle

    with pytest.raises(ReceiptHandleIsInvalid):
        await service.delete_message("work", old_handle)
    with pytest.raises(ReceiptHandleIsInvalid):
        await service.change_message_visibility("work", old_handle, 10)

    await service.delete_message("work", new_handle)
    assert await service.receive_messages("work") == []
    with pytest.raises(ReceiptHandleIsInvalid):
        await service.delete_message("work", new_handle)


async def test_change_visibility_to_zero_and_retry_count(service: QueueService) -> None:
    await service.create_queue(
        "retry", QueueConfigPatch(visibility_timeout=30, receive_wait_time_seconds=0)
    )
    await service.send_message("retry", _message("retry-me"))
    first = await service.receive_messages("retry")
    handle = first[0].receipt_handle
    assert handle is not None
    await service.change_message_visibility("retry", handle, 0)
    second = await service.receive_messages("retry")
    assert len(second) == 1
    assert second[0].receive_count == 2
    assert second[0].receipt_handle != handle
    await service.delete_message("retry", second[0].receipt_handle or "")


async def test_delayed_messages_are_not_visible_until_delay_passes(service: QueueService) -> None:
    await service.create_queue("delayed", QueueConfigPatch())
    await service.send_message("delayed", _message("later", delay=1))
    assert await service.receive_messages("delayed") == []
    _, counts = await service.get_queue_with_counts("delayed")
    assert counts.delayed == 1
    await asyncio.sleep(1.05)
    received = await service.receive_messages("delayed")
    assert len(received) == 1
    assert received[0].body == "later"


async def test_batch_service_send_delete_and_visibility_semantics(service: QueueService) -> None:
    await service.create_queue(
        "batch", QueueConfigPatch(maximum_message_size=1024, receive_wait_time_seconds=0)
    )
    outcomes = await service.send_message_batch(
        "batch",
        [
            _message("first", attributes={"k": {"DataType": "String", "StringValue": "v"}}),
            _message("x" * 2000),
            _message("second"),
        ],
    )
    assert outcomes[0].sent is not None
    assert outcomes[1].sent is None
    assert outcomes[1].error is not None and outcomes[1].error.code == "InvalidParameterValue"
    assert outcomes[2].sent is not None

    received = await service.receive_messages("batch", max_messages=10)
    assert {message.body for message in received} == {"first", "second"}
    first = next(message for message in received if message.body == "first")
    assert first.attributes == {"k": {"DataType": "String", "StringValue": "v"}}
    second = next(message for message in received if message.body == "second")
    first_handle = first.receipt_handle or ""
    second_handle = second.receipt_handle or ""

    delete_outcomes = await service.delete_message_batch(
        "batch", [first_handle, first_handle, "bogus", second_handle]
    )
    assert delete_outcomes[0] is None
    assert delete_outcomes[1] is not None
    assert delete_outcomes[1].code == "ReceiptHandleIsInvalid"
    assert delete_outcomes[2] is not None
    assert delete_outcomes[2].code == "ReceiptHandleIsInvalid"
    assert delete_outcomes[3] is None
    assert await service.receive_messages("batch") == []

    await service.send_message("batch", _message("visibility"))
    claimed = (await service.receive_messages("batch"))[0]
    handle = claimed.receipt_handle or ""
    visibility_outcomes = await service.change_message_visibility_batch(
        "batch", [(handle, 0), ("bogus", 0)]
    )
    assert visibility_outcomes[0] is None
    assert visibility_outcomes[1] is not None
    assert visibility_outcomes[1].code == "ReceiptHandleIsInvalid"
    redelivered = await service.receive_messages("batch")
    assert len(redelivered) == 1
    assert redelivered[0].body == "visibility"


async def test_concurrent_receivers_do_not_claim_same_live_message(service: QueueService) -> None:
    await service.create_queue(
        "concurrent", QueueConfigPatch(visibility_timeout=30, receive_wait_time_seconds=0)
    )
    for index in range(30):
        await service.send_message("concurrent", _message(f"m-{index}"))

    batches = await asyncio.gather(
        *(service.receive_messages("concurrent", max_messages=5) for _ in range(8))
    )
    received = [message for batch in batches for message in batch]
    assert len(received) == 30
    assert len({message.id for message in received}) == 30
    assert await service.receive_messages("concurrent") == []

    await service.purge_queue("concurrent")
    assert await service.receive_messages("concurrent") == []


async def test_dead_lettering_at_receive_limit(service: QueueService) -> None:
    await service.create_queue("dlq", QueueConfigPatch(receive_wait_time_seconds=0))
    arn = "arn:aws:sqs:local:000000000000:dlq"
    await service.create_queue(
        "source",
        QueueConfigPatch(
            visibility_timeout=30,
            receive_wait_time_seconds=0,
            redrive_policy_set=True,
            redrive_target_arn=arn,
            max_receive_count=2,
        ),
    )
    await service.send_message(
        "source",
        _message("poison", attributes={"kind": {"DataType": "String", "StringValue": "bad"}}),
    )

    for expected_count in (1, 2):
        received = await service.receive_messages("source")
        assert len(received) == 1
        assert received[0].receive_count == expected_count
        handle = received[0].receipt_handle
        assert handle is not None
        await service.change_message_visibility("source", handle, 0)

    assert await service.receive_messages("source") == []
    _, source_counts = await service.get_queue_with_counts("source")
    assert source_counts.visible == source_counts.not_visible == 0

    dead = await service.receive_messages("dlq")
    assert len(dead) == 1
    assert dead[0].body == "poison"
    assert dead[0].attributes == {"kind": {"DataType": "String", "StringValue": "bad"}}
    assert dead[0].receive_count == 1
    assert await service.receive_messages("source") == []


async def test_purge_invalidates_inflight_receipts_and_preserves_new_messages(
    service: QueueService,
) -> None:
    await service.create_queue(
        "purge", QueueConfigPatch(visibility_timeout=30, receive_wait_time_seconds=0)
    )
    await service.send_message("purge", _message("old"))
    received = await service.receive_messages("purge")
    old_handle = received[0].receipt_handle or ""
    await service.purge_queue("purge")

    with pytest.raises(ReceiptHandleIsInvalid):
        await service.delete_message("purge", old_handle)
    with pytest.raises(ReceiptHandleIsInvalid):
        await service.change_message_visibility("purge", old_handle, 0)
    assert await service.receive_messages("purge") == []

    await service.send_message("purge", _message("new"))
    fresh = await service.receive_messages("purge")
    assert len(fresh) == 1
    assert fresh[0].body == "new"
    assert fresh[0].receive_count == 1


async def test_expired_messages_are_not_delivered_or_counted(
    service: QueueService, database: Database
) -> None:
    await service.create_queue("expiry", QueueConfigPatch(receive_wait_time_seconds=0))
    await service.send_message("expiry", _message("expired"))
    async with database.connection() as connection:
        async with connection.transaction():
            await connection.execute(
                "UPDATE messages "
                "SET sent_at = clock_timestamp() - INTERVAL '2 days', "
                "expires_at = clock_timestamp() - INTERVAL '1 day'"
            )
    assert await service.receive_messages("expiry") == []
    _, counts = await service.get_queue_with_counts("expiry")
    assert counts.visible == counts.not_visible == counts.delayed == 0


async def test_long_poll_wakes_on_send_through_notification(database: Database, settings) -> None:
    hub = SignalHub()
    notifier = Notifier(settings.database_url, hub)
    await notifier.start()
    awaited_settings = settings.model_copy(update={"poll_interval_seconds": 5.0})
    service = QueueService(database, awaited_settings, hub)
    try:
        await asyncio.sleep(0.2)
        await service.create_queue("live", QueueConfigPatch(receive_wait_time_seconds=10))
        waiting = asyncio.create_task(service.receive_messages("live", wait_seconds=5))
        await asyncio.sleep(0.2)
        started = asyncio.get_running_loop().time()
        await service.send_message("live", _message("wake"))
        messages = await asyncio.wait_for(waiting, timeout=2)
        elapsed = asyncio.get_running_loop().time() - started
        assert len(messages) == 1
        assert messages[0].body == "wake"
        assert elapsed < 1.5
    finally:
        await notifier.stop()


async def test_long_poll_times_out_without_messages(database: Database, settings) -> None:
    service = QueueService(database, settings, SignalHub())
    await service.create_queue("empty", QueueConfigPatch(receive_wait_time_seconds=0))
    loop = asyncio.get_running_loop()
    started = loop.time()
    assert await service.receive_messages("empty", wait_seconds=1) == []
    elapsed = loop.time() - started
    assert elapsed >= 0.9
    assert elapsed < 2.0
