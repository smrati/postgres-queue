from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import BaseModel, ValidationError

from postgres_queue.checksums import md5_of_attributes, md5_of_body
from postgres_queue.config import QUEUE_NAME_RE, Settings
from postgres_queue.errors import (
    InvalidAddress,
    InvalidAttributeName,
    InvalidParameterValue,
    QueueDoesNotExist,
    SqsError,
    UnsupportedOperation,
)
from postgres_queue.models import (
    MessageInput,
    MessageRecord,
    QueueCounts,
    QueueRecord,
)
from postgres_queue.protocol.schemas import (
    READ_ONLY_QUEUE_ATTRIBUTES,
    SUPPORTED_QUEUE_ATTRIBUTES,
    ChangeMessageVisibilityBatchRequest,
    ChangeMessageVisibilityRequest,
    CreateQueueRequest,
    DeleteMessageBatchRequest,
    DeleteMessageRequest,
    DeleteQueueRequest,
    GetQueueAttributesRequest,
    GetQueueUrlRequest,
    ListDeadLetterSourceQueuesRequest,
    ListQueuesRequest,
    PurgeQueueRequest,
    ReceiveMessageRequest,
    SendMessageBatchRequest,
    SendMessageRequest,
    SetQueueAttributesRequest,
    normalise_attributes,
    parse_queue_attributes,
    validate_batch_ids,
    validate_body,
    validate_delay,
    validate_queue_name,
)
from postgres_queue.service.queues import QueueService

Handler = Callable[[Any, QueueService, Settings, str], Awaitable[dict[str, Any]]]

ACTION_MODELS: dict[str, type[BaseModel]] = {
    "CreateQueue": CreateQueueRequest,
    "GetQueueUrl": GetQueueUrlRequest,
    "ListQueues": ListQueuesRequest,
    "DeleteQueue": DeleteQueueRequest,
    "GetQueueAttributes": GetQueueAttributesRequest,
    "SetQueueAttributes": SetQueueAttributesRequest,
    "PurgeQueue": PurgeQueueRequest,
    "ListDeadLetterSourceQueues": ListDeadLetterSourceQueuesRequest,
    "SendMessage": SendMessageRequest,
    "SendMessageBatch": SendMessageBatchRequest,
    "ReceiveMessage": ReceiveMessageRequest,
    "DeleteMessage": DeleteMessageRequest,
    "DeleteMessageBatch": DeleteMessageBatchRequest,
    "ChangeMessageVisibility": ChangeMessageVisibilityRequest,
    "ChangeMessageVisibilityBatch": ChangeMessageVisibilityBatchRequest,
}

SYSTEM_ATTRIBUTE_NAMES = {
    "ApproximateReceiveCount",
    "ApproximateFirstReceiveTimestamp",
    "SentTimestamp",
    "SenderId",
}


async def dispatch(
    action: str,
    payload: dict[str, Any],
    *,
    service: QueueService,
    settings: Settings,
    access_key_id: str,
) -> dict[str, Any]:
    model = ACTION_MODELS.get(action)
    if model is None:
        raise UnsupportedOperation(f"The action {action} is not supported by this service.")
    try:
        request = model.model_validate(payload)
    except ValidationError as exc:
        raise _validation_error(exc) from exc
    handler = HANDLERS[action]
    return await handler(request, service, settings, access_key_id)


def _validation_error(exc: ValidationError) -> SqsError:
    first = exc.errors()[0]
    location = ".".join(str(item) for item in first["loc"])
    message = first["msg"]
    if first["type"] == "missing":
        return SqsError("MissingParameter", f"The request must contain the parameter {location}.")
    return InvalidParameterValue(f"{location}: {message}" if location else message)


# ----------------------------------------------------------------------
# URL and attribute helpers
# ----------------------------------------------------------------------


def _queue_name(queue_url: str, settings: Settings) -> str:
    prefix = f"{settings.public_url}/{settings.account_id}/"
    if not queue_url.startswith(prefix):
        raise InvalidAddress()
    name = queue_url.removeprefix(prefix)
    if "/" in name or not QUEUE_NAME_RE.fullmatch(name):
        raise InvalidAddress()
    return name


def _encode_token(cursor: str) -> str:
    return base64.urlsafe_b64encode(cursor.encode("utf-8")).decode("ascii").rstrip("=")


def _decode_token(token: str | None) -> str | None:
    if token is None:
        return None
    try:
        padded = token + "=" * (-len(token) % 4)
        cursor = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise InvalidParameterValue("NextToken is invalid.") from exc
    if not cursor or not QUEUE_NAME_RE.fullmatch(cursor):
        raise InvalidParameterValue("NextToken is invalid.")
    return cursor


def _page_size(max_results: int | None) -> int:
    if max_results is None:
        return 1000
    if not 1 <= max_results <= 1000:
        raise InvalidParameterValue("MaxResults must be between 1 and 1000.")
    return max_results


def _queue_attributes(
    queue: QueueRecord,
    counts: QueueCounts,
    requested: list[str] | None,
    settings: Settings,
) -> dict[str, str]:
    available = SUPPORTED_QUEUE_ATTRIBUTES | READ_ONLY_QUEUE_ATTRIBUTES
    all_attributes: dict[str, str] = {
        "VisibilityTimeout": str(queue.config.visibility_timeout),
        "DelaySeconds": str(queue.config.delay_seconds),
        "MessageRetentionPeriod": str(queue.config.message_retention_period),
        "ReceiveMessageWaitTimeSeconds": str(queue.config.receive_wait_time_seconds),
        "MaximumMessageSize": str(queue.config.maximum_message_size),
        "QueueArn": settings.queue_arn(queue.name),
        "ApproximateNumberOfMessages": str(counts.visible),
        "ApproximateNumberOfMessagesNotVisible": str(counts.not_visible),
        "ApproximateNumberOfMessagesDelayed": str(counts.delayed),
        "CreatedTimestamp": str(int(queue.created_at.timestamp())),
        "LastModifiedTimestamp": str(int(queue.modified_at.timestamp())),
    }
    if queue.config.redrive_target_arn is not None:
        all_attributes["RedrivePolicy"] = json.dumps(
            {
                "deadLetterTargetArn": queue.config.redrive_target_arn,
                "maxReceiveCount": queue.config.max_receive_count,
            },
            separators=(",", ":"),
        )

    if not requested:
        return {}
    if "All" in requested:
        return all_attributes
    for name in requested:
        if name not in available:
            raise InvalidAttributeName(name)
    return {name: all_attributes[name] for name in requested if name in all_attributes}


# ----------------------------------------------------------------------
# Queue operations
# ----------------------------------------------------------------------


async def _create_queue(
    request: CreateQueueRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    validate_queue_name(request.QueueName)
    if request.tags is not None:
        raise UnsupportedOperation("Queue tags are not supported.")
    patch = parse_queue_attributes(request.Attributes)
    queue = await service.create_queue(request.QueueName, patch)
    return {"QueueUrl": settings.queue_url(queue.name)}


async def _get_queue_url(
    request: GetQueueUrlRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    validate_queue_name(request.QueueName)
    if (
        request.QueueOwnerAWSAccountId is not None
        and request.QueueOwnerAWSAccountId != settings.account_id
    ):
        raise QueueDoesNotExist()
    queue = await service.get_queue(request.QueueName)
    return {"QueueUrl": settings.queue_url(queue.name)}


async def _list_queues(
    request: ListQueuesRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    prefix = request.QueueNamePrefix
    if prefix is not None and prefix != "" and not QUEUE_NAME_RE.fullmatch(prefix):
        raise InvalidParameterValue("QueueNamePrefix is not valid.")
    max_results = _page_size(request.MaxResults)
    after = _decode_token(request.NextToken)
    names, next_cursor = await service.list_queues(prefix, after=after, max_results=max_results)
    result: dict[str, Any] = {}
    if names:
        result["QueueUrls"] = [settings.queue_url(name) for name in names]
    if next_cursor is not None:
        result["NextToken"] = _encode_token(next_cursor)
    return result


async def _delete_queue(
    request: DeleteQueueRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    await service.delete_queue(_queue_name(request.QueueUrl, settings))
    return {}


async def _get_queue_attributes(
    request: GetQueueAttributesRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    name = _queue_name(request.QueueUrl, settings)
    queue, counts = await service.get_queue_with_counts(name)
    attributes = _queue_attributes(queue, counts, request.AttributeNames, settings)
    return {"Attributes": attributes} if attributes else {}


async def _set_queue_attributes(
    request: SetQueueAttributesRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    name = _queue_name(request.QueueUrl, settings)
    patch = parse_queue_attributes(request.Attributes)
    await service.set_queue_attributes(name, patch)
    return {}


async def _purge_queue(
    request: PurgeQueueRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    await service.purge_queue(_queue_name(request.QueueUrl, settings))
    return {}


async def _list_dead_letter_source_queues(
    request: ListDeadLetterSourceQueuesRequest,
    service: QueueService,
    settings: Settings,
    _: str,
) -> dict[str, Any]:
    name = _queue_name(request.QueueUrl, settings)
    max_results = _page_size(request.MaxResults)
    after = _decode_token(request.NextToken)
    names, next_cursor = await service.list_dead_letter_source_queues(
        name, after=after, max_results=max_results
    )
    result: dict[str, Any] = {
        "queueUrls": [settings.queue_url(source_name) for source_name in names]
    }
    if next_cursor is not None:
        result["NextToken"] = _encode_token(next_cursor)
    return result


# ----------------------------------------------------------------------
# Message operations
# ----------------------------------------------------------------------


def _message_input(
    *,
    queue_url: str,
    body: str,
    delay_seconds: int | None,
    attributes: Any,
    settings: Settings,
    sender_id: str,
    message_system_attributes: Any = None,
    message_deduplication_id: str | None = None,
    message_group_id: str | None = None,
) -> tuple[str, MessageInput]:
    if message_deduplication_id is not None or message_group_id is not None:
        raise UnsupportedOperation(
            "MessageDeduplicationId and MessageGroupId are not supported for standard queues."
        )
    if message_system_attributes is not None:
        raise UnsupportedOperation("MessageSystemAttributes are not supported.")
    validate_body(body)
    validate_delay(delay_seconds)
    normalised = normalise_attributes(attributes)
    return (
        _queue_name(queue_url, settings),
        MessageInput(
            body=body,
            attributes=normalised,
            delay_seconds=delay_seconds,
            sender_id=sender_id,
        ),
    )


async def _send_message(
    request: SendMessageRequest, service: QueueService, settings: Settings, access_key_id: str
) -> dict[str, Any]:
    queue_name, message = _message_input(
        queue_url=request.QueueUrl,
        body=request.MessageBody,
        delay_seconds=request.DelaySeconds,
        attributes=request.MessageAttributes,
        settings=settings,
        sender_id=access_key_id,
        message_system_attributes=request.MessageSystemAttributes,
        message_deduplication_id=request.MessageDeduplicationId,
        message_group_id=request.MessageGroupId,
    )
    sent = await service.send_message(queue_name, message)
    result: dict[str, Any] = {
        "MessageId": str(sent.id),
        "MD5OfMessageBody": sent.md5_of_body,
    }
    if sent.md5_of_attributes is not None:
        result["MD5OfMessageAttributes"] = sent.md5_of_attributes
    return result


def _failed_entry(entry_id: str, error: SqsError) -> dict[str, Any]:
    return {
        "Id": entry_id,
        "SenderFault": error.sender_fault,
        "Code": error.code,
        "Message": error.message,
    }


async def _send_message_batch(
    request: SendMessageBatchRequest,
    service: QueueService,
    settings: Settings,
    access_key_id: str,
) -> dict[str, Any]:
    validate_batch_ids(request.Entries)
    queue_name = _queue_name(request.QueueUrl, settings)
    results: list[tuple[str, SqsError | None, dict[str, Any] | None]] = []
    messages: list[MessageInput] = []
    valid_positions: list[int] = []
    for entry in request.Entries:
        try:
            _, message = _message_input(
                queue_url=request.QueueUrl,
                body=entry.MessageBody,
                delay_seconds=entry.DelaySeconds,
                attributes=entry.MessageAttributes,
                settings=settings,
                sender_id=access_key_id,
                message_system_attributes=entry.MessageSystemAttributes,
                message_deduplication_id=entry.MessageDeduplicationId,
                message_group_id=entry.MessageGroupId,
            )
        except SqsError as error:
            results.append((entry.Id, error, None))
        else:
            valid_positions.append(len(results))
            results.append((entry.Id, None, None))
            messages.append(message)

    outcomes = await service.send_message_batch(queue_name, messages)
    for position, outcome in zip(valid_positions, outcomes, strict=True):
        entry_id = results[position][0]
        if outcome.error is not None:
            results[position] = (entry_id, outcome.error, None)
            continue
        assert outcome.sent is not None
        success: dict[str, Any] = {
            "Id": entry_id,
            "MessageId": str(outcome.sent.id),
            "MD5OfMessageBody": outcome.sent.md5_of_body,
        }
        if outcome.sent.md5_of_attributes is not None:
            success["MD5OfMessageAttributes"] = outcome.sent.md5_of_attributes
        results[position] = (entry_id, None, success)

    successful = [payload for _, error, payload in results if error is None and payload is not None]
    failed = [_failed_entry(entry_id, error) for entry_id, error, _ in results if error is not None]
    return {"Successful": successful, "Failed": failed}


def _selected_message_attribute_names(
    requested: list[str] | None, available: dict[str, Any]
) -> dict[str, Any]:
    if not requested:
        return {}
    if "All" in requested:
        return dict(available)
    selected: dict[str, Any] = {}
    for pattern in requested:
        if pattern.endswith(".*"):
            prefix = pattern[:-2] + "."
            for name, value in available.items():
                if name.startswith(prefix):
                    selected[name] = value
        elif pattern in available:
            selected[pattern] = available[pattern]
    return selected


def _received_message(
    message: MessageRecord,
    *,
    system_attribute_names: list[str],
    message_attribute_names: list[str],
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "MessageId": str(message.id),
        "ReceiptHandle": message.receipt_handle or "",
        "MD5OfBody": md5_of_body(message.body),
        "Body": message.body,
    }
    wanted_system: set[str] = set()
    if "All" in system_attribute_names:
        wanted_system = set(SYSTEM_ATTRIBUTE_NAMES)
    else:
        wanted_system = set(system_attribute_names) & SYSTEM_ATTRIBUTE_NAMES
    if wanted_system:
        attributes: dict[str, str] = {}
        if "ApproximateReceiveCount" in wanted_system:
            attributes["ApproximateReceiveCount"] = str(message.receive_count)
        if "SentTimestamp" in wanted_system:
            attributes["SentTimestamp"] = str(int(message.sent_at.timestamp() * 1000))
        if (
            "ApproximateFirstReceiveTimestamp" in wanted_system
            and message.first_received_at is not None
        ):
            attributes["ApproximateFirstReceiveTimestamp"] = str(
                int(message.first_received_at.timestamp() * 1000)
            )
        if "SenderId" in wanted_system:
            attributes["SenderId"] = message.sender_id
        if attributes:
            result["Attributes"] = attributes

    if message.attributes:
        result["MD5OfMessageAttributes"] = md5_of_attributes(message.attributes)
        selected = _selected_message_attribute_names(message_attribute_names, message.attributes)
        if selected:
            result["MessageAttributes"] = selected
    return result


async def _receive_message(
    request: ReceiveMessageRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    if request.ReceiveRequestAttemptId is not None:
        raise UnsupportedOperation("ReceiveRequestAttemptId is not supported.")
    max_messages = request.MaxNumberOfMessages if request.MaxNumberOfMessages is not None else 1
    if not 1 <= max_messages <= 10:
        raise InvalidParameterValue("MaxNumberOfMessages must be between 1 and 10.")
    if request.VisibilityTimeout is not None and not 0 <= request.VisibilityTimeout <= 43_200:
        raise InvalidParameterValue("VisibilityTimeout must be between 0 and 43200.")
    if request.WaitTimeSeconds is not None and not 0 <= request.WaitTimeSeconds <= 20:
        raise InvalidParameterValue("WaitTimeSeconds must be between 0 and 20.")
    queue_name = _queue_name(request.QueueUrl, settings)
    messages = await service.receive_messages(
        queue_name,
        max_messages=max_messages,
        visibility_timeout=request.VisibilityTimeout,
        wait_seconds=request.WaitTimeSeconds,
    )
    system_names = (request.AttributeNames or []) + (request.MessageSystemAttributeNames or [])
    message_attribute_names = request.MessageAttributeNames or []
    rendered = [
        _received_message(
            message,
            system_attribute_names=system_names,
            message_attribute_names=message_attribute_names,
        )
        for message in messages
    ]
    return {"Messages": rendered} if rendered else {}


async def _delete_message(
    request: DeleteMessageRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    if not request.ReceiptHandle:
        raise InvalidParameterValue("ReceiptHandle must not be empty.")
    await service.delete_message(_queue_name(request.QueueUrl, settings), request.ReceiptHandle)
    return {}


async def _delete_message_batch(
    request: DeleteMessageBatchRequest, service: QueueService, settings: Settings, _: str
) -> dict[str, Any]:
    validate_batch_ids(request.Entries)
    queue_name = _queue_name(request.QueueUrl, settings)
    results: list[tuple[str, SqsError | None]] = []
    handles: list[str] = []
    valid_positions: list[int] = []
    for entry in request.Entries:
        if not entry.ReceiptHandle:
            results.append((entry.Id, InvalidParameterValue("ReceiptHandle must not be empty.")))
        else:
            valid_positions.append(len(results))
            results.append((entry.Id, None))
            handles.append(entry.ReceiptHandle)

    outcomes = await service.delete_message_batch(queue_name, handles)
    for position, outcome in zip(valid_positions, outcomes, strict=True):
        results[position] = (results[position][0], outcome)

    successful = [{"Id": entry_id} for entry_id, error in results if error is None]
    failed = [_failed_entry(entry_id, error) for entry_id, error in results if error is not None]
    return {"Successful": successful, "Failed": failed}


async def _change_message_visibility(
    request: ChangeMessageVisibilityRequest,
    service: QueueService,
    settings: Settings,
    _: str,
) -> dict[str, Any]:
    if not 0 <= request.VisibilityTimeout <= 43_200:
        raise InvalidParameterValue("VisibilityTimeout must be between 0 and 43200.")
    if not request.ReceiptHandle:
        raise InvalidParameterValue("ReceiptHandle must not be empty.")
    await service.change_message_visibility(
        _queue_name(request.QueueUrl, settings),
        request.ReceiptHandle,
        request.VisibilityTimeout,
    )
    return {}


async def _change_message_visibility_batch(
    request: ChangeMessageVisibilityBatchRequest,
    service: QueueService,
    settings: Settings,
    _: str,
) -> dict[str, Any]:
    validate_batch_ids(request.Entries)
    queue_name = _queue_name(request.QueueUrl, settings)
    results: list[tuple[str, SqsError | None]] = []
    entries: list[tuple[str, int]] = []
    valid_positions: list[int] = []
    for entry in request.Entries:
        if not 0 <= entry.VisibilityTimeout <= 43_200:
            results.append(
                (entry.Id, InvalidParameterValue("VisibilityTimeout must be between 0 and 43200."))
            )
        elif not entry.ReceiptHandle:
            results.append((entry.Id, InvalidParameterValue("ReceiptHandle must not be empty.")))
        else:
            valid_positions.append(len(results))
            results.append((entry.Id, None))
            entries.append((entry.ReceiptHandle, entry.VisibilityTimeout))

    outcomes = await service.change_message_visibility_batch(queue_name, entries)
    for position, outcome in zip(valid_positions, outcomes, strict=True):
        results[position] = (results[position][0], outcome)

    successful = [{"Id": entry_id} for entry_id, error in results if error is None]
    failed = [_failed_entry(entry_id, error) for entry_id, error in results if error is not None]
    return {"Successful": successful, "Failed": failed}


HANDLERS: dict[str, Handler] = {
    "CreateQueue": _create_queue,
    "GetQueueUrl": _get_queue_url,
    "ListQueues": _list_queues,
    "DeleteQueue": _delete_queue,
    "GetQueueAttributes": _get_queue_attributes,
    "SetQueueAttributes": _set_queue_attributes,
    "PurgeQueue": _purge_queue,
    "ListDeadLetterSourceQueues": _list_dead_letter_source_queues,
    "SendMessage": _send_message,
    "SendMessageBatch": _send_message_batch,
    "ReceiveMessage": _receive_message,
    "DeleteMessage": _delete_message,
    "DeleteMessageBatch": _delete_message_batch,
    "ChangeMessageVisibility": _change_message_visibility,
    "ChangeMessageVisibilityBatch": _change_message_visibility_batch,
}
