from __future__ import annotations

import base64
import binascii
import json
import re
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from postgres_queue.errors import (
    InvalidAttributeName,
    InvalidAttributeValue,
    InvalidParameterValue,
    UnsupportedOperation,
)
from postgres_queue.models import QueueConfigPatch

ATTRIBUTE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
BATCH_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
FIFO_ATTRIBUTES = {
    "FifoQueue",
    "ContentBasedDeduplication",
    "DeduplicationScope",
    "FifoThroughputLimit",
}
SUPPORTED_QUEUE_ATTRIBUTES = {
    "VisibilityTimeout",
    "DelaySeconds",
    "MessageRetentionPeriod",
    "ReceiveMessageWaitTimeSeconds",
    "MaximumMessageSize",
    "RedrivePolicy",
}
READ_ONLY_QUEUE_ATTRIBUTES = {
    "QueueArn",
    "ApproximateNumberOfMessages",
    "ApproximateNumberOfMessagesNotVisible",
    "ApproximateNumberOfMessagesDelayed",
    "CreatedTimestamp",
    "LastModifiedTimestamp",
}


class AwsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, populate_by_name=True)


class MessageAttributeValue(AwsRequest):
    StringValue: str | None = None
    BinaryValue: str | None = None
    StringListValues: list[str] | None = None
    BinaryListValues: list[str] | None = None
    DataType: str

    @field_validator("DataType")
    @classmethod
    def _validate_data_type(cls, value: str) -> str:
        if not value or len(value) > 256:
            raise ValueError("DataType must be between 1 and 256 characters")
        logical = value.split(".", 1)[0]
        if logical not in {"String", "Number", "Binary"}:
            raise ValueError("DataType must start with String, Number, or Binary")
        return value


class SendMessageRequest(AwsRequest):
    QueueUrl: str
    MessageBody: str
    DelaySeconds: int | None = None
    MessageAttributes: dict[str, MessageAttributeValue] | None = None
    MessageSystemAttributes: dict[str, MessageAttributeValue] | None = None
    MessageDeduplicationId: str | None = None
    MessageGroupId: str | None = None


class SendMessageBatchRequestEntry(AwsRequest):
    Id: str
    MessageBody: str
    DelaySeconds: int | None = None
    MessageAttributes: dict[str, MessageAttributeValue] | None = None
    MessageSystemAttributes: dict[str, MessageAttributeValue] | None = None
    MessageDeduplicationId: str | None = None
    MessageGroupId: str | None = None


class SendMessageBatchRequest(AwsRequest):
    QueueUrl: str
    Entries: list[SendMessageBatchRequestEntry]


class ReceiveMessageRequest(AwsRequest):
    QueueUrl: str
    AttributeNames: list[str] | None = None
    MessageSystemAttributeNames: list[str] | None = None
    MessageAttributeNames: list[str] | None = None
    MaxNumberOfMessages: int | None = None
    VisibilityTimeout: int | None = None
    WaitTimeSeconds: int | None = None
    ReceiveRequestAttemptId: str | None = None


class DeleteMessageRequest(AwsRequest):
    QueueUrl: str
    ReceiptHandle: str


class DeleteMessageBatchRequestEntry(AwsRequest):
    Id: str
    ReceiptHandle: str


class DeleteMessageBatchRequest(AwsRequest):
    QueueUrl: str
    Entries: list[DeleteMessageBatchRequestEntry]


class ChangeMessageVisibilityRequest(AwsRequest):
    QueueUrl: str
    ReceiptHandle: str
    VisibilityTimeout: int


class ChangeMessageVisibilityBatchRequestEntry(AwsRequest):
    Id: str
    ReceiptHandle: str
    VisibilityTimeout: int


class ChangeMessageVisibilityBatchRequest(AwsRequest):
    QueueUrl: str
    Entries: list[ChangeMessageVisibilityBatchRequestEntry]


class CreateQueueRequest(AwsRequest):
    QueueName: str
    Attributes: dict[str, str] | None = None
    tags: dict[str, str] | None = None


class GetQueueUrlRequest(AwsRequest):
    QueueName: str
    QueueOwnerAWSAccountId: str | None = None


class ListQueuesRequest(AwsRequest):
    QueueNamePrefix: str | None = None
    NextToken: str | None = None
    MaxResults: int | None = None


class DeleteQueueRequest(AwsRequest):
    QueueUrl: str


class GetQueueAttributesRequest(AwsRequest):
    QueueUrl: str
    AttributeNames: list[str] | None = None


class SetQueueAttributesRequest(AwsRequest):
    QueueUrl: str
    Attributes: dict[str, str]


class PurgeQueueRequest(AwsRequest):
    QueueUrl: str


class ListDeadLetterSourceQueuesRequest(AwsRequest):
    QueueUrl: str
    NextToken: str | None = None
    MaxResults: int | None = None


class QueueAttributeError(ValueError):
    pass


def normalise_attributes(
    attributes: dict[str, MessageAttributeValue] | None,
) -> dict[str, dict[str, Any]]:
    if not attributes:
        return {}
    if len(attributes) > 100:
        raise InvalidParameterValue("A message can have at most 100 attributes.")

    result: dict[str, dict[str, Any]] = {}
    for name, value in attributes.items():
        _validate_attribute_name(name)
        data_type = value.DataType
        if value.StringListValues or value.BinaryListValues:
            raise UnsupportedOperation("List-valued message attributes are not supported.")
        if value.StringValue is not None and value.BinaryValue is not None:
            raise InvalidParameterValue(
                f"Message attribute {name!r} cannot have both StringValue and BinaryValue."
            )
        if value.StringValue is None and value.BinaryValue is None:
            raise InvalidParameterValue(f"Message attribute {name!r} has no value.")
        logical = data_type.split(".", 1)[0]
        if logical == "Binary":
            if value.BinaryValue is None:
                raise InvalidParameterValue(
                    f"Binary message attribute {name!r} requires BinaryValue."
                )
            try:
                decoded = base64.b64decode(value.BinaryValue, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise InvalidParameterValue(
                    f"Message attribute {name!r} has invalid base64 BinaryValue."
                ) from exc
            if not decoded:
                raise InvalidParameterValue(f"Message attribute {name!r} cannot be empty.")
            result[name] = {"DataType": data_type, "BinaryValue": value.BinaryValue}
        else:
            if value.StringValue is None or value.StringValue == "":
                raise InvalidParameterValue(
                    f"Message attribute {name!r} requires a non-empty StringValue."
                )
            if logical == "Number":
                try:
                    number = Decimal(value.StringValue)
                except InvalidOperation as exc:
                    raise InvalidParameterValue(
                        f"Message attribute {name!r} is not a valid Number."
                    ) from exc
                if not number.is_finite():
                    raise InvalidParameterValue(
                        f"Message attribute {name!r} is not a finite Number."
                    )
            result[name] = {"DataType": data_type, "StringValue": value.StringValue}
    return result


def _validate_attribute_name(name: str) -> None:
    if not (1 <= len(name) <= 256):
        raise InvalidParameterValue("Message attribute names must be 1 to 256 characters.")
    if not ATTRIBUTE_NAME_RE.fullmatch(name):
        raise InvalidParameterValue(f"Message attribute name {name!r} contains invalid characters.")
    if name.startswith((".", "-")) or name.endswith((".", "-")) or ".." in name:
        raise InvalidParameterValue(f"Message attribute name {name!r} is not valid.")
    lowered = name.lower()
    if lowered.startswith("aws.") or lowered.startswith("amazon."):
        raise InvalidParameterValue("Message attribute names cannot start with AWS. or Amazon.")


def validate_body(body: str) -> None:
    if not body:
        raise InvalidParameterValue("MessageBody must not be empty.")


def validate_delay(value: int | None) -> None:
    if value is not None and not 0 <= value <= 900:
        raise InvalidParameterValue("DelaySeconds must be between 0 and 900.")


def parse_queue_attributes(
    attributes: dict[str, str] | None,
) -> QueueConfigPatch:
    values: dict[str, str] = attributes or {}
    parsed: dict[str, int] = {}
    redrive_policy_set = False
    redrive_target_arn: str | None = None
    max_receive_count: int | None = None

    for name, raw_value in values.items():
        if name in FIFO_ATTRIBUTES:
            raise UnsupportedOperation(
                f"{name} is not supported; only standard queues are supported."
            )
        if name in {
            "Policy",
            "KmsMasterKeyId",
            "KmsDataKeyReusePeriodSeconds",
            "SqsManagedSseEnabled",
            "RedriveAllowPolicy",
        }:
            raise UnsupportedOperation(f"Queue attribute {name} is not supported.")
        if name not in SUPPORTED_QUEUE_ATTRIBUTES:
            raise InvalidAttributeName(name)

        if name == "RedrivePolicy":
            redrive_policy_set = True
            redrive_target_arn, max_receive_count = _parse_redrive_policy(raw_value)
            continue

        try:
            value = int(raw_value)
        except ValueError as exc:
            raise InvalidAttributeValue(f"{name} must be an integer.") from exc
        bounds = {
            "VisibilityTimeout": (0, 43_200),
            "DelaySeconds": (0, 900),
            "MessageRetentionPeriod": (60, 1_209_600),
            "ReceiveMessageWaitTimeSeconds": (0, 20),
            "MaximumMessageSize": (1_024, 1_048_576),
        }[name]
        if not bounds[0] <= value <= bounds[1]:
            raise InvalidAttributeValue(f"{name} must be between {bounds[0]} and {bounds[1]}.")
        parsed[name] = value

    return QueueConfigPatch(
        visibility_timeout=parsed.get("VisibilityTimeout"),
        delay_seconds=parsed.get("DelaySeconds"),
        message_retention_period=parsed.get("MessageRetentionPeriod"),
        receive_wait_time_seconds=parsed.get("ReceiveMessageWaitTimeSeconds"),
        maximum_message_size=parsed.get("MaximumMessageSize"),
        redrive_policy_set=redrive_policy_set,
        redrive_target_arn=redrive_target_arn,
        max_receive_count=max_receive_count,
    )


def _parse_redrive_policy(raw_value: str) -> tuple[str | None, int | None]:
    if raw_value.strip() in {"", "{}"}:
        return None, None
    try:
        policy = json.loads(raw_value)
    except json.JSONDecodeError as exc:
        raise InvalidAttributeValue("RedrivePolicy must be valid JSON.") from exc
    if not isinstance(policy, dict):
        raise InvalidAttributeValue("RedrivePolicy must be a JSON object.")
    if set(policy) - {"deadLetterTargetArn", "maxReceiveCount"}:
        raise InvalidAttributeValue("RedrivePolicy contains unsupported fields.")
    target = policy.get("deadLetterTargetArn")
    raw_count = policy.get("maxReceiveCount")
    if not isinstance(target, str) or not target:
        raise InvalidAttributeValue("RedrivePolicy requires deadLetterTargetArn.")
    if isinstance(raw_count, bool):
        raise InvalidAttributeValue("maxReceiveCount must be an integer.")
    if isinstance(raw_count, str):
        try:
            raw_count = int(raw_count)
        except ValueError as exc:
            raise InvalidAttributeValue("maxReceiveCount must be an integer.") from exc
    if not isinstance(raw_count, int) or not 1 <= raw_count <= 1000:
        raise InvalidAttributeValue("maxReceiveCount must be between 1 and 1000.")
    return target, raw_count


def validate_batch_ids(entries: list[Any], *, maximum: int = 10) -> None:
    from postgres_queue.errors import SqsError

    if not entries:
        raise SqsError("EmptyBatchRequest", "The batch request cannot be empty.")
    if len(entries) > maximum:
        raise SqsError(
            "TooManyEntriesInBatchRequest",
            f"A batch request can contain at most {maximum} entries.",
        )
    ids: list[str] = []
    for entry in entries:
        entry_id = entry.Id
        if not isinstance(entry_id, str) or not BATCH_ID_RE.fullmatch(entry_id):
            raise SqsError("InvalidBatchEntryId", "A batch entry Id is invalid.")
        ids.append(entry_id)
    if len(ids) != len(set(ids)):
        raise SqsError("BatchEntryIdsNotDistinct", "Two or more batch entries have the same Id.")


def validate_queue_name(name: str) -> None:
    if name.endswith(".fifo"):
        raise UnsupportedOperation("FIFO queues are not supported.")
    from postgres_queue.config import QUEUE_NAME_RE

    if not QUEUE_NAME_RE.fullmatch(name):
        raise InvalidParameterValue(
            "Queue names must be 1 to 80 characters and use only letters, digits, '-' and '_'."
        )
