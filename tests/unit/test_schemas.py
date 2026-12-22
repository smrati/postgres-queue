from __future__ import annotations

import base64
import json

import pytest

from postgres_queue.errors import InvalidAttributeName, InvalidAttributeValue, UnsupportedOperation
from postgres_queue.models import QueueConfigPatch
from postgres_queue.protocol.schemas import (
    MessageAttributeValue,
    normalise_attributes,
    parse_queue_attributes,
)


def test_parse_default_like_patch() -> None:
    patch = parse_queue_attributes({"VisibilityTimeout": "45", "DelaySeconds": "3"})
    assert patch.visibility_timeout == 45
    assert patch.delay_seconds == 3
    assert patch.message_retention_period is None


def test_parse_redrive_policy_accepts_string_or_number_count() -> None:
    target = "arn:aws:sqs:local:000000000000:dlq"
    numeric = parse_queue_attributes(
        {"RedrivePolicy": json.dumps({"deadLetterTargetArn": target, "maxReceiveCount": 3})}
    )
    stringly = parse_queue_attributes(
        {"RedrivePolicy": json.dumps({"deadLetterTargetArn": target, "maxReceiveCount": "3"})}
    )
    assert numeric.redrive_policy_set
    assert numeric.redrive_target_arn == target
    assert numeric.max_receive_count == 3
    assert stringly == numeric


def test_parse_redrive_policy_clear() -> None:
    patch = parse_queue_attributes({"RedrivePolicy": ""})
    assert patch.redrive_policy_set
    assert patch.redrive_target_arn is None
    assert patch.max_receive_count is None


@pytest.mark.parametrize(
    ("attributes", "error"),
    [
        ({"FifoQueue": "true"}, UnsupportedOperation),
        ({"Policy": "{}"}, UnsupportedOperation),
        ({"Unknown": "1"}, InvalidAttributeName),
        ({"VisibilityTimeout": "not-a-number"}, InvalidAttributeValue),
        ({"VisibilityTimeout": "50000"}, InvalidAttributeValue),
        ({"RedrivePolicy": "{bad"}, InvalidAttributeValue),
        ({"RedrivePolicy": json.dumps({"deadLetterTargetArn": "x"})}, InvalidAttributeValue),
    ],
)
def test_invalid_queue_attributes(attributes: dict[str, str], error: type[Exception]) -> None:
    with pytest.raises(error):
        parse_queue_attributes(attributes)


def test_normalise_message_attributes() -> None:
    binary = base64.b64encode(b"\x00\x01").decode()
    normalised = normalise_attributes(
        {
            "text": MessageAttributeValue(DataType="String", StringValue="hello"),
            "number": MessageAttributeValue(DataType="Number.int", StringValue="12.5"),
            "binary": MessageAttributeValue(DataType="Binary", BinaryValue=binary),
        }
    )
    assert normalised["text"] == {"DataType": "String", "StringValue": "hello"}
    assert normalised["number"] == {"DataType": "Number.int", "StringValue": "12.5"}
    assert normalised["binary"] == {"DataType": "Binary", "BinaryValue": binary}


@pytest.mark.parametrize(
    "attributes",
    [
        {"bad name": MessageAttributeValue(DataType="String", StringValue="x")},
        {"AWS.secret": MessageAttributeValue(DataType="String", StringValue="x")},
        {"missing": MessageAttributeValue(DataType="String")},
        {"both": MessageAttributeValue(DataType="String", StringValue="x", BinaryValue="eA==")},
        {"badbinary": MessageAttributeValue(DataType="Binary", BinaryValue="not base64!")},
        {"badnumber": MessageAttributeValue(DataType="Number", StringValue="NaN")},
        {
            "list": MessageAttributeValue(
                DataType="String", StringValue="x", StringListValues=["other"]
            )
        },
    ],
)
def test_invalid_message_attributes(attributes: dict[str, MessageAttributeValue]) -> None:
    with pytest.raises(Exception) as exc_info:
        normalise_attributes(attributes)
    assert isinstance(exc_info.value, (InvalidAttributeValue, UnsupportedOperation)) or hasattr(
        exc_info.value, "code"
    )


def test_unsupported_list_attributes_raise_unsupported() -> None:
    with pytest.raises(UnsupportedOperation):
        normalise_attributes(
            {
                "list": MessageAttributeValue(
                    DataType="String", StringValue="x", StringListValues=["other"]
                )
            }
        )


def test_create_patch_can_be_empty() -> None:
    assert parse_queue_attributes(None) == QueueConfigPatch()
