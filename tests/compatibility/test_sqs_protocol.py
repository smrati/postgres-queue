from __future__ import annotations

import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from tests.conftest import ACCESS_KEY, SECRET_KEY, LiveService, running_service


def _assert_error(callable_, code: str) -> ClientError:
    with pytest.raises(ClientError) as exc_info:
        callable_()
    assert exc_info.value.response["Error"]["Code"] == code
    return exc_info.value


def test_queue_lifecycle_and_attributes(sqs) -> None:
    created = sqs.create_queue(
        QueueName="alpha",
        Attributes={
            "VisibilityTimeout": "45",
            "DelaySeconds": "2",
            "MessageRetentionPeriod": "120",
            "ReceiveMessageWaitTimeSeconds": "1",
            "MaximumMessageSize": "2048",
        },
    )
    queue_url = created["QueueUrl"]
    assert queue_url.endswith("/000000000000/alpha")
    _assert_error(lambda: sqs.create_queue(QueueName="alpha"), "QueueNameExists")
    _assert_error(
        lambda: sqs.create_queue(QueueName="alpha", Attributes={"VisibilityTimeout": "46"}),
        "QueueNameExists",
    )

    assert sqs.get_queue_url(QueueName="alpha")["QueueUrl"] == queue_url
    attributes = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])["Attributes"]
    assert attributes["VisibilityTimeout"] == "45"
    assert attributes["DelaySeconds"] == "2"
    assert attributes["MessageRetentionPeriod"] == "120"
    assert attributes["ReceiveMessageWaitTimeSeconds"] == "1"
    assert attributes["MaximumMessageSize"] == "2048"
    assert attributes["QueueArn"] == "arn:aws:sqs:local:000000000000:alpha"
    assert attributes["ApproximateNumberOfMessages"] == "0"
    assert float(attributes["CreatedTimestamp"]) > 0

    sqs.set_queue_attributes(
        QueueUrl=queue_url,
        Attributes={"VisibilityTimeout": "60", "ReceiveMessageWaitTimeSeconds": "0"},
    )
    attributes = sqs.get_queue_attributes(
        QueueUrl=queue_url, AttributeNames=["VisibilityTimeout", "ReceiveMessageWaitTimeSeconds"]
    )["Attributes"]
    assert attributes == {"VisibilityTimeout": "60", "ReceiveMessageWaitTimeSeconds": "0"}

    sqs.purge_queue(QueueUrl=queue_url)
    sqs.delete_queue(QueueUrl=queue_url)
    _assert_error(lambda: sqs.get_queue_url(QueueName="alpha"), "QueueDoesNotExist")
    recreated = sqs.create_queue(QueueName="alpha")["QueueUrl"]
    assert recreated == queue_url
    sqs.delete_queue(QueueUrl=recreated)


def test_list_queues_pagination_and_prefix(sqs) -> None:
    for name in ["team_a", "team_b", "team_c", "other"]:
        sqs.create_queue(QueueName=name)
    first = sqs.list_queues(QueueNamePrefix="team_", MaxResults=2)
    assert len(first["QueueUrls"]) == 2
    assert "NextToken" in first
    second = sqs.list_queues(QueueNamePrefix="team_", MaxResults=2, NextToken=first["NextToken"])
    assert len(second["QueueUrls"]) == 1
    assert "NextToken" not in second
    names = {url.rsplit("/", 1)[-1] for url in first["QueueUrls"] + second["QueueUrls"]}
    assert names == {"team_a", "team_b", "team_c"}
    assert all(url.startswith("http://") for url in first["QueueUrls"])
    _assert_error(lambda: sqs.get_queue_url(QueueName="missing"), "QueueDoesNotExist")


def test_send_receive_attributes_visibility_and_delete(sqs) -> None:
    queue_url = sqs.create_queue(QueueName="messages", Attributes={"VisibilityTimeout": "1"})[
        "QueueUrl"
    ]
    sent = sqs.send_message(
        QueueUrl=queue_url,
        MessageBody="hello",
        DelaySeconds=0,
        MessageAttributes={
            "text": {"DataType": "String", "StringValue": "value"},
            "number": {"DataType": "Number.int", "StringValue": "42"},
            "binary": {"DataType": "Binary", "BinaryValue": b"\x00\x01binary"},
        },
    )
    assert sent["MD5OfMessageBody"] == "5d41402abc4b2a76b9719d911017c592"
    assert len(sent["MD5OfMessageAttributes"]) == 32
    message_id = sent["MessageId"]

    received = sqs.receive_message(
        QueueUrl=queue_url,
        MessageSystemAttributeNames=["All"],
        MessageAttributeNames=["All"],
    )["Messages"]
    assert len(received) == 1
    message = received[0]
    assert message["MessageId"] == message_id
    assert message["Body"] == "hello"
    assert message["MD5OfBody"] == sent["MD5OfMessageBody"]
    assert message["MD5OfMessageAttributes"] == sent["MD5OfMessageAttributes"]
    assert message["MessageAttributes"]["text"] == {
        "StringValue": "value",
        "DataType": "String",
    }
    assert message["MessageAttributes"]["number"]["StringValue"] == "42"
    assert message["MessageAttributes"]["binary"]["BinaryValue"] == b"\x00\x01binary"
    assert message["Attributes"]["ApproximateReceiveCount"] == "1"
    assert message["Attributes"]["SenderId"] == ACCESS_KEY
    assert message["Attributes"]["SentTimestamp"].isdigit()
    assert message["Attributes"]["ApproximateFirstReceiveTimestamp"].isdigit()
    handle = message["ReceiptHandle"]

    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)
    counts = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ],
    )["Attributes"]
    assert counts["ApproximateNumberOfMessages"] == "0"
    assert counts["ApproximateNumberOfMessagesNotVisible"] == "1"

    time.sleep(1.1)
    again = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
    assert again["MessageId"] == message_id
    assert again["ReceiptHandle"] != handle
    _assert_error(
        lambda: sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=handle),
        "ReceiptHandleIsInvalid",
    )
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=again["ReceiptHandle"])
    _assert_error(
        lambda: sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=again["ReceiptHandle"]),
        "ReceiptHandleIsInvalid",
    )
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)


def test_change_visibility_and_message_delay(sqs) -> None:
    queue_url = sqs.create_queue(QueueName="visibility")["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody="later", DelaySeconds=1)
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)
    time.sleep(1.1)
    first = sqs.receive_message(QueueUrl=queue_url, VisibilityTimeout=30)["Messages"][0]
    sqs.change_message_visibility(
        QueueUrl=queue_url,
        ReceiptHandle=first["ReceiptHandle"],
        VisibilityTimeout=0,
    )
    second = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
    assert second["MessageId"] == first["MessageId"]
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=second["ReceiptHandle"])
    _assert_error(
        lambda: sqs.change_message_visibility(
            QueueUrl=queue_url, ReceiptHandle=first["ReceiptHandle"], VisibilityTimeout=10
        ),
        "ReceiptHandleIsInvalid",
    )


def test_purge_invalidates_handles_and_keeps_new_messages(sqs) -> None:
    queue_url = sqs.create_queue(QueueName="purge")["QueueUrl"]
    sqs.send_message(QueueUrl=queue_url, MessageBody="old")
    handle = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]["ReceiptHandle"]
    sqs.purge_queue(QueueUrl=queue_url)
    _assert_error(
        lambda: sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=handle),
        "ReceiptHandleIsInvalid",
    )
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)
    sqs.send_message(QueueUrl=queue_url, MessageBody="new")
    message = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
    assert message["Body"] == "new"


def test_batch_operations_and_partial_failures(sqs) -> None:
    queue_url = sqs.create_queue(QueueName="batches")["QueueUrl"]
    send_result = sqs.send_message_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "one", "MessageBody": "first"},
            {
                "Id": "two",
                "MessageBody": "second",
                "MessageAttributes": {"k": {"DataType": "String", "StringValue": "v"}},
            },
            {"Id": "bad", "MessageBody": ""},
        ],
    )
    assert {entry["Id"] for entry in send_result["Successful"]} == {"one", "two"}
    assert len(send_result["Failed"]) == 1
    failed = send_result["Failed"][0]
    assert failed["Id"] == "bad"
    assert failed["SenderFault"] is True
    assert failed["Code"] == "InvalidParameterValue"

    messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)["Messages"]
    assert len(messages) == 2
    handles = {message["Body"]: message["ReceiptHandle"] for message in messages}

    delete_result = sqs.delete_message_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "good", "ReceiptHandle": handles["first"]},
            {"Id": "bad", "ReceiptHandle": "not-a-real-handle"},
        ],
    )
    assert [entry["Id"] for entry in delete_result["Successful"]] == ["good"]
    assert delete_result["Failed"][0]["Code"] == "ReceiptHandleIsInvalid"

    visibility_result = sqs.change_message_visibility_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "good", "ReceiptHandle": handles["second"], "VisibilityTimeout": 0},
            {"Id": "bad", "ReceiptHandle": "not-a-real-handle", "VisibilityTimeout": 0},
        ],
    )
    assert [entry["Id"] for entry in visibility_result["Successful"]] == ["good"]
    assert visibility_result["Failed"][0]["Code"] == "ReceiptHandleIsInvalid"
    redelivered = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
    assert redelivered["Body"] == "second"

    _assert_error(
        lambda: sqs.send_message_batch(
            QueueUrl=queue_url,
            Entries=[{"Id": "same", "MessageBody": "a"}, {"Id": "same", "MessageBody": "b"}],
        ),
        "BatchEntryIdsNotDistinct",
    )
    _assert_error(
        lambda: sqs.send_message_batch(
            QueueUrl=queue_url,
            Entries=[{"Id": f"id{i}", "MessageBody": "x"} for i in range(11)],
        ),
        "TooManyEntriesInBatchRequest",
    )
    _assert_error(
        lambda: sqs.delete_message_batch(QueueUrl=queue_url, Entries=[]),
        "EmptyBatchRequest",
    )


def test_batch_send_mixed_entries_delays_attributes_and_oversized(sqs) -> None:
    queue_url = sqs.create_queue(
        QueueName="batch-mixed", Attributes={"MaximumMessageSize": "1024"}
    )["QueueUrl"]
    body_ok = "a" * 500
    send_result = sqs.send_message_batch(
        QueueUrl=queue_url,
        Entries=[
            {
                "Id": "ok-one",
                "MessageBody": body_ok,
                "MessageAttributes": {"kind": {"DataType": "String", "StringValue": "x"}},
            },
            {"Id": "too-big", "MessageBody": "b" * 2000},
            {"Id": "later", "MessageBody": "delayed-by-one", "DelaySeconds": 1},
            {"Id": "empty", "MessageBody": ""},
            {"Id": "ok-two", "MessageBody": "second"},
        ],
    )
    assert [entry["Id"] for entry in send_result["Successful"]] == ["ok-one", "later", "ok-two"]
    assert [entry["Id"] for entry in send_result["Failed"]] == ["too-big", "empty"]
    assert send_result["Failed"][0]["Code"] == "InvalidParameterValue"
    assert send_result["Failed"][0]["SenderFault"] is True
    assert send_result["Failed"][1]["Code"] == "InvalidParameterValue"
    assert (
        send_result["Successful"][0]["MD5OfMessageBody"]
        == hashlib.md5(body_ok.encode(), usedforsecurity=False).hexdigest()
    )
    assert len(send_result["Successful"][0]["MD5OfMessageAttributes"]) == 32
    assert "MD5OfMessageAttributes" not in send_result["Successful"][1]

    immediate = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)["Messages"]
    assert {message["Body"] for message in immediate} == {body_ok, "second"}
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)

    time.sleep(1.1)
    delayed = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)["Messages"]
    assert [message["Body"] for message in delayed] == ["delayed-by-one"]
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)


def test_batch_send_wakes_long_poll_receiver(sqs, live_service: LiveService) -> None:
    queue_url = sqs.create_queue(QueueName="batch-wakeup")["QueueUrl"]
    holder: dict[str, object] = {}

    def receive() -> None:
        client = boto3.client(
            "sqs",
            endpoint_url=live_service.endpoint_url,
            region_name="local",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            config=Config(retries={"max_attempts": 0, "mode": "standard"}),
        )
        try:
            holder["started"] = time.monotonic()
            holder["response"] = client.receive_message(
                QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=3
            )
            holder["finished"] = time.monotonic()
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(receive)
        time.sleep(0.25)
        sent_at = time.monotonic()
        sqs.send_message_batch(
            QueueUrl=queue_url,
            Entries=[{"Id": "a", "MessageBody": "first"}, {"Id": "b", "MessageBody": "second"}],
        )
        future.result(timeout=5)
    response = holder["response"]
    assert isinstance(response, dict)
    assert {message["Body"] for message in response["Messages"]} == {"first", "second"}
    assert float(holder["finished"]) - sent_at < 1.5


def test_batch_delete_duplicate_invalid_and_empty_handles(sqs) -> None:
    queue_url = sqs.create_queue(QueueName="batch-delete")["QueueUrl"]
    sqs.send_message_batch(
        QueueUrl=queue_url,
        Entries=[{"Id": "a", "MessageBody": "one"}, {"Id": "b", "MessageBody": "two"}],
    )
    messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)["Messages"]
    handles = {message["Body"]: message["ReceiptHandle"] for message in messages}

    result = sqs.delete_message_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "first", "ReceiptHandle": handles["one"]},
            {"Id": "duplicate", "ReceiptHandle": handles["one"]},
            {"Id": "empty", "ReceiptHandle": ""},
            {"Id": "missing", "ReceiptHandle": "not-a-real-handle"},
            {"Id": "second", "ReceiptHandle": handles["two"]},
        ],
    )
    assert [entry["Id"] for entry in result["Successful"]] == ["first", "second"]
    failures = {entry["Id"]: entry["Code"] for entry in result["Failed"]}
    assert failures == {
        "duplicate": "ReceiptHandleIsInvalid",
        "empty": "InvalidParameterValue",
        "missing": "ReceiptHandleIsInvalid",
    }
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)


def test_batch_change_visibility_partial_failures_and_handle_fencing(sqs) -> None:
    queue_url = sqs.create_queue(
        QueueName="batch-visibility", Attributes={"VisibilityTimeout": "30"}
    )["QueueUrl"]
    sqs.send_message_batch(
        QueueUrl=queue_url,
        Entries=[{"Id": "a", "MessageBody": "one"}, {"Id": "b", "MessageBody": "two"}],
    )
    messages = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10)["Messages"]
    handles = {message["Body"]: message["ReceiptHandle"] for message in messages}

    result = sqs.change_message_visibility_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "visible", "ReceiptHandle": handles["one"], "VisibilityTimeout": 0},
            {"Id": "bad-handle", "ReceiptHandle": "bogus", "VisibilityTimeout": 0},
            {"Id": "bad-timeout", "ReceiptHandle": handles["two"], "VisibilityTimeout": 43_201},
            {"Id": "negative", "ReceiptHandle": handles["two"], "VisibilityTimeout": -1},
        ],
    )
    assert [entry["Id"] for entry in result["Successful"]] == ["visible"]
    failures = {entry["Id"]: entry["Code"] for entry in result["Failed"]}
    assert failures == {
        "bad-handle": "ReceiptHandleIsInvalid",
        "bad-timeout": "InvalidParameterValue",
        "negative": "InvalidParameterValue",
    }

    redelivered = sqs.receive_message(QueueUrl=queue_url)["Messages"][0]
    assert redelivered["Body"] == "one"
    assert redelivered["ReceiptHandle"] != handles["one"]
    fenced = sqs.change_message_visibility_batch(
        QueueUrl=queue_url,
        Entries=[
            {"Id": "old", "ReceiptHandle": handles["one"], "VisibilityTimeout": 0},
            {
                "Id": "current",
                "ReceiptHandle": redelivered["ReceiptHandle"],
                "VisibilityTimeout": 30,
            },
        ],
    )
    assert [entry["Id"] for entry in fenced["Successful"]] == ["current"]
    assert fenced["Failed"][0]["Id"] == "old"
    assert fenced["Failed"][0]["Code"] == "ReceiptHandleIsInvalid"
    assert "Messages" not in sqs.receive_message(QueueUrl=queue_url)


def test_batch_missing_queue_fails_whole_request_before_entry_validation(
    sqs, live_service: LiveService
) -> None:
    missing_url = live_service.settings.queue_url("does-not-exist")
    _assert_error(
        lambda: sqs.send_message_batch(
            QueueUrl=missing_url, Entries=[{"Id": "bad", "MessageBody": ""}]
        ),
        "QueueDoesNotExist",
    )
    _assert_error(
        lambda: sqs.delete_message_batch(
            QueueUrl=missing_url, Entries=[{"Id": "bad", "ReceiptHandle": ""}]
        ),
        "QueueDoesNotExist",
    )
    _assert_error(
        lambda: sqs.change_message_visibility_batch(
            QueueUrl=missing_url,
            Entries=[{"Id": "bad", "ReceiptHandle": "", "VisibilityTimeout": 43_201}],
        ),
        "QueueDoesNotExist",
    )


def test_dead_letter_queue_and_sources(sqs) -> None:
    dlq_url = sqs.create_queue(QueueName="dlq")["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    source_url = sqs.create_queue(QueueName="source", Attributes={"VisibilityTimeout": "0"})[
        "QueueUrl"
    ]
    sqs.set_queue_attributes(
        QueueUrl=source_url,
        Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 2})
        },
    )
    sources = sqs.list_dead_letter_source_queues(QueueUrl=dlq_url)["queueUrls"]
    assert sources == [source_url]

    sqs.send_message(QueueUrl=source_url, MessageBody="poison")
    for _ in range(2):
        message = sqs.receive_message(QueueUrl=source_url)["Messages"][0]
        assert message["Body"] == "poison"
    assert "Messages" not in sqs.receive_message(QueueUrl=source_url)

    dead = sqs.receive_message(QueueUrl=dlq_url)["Messages"][0]
    assert dead["Body"] == "poison"
    assert "Messages" not in sqs.receive_message(QueueUrl=source_url)

    _assert_error(lambda: sqs.delete_queue(QueueUrl=dlq_url), "InvalidParameterValue")
    sqs.set_queue_attributes(QueueUrl=source_url, Attributes={"RedrivePolicy": ""})
    sqs.delete_queue(QueueUrl=dlq_url)


def test_long_poll_returns_when_message_arrives(sqs, live_service: LiveService) -> None:
    queue_url = sqs.create_queue(QueueName="polling")["QueueUrl"]
    holder: dict[str, object] = {}

    def receive() -> None:
        client = boto3.client(
            "sqs",
            endpoint_url=live_service.endpoint_url,
            region_name="local",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            config=Config(retries={"max_attempts": 0, "mode": "standard"}),
        )
        try:
            holder["started"] = time.monotonic()
            holder["response"] = client.receive_message(QueueUrl=queue_url, WaitTimeSeconds=3)
            holder["finished"] = time.monotonic()
        finally:
            client.close()

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(receive)
        time.sleep(0.25)
        sent_at = time.monotonic()
        sqs.send_message(QueueUrl=queue_url, MessageBody="wakeup")
        future.result(timeout=5)
    response = holder["response"]
    assert isinstance(response, dict)
    assert response["Messages"][0]["Body"] == "wakeup"
    assert float(holder["finished"]) - sent_at < 1.5


def test_long_poll_wakes_across_service_instances(
    sqs, live_service: LiveService, test_database_url: str
) -> None:
    queue_url = sqs.create_queue(QueueName="cross-instance")["QueueUrl"]
    with running_service(test_database_url, public_url=live_service.endpoint_url) as second:
        second_client = boto3.client(
            "sqs",
            endpoint_url=second.endpoint_url,
            region_name="local",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            config=Config(retries={"max_attempts": 0, "mode": "standard"}),
        )
        holder: dict[str, object] = {}

        def receive() -> None:
            holder["started"] = time.monotonic()
            holder["response"] = second_client.receive_message(
                QueueUrl=queue_url, WaitTimeSeconds=3
            )
            holder["finished"] = time.monotonic()

        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(receive)
                time.sleep(0.25)
                sent_at = time.monotonic()
                sqs.send_message(QueueUrl=queue_url, MessageBody="cross-instance wakeup")
                future.result(timeout=5)
            response = holder["response"]
            assert isinstance(response, dict)
            assert response["Messages"][0]["Body"] == "cross-instance wakeup"
            assert float(holder["finished"]) - sent_at < 1.5
        finally:
            second_client.close()


def test_service_restart_preserves_messages_and_inflight_claims(
    test_database_url: str,
) -> None:
    with running_service(test_database_url) as first:
        client = boto3.client(
            "sqs",
            endpoint_url=first.endpoint_url,
            region_name="local",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            config=Config(retries={"max_attempts": 0, "mode": "standard"}),
        )
        try:
            queue_url = client.create_queue(
                QueueName="restart", Attributes={"VisibilityTimeout": "30"}
            )["QueueUrl"]
            client.send_message(QueueUrl=queue_url, MessageBody="durable")
            original = client.receive_message(QueueUrl=queue_url)["Messages"][0]
            first_public_url = first.endpoint_url
        finally:
            client.close()

    with running_service(test_database_url, public_url=first_public_url) as second:
        client = boto3.client(
            "sqs",
            endpoint_url=second.endpoint_url,
            region_name="local",
            aws_access_key_id=ACCESS_KEY,
            aws_secret_access_key=SECRET_KEY,
            config=Config(retries={"max_attempts": 0, "mode": "standard"}),
        )
        try:
            assert "Messages" not in client.receive_message(QueueUrl=queue_url)
            client.change_message_visibility(
                QueueUrl=queue_url,
                ReceiptHandle=original["ReceiptHandle"],
                VisibilityTimeout=0,
            )
            redelivered = client.receive_message(QueueUrl=queue_url)["Messages"][0]
            assert redelivered["Body"] == "durable"
            client.delete_message(QueueUrl=queue_url, ReceiptHandle=redelivered["ReceiptHandle"])
        finally:
            client.close()


def test_unsupported_features_and_bad_auth(sqs, live_service: LiveService) -> None:
    _assert_error(lambda: sqs.create_queue(QueueName="orders.fifo"), "UnsupportedOperation")
    _assert_error(
        lambda: sqs.create_queue(QueueName="orders", Attributes={"FifoQueue": "true"}),
        "UnsupportedOperation",
    )
    queue_url = sqs.create_queue(QueueName="plain")["QueueUrl"]
    _assert_error(
        lambda: sqs.send_message(QueueUrl=queue_url, MessageBody="x", MessageGroupId="group"),
        "UnsupportedOperation",
    )
    _assert_error(
        lambda: sqs.send_message(
            QueueUrl=queue_url,
            MessageBody="x",
            MessageSystemAttributes={
                "AWSTraceHeader": {
                    "DataType": "String",
                    "StringValue": "Root=1-00000000-000000000000000000000000",
                }
            },
        ),
        "UnsupportedOperation",
    )
    _assert_error(lambda: sqs.list_queue_tags(QueueUrl=queue_url), "UnsupportedOperation")
    _assert_error(
        lambda: sqs.receive_message(QueueUrl=queue_url, ReceiveRequestAttemptId="attempt"),
        "UnsupportedOperation",
    )
    _assert_error(
        lambda: sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["Policy"]),
        "InvalidAttributeName",
    )
    _assert_error(
        lambda: sqs.set_queue_attributes(QueueUrl=queue_url, Attributes={"Policy": "{}"}),
        "UnsupportedOperation",
    )

    bad = boto3.client(
        "sqs",
        endpoint_url=live_service.endpoint_url,
        region_name="local",
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key="wrong-secret",
        config=Config(retries={"max_attempts": 0, "mode": "standard"}),
    )
    try:
        _assert_error(lambda: bad.list_queues(), "SignatureDoesNotMatch")
    finally:
        bad.close()
