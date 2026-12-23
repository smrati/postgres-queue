from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor

import boto3
import httpx
import psycopg
import pytest
from botocore.config import Config
from pydantic import ValidationError

from postgres_queue.config import Settings
from tests.conftest import ACCESS_KEY, SECRET_KEY, LiveService, running_service

ADMIN_TOKEN = "test-dashboard-token"
AUTH = ("admin", ADMIN_TOKEN)


def _sqs(live_service: LiveService):
    return boto3.client(
        "sqs",
        endpoint_url=live_service.endpoint_url,
        region_name="local",
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(retries={"max_attempts": 0, "mode": "standard"}),
    )


def _overview(live_service: LiveService) -> dict:
    response = httpx.get(f"{live_service.endpoint_url}/admin/api/overview", auth=AUTH, timeout=5)
    assert response.status_code == 200
    return response.json()


def _queue_by_name(overview: dict, name: str) -> dict:
    for queue in overview["queues"]:
        if queue["name"] == name:
            return queue
    raise AssertionError(f"queue {name} not found in overview")


def test_admin_disabled_by_default(test_database_url: str) -> None:
    with running_service(test_database_url) as live:
        with httpx.Client(base_url=live.endpoint_url) as client:
            assert client.get("/healthz").status_code == 200
            assert client.get("/admin").status_code == 404
            assert client.get("/admin/api/overview").status_code == 404


def test_admin_requires_basic_auth(test_database_url: str) -> None:
    with running_service(test_database_url, admin_enabled=True, admin_token=ADMIN_TOKEN) as live:
        with httpx.Client(base_url=live.endpoint_url) as client:
            missing = client.get("/admin")
            assert missing.status_code == 401
            assert "Basic" in missing.headers["www-authenticate"]
            assert client.get("/admin/api/overview").status_code == 401

            wrong_password = client.get("/admin", auth=("admin", "wrong"))
            assert wrong_password.status_code == 401
            wrong_user = client.get("/admin", auth=("someone", ADMIN_TOKEN))
            assert wrong_user.status_code == 401
            malformed = client.get("/admin", headers={"Authorization": "Bearer token"})
            assert malformed.status_code == 401
            bad_base64 = client.get("/admin", headers={"Authorization": "Basic !!!"})
            assert bad_base64.status_code == 401

            page = client.get("/admin", auth=AUTH)
            assert page.status_code == 200
            assert page.headers["content-type"].startswith("text/html")
            assert "Queue health" in page.text
            assert page.headers["cache-control"] == "no-store"
            assert ADMIN_TOKEN not in page.text

            overview = client.get("/admin/api/overview", auth=AUTH)
            assert overview.status_code == 200
            assert overview.headers["cache-control"] == "no-store"
            assert ADMIN_TOKEN not in overview.text
            assert set(overview.json()) == {"generated_at", "totals", "queues"}


def test_admin_settings_validation() -> None:
    with pytest.raises(ValidationError):
        Settings(admin_enabled=True, admin_token="")
    with pytest.raises(ValidationError):
        Settings(admin_enabled=True, admin_token="   ")
    assert Settings().admin_enabled is False


def test_overview_counts_redrive_and_empty_queue(test_database_url: str) -> None:
    with running_service(test_database_url, admin_enabled=True, admin_token=ADMIN_TOKEN) as live:
        sqs = _sqs(live)
        try:
            work_url = sqs.create_queue(QueueName="work", Attributes={"VisibilityTimeout": "30"})[
                "QueueUrl"
            ]
            sqs.create_queue(QueueName="empty")
            for index in range(3):
                sqs.send_message(QueueUrl=work_url, MessageBody=f"visible-{index}")
            sqs.send_message(QueueUrl=work_url, MessageBody="delayed", DelaySeconds=60)
            sqs.receive_message(QueueUrl=work_url, MaxNumberOfMessages=1)

            dlq_url = sqs.create_queue(QueueName="dlq")["QueueUrl"]
            dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])[
                "Attributes"
            ]["QueueArn"]
            source_url = sqs.create_queue(
                QueueName="source", Attributes={"VisibilityTimeout": "0"}
            )["QueueUrl"]
            sqs.set_queue_attributes(
                QueueUrl=source_url,
                Attributes={
                    "RedrivePolicy": json.dumps(
                        {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 1}
                    )
                },
            )
            sqs.send_message(QueueUrl=source_url, MessageBody="poison")
            sqs.receive_message(QueueUrl=source_url)
            assert "Messages" not in sqs.receive_message(QueueUrl=source_url)
        finally:
            sqs.close()

        overview = _overview(live)
        assert [queue["name"] for queue in overview["queues"]] == [
            "dlq",
            "empty",
            "source",
            "work",
        ]
        assert overview["totals"] == {
            "queues": 4,
            "available": 3,
            "in_flight": 1,
            "delayed": 1,
            "dead_letter_queues_with_messages": 1,
        }

        work = _queue_by_name(overview, "work")
        assert work["counts"] == {"available": 2, "in_flight": 1, "delayed": 1}
        assert work["total"] == 4
        assert work["oldest_available_age_seconds"] is not None
        assert work["oldest_available_age_seconds"] >= 0
        assert work["visibility_timeout"] == 30
        assert work["queue_url"].endswith("/000000000000/work")
        assert work["redrive_target"] is None
        assert work["dead_letter_sources"] == []

        empty = _queue_by_name(overview, "empty")
        assert empty["counts"] == {"available": 0, "in_flight": 0, "delayed": 0}
        assert empty["total"] == 0
        assert empty["oldest_available_age_seconds"] is None

        dlq = _queue_by_name(overview, "dlq")
        assert dlq["counts"] == {"available": 1, "in_flight": 0, "delayed": 0}
        assert dlq["dead_letter_sources"] == ["source"]
        assert dlq["redrive_target"] is None

        source = _queue_by_name(overview, "source")
        assert source["counts"] == {"available": 0, "in_flight": 0, "delayed": 0}
        assert source["redrive_target"] == "dlq"
        assert source["max_receive_count"] == 1
        assert source["dead_letter_sources"] == []


def test_visibility_expiry_moves_in_flight_to_available(test_database_url: str) -> None:
    with running_service(test_database_url, admin_enabled=True, admin_token=ADMIN_TOKEN) as live:
        sqs = _sqs(live)
        try:
            queue_url = sqs.create_queue(
                QueueName="expiring", Attributes={"VisibilityTimeout": "1"}
            )["QueueUrl"]
            sqs.send_message(QueueUrl=queue_url, MessageBody="hello")
            sqs.receive_message(QueueUrl=queue_url)
        finally:
            sqs.close()

        before = _queue_by_name(_overview(live), "expiring")
        assert before["counts"] == {"available": 0, "in_flight": 1, "delayed": 0}

        time.sleep(1.1)
        after = _queue_by_name(_overview(live), "expiring")
        assert after["counts"] == {"available": 1, "in_flight": 0, "delayed": 0}
        assert after["oldest_available_age_seconds"] is not None


def test_purged_deleted_and_expired_messages_are_excluded(
    test_database_url: str,
) -> None:
    with running_service(test_database_url, admin_enabled=True, admin_token=ADMIN_TOKEN) as live:
        sqs = _sqs(live)
        try:
            purged_url = sqs.create_queue(QueueName="purged")["QueueUrl"]
            sqs.send_message(QueueUrl=purged_url, MessageBody="old")
            sqs.purge_queue(QueueUrl=purged_url)
            sqs.send_message(QueueUrl=purged_url, MessageBody="new")

            deleted_url = sqs.create_queue(QueueName="deleted")["QueueUrl"]
            sqs.delete_queue(QueueUrl=deleted_url)

            expired_url = sqs.create_queue(QueueName="expired")["QueueUrl"]
            sqs.send_message(QueueUrl=expired_url, MessageBody="stale")
        finally:
            sqs.close()

        with psycopg.connect(test_database_url, autocommit=True) as connection:
            connection.execute(
                "UPDATE messages "
                "SET sent_at = clock_timestamp() - INTERVAL '2 days', "
                "expires_at = clock_timestamp() - INTERVAL '1 day' "
                "WHERE queue_id = (SELECT id FROM queues WHERE name = 'expired')"
            )

        overview = _overview(live)
        assert [queue["name"] for queue in overview["queues"]] == ["expired", "purged"]
        purged = _queue_by_name(overview, "purged")
        assert purged["counts"] == {"available": 1, "in_flight": 0, "delayed": 0}
        expired = _queue_by_name(overview, "expired")
        assert expired["counts"] == {"available": 0, "in_flight": 0, "delayed": 0}
        assert expired["oldest_available_age_seconds"] is None


def test_dashboard_reads_do_not_claim_or_modify_messages(test_database_url: str) -> None:
    with running_service(test_database_url, admin_enabled=True, admin_token=ADMIN_TOKEN) as live:
        sqs = _sqs(live)
        try:
            queue_url = sqs.create_queue(
                QueueName="interference", Attributes={"VisibilityTimeout": "30"}
            )["QueueUrl"]
            for index in range(5):
                sqs.send_message(QueueUrl=queue_url, MessageBody=f"initial-{index}")
            claimed = sqs.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=1,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )["Messages"][0]
            assert claimed["Attributes"]["ApproximateReceiveCount"] == "1"

            def poll(_: int) -> int:
                response = httpx.get(
                    f"{live.endpoint_url}/admin/api/overview", auth=AUTH, timeout=5
                )
                return response.status_code

            def send_extra() -> None:
                for index in range(5):
                    sqs.send_message(QueueUrl=queue_url, MessageBody=f"extra-{index}")

            with ThreadPoolExecutor(max_workers=5) as executor:
                poll_futures = [executor.submit(poll, index) for index in range(20)]
                send_future = executor.submit(send_extra)
                assert all(future.result() == 200 for future in poll_futures)
                send_future.result()

            snapshot = _queue_by_name(_overview(live), "interference")
            assert snapshot["counts"] == {"available": 9, "in_flight": 1, "delayed": 0}

            # The claim created before dashboard traffic is still valid and untouched.
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=claimed["ReceiptHandle"])

            received = sqs.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=10,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )["Messages"]
            assert len(received) == 9
            assert len({message["MessageId"] for message in received}) == 9
            assert all(
                message["Attributes"]["ApproximateReceiveCount"] == "1" for message in received
            )
        finally:
            sqs.close()
