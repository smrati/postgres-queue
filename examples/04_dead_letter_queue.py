"""Dead-letter queue demo: a poison message is redelivered twice, then moved to a DLQ."""

from __future__ import annotations

import contextlib
import json

from _config import create_client, unique_queue_name
from botocore.exceptions import ClientError

MAX_RECEIVE_COUNT = 2


def main() -> None:
    client = create_client()
    dlq_name = unique_queue_name("dlq")
    source_name = unique_queue_name("source")
    dlq_url: str | None = None
    source_url: str | None = None
    try:
        dlq_url = client.create_queue(QueueName=dlq_name)["QueueUrl"]
        dlq_arn = client.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])[
            "Attributes"
        ]["QueueArn"]
        print(f"Created dead-letter queue {dlq_name} ({dlq_arn})")

        # VisibilityTimeout 0 makes the poison message immediately receivable again.
        source_url = client.create_queue(
            QueueName=source_name, Attributes={"VisibilityTimeout": "0"}
        )["QueueUrl"]
        client.set_queue_attributes(
            QueueUrl=source_url,
            Attributes={
                "RedrivePolicy": json.dumps(
                    {
                        "deadLetterTargetArn": dlq_arn,
                        "maxReceiveCount": MAX_RECEIVE_COUNT,
                    }
                )
            },
        )
        print(f"Created source queue {source_name} with maxReceiveCount={MAX_RECEIVE_COUNT}")

        sources = client.list_dead_letter_source_queues(QueueUrl=dlq_url)["queueUrls"]
        print(f"Queues redriving to {dlq_name}: {sources}")

        client.send_message(QueueUrl=source_url, MessageBody="poison")
        for attempt in range(1, MAX_RECEIVE_COUNT + 1):
            response = client.receive_message(
                QueueUrl=source_url,
                MaxNumberOfMessages=1,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )
            message = response["Messages"][0]
            print(
                f"Source receive #{attempt}: {message['Body']} "
                f"(ApproximateReceiveCount={message['Attributes']['ApproximateReceiveCount']})"
            )

        # The next receive attempt moves the exhausted message to the dead-letter queue.
        source_after = client.receive_message(
            QueueUrl=source_url,
            MaxNumberOfMessages=1,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        print(f"Messages left in source queue: {source_after.get('Messages', [])}")

        dead = client.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=1)
        dead_messages = dead.get("Messages", [])
        if not dead_messages:
            print("No message in dead-letter queue")
            return
        dead_message = dead_messages[0]
        print(f"Received from dead-letter queue: {dead_message['Body']}")
        client.delete_message(QueueUrl=dlq_url, ReceiptHandle=dead_message["ReceiptHandle"])
    except ClientError as error:
        code = error.response["Error"]["Code"]
        print(f"AWS error: {code}: {error.response['Error'].get('Message')}")
    finally:
        # A queue referenced as an active dead-letter target cannot be deleted.
        if source_url is not None:
            with contextlib.suppress(ClientError):
                client.set_queue_attributes(QueueUrl=source_url, Attributes={"RedrivePolicy": ""})
            client.delete_queue(QueueUrl=source_url)
            print(f"Deleted queue: {source_name}")
        if dlq_url is not None:
            client.delete_queue(QueueUrl=dlq_url)
            print(f"Deleted queue: {dlq_name}")


if __name__ == "__main__":
    main()
