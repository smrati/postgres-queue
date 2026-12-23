"""Create a queue, send a message with attributes, receive it, and delete it."""

from __future__ import annotations

from _config import create_client, unique_queue_name
from botocore.exceptions import ClientError


def main() -> None:
    client = create_client()
    queue_name = unique_queue_name("basic")
    queue_url: str | None = None
    try:
        queue_url = client.create_queue(QueueName=queue_name)["QueueUrl"]
        print(f"Created queue: {queue_name}")
        print(f"Queue URL: {queue_url}")

        sent = client.send_message(
            QueueUrl=queue_url,
            MessageBody="hello from boto3",
            MessageAttributes={
                "demo": {"DataType": "String", "StringValue": "postgres-queue"},
                "attempt": {"DataType": "Number", "StringValue": "1"},
            },
        )
        print(f"Sent message {sent['MessageId']} (MD5 {sent['MD5OfMessageBody']})")

        response = client.receive_message(
            QueueUrl=queue_url,
            MessageSystemAttributeNames=["All"],
            MessageAttributeNames=["All"],
            WaitTimeSeconds=5,
        )
        messages = response.get("Messages", [])
        if not messages:
            print("No message received")
            return

        for message in messages:
            print(f"Received message {message['MessageId']}: {message['Body']}")
            print(f"  message attributes: {message.get('MessageAttributes', {})}")
            print(f"  ApproximateReceiveCount: {message['Attributes']['ApproximateReceiveCount']}")
            client.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
            print("Deleted message")
    except ClientError as error:
        code = error.response["Error"]["Code"]
        print(f"AWS error: {code}: {error.response['Error'].get('Message')}")
    finally:
        if queue_url is not None:
            client.delete_queue(QueueUrl=queue_url)
            print(f"Deleted queue: {queue_name}")


if __name__ == "__main__":
    main()
