"""Batch send, receive, and delete, including partial failures."""

from __future__ import annotations

from _config import create_client, unique_queue_name


def main() -> None:
    client = create_client()
    queue_name = unique_queue_name("batch")
    queue_url: str | None = None
    try:
        queue_url = client.create_queue(QueueName=queue_name)["QueueUrl"]
        print(f"Created queue: {queue_name}")

        send_result = client.send_message_batch(
            QueueUrl=queue_url,
            Entries=[
                {"Id": "one", "MessageBody": "first"},
                {
                    "Id": "two",
                    "MessageBody": "second",
                    "MessageAttributes": {"kind": {"DataType": "String", "StringValue": "batch"}},
                },
                {"Id": "three", "MessageBody": "third"},
                # Empty bodies are rejected per entry; the rest of the batch still succeeds.
                {"Id": "bad", "MessageBody": ""},
            ],
        )
        print("Batch send successful:", [entry["Id"] for entry in send_result["Successful"]])
        for failure in send_result["Failed"]:
            print(f"Batch send failed: {failure['Id']} -> {failure['Code']}")

        received = client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=5,
            MessageAttributeNames=["All"],
        )
        messages = received.get("Messages", [])
        print(f"Received {len(messages)} messages:")
        for message in messages:
            print(f"  {message['MessageId']}: {message['Body']}")
        handles = [message["ReceiptHandle"] for message in messages]

        delete_entries = [
            {"Id": f"msg-{index}", "ReceiptHandle": handle}
            for index, handle in enumerate(handles, start=1)
        ]
        # An unknown handle fails only its own entry in the batch.
        delete_entries.append({"Id": "bogus", "ReceiptHandle": "not-a-real-handle"})
        delete_result = client.delete_message_batch(QueueUrl=queue_url, Entries=delete_entries)
        print(
            "Batch delete successful:",
            [entry["Id"] for entry in delete_result["Successful"]],
        )
        for failure in delete_result["Failed"]:
            print(f"Batch delete failed: {failure['Id']} -> {failure['Code']}")
    finally:
        if queue_url is not None:
            client.delete_queue(QueueUrl=queue_url)
            print(f"Deleted queue: {queue_name}")


if __name__ == "__main__":
    main()
