"""Queue administration tour: attributes, counts, listing, and purging."""

from __future__ import annotations

from _config import create_client, unique_queue_name


def main() -> None:
    client = create_client()
    queue_name = unique_queue_name("admin")
    queue_url: str | None = None
    try:
        queue_url = client.create_queue(
            QueueName=queue_name,
            Attributes={
                "VisibilityTimeout": "30",
                "MessageRetentionPeriod": "600",
                "MaximumMessageSize": "2048",
            },
        )["QueueUrl"]
        print(f"Created queue: {queue_name}")

        attributes = client.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["All"])[
            "Attributes"
        ]
        interesting = [
            "QueueArn",
            "VisibilityTimeout",
            "DelaySeconds",
            "MessageRetentionPeriod",
            "MaximumMessageSize",
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ]
        for name in interesting:
            print(f"  {name} = {attributes.get(name)}")

        client.set_queue_attributes(QueueUrl=queue_url, Attributes={"VisibilityTimeout": "45"})
        updated = client.get_queue_attributes(
            QueueUrl=queue_url, AttributeNames=["VisibilityTimeout"]
        )["Attributes"]
        print(f"Updated VisibilityTimeout to {updated['VisibilityTimeout']}")

        client.send_message(QueueUrl=queue_url, MessageBody="counted")
        counts = client.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
            ],
        )["Attributes"]
        print(f"After sending: {counts}")

        listed = client.list_queues(QueueNamePrefix=queue_name)["QueueUrls"]
        print(f"ListQueues(prefix={queue_name}): {listed}")

        client.purge_queue(QueueUrl=queue_url)
        print("Purged queue")
    finally:
        if queue_url is not None:
            client.delete_queue(QueueUrl=queue_url)
            print(f"Deleted queue: {queue_name}")


if __name__ == "__main__":
    main()
