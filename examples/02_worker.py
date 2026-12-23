"""Long-polling consumer with visibility-timeout redelivery on failure.

Sends three jobs to a demo queue, then consumes them. One job fails on its first
attempt: the worker leaves it undeleted, and it is redelivered after the queue's
visibility timeout expires. Successful jobs are deleted.
"""

from __future__ import annotations

import argparse

from _config import create_client, unique_queue_name

VISIBILITY_TIMEOUT_SECONDS = 2
JOB_COUNT = 3


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--max-messages",
        type=int,
        default=JOB_COUNT,
        help=f"stop after this many messages are deleted (default: {JOB_COUNT})",
    )
    args = parser.parse_args()

    client = create_client()
    queue_name = unique_queue_name("worker")
    queue_url: str | None = None
    processed = 0
    try:
        queue_url = client.create_queue(
            QueueName=queue_name,
            Attributes={"VisibilityTimeout": str(VISIBILITY_TIMEOUT_SECONDS)},
        )["QueueUrl"]
        for index in range(1, JOB_COUNT + 1):
            body = "flaky-job" if index == 2 else f"job-{index}"
            client.send_message(QueueUrl=queue_url, MessageBody=body)
        print(f"Created queue {queue_name} and sent {JOB_COUNT} jobs")
        print("Press Ctrl-C to stop early.")

        while processed < args.max_messages:
            response = client.receive_message(
                QueueUrl=queue_url,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=2,
                MessageSystemAttributeNames=["ApproximateReceiveCount"],
            )
            messages = response.get("Messages", [])
            if not messages:
                print("Long poll returned no messages")
                continue

            message = messages[0]
            body = message["Body"]
            receive_count = message["Attributes"]["ApproximateReceiveCount"]
            print(f"Received {body} (attempt {receive_count})")
            if body == "flaky-job" and receive_count == "1":
                print(
                    "  simulated failure: not deleting; message will be redelivered "
                    f"after {VISIBILITY_TIMEOUT_SECONDS}s"
                )
                continue

            client.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
            processed += 1
            print(f"  processed and deleted ({processed}/{args.max_messages})")
    except KeyboardInterrupt:
        print("\nStopped by user")
    finally:
        if queue_url is not None:
            client.delete_queue(QueueUrl=queue_url)
            print(f"Deleted queue: {queue_name}")


if __name__ == "__main__":
    main()
