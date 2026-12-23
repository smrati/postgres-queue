# Examples

Runnable boto3 examples that talk to a deployed `postgres-queue` service over its
SQS-compatible API. They use only boto3 and the Python standard library — no project
imports, no database access — so they work the same way an external application would.

## Configure the client

The scripts read their configuration from environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PQ_ENDPOINT_URL` | `http://127.0.0.1:8000` | Where the service is reachable. Must match the server's `PQ_PUBLIC_URL`. |
| `PQ_REGION` | `local` | Must match the server's `PQ_REGION`. |
| `AWS_ACCESS_KEY_ID` | required | Access key ID from an entry in the server's `PQ_CREDENTIALS`. |
| `AWS_SECRET_ACCESS_KEY` | required | Matching secret access key from the server's `PQ_CREDENTIALS`. |

Start from the placeholder file and source your own `.env`:

```bash
cp examples/.env.example examples/.env
# edit examples/.env with your endpoint and credentials
source examples/.env
```

`examples/.env` is ignored by Git; never commit real credentials. You can also export
the variables directly in your shell instead of using a file.

## Run the scripts

Inside the repository checkout, boto3 is already in the `dev` dependency group:

```bash
uv sync
uv run python examples/01_send_receive.py
```

On a machine without the repository or without `uv sync`, let `uv` provide boto3:

```bash
uv run --with boto3 python examples/01_send_receive.py
```

Every script creates its own uniquely named queue and deletes it on exit, so scripts can
be re-run safely.

| Script | What it demonstrates |
| --- | --- |
| `01_send_receive.py` | The core flow: create a queue, send a message with message attributes, receive it with metadata, delete the message and queue. |
| `02_worker.py` | Long-polling consumer: `WaitTimeSeconds`, deleting after processing, and leaving a failed message undeleted so it is redelivered after the visibility timeout. Use `--max-messages` to change how many deleted messages stop the loop; Ctrl-C exits early. |
| `03_batch.py` | `SendMessageBatch`, `ReceiveMessage` with `MaxNumberOfMessages=10`, and `DeleteMessageBatch`, including partial failures for an invalid entry and an unknown receipt handle. |
| `04_dead_letter_queue.py` | A source queue with a `RedrivePolicy` (`maxReceiveCount=2`) and a dead-letter queue: a poison message is received twice, then moved to the DLQ. |
| `05_queue_admin.py` | Queue attributes (`get`/`set`), approximate message counts, `ListQueues` with a prefix, and `PurgeQueue`. |

## Behaviour to keep in mind

- Standard queues only: at-least-once delivery, no ordering guarantee, and no send
  deduplication. Messages may be delivered more than once; consumers should be idempotent.
- Only the current receipt handle can delete a message or change its visibility. A new
  receive replaces the previous handle.
- Unsupported SQS features (FIFO queues, tags, policies, and so on) are rejected with an
  explicit error rather than accepted with different semantics.
- If queue operations fail with `QueueDoesNotExist` or URL-related errors, check that
  `PQ_ENDPOINT_URL` equals the server's `PQ_PUBLIC_URL`.
