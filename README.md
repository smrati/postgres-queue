# postgres-queue

A generic, durable, pull-based message queue backed by PostgreSQL, with an SQS-compatible AWS JSON API. Producers and consumers use existing AWS SDKs or the AWS CLI by pointing the SQS endpoint at this service.

The service knows about queues, messages, and receipt handles. It has no built-in event types, consumers, handlers, or domain concepts. See [ARCHITECTURE.md](doc/ARCHITECTURE.md) for the frozen architecture and guarantees.

For a guided deep dive into the design, PostgreSQL features, SQL, internals, and interview-style explanations, start with [doc/learning/README.md](doc/learning/README.md).

## What it provides

- Standard SQS queues only: at-least-once delivery, no ordering guarantee, no send deduplication.
- Queue management: create, inspect, configure, list, purge, and delete.
- Message operations: send, receive, delete, change visibility, including batch variants.
- Visibility timeouts with receipt-handle fencing.
- Delivery delays, message retention, and long polling.
- Dead-letter queues through a standard `RedrivePolicy`.
- SQS AWS JSON 1.0 wire protocol with SigV4 authentication, tested with boto3.
- Optional read-only queue health dashboard with per-queue available, in-flight, and delayed counts and dead-letter relationships.
- PostgreSQL as the only durable state; no broker, cache, or cloud dependency.

Not supported in v1: FIFO/fair queues, topics/fan-out, message replay, redrive-back tasks, IAM policies, KMS/SSE attributes, queue tags, Lambda triggers, and the legacy Query/XML protocol. Requests that depend on these semantics are rejected rather than silently accepted.

## Requirements

- Python 3.14+ and [uv](https://docs.astral.sh/uv/) for local development.
- PostgreSQL 16+ (provided by the Compose files).
- Docker Compose for local PostgreSQL or the full container deployment.

For complete laptop and server instructions, see [INSTALLATION.md](doc/INSTALLATION.md).

## Local quick start

Start the development PostgreSQL container:

```bash
docker compose -f compose.dev.yaml up -d postgres
```

Install dependencies and apply migrations:

```bash
uv sync
export PQ_CREDENTIALS='[{"access_key_id":"local","secret_access_key":"local-secret"}]'
uv run postgres-queue migrate
```

Run the service:

```bash
uv run postgres-queue serve
```

The default database URL is `postgresql://postgres:postgres@127.0.0.1:55432/postgres_queue`, and the default public endpoint is `http://127.0.0.1:8000`.

Use it from boto3:

```python
import boto3
from botocore.config import Config

sqs = boto3.client(
    "sqs",
    endpoint_url="http://127.0.0.1:8000",
    region_name="local",
    aws_access_key_id="local",
    aws_secret_access_key="local-secret",
    config=Config(retries={"max_attempts": 0, "mode": "standard"}),
)

queue_url = sqs.create_queue(QueueName="example")["QueueUrl"]
sqs.send_message(QueueUrl=queue_url, MessageBody="hello")
message = sqs.receive_message(
    QueueUrl=queue_url,
    MessageSystemAttributeNames=["All"],
    MessageAttributeNames=["All"],
)["Messages"][0]
sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
```

The same works with the AWS CLI:

```bash
aws --endpoint-url http://127.0.0.1:8000 --region local sqs list-queues
```

## Examples

Runnable boto3 examples live in [`examples/`](examples/README.md). They demonstrate sending
and receiving messages, a long-polling worker, batch operations, dead-letter queues, and
queue administration against a deployed service. Configure the endpoint and credentials
from your deployment, then run:

```bash
uv sync
uv run python examples/01_send_receive.py
```

## Configuration

All settings are environment variables with the `PQ_` prefix. A local `.env` file is also read when present.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PQ_DATABASE_URL` | `postgresql://postgres:postgres@127.0.0.1:55432/postgres_queue` | PostgreSQL connection URL used by the service. |
| `PQ_CREDENTIALS` | `[]` | JSON list of local SigV4 credentials: `[{"access_key_id": "...", "secret_access_key": "..."}]`. No credential can authenticate unless configured. |
| `PQ_PUBLIC_URL` | `http://127.0.0.1:8000` | Externally reachable base URL used to generate and accept queue URLs. |
| `PQ_REGION` | `local` | Region used in SigV4 credential scopes, queue ARNs, and queue URLs. |
| `PQ_ACCOUNT_ID` | `000000000000` | Synthetic 12-digit account ID used in queue URLs and ARNs. |
| `PQ_HOST` | `127.0.0.1` | Listen address. Use `0.0.0.0` inside a container. |
| `PQ_PORT` | `8000` | Listen port. |
| `PQ_DB_POOL_MIN_SIZE` | `1` | Minimum psycopg pool connections. |
| `PQ_DB_POOL_MAX_SIZE` | `10` | Maximum psycopg pool connections. |
| `PQ_POLL_INTERVAL_SECONDS` | `0.25` | Long-poll database recheck interval. Notifications normally wake waiters sooner. |
| `PQ_MAINTENANCE_INTERVAL_SECONDS` | `30` | Background cleanup interval. |
| `PQ_MAINTENANCE_BATCH_SIZE` | `500` | Maximum rows removed per cleanup batch. |
| `PQ_AUTH_CLOCK_SKEW_SECONDS` | `300` | Accepted SigV4 request timestamp skew. |
| `PQ_MAX_REQUEST_BYTES` | `2097152` | HTTP request body limit. |
| `PQ_ADMIN_ENABLED` | `false` | Enable the optional read-only queue health dashboard at `/admin`. |
| `PQ_ADMIN_TOKEN` | empty | HTTP Basic password for the dashboard user `admin`. Required when `PQ_ADMIN_ENABLED` is true. |

SigV4 requests are verified against the configured local credentials. Every valid credential can use every queue; IAM policy evaluation and per-queue permissions are not part of v1.

## Supported operations

Queue actions:

`CreateQueue`, `GetQueueUrl`, `ListQueues`, `DeleteQueue`, `GetQueueAttributes`, `SetQueueAttributes`, `PurgeQueue`, `ListDeadLetterSourceQueues`

Message actions:

`SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`, `DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`

Writable queue attributes are `VisibilityTimeout`, `DelaySeconds`, `MessageRetentionPeriod`, `ReceiveMessageWaitTimeSeconds`, `MaximumMessageSize`, and `RedrivePolicy`. The remaining supported attributes are read-only queue metadata and approximate message counts.

## Guarantees and important behaviour

- **At least once:** a message may be delivered more than once after a visibility expiry, lost response, retry, or consumer crash. Consumers must make side effects idempotent.
- **Receipt fencing:** a new receive replaces the receipt handle. A superseded handle cannot delete the message or change its visibility.
- **Visibility expiration is lazy:** expiration makes a message eligible immediately; no background job is required to recover it.
- **Claim commit before work:** a receive commits before returning, and no database connection or lock is held by a consumer while it processes the message.
- **Long polling does not hold database connections:** a dedicated listener per service process receives notifications, with time-based rechecks as the source of truth.
- **Retention:** messages past their retention deadline are immediately ineligible and are removed in bounded cleanup batches.
- **Purge and delete:** logical effects are immediate. Outstanding handles are invalidated, and physical cleanup happens asynchronously.
- **Dead-letter queue:** a source queue with a redrive policy delivers a message at most `maxReceiveCount` times. The next eligible receive attempts to move it to the configured target queue instead. A queue referenced as an active dead-letter target cannot be deleted.
- **Durability:** the service's durability is PostgreSQL's durability. Back up and restore PostgreSQL independently; the service does not provide host-level high availability.

## Migrations

Migrations are explicit, hand-written SQL revisions managed by Alembic:

```bash
uv run postgres-queue migrate
```

Run migrations before starting a new service version. Service instances do not migrate themselves on startup.

## Testing

Integration and compatibility tests require PostgreSQL. Start the development database, then run:

```bash
docker compose -f compose.dev.yaml up -d postgres
uv run pytest
```

The test suite uses a separate `postgres_queue_test` database on the same server and exercises the real HTTP service, real SigV4 signatures from boto3, concurrent claims, receipt fencing, long polling, dead-lettering, and boto3 compatibility. Override the target with `TEST_DATABASE_URL` if needed.

## Container deployment

The deployment Compose stack contains PostgreSQL, a one-shot migration service, and the queue service:

```bash
cp .env.example .env
# edit .env: set credentials, database password, and PQ_PUBLIC_URL
docker compose up -d --build
```

The queue image runs as a non-root user and contains the Python service, its locked virtual environment, and migration tooling. PostgreSQL is a separate service. Migrations run as an explicit one-shot service before the queue starts.

`PQ_PUBLIC_URL` must match the endpoint clients use in `endpoint_url`, because returned queue URLs are built from it.

To stop the Compose stack without losing queue data, see [Stop, restart, and remove](doc/INSTALLATION.md#b6-stop-restart-and-remove).

For server deployment, environment details, upgrades, backups, air-gapped image transfer, and troubleshooting, follow [INSTALLATION.md](doc/INSTALLATION.md).

## Performance and load testing

Batch operations (`SendMessageBatch`, `DeleteMessageBatch`, `ChangeMessageVisibilityBatch`) execute in a single database transaction per batch while preserving SQS semantics and partial-failure responses. To measure throughput and latency on your own hardware, run the included boto3 load test:

```bash
uv run python loadtest/loadtest.py --produce-rate 1000 --consume-rate 1000 --duration 60
```

See [doc/PERFORMANCE.md](doc/PERFORMANCE.md) for methodology, metrics, and the batch optimization details, and [loadtest/README.md](loadtest/README.md) for all options. Results vary by environment and are intentionally not committed to the repository.

## Health dashboard

An optional read-only queue health dashboard is available at `GET /admin`. It shows each active queue with its available, in-flight, and delayed message counts, oldest available message age, visibility timeout, and dead-letter relationships. It does not show message bodies, attributes, receipt handles, or individual messages, and it never modifies queue state.

The dashboard is disabled by default. Enable it with `PQ_ADMIN_ENABLED=true` and a required `PQ_ADMIN_TOKEN`, then sign in with HTTP Basic auth as user `admin` and that token as the password. The JSON snapshot behind it is also available at `GET /admin/api/overview`:

```bash
curl -fsS -u admin:CHANGE_ME http://127.0.0.1:8000/admin/api/overview
```

Dashboard queries use a separate small read-only connection pool with statement and lock timeouts, so they cannot consume the SQS connection pool or modify queue state.

## Operations

- Liveness: `GET /healthz`
- Database and schema-revision readiness: `GET /readyz`
- Optional read-only queue health dashboard: `GET /admin` (disabled by default)
- Request logs include action, status, and duration. Message bodies, attributes, credentials, and receipt handles are not logged.
- All queue operations are sent to `POST /` using the AWS JSON 1.0 target header and SigV4 authentication.
