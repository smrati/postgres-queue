# 1. System design and architecture

## 1.1 The problem

Applications need a durable way to hand work from producers to consumers without
introducing a separate broker, cache, or cloud dependency. `postgres-queue` provides a
generic, durable, pull-based message queue backed by PostgreSQL. Producers send opaque
messages to named queues; consumers receive messages, process them, and acknowledge them.
The service is usable as a local drop-in endpoint for the supported Amazon SQS standard
queue operations through official AWS SDKs and the AWS CLI.

The service knows only three concepts: **queues**, **messages**, and **receipt handles**.
It has no domain events, consumer registry, handlers, replay history, or hardcoded queue
names. Message bodies and attributes are opaque.

## 1.2 Requirements and non-goals

**Primary constraints**

- **SQS wire compatibility** for the supported operations: AWS JSON 1.0 protocol,
  SigV4 authentication, SQS action names, headers, error codes, checksum fields, batch
  formats, and response shapes. A client changes only the endpoint URL and local
  credentials.
- **Standalone service**: clients use HTTP, never access queue tables directly. The
  service is the only writer to its schema.
- **PostgreSQL as sole durable state**: no extra broker/cache. PostgreSQL durability is
  the service durability; backups/restore belong to operations.
- **Standard queues first**: at-least-once delivery, no ordering guarantee, no send
  deduplication, no FIFO/fairness.
- **Explicit rejection**: unsupported SQS features are rejected with errors rather than
  silently approximated.

**Deliberately out of v1** (see `doc/ARCHITECTURE.md` section 9): FIFO/deduplication,
topics/fan-out, replay/message move tasks/redrive-back, transactional enqueue into a
caller's database, IAM/per-queue authorization, push delivery, consumer frameworks,
queue tags, KMS/SSE, Lambda/EventBridge, legacy SQS Query/XML protocol.

## 1.3 Component architecture

```text
   AWS SDK (boto3) / AWS CLI / any SQS-compatible client
                         |
                         | POST /   AWS JSON 1.0 + SigV4
                         v
      +----------------------------------------------+
      |  Queue service process (Starlette + Uvicorn) |
      |                                              |
      |  app.py        HTTP boundary, health/auth    |
      |  protocol/     SigV4, strict schemas,        |
      |                dispatch, error mapping       |
      |  service/      queue/message transactions    |
      |                and SQL                        |
      |  notify.py     LISTEN connection + in-proc   |
      |                waiter hub                     |
      |  maintenance.py bounded background cleanup   |
      |  admin.py      optional read-only dashboard  |
      |  db.py         psycopg async pool            |
      +----------------------------------------------+
                         |
                         | private schema (queues, messages)
                         v
                  +-------------------+
                  |    PostgreSQL     |
                  |  sole durable     |
                  |  state            |
                  +-------------------+
```

One deployable process (multiple instances may run against the same database). No
external control plane, broker, cache, or outbound cloud call. Suitable for air-gapped
deployments.

## 1.4 Major design decisions and tradeoffs

### D1. PostgreSQL as the queue engine

**Why**

- One durable, transactional system of record; no broker to operate or back up separately.
- `FOR UPDATE SKIP LOCKED` lets concurrent consumers atomically claim distinct rows
  without blocking each other. See `QueueService._claim_once` in
  `src/postgres_queue/service/queues.py`.
- Database time (`clock_timestamp()`) is authoritative for visibility, delay, retention,
  and expiry, eliminating application-clock correctness bugs.
- SQL/PG give us transactional updates for purge/delete/DLQ moves and strong constraints.

**Tradeoffs**

- Message throughput is bounded by PostgreSQL write/commit throughput and vacuum
  behavior; it is not a Kafka-class streaming log.
- High consumer concurrency on one queue can cause row/index contention; multiple queues,
  PostgreSQL tuning, connection pooling, and batching help.
- Queue data shares database resources with any other databases on that server; size and
  backups are operational concerns.

### D2. SQS-compatible wire protocol instead of a custom SDK

**Why**

- Producers/consumers can use existing boto3/AWS CLI/any SQS SDK by setting
  `endpoint_url`; no custom client library.
- Forces honest semantics: the service either implements SQS behaviour or rejects the
  request; no silent divergence.

**Tradeoffs**

- Must implement SigV4, AWS JSON 1.0 envelopes, checksums, batch partial failures, error
  codes, and many validation details (`protocol/schemas.py`, `protocol/sigv4.py`,
  `protocol/dispatch.py`).
- Compatibility must be proven with real boto3 tests against a running service
  (`tests/compatibility/test_sqs_protocol.py`), not mocks.
- The legacy Query/XML protocol is intentionally not supported; only clients using AWS
  JSON (current SDKs) with endpoint override.

### D3. Pull-based consumers with no consumer registry

**Why**

- Receipt handle identifies a *claim*, not a consumer. The service does not need to track
  consumer identities, heartbeats, or subscriptions.
- Consumers choose processing concurrency and visibility timeout; a crashed consumer needs
  no recovery call because its claim expires lazily.

**Tradeoffs**

- No per-consumer attribution or delivery history; the dashboard can show in-flight
  counts, not “which service owns this message”.
- Receipt fencing is essential: every receive replaces the previous handle, and only the
  current handle can acknowledge or change visibility.

### D4. Standard queues only: at-least-once, no ordering

**Why**

- Avoids per-group ordering locks, deduplication state, and exactly-once illusions.
- Simple, horizontally scalable claim query; can deliver multiple times after visibility
  expiry, lost responses, retries, or crashes.

**Tradeoffs**

- Consumers must be idempotent (use message ID or own business key).
- No ordering guarantee, including between messages from the same producer.

### D5. Lazy expiry, timestamps as state

Message state is derived from timestamps and current claim, not a background state machine:

| State | Derivation |
| --- | --- |
| Delayed | `receipt_hash IS NULL AND visible_at > now` |
| Available | `visible_at <= now` (not currently claimed) |
| In flight | `receipt_hash IS NOT NULL AND visible_at > now` |
| Expired | `expires_at <= now`; immediately ineligible |
| Removed | acknowledged, purged, or queue deleted |

**Why:** a crashed consumer or expired message needs no recovery job; eligibility changes
the instant the database timestamp passes. Cleanup is only space reclamation.

### D6. `LISTEN/NOTIFY` as a wake-up hint only

**Why:** long polls wait in memory; after a producer commits a visible message, a
PostgreSQL `NOTIFY` wakes waiters on any service instance. This avoids busy polling.

**Correctness rule:** notifications are not durable, may be coalesced or missed, and never
carry delivery guarantees. Receive loops always recheck the database with a time-bounded
interval (`PQ_POLL_INTERVAL_SECONDS`, default 0.25s).

### D7. Claim commits before work, no long-held locks

Receive claims up to `MaxNumberOfMessages` in one transaction, issues receipt handles,
sets visibility deadlines, and commits **before** returning the HTTP response. Consumer
processing happens outside any database transaction or lock. Long polling also holds no
database connection or transaction while waiting.

### D8. Receipt fencing and hashed handles

- Receipt handle generated as random URL-safe token (`secrets.token_urlsafe(32)`).
- Only `SHA-256(handle)` is stored in `receipt_hash` (bytea); the raw handle is returned
  once to the client and not stored/logged.
- Delete/ChangeVisibility match `queue_id + generation + receipt_hash`. A later receive
  replaces the hash, so old handles fail with `ReceiptHandleIsInvalid`.

### D9. Queue generation for purge/delete

`PurgeQueue` increments `queues.generation` in one small transaction. Messages with an
older generation become unreachable immediately because every message query filters
`m.generation = q.generation`. Physical cleanup later deletes old rows. `DeleteQueue`
marks `queues.state = 'deleted'`; the same generation filtering and active-queue checks
hide the queue/messages immediately. This avoids mass row locks/deletes on the request path.

### D10. One service process, PostgreSQL as the coordination point

- Multiple service instances can run against one PostgreSQL database.
- Claims coordinate via row locks; wake-ups via PostgreSQL notifications plus time rechecks;
  maintenance uses a PostgreSQL transaction advisory lock so only one instance performs a
  cleanup batch at a time.
- No authoritative queue state is kept in process memory. Restarting the service loses
  nothing durable.

## 1.5 Functional surface

**Queue actions:** `CreateQueue`, `GetQueueUrl`, `ListQueues`, `DeleteQueue`,
`GetQueueAttributes`, `SetQueueAttributes`, `PurgeQueue`, `ListDeadLetterSourceQueues`.

**Message actions:** `SendMessage`, `SendMessageBatch`, `ReceiveMessage`, `DeleteMessage`,
`DeleteMessageBatch`, `ChangeMessageVisibility`, `ChangeMessageVisibilityBatch`.

Writable queue attributes: `VisibilityTimeout`, `DelaySeconds`,
`MessageRetentionPeriod`, `ReceiveMessageWaitTimeSeconds`, `MaximumMessageSize`,
`RedrivePolicy`. Read-only: `QueueArn`, `ApproximateNumberOfMessages`,
`ApproximateNumberOfMessagesNotVisible`, `ApproximateNumberOfMessagesDelayed`,
`CreatedTimestamp`, `LastModifiedTimestamp`.

Optional read-only dashboard: `GET /admin`, `GET /admin/api/overview` (disabled by
default, Basic auth with `PQ_ADMIN_TOKEN`, metadata only, separate read-only DB pool).

## 1.6 Guarantees and limits to talk about

- **At-least-once**, not exactly-once: duplicates may happen; side effects must be
  idempotent.
- **Receipt fencing** prevents a stale consumer from acknowledging or changing visibility
  of a message now claimed by another consumer; it does not undo side effects already
  performed.
- **DB time authoritative**; app clocks only matter for SigV4 skew checks and dashboard
  display.
- **Delivery/visibility/retention/DLQ all derived from persisted timestamps**.
- **Durability = PostgreSQL durability**; no replication/HA of PostgreSQL itself in this
  project.
- **Dead-lettering** moves a message to the target when it becomes eligible again after
  exhausting `maxReceiveCount`, preserving content/attributes; DLQ is an ordinary queue.
- **Purge/delete logical effects immediate**, physical removal asynchronous/bounded.

## 1.7 Scaling and failure model (interview framing)

- Scale **read/consume concurrency** by adding consumers; PostgreSQL row locks keep claims
  safe. Scale service protocol CPU by running multiple service instances behind a load
  balancer. Scale storage/IO by PostgreSQL resources and tuning.
- Bottlenecks to mention: per-message commits (optimized batch requests to one transaction
  per batch), connection pool limits, `FOR UPDATE SKIP LOCKED` contention on hot queues,
  autovacuum/bloat on `messages`, fsync/WAL cost, single Python event loop per process.
- Failure cases:
  - service crash after send commit but before response → producer retry can create a
    duplicate (no send dedup).
  - service crash after receive commit before consumer sees response → message hidden
    until visibility timeout expires, then redelivered.
  - consumer crash → same visibility-expiry redelivery.
  - lost notification → time-bounded recheck still finds messages.
  - PostgreSQL crash → committed data survives to the extent PostgreSQL durability
    provides; service holds no state.

See `03-internals-and-failure-model.md` for the step-by-step flows behind these claims.
