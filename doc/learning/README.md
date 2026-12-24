# Learning guide: postgres-queue end to end

This directory is a guided deep dive for someone who wants to **understand the system**, not
just call its API. It explains the design decisions, the PostgreSQL features used, the SQL
queries, the delivery guarantees, and the tradeoffs. You should be able to read these
documents and explain the project in a system-design or technical interview.

> The authoritative contract is [`../ARCHITECTURE.md`](../ARCHITECTURE.md). These learning
> documents explain and connect the implementation to those decisions; if they ever
> disagree, `ARCHITECTURE.md` wins.

## Reading paths

### If you have 15 minutes

1. [`01-system-design.md`](01-system-design.md) — problem, boundary, components, decisions.
2. [`02-data-model-and-sql.md`](02-data-model-and-sql.md) — schema, message states, key SQL.
3. [`03-internals-and-failure-model.md`](03-internals-and-failure-model.md) — claim/fencing,
   long polling, notifications, dead-lettering, maintenance, failure scenarios.

### If you have 1–2 hours (deep study)

Read all six documents in order:

| Document | What you will learn |
| --- | --- |
| [`01-system-design.md`](01-system-design.md) | Requirements, non-goals, component architecture, the major design decisions and their tradeoffs |
| [`02-data-model-and-sql.md`](02-data-model-and-sql.md) | Tables, indexes, message state derivation, why each SQL query is written the way it is, PostgreSQL features used |
| [`03-internals-and-failure-model.md`](03-internals-and-failure-model.md) | Step-by-step send/receive/delete/long-poll/DLQ/cleanup flows, transactions, concurrency, crash scenarios, invariants |
| [`04-protocol-sigv4-and-compatibility.md`](04-protocol-sigv4-and-compatibility.md) | AWS JSON 1.0 wire protocol, SigV4 verification, strict schemas, error mapping, batch semantics, compatibility testing |
| [`05-code-walkthrough.md`](05-code-walkthrough.md) | Repository map and trace of every request through the actual code |
| [`06-interview-guide.md`](06-interview-guide.md) | Interview pitches, whiteboard narrative, likely questions with model answers, traps to avoid |

### If you are preparing for an interview

Start with `01`, then read `06-interview-guide.md`, and use `02`, `03`, `04`, `05` as
reference when an answer needs implementation depth.

## How to verify what you read

The documents point to files under `src/postgres_queue/`, `migrations/`, and `tests/`.
Practical exercises:

1. Run the service and use boto3 (`README.md` quick start, or `examples/`).
2. Run the test suite (`tests/unit`, `tests/integration`, `tests/compatibility`) and read
   the test that proves each guarantee.
3. Open `migrations/versions/0001_initial.py` next to `02-data-model-and-sql.md`.
4. Run `loadtest/loadtest.py` and read `../PERFORMANCE.md` for the performance discussion.
5. Open the dashboard (`/admin`) after reading `05-code-walkthrough.md` to see the
   read-only side of the system.

## The system in one paragraph

`postgres-queue` is a durable, pull-based message queue whose only durable state is
PostgreSQL. It exposes the SQS-compatible AWS JSON 1.0 API so existing boto3/AWS CLI
clients can use it by pointing `endpoint_url` at the service and configuring local SigV4
credentials. Standard queues offer at-least-once delivery with no ordering or send
deduplication. Messages live in a `messages` table; receiving claims rows with
`FOR UPDATE SKIP LOCKED`, issues a new receipt handle, and sets a visibility deadline in
database time. The claim commits before the response is returned, and no lock is held
while a consumer processes the message. Expiry is lazy and derived from timestamps;
`LISTEN/NOTIFY` only wakes long pollers early; bounded maintenance deletes unreachable
rows. Dead-lettering is automatic when a receive budget is exhausted.

## Key vocabulary

- **Queue** — named runtime resource with configuration and an internal identity
  (`queues.id`), plus a `generation` counter used for purge/delete invalidation.
- **Message state** — derived, not stored: delayed, available, in flight, removed/expired.
- **Receipt handle** — opaque claim credential and fencing token returned by receive.
  Only its SHA-256 hash is stored (`receipt_hash`).
- **Visibility timeout** — how long a received message stays hidden before it becomes
  eligible for another receive.
- **Long polling** — waiting for a message for up to `WaitTimeSeconds` without holding a
  database connection or row lock.
- **Dead-letter queue (DLQ)** — ordinary queue named by another queue's `RedrivePolicy`.
- **Generation** — integer incremented by `PurgeQueue`; old messages/receipts belong to an
  older generation and become unreachable immediately.
- **At-least-once** — a message may be delivered more than once; consumers must be
  idempotent. Not exactly-once.
