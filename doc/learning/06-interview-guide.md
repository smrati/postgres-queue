# 6. Interview guide: explaining postgres-queue end to end

Use this as a script and question bank. Every claim here maps to code or tests in this
repository. When you mention performance, keep it environment-specific — do not quote a
hard number as a universal guarantee.

## 6.1 Elevator pitch (30 seconds)

> `postgres-queue` is a durable, pull-based message queue built on PostgreSQL with an
> SQS-compatible AWS JSON API. Clients use stock boto3 or the AWS CLI by pointing the
> endpoint at the service. Messages are rows in PostgreSQL; consumers claim up to ten
> messages at a time using `FOR UPDATE SKIP LOCKED`, receive a fencing receipt handle and
> a visibility deadline in database time, and acknowledge with that current handle. We get
> at-least-once delivery, lazy visibility/retention expiry, long polling with
> `LISTEN/NOTIFY` as a wake-up hint, and automatic dead-lettering — without adding a broker
> or cache.

## 6.2 Two-minute version / whiteboard narrative

1. **Problem:** apps need durable work queues; adding a broker is operational overhead.
   Postgres is often already present and transactional.
2. **Boundary:** one HTTP service; PostgreSQL is the only durable state; clients speak
   standard SQS JSON API with local SigV4 credentials. The service is the only writer to
   its schema.
3. **Two tables:** `queues` (config, active/deleted lifecycle, `generation`) and
   `messages` (body/attributes JSONB, DB timestamps `sent_at`/`visible_at`/`expires_at`,
   `receive_count`, receipt hash). No state column — states are derived from timestamps
   and current claim.
4. **Send:** one transaction inserts message with DB clock and optionally `NOTIFY` on
   commit; batch send does one transaction with multi-row insert.
5. **Receive:** one transaction selects due rows with `FOR UPDATE SKIP LOCKED LIMIT n`,
   moves exhausted messages to DLQ, or replaces receipt hash + sets visibility deadline +
   increments receive count. Commit before response; no locks held while consumer works.
6. **Acknowledge/extend:** `DELETE`/`UPDATE` conditional on current receipt hash; old
   handles fail (`ReceiptHandleIsInvalid`) — fencing.
7. **Long poll:** in-memory `SignalHub` + per-process PostgreSQL `LISTEN` connection;
   notification wakes waiters, time-based recheck is source of truth; no DB connection
   held while waiting.
8. **Expiry/cleanup:** visibility/retention/DLQ eligibility are lazy from DB timestamps;
   bounded maintenance deletes unreachable rows with advisory lock + `SKIP LOCKED`.
9. **Purge/delete:** bump generation / mark queue deleted; old rows invisible immediately;
   cleanup later.
10. **Tradeoffs:** at-least-once not exactly-once; no ordering; PostgreSQL throughput/disk
    bound; batch transactions reduce commit/fsync overhead; horizontal service instances
    coordinate through PostgreSQL.

Draw the flow `client -> app (SigV4, strict schema, dispatch) -> service (SQL) -> Postgres`
and the wake-up path `pg_notify -> Notifier LISTEN -> SignalHub -> waiting receive loop`.

## 6.3 Likely interview questions and model answers

### Design and requirements

**Q: Why build this on PostgreSQL instead of using SQS/Kafka/RabbitMQ/Redis?**
A: The product goal is a generic durable queue with no broker/cache/cloud dependency,
suitable for local and air-gapped deployments. PostgreSQL gives ACID transactions, row
locks, `SKIP LOCKED`, DB time, JSONB, `LISTEN/NOTIFY`, and a durable recovery story that
most teams already operate. Tradeoff: throughput is bounded by PostgreSQL
writes/commits/disk and vacuum rather than a log-based broker; it's for work queues with
at-least-once semantics, not high-throughput streaming. We make it SQS-compatible so
clients don't need a custom SDK.

**Q: Why SQS compatibility?**
A: It lets existing boto3/AWS CLI apps switch by setting `endpoint_url` and local creds.
Compatibility is a constraint: AWS JSON 1.0 envelopes, SigV4, action names, errors,
checksums, batch partial failures. Unsupported semantics are rejected explicitly rather
than accepted with different behaviour (e.g., FIFO queues, tags, IAM, dedup IDs,
`AWSTraceHeader`, request attempt IDs).

**Q: What are the non-goals / what did you deliberately not build?**
A: FIFO/ordering, deduplication, topics/fan-out, replay/redrive-back, transactional
enqueue into caller DB, per-queue IAM, push delivery, consumer registry, tag/KMS/Lambda
integration. Standard queues only; at-least-once; no ordering guarantee.

**Q: Why no consumer registry?**
A: A receipt handle identifies a claim, not a consumer. Tracking consumers adds state,
heartbeats, cleanup, and ownership semantics we don't need. A crashed consumer's claim
simply expires via visibility timeout and the message is redelivered. Tradeoff: no
consumer attribution/history (the dashboard shows queue state, not "which service holds
this message").

### Correctness and delivery

**Q: How do you guarantee two consumers don't get the same message?**
A: Claim transaction uses `SELECT ... WHERE eligible ORDER BY visible_at, id FOR UPDATE
SKIP LOCKED LIMIT max_messages`, then updates each row and commits before responding. Row
locks ensure one transaction owns each row until commit; `SKIP LOCKED` makes other
receivers skip locked rows rather than block.

**Q: What if a message is delivered twice?**
A: At-least-once is expected: visibility timeout expiry, lost response, consumer crash,
or producer retry after a lost send response (no send dedup). Consumers must be
idempotent using message ID or business key. We do not promise exactly-once side effects.

**Q: Explain receipt handle fencing.**
A: Each receive generates a random handle and stores only its SHA-256 in
`messages.receipt_hash`; the unique partial index is on receipt hash. Delete and
ChangeVisibility match `queue_id + generation + receipt_hash`. A later receive replaces
the hash, so the earlier consumer's handle no longer matches and gets
`ReceiptHandleIsInvalid`. Expiry alone doesn't replace the handle; the next receive does.

**Q: Why store a hash instead of the handle?**
A: The receipt handle is a secret claim credential. Storing its SHA-256 lets us look up
and fence claims with an indexed hash without storing the raw handle; we don't log it
either. It also keeps the unique partial index smaller/opaque.

**Q: Why is database time authoritative? How do you ensure that?**
A: Every visibility/delay/retention/expiry comparison and timestamp assignment uses
`clock_timestamp()` inside SQL (`visible_at`, `expires_at`, `receive_count`,
`first_received_at`). Application server clocks don't decide eligibility, so multiple
instances with skewed clocks agree. App clocks only matter for SigV4 request skew checks.

**Q: How does long polling work without holding a DB connection or lock?**
A: `receive_messages` loops: try `_claim_once` in a short transaction; if empty, wait on
in-memory `SignalHub` event with timeout `min(poll_interval_seconds, remaining)`, then
recheck; deadline is `WaitTimeSeconds`. No connection/transaction is open while waiting.
A PostgreSQL `LISTEN` connection per service process receives `pg_notify(queue_events,
queue_id)` from senders after commit and wakes the hub early; the DB recheck is still the
source of truth because notifications can be missed/coalesced.

**Q: Walk through what happens when a notification is lost or a `NOTIFY` arrives before
the waiter starts waiting.**
A: Notification only wakes early; if missed, the timeout recheck (default 0.25s when long
polling) finds the message. `SignalHub` avoids lost wake-ups with a per-queue version
counter and event: waiter captures version before claim, checks version before waiting and
again after getting the event; since SQL is checked before waiting, a notify between the
claim check and event wait is observed by the version recheck. If notify happens before
the claim check, the claim sees the committed row.

**Q: Explain visibility timeout and lazy expiry.**
A: Receive sets `visible_at = now + visibility_timeout`. A message is eligible when
`visible_at <= now` and `expires_at > now`. When visibility expires nothing writes or
runs; the next receive query simply matches the row. A stale receipt hash remains until
the next claim replaces it; fencing catches old handles. Retention expiry is the same
idea with `expires_at <= now`: ineligible immediately, deleted later by maintenance.

**Q: How does dead-lettering work?**
A: Source queue can have `RedrivePolicy` (deadLetterTargetArn, maxReceiveCount). During
claim, if a due row has `receive_count >= max_receive_count`, instead of returning it the
same transaction moves its row to the target queue/generation, sets `visible_at=now`,
resets `expires_at` using target retention from original `sent_at`, resets `receive_count`
to 0 and `first_received_at`/receipt fields to NULL, and notifies target queue. DLQ is an
ordinary queue; content/attributes/id/sent_at preserved. DLQ moves count toward receive
limit so one receive can't move unbounded backlog. Active DLQ targets can't be deleted.
Moving messages back (redrive tasks) is explicitly out of v1.

**Q: How do purge and delete work without mass deletes?**
A: `PurgeQueue` increments `queues.generation` in a single row update. All message
queries filter `messages.generation = queues.generation`, so old rows become invisible
and old handles fail immediately; cleanup removes them later. `DeleteQueue` sets
`state='deleted'` and `deleted_at`; active lookups ignore it, claims stop, and its
messages/queue row are cleaned later. Creating same-name queue later gets a new row/id/
generation, so old messages can't leak in. This avoids long table locks on request path.

**Q: How does maintenance work, and why isn't it required for correctness?**
A: Background loop every 30s (configurable); up to 20 bounded batches per pass; each
transaction tries a global `pg_try_advisory_xact_lock` so only one service instance
cleans at a time; selects expired / deleted-queue / old-generation rows ordered by
`expires_at`, limited by batch size, `FOR UPDATE OF m SKIP LOCKED`; deletes with CTE;
then clears references between deleted queues and deletes empty deleted queue rows.
Because all read paths already filter eligibility, delayed cleanup only affects disk
space, not semantics.

### SQL / PostgreSQL depth

**Q: Why `SKIP LOCKED`? What happens with two receivers?**
A: `FOR UPDATE` locks selected message rows; `SKIP LOCKED` tells PostgreSQL not to wait
for rows already locked by another transaction. Receiver A locks rows 1–10, receiver B's
query skips them and claims next eligible rows. No application-side lock, no serialization
of all consumers on one queue. It does not promise ordering; ordering is best effort.

**Q: Why the indexes you have?**
A: `messages_claim_idx (queue_id, generation, visible_at)` supports `WHERE queue_id=?
AND generation=? AND visible_at<=now ORDER BY visible_at` for the hot claim query.
`messages_expiry_idx (expires_at)` supports maintenance ordering/filtering by expiry.
`messages_receipt_idx` is a partial unique index on `receipt_hash WHERE receipt_hash IS
NOT NULL`: lookup by current handle for delete/visibility and uniqueness of a receipt to
one message. `queues_active_name_idx` partial unique on `name WHERE state='active'` allows
one active queue per name while old deleted rows linger; concurrent creates use an
advisory lock keyed by queue name to avoid unique race/duplicate decisions.

**Q: What are the isolation/concurrency considerations?**
A: PostgreSQL default READ COMMITTED; each statement sees a snapshot. `FOR UPDATE` row
locks plus atomic `UPDATE ... RETURNING` protect state transitions. Queue rows use
`FOR SHARE` for send/claim/delete to prevent concurrent config/delete changes while
allowing concurrency; `CreateQueue`/`DeleteQueue` take transaction-scoped advisory lock
hashed by name; `SetQueueAttributes` takes `FOR UPDATE` queue row; changing retention
updates messages in same transaction. Claims commit before processing; no long-lived
transactions while waiting/processing.

**Q: How do you model states without a state column?**
A: Derived:
- delayed = `receipt_hash IS NULL AND visible_at > now`
- available = `visible_at <= now`
- in flight = `receipt_hash IS NOT NULL AND visible_at > now`
- expired = `expires_at <= now`
- removed/old = deleted row, deleted queue, or generation mismatch.
Deriving from timestamps avoids background transitions and makes expiry instant. Counts
use `count(*) FILTER (...)` in one query with a snapshot `now` from `clock_timestamp()`.

**Q: Why `clock_timestamp()` vs `now()`?**
A: `now()` is transaction start time; `clock_timestamp()` is actual current time when
evaluated. Using it in inserts/claims/eligibility ensures DB time is the reference and
timestamps in a multi-statement transaction reflect execution time. All eligibility
comparisons use DB clock, never application clock.

**Q: What about JSONB attributes and MD5?**
A: Message attributes are normalised/validated in protocol then stored as JSONB (opaque
to service). Send computes `MD5OfMessageBody` and SQS-encoded `MD5OfMessageAttributes`
(`checksums.py`), returned to clients; receive recomputes `MD5OfBody` and returns selected
attributes by exact name or `prefix.*` patterns.

**Q: Could you make the SQL faster / scale more?**
A: Yes: current code already batches valid SendMessageBatch entries in one transaction
with multi-row unnest insert and does emit a single notification per batch on the
performance branch; batch delete/visibility run one transaction per batch. Further work:
set-based claim update in ReceiveMessage instead of per-row updates inside the transaction,
tune `PQ_DB_POOL_MAX_SIZE` and PostgreSQL `max_connections`/`shared_buffers`/autovacuum,
run multiple service instances behind a load balancer, consider UUIDv7 for better B-tree
locality, monitor vacuum/bloat. We do not turn off `synchronous_commit`/fsync by default
because that weakens the documented durability guarantee.

### Protocol, security, operations

**Q: How does SigV4 verification work here?**
A: Parse `AWS4-HMAC-SHA256` Authorization header; split Credential into access key/date/
region/service/terminator; check region/service/terminator against settings; look up local
credential; validate `x-amz-date` format/date/skew (`PQ_AUTH_CLOCK_SKEW_SECONDS`);
build canonical headers/request, string-to-sign, derive signing key via HMAC chain from
secret; compare signature with `hmac.compare_digest`. Body hash checked against
`x-amz-content-sha256` if present. Tests use real botocore-signed requests and tampering.

**Q: Why strict Pydantic schemas and extra=forbid?**
A: Compatibility requires rejecting unsupported parameters instead of silently ignoring
them. `AwsRequest` uses `extra="forbid", strict=True`; unsupported actions raise
`UnsupportedOperation`; unsupported attrs/params are explicitly rejected. Validation
errors map to `MissingParameter`/`InvalidParameterValue`; batch-level validation errors
match SQS (`EmptyBatchRequest`, `TooManyEntriesInBatchRequest`,
`BatchEntryIdsNotDistinct`, `InvalidBatchEntryId`). Batch entries still report partial
failures in `Successful`/`Failed` with `SenderFault/Code/Message`.

**Q: How do you know boto3 compatibility isn't broken?**
A: `tests/compatibility/test_sqs_protocol.py` starts a real HTTP service + real
PostgreSQL and drives it with real boto3 clients. Covers every supported action, queue
lifecycle, attributes, pagination, send/receive/delete/visibility/DLQ, batch partial
failures, long polling within/across instances, restart durability, unsupported feature
rejection, bad SigV4. Protocol changes require this suite; mocks aren't accepted as
substitutes. We also check `/readyz` DB schema revision.

**Q: How is deployment done?**
A: `compose.yaml`: PostgreSQL service (not exposed host port), optional/one-shot `migrate`
service running Alembic, `queue` service (non-root image, env_file `.env`, internal
listen 0.0.0.0:8000, host publish `${PQ_BIND_IP}:${PQ_HTTP_PORT}:8000`). Migrations are
explicit, never auto-run on service startup; `/readyz` checks `alembic_version` equals
`SCHEMA_REVISION`. `compose.dev.yaml` runs only dev PostgreSQL on 127.0.0.1:55432 for
local/test. Air-gapped deployment transfers images.

**Q: What about the dashboard?**
A: Optional read-only `/admin` and `/admin/api/overview`; disabled by default;
`PQ_ADMIN_ENABLED=true` + required `PQ_ADMIN_TOKEN`; HTTP Basic user `admin`; constant-time
token compare; separate small DB pool; read-only transaction; statement/lock timeouts;
shows queue counts/status/oldest age/redrive/DLQ relationships; never exposes bodies,
attributes, receipt handles, or per-message data; uses same SQL filters as claim logic.
Keeps SQS `/` path untouched.

**Q: What security/logging rules does the project enforce?**
A: No logging of message bodies, attributes, credentials, or receipt handles; SigV4
signature comparison/constant-time; clock-skew checks; no permissive local auth shortcut
that could reach a deployed environment; `.env` never committed; placeholders only in
`.env.example`; dashboard disabled by default.

## 6.4 A great "tell me about a performance problem" answer

Use the batch optimization story:

- **Symptom:** local load test (boto3, 1 KB messages, batch 10) offered 1,000–2,000
  msg/s but achieved ~700 msg/s; send batch p50 ~100 ms while delete/receive were much
  faster. Adding more producer threads mostly increased latency rather than throughput.
- **Root cause:** `SendMessageBatch` looped over entries and called `send_message` per
  entry — each open a connection/transaction, re-read queue row `FOR SHARE`, insert one
  message, call `pg_notify`, commit (WAL fsync). A 10-message batch caused 10
  transactions/commits/lookups/notifications.
- **Fix (branch `perf/batch-transactions`):** service-level batch methods: one
  queue lookup, one transaction per batch; valid messages inserted in one multi-row
  `unnest` insert; coalesced `pg_notify`; delete/visibility batch also one transaction per
  batch. Kept SQS wire semantics: per-entry validation failures still in `Failed`, valid
  entries succeed, receipt fencing/visibility semantics unchanged, response only after
  commit.
- **Verification:** added boto3 compatibility tests for mixed valid/oversized entries,
  duplicate/invalid handles, visibility partial failures/fencing, long-poll wake on batch
  send, missing queue behavior; full test suite + real PostgreSQL; re-ran load test
  locally; environment-dependent results only (do not claim fixed numbers as universal).
- **Lesson:** measure first; the bottleneck was per-message transaction/commit overhead,
  not consumer speed. Systems-level thinking: batch transaction boundaries, fsync cost,
  queue lookups, notification coalescing.

## 6.5 Common traps / misconceptions to avoid

- Do **not** say exactly-once or ordering are provided; standard queues are at-least-once,
  no ordering, no send dedup.
- Do **not** say `LISTEN/NOTIFY` is reliable delivery; it is only a hint; DB recheck is
  truth.
- Do **not** say visibility expiry writes a new receipt; it only changes eligibility; the
  next receive replaces the hash.
- Do **not** say cleanup enforces expiry/visibility; read queries do it lazily.
- Do **not** say consumers can use an old receipt handle after redelivery; fencing rejects
  it.
- Do **not** say the service tracks consumer identities or adapts concurrency; no consumer
  registry.
- Do **not** claim the dashboard can see message content/receipts; it is aggregate,
  metadata-only by design.
- Do **not** claim one service process uses all CPUs; it is one Uvicorn process; scale with
  multiple instances behind a proxy.
- Do **not** claim exact throughput numbers universally; hardware/storage/Postgres config/
  payload/batch/consumer count matter. Explain how to benchmark (`loadtest/`).

## 6.6 Questions you can ask / directions for improvement

- Set-based claim UPDATE in `_claim_once` (one UPDATE ... FROM subselect instead of
  per-row updates) with careful DLQ bounds.
- Postgres tuning (`shared_buffers`, `work_mem`, `commit_delay` group commit, autovacuum
  on high-churn `messages`), pool sizing aligned with `max_connections`.
- Multiple service processes/instances behind load balancer; per-instance LISTEN
  connection; horizontal scaling vs single event loop CPU.
- Metrics/observability: Prometheus/OpenTelemetry, pool wait, DB wait events, queue depth
  (dashboard already gives read-only snapshot), alerting on DLQ depth/oldest age.
- UUIDv7 or time-ordered IDs for insert locality; index/bloat review; larger payload
  storage tradeoffs.
- Extended SQS surface only where semantics can be preserved; keep rejecting deferred
  features explicitly.

## 6.7 60-second practice script

> I built a PostgreSQL-backed SQS-compatible queue service. Only queues and messages are
> stored: queues have config and a generation counter; messages have body, JSONB
> attributes, DB timestamps, receive count, and a hashed receipt handle. State is derived
> from timestamps — delayed, available, in flight, expired — so expiry is lazy.
> Receiving claims rows in one transaction with `FOR UPDATE SKIP LOCKED`, issues a new
> receipt handle, sets a visibility deadline, and commits before returning; no lock is
> held during processing. Delete and visibility updates require the current receipt hash,
> which fences stale consumers. Visibility/retention timeout, crashes and lost responses
> give at-least-once delivery; consumers must be idempotent. Long polling waits in memory
> with a per-process `LISTEN/NOTIFY` wake-up plus time-based DB rechecks. Dead-lettering
> moves messages to an ordinary queue after `maxReceiveCount`. Purge bumps a generation
> counter to invalidate messages immediately; bounded maintenance cleans rows with
> advisory locks and `SKIP LOCKED`. On the wire it implements AWS JSON 1.0 SQS with SigV4
> and strict validation, verified with real boto3 tests. The main performance lesson was
> that batch operations were ten per-message transactions and commits; batching them into
> one transaction per batch removed the dominant fsync/round-trip overhead while keeping
> SQS semantics.
