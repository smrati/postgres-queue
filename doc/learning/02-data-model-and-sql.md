# 2. Data model, SQL, and PostgreSQL features

The schema is deliberately small: two real tables (`queues`, `messages`), plus Alembic's
`alembic_version`. There are **no** consumer, subscription, delivery, topic, or history
tables. The source of truth for schema is `migrations/versions/0001_initial.py`.

## 2.1 `queues` table

| Column | Meaning / why it exists |
| --- | --- |
| `id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY` | Internal queue identity distinct from name. Used for FK/locks/notifications. |
| `name TEXT NOT NULL` | Queue name (SQS rules: 1–80 chars, letters/digits/`-`/`_`). |
| `state TEXT NOT NULL DEFAULT 'active'` | `active` or `deleted`. Deleted queues disappear logically immediately; row cleaned later. |
| `generation BIGINT NOT NULL DEFAULT 0` | Incremented by `PurgeQueue`. Every message query filters current generation. |
| `visibility_timeout`, `delay_seconds`, `message_retention_period`, `receive_wait_time_seconds`, `maximum_message_size` | Queue configuration with SQS-like bounds/defaults. |
| `redrive_target_queue_id BIGINT` | Internal FK/identity of the dead-letter queue. |
| `redrive_target_arn TEXT` | ARN as configured/returned in attributes. |
| `max_receive_count INTEGER` | Maximum deliveries from source before moving to DLQ. |
| `created_at`, `modified_at`, `deleted_at` | Timestamps in DB time. |

Constraints/indexes:

- Partial unique index `queues_active_name_idx ON queues (name) WHERE state = 'active'`:
  only one active queue per name; a deleted queue with the same name does not block
  recreating a new one (new internal id/generation).
- Check constraint: redrive columns are all NULL or all present; target cannot be self.
- `CreateQueue` is idempotent if existing active queue has same attributes; conflicting
  attributes return `QueueNameExists`.
- `SetQueueAttributes` takes `FOR UPDATE` on the queue row; changing retention updates
  existing messages' `expires_at` in the same transaction.

## 2.2 `messages` table

| Column | Meaning / why it exists |
| --- | --- |
| `id UUID PRIMARY KEY` | Service-generated message ID returned to SQS clients. |
| `queue_id BIGINT NOT NULL REFERENCES queues(id) ON DELETE CASCADE` | Owning queue. |
| `generation BIGINT NOT NULL` | Queue generation when message was sent; filters out messages from before a purge. |
| `body TEXT NOT NULL` | Opaque message body. |
| `attributes JSONB NOT NULL DEFAULT '{}'` | Opaque typed message attributes (normalised, validated in protocol layer). |
| `sent_at TIMESTAMPTZ NOT NULL` | DB time of send; base for retention. |
| `visible_at TIMESTAMPTZ NOT NULL` | When message becomes available (delay / visibility timeout deadline). |
| `expires_at TIMESTAMPTZ NOT NULL` | Retention deadline (`sent_at + retention`); checked on every read. |
| `receive_count INTEGER NOT NULL DEFAULT 0` | Delivery attempts; drives DLQ budget and returned `ApproximateReceiveCount`. |
| `first_received_at TIMESTAMPTZ` | Set on first delivery (`COALESCE`). |
| `sender_id TEXT NOT NULL` | Access key ID of sender (returned as `SenderId`). |
| `receipt_hash BYTEA` | SHA-256 of current receipt handle, or NULL if unclaimed. |
| `receipt_issued_at TIMESTAMPTZ` | Issued time for current claim (paired nullability check). |

Constraints/indexes:

- `CHECK (expires_at > sent_at)`.
- `CHECK ((receipt_hash IS NULL) = (receipt_issued_at IS NULL))` — claim fields stay paired.
- `messages_claim_idx ON messages (queue_id, generation, visible_at)` — supports the
  hot claim query `WHERE queue_id=? AND generation=? AND visible_at <= now ORDER BY
  visible_at, id` and filtering.
- `messages_expiry_idx ON messages (expires_at)` — supports cleanup ordering/filter by
  expiry.
- `messages_receipt_idx UNIQUE ON messages (receipt_hash) WHERE receipt_hash IS NOT NULL`
  — a receipt handle maps to at most one claimed message; delete/visibility lookup by
  hash stays indexed. NULLs (unclaimed) are excluded.
- No `state` column: state is **derived** from `visible_at`, `receipt_hash`, and `now`.

## 2.3 Derived message states

Using database time `now = clock_timestamp()` and only live messages
(`expires_at > now`, current queue generation):

| State | Predicate | Notes |
| --- | --- | --- |
| Delayed | `receipt_hash IS NULL AND visible_at > now` | Initial delay; never received yet. |
| Available | `visible_at <= now` | Includes unclaimed and messages whose visibility timeout expired (even if old `receipt_hash` still set until next receive replaces it). |
| In flight | `receipt_hash IS NOT NULL AND visible_at > now` | Currently claimed, hidden. |
| Expired | `expires_at <= now` | Immediately ineligible even before cleanup deletes row. |
| Removed | acknowledged (`DELETE`), purged (`generation` mismatch), or queue deleted (`queues.state`) | Not delivered again. |

`GetQueueAttributes` calls these counts `ApproximateNumberOfMessages` (available),
`ApproximateNumberOfMessagesNotVisible` (in flight), and
`ApproximateNumberOfMessagesDelayed` (delayed). The implementation rejects unsupported
attributes rather than ignoring them.

## 2.4 SQL walkthrough

All SQL lives in `src/postgres_queue/service/queues.py` and
`src/postgres_queue/service/overview.py` (plus query bits for schema revision check in
`db.py`). Protocol code contains no raw SQL.

### SendMessage (single)

`QueueService.send_message`:

1. Generates UUID and computes body/attribute MD5 checksums (client-visible fields).
2. Transaction:
   - Look up active queue `FOR SHARE` (allows concurrent sends, blocks concurrent
     delete/update of same queue config while transaction runs).
   - Check message size against queue `maximum_message_size`.
   - Insert with DB time:
     ```sql
     WITH t AS (SELECT clock_timestamp() AS now)
     INSERT INTO messages (
         id, queue_id, generation, body, attributes, sent_at,
         visible_at, expires_at, sender_id
     )
     SELECT %s, %s, %s, %s, %s, t.now,
            t.now + (%s * INTERVAL '1 second'),
            t.now + (%s * INTERVAL '1 second'), %s
     FROM t
     RETURNING sent_at
     ```
   - If effective delay is 0, publish `SELECT pg_notify('queue_events', queue_id)` inside
     the same transaction. Notification becomes visible to listeners after commit.
3. Return message id + checksums after commit.

Why `clock_timestamp()` not `now()`: `now()` is transaction start time; `clock_timestamp()`
is actual clock at statement execution, matching architecture's "database time is
authoritative" and crossing multiple statements properly. (For a single transaction this
is still consistent enough; the important part is DB clock, not app clock.)

### SendMessageBatch (batch optimization on the performance branch)

In `send_message_batch`, one transaction does one queue `FOR SHARE` lookup, validates each
entry (per-entry oversized failure becomes a `BatchSendOutcome(error=...)` without
aborting valid entries), and inserts all valid messages in one multi-row `unnest` insert:

```sql
INSERT INTO messages (...)
SELECT v.id, %s, %s, v.body, v.attributes::jsonb, t.now,
       t.now + (v.delay_seconds * INTERVAL '1 second'),
       t.now + (%s * INTERVAL '1 second'),
       v.sender_id
FROM unnest(
    %s::uuid[], %s::text[], %s::text[], %s::integer[], %s::text[]
) AS v(id, body, attributes, delay_seconds, sender_id)
CROSS JOIN (SELECT clock_timestamp() AS now) t
```

One `pg_notify` per batch if any inserted message has zero delay. This replaced ten
commits/fsyncs/queue lookups/notifications per 10-message batch. See `doc/PERFORMANCE.md`
for the reasoning and how to benchmark it.

### ReceiveMessage / claim

`QueueService.receive_messages` handles long-poll loop; `_claim_once` is one claim
transaction:

```sql
SELECT id, body, attributes, sent_at, receive_count,
       first_received_at, sender_id
FROM messages
WHERE queue_id = %s AND generation = %s
  AND visible_at <= clock_timestamp()
  AND expires_at > clock_timestamp()
ORDER BY visible_at, id
FOR UPDATE SKIP LOCKED
LIMIT %s
```

Key ideas:

- `FOR UPDATE` locks selected rows for this transaction so two concurrent receivers cannot
  choose the same row.
- `SKIP LOCKED` makes receivers skip rows locked by another transaction instead of
  waiting/serializing; concurrent consumers claim disjoint batches.
- `LIMIT max_messages` and ordering by `visible_at, id` are best-effort; ordering is not
  promised by the product.
- `clock_timestamp()` in `WHERE` makes visibility/expiry lazy and immediate.

For each due row, inside the same transaction:

- If the source queue has a redrive policy and `receive_count >= max_receive_count`, move
  it to the DLQ instead of claiming (see below). DLQ moves count toward the
  `max_messages` bound.
- Otherwise generate `receipt_handle = secrets.token_urlsafe(32)`, store
  `receipt_hash = sha256(handle)`, and:

```sql
UPDATE messages
SET receipt_hash = %s,
    receipt_issued_at = clock_timestamp(),
    visible_at = clock_timestamp() + (%s * INTERVAL '1 second'),
    receive_count = receive_count + 1,
    first_received_at = COALESCE(first_received_at, clock_timestamp())
WHERE id = %s
RETURNING id, body, attributes, sent_at, receive_count,
          first_received_at, sender_id
```

Transaction commits before HTTP response is sent. No lock/transaction is held while the
consumer processes the message.

### DeleteMessage / DeleteMessageBatch

Single delete:

```sql
SELECT id, generation FROM queues
WHERE name = %s AND state = 'active' FOR SHARE;

DELETE FROM messages
WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
RETURNING id;
```

If no row is returned, `ReceiptHandleIsInvalid` (wrong, superseded, already deleted, or
message belongs to another generation). `DeleteMessageBatch` uses one transaction/queue
lookup and processes entries in order, preserving duplicate/invalid/receipt-fencing
semantics and returning per-entry success/failure.

### ChangeMessageVisibility / batch

```sql
UPDATE messages
SET visible_at = clock_timestamp() + (%s * INTERVAL '1 second')
WHERE queue_id = %s AND generation = %s AND receipt_hash = %s
RETURNING visible_at <= clock_timestamp() AS became_visible;
```

Only the current receipt hash matches; superseded handles fail. If the new deadline makes
the message immediately visible (`became_visible`), a `pg_notify` wakes waiters
(coalesced to one per batch in the batch method). `VisibilityTimeout=0` is how consumers
release a message for immediate retry.

### Move to dead-letter queue

Inside the claim transaction when budget is exhausted:

1. Look up target queue `FOR SHARE`; if missing, raise internal error.
2. Update the same row to belong to target queue/generation, reset `visible_at` to now,
   reset `expires_at = sent_at + target_retention`, reset `receive_count = 0`,
   `first_received_at = NULL`, clear receipt hash/issued time.
3. Notify target queue channel.

The message keeps its id/body/attributes/sent_at; it becomes an ordinary message in the
target queue. `maxReceiveCount` is enforced when a message is *eligible to be received
again*, not immediately during the previous claim.

### PurgeQueue

```sql
UPDATE queues
SET generation = generation + 1, modified_at = clock_timestamp()
WHERE name = %s AND state = 'active'
RETURNING ...;
```

One small row update. All existing messages (old generation) become invisible/undeliverable
immediately because claims, delete, visibility, counts, and cleanup all compare message
generation to current queue generation. A new generation does not block on deleting rows;
physical removal happens in bounded maintenance batches. Messages sent after purge get the
new generation and are unaffected.

### DeleteQueue

Inside a transaction:

1. Take `pg_advisory_xact_lock(hashtextextended('queue:<name>', 0))` to serialize
   concurrent create/delete operations for the same queue name.
2. Look up active queue `FOR UPDATE`; missing → `QueueDoesNotExist`.
3. Reject if another active queue references it as a DLQ target (`InvalidParameterValue`).
4. `UPDATE queues SET state = 'deleted', deleted_at = clock_timestamp(), modified_at = ...`.
   Active-queue filters make it unavailable immediately; outstanding handles fail because
   queue no longer active. Row cleanup is deferred.

### CreateQueue / idempotency

`CreateQueue` takes the same name advisory lock, then:

- If active queue exists: compute requested config, resolve redrive target if needed, and
  compare all config fields + target id. Same → return existing queue (idempotent).
  Different → `QueueNameExists`.
- Otherwise insert. Redrive target ARN is validated to belong to this service (region/
  account prefix), queue name valid/existing active, and not itself.

`pg_advisory_xact_lock(hashtextextended(...))` is a transaction-scoped lock keyed by a
hash of the queue name; it is released on commit/rollback and avoids a unique-violation
race for concurrent create.

### SetQueueAttributes

`SELECT ... FOR UPDATE` on queue; merge patch; validate redrive target; update row with
`modified_at = clock_timestamp()`. If retention changed, update existing messages in same
transaction:

```sql
UPDATE messages
SET expires_at = sent_at + (%s * INTERVAL '1 second')
WHERE queue_id = %s
```

### Counts (`GetQueueAttributes` and dashboard)

```sql
SELECT
  count(*) FILTER (WHERE m.visible_at <= t.now) AS visible,
  count(*) FILTER (WHERE m.receipt_hash IS NOT NULL AND m.visible_at > t.now) AS not_visible,
  count(*) FILTER (WHERE m.receipt_hash IS NULL AND m.visible_at > t.now) AS delayed
FROM messages m
CROSS JOIN (SELECT clock_timestamp() AS now) t
WHERE m.queue_id = %s AND m.generation = %s AND m.expires_at > t.now
```

`FILTER` aggregates compute all three counts in one scan; `CROSS JOIN` exposes one DB
timestamp shared by all predicates. Expired and old-generation messages are excluded.
SQS labels these counts "approximate"; this implementation computes point-in-time counts
but callers should still treat them as snapshots that can change concurrently.

### ListQueues / dead-letter sources

- Prefix uses `LIKE %s ESCAPE '\'` with `%`, `_`, and `\` escaped, preventing wildcard
  injection from queue prefix.
- Pagination is keyset-based: `name > after ORDER BY name LIMIT max_results + 1`; the extra
  row tells whether a `NextToken` needs encoding (base64url of last name). No OFFSET scan.
- DLQ sources similarly filter `redrive_target_queue_id = target.id` and active state.

### Maintenance / cleanup

`src/postgres_queue/maintenance.py` runs periodically
(`PQ_MAINTENANCE_INTERVAL_SECONDS`, default 30s; `PQ_MAINTENANCE_BATCH_SIZE`, default 500;
up to 20 batches per pass). Each batch transaction:

1. Acquires `pg_try_advisory_xact_lock(hashtextextended('postgres_queue:maintenance', 0))`
   — if another service instance holds it, returns 0 (no blocking, no duplicate cleanup).
2. Deletes at most `batch_size` doomed rows:
   ```sql
   WITH doomed AS (
       SELECT m.id
       FROM messages m
       JOIN queues q ON q.id = m.queue_id
       WHERE m.expires_at <= clock_timestamp()
          OR q.state = 'deleted'
          OR m.generation <> q.generation
       ORDER BY m.expires_at
       LIMIT %s
       FOR UPDATE OF m SKIP LOCKED
   )
   DELETE FROM messages m
   USING doomed
   WHERE m.id = doomed.id
   ```
   `SKIP LOCKED` avoids blocking active queries/claims; each batch is bounded so cleanup
   does not hold locks across a large backlog.
3. Separately cleans up deleted queues: first clears redrive fields on deleted queues whose
   target is also deleted (so FK/reference cleanup is possible), then deletes deleted queue
   rows that have no remaining messages.

Cleanup is **not** required for correctness: expired messages, purged generations, and
deleted queues are already excluded by queries before maintenance deletes any row.

### Optional dashboard overview query

`service/overview.py` reads active queues plus target names in one aggregate query using
a snapshot CTE `SELECT clock_timestamp() AS now`, a live-message CTE filtered by
`expires_at > now`, `count(*) FILTER` for available/in-flight/delayed, and
`min(sent_at) FILTER (WHERE visible_at <= now)` for oldest available age. It runs in a
read-only transaction on a separate small connection pool with `statement_timeout` (3s)
and `lock_timeout` (500ms), so dashboard reads cannot mutate state or exhaust the SQS pool.
It never selects body/attributes/receipt handles. (Dashboard/UI code lives in
`admin.py`, `admin_ui.py`; schema types remain internal dataclasses.)

## 2.5 PostgreSQL features used (study list)

- **MVCC / READ COMMITTED**: readers don't block writers; each statement sees a snapshot;
  row updates lock only the affected row. Long polls avoid holding rows/connections.
- **Row locks**: `FOR SHARE` (allow concurrent readers/senders, block destructive config
  changes), `FOR UPDATE` (queue creation/attribute changes, claim rows), `FOR UPDATE SKIP
  LOCKED` (non-blocking claim/cleanup selection).
- **Transactions**: each logical operation/batch is atomic; commit before returning.
- **CTEs**: `WITH t AS (SELECT clock_timestamp() AS now)` and `WITH doomed AS (...) DELETE
  ... USING doomed`.
- **Aggregate `FILTER`**: one-pass conditional counts.
- **Partial unique index**: active queue names only; receipt hashes only when non-null.
- **Advisory transaction locks**: name-scoped `pg_advisory_xact_lock` for create/delete
  races; global maintenance lock via `pg_try_advisory_xact_lock`.
- **`LISTEN`/`NOTIFY`**: asynchronous wake-up via `pg_notify('queue_events', queue_id)`;
  `Notifier` listens on a dedicated autocommit connection and forwards to `SignalHub`.
- **JSONB**: opaque typed message attributes.
- **UUID**: message IDs.
- **`TIMESTAMPTZ` + `INTERVAL` arithmetic**: delay, visibility, retention deadlines; DB
  clock comparisons everywhere.
- **`unnest` arrays**: batch insert of valid messages in a single statement (performance
  branch).
- **Read-only transactions + statement/lock timeouts**: dashboard isolation.
- **Transactional DDL + Alembic**: explicit migrations; schema revision checked by
  `/readyz`; no auto-migration on startup.

## 2.6 Concurrency and isolation subtleties

- `FOR UPDATE SKIP LOCKED` guarantees two concurrent receivers don't claim the same live
  message, but does **not** guarantee receive order.
- A visibility timeout expiry does not write a new handle; it only makes the message
  selectable again. The old `receipt_hash` remains current until a subsequent receive
  replaces it. That's why stale claims are fenced by replacement, not expiry.
- Long poll checks run outside a long transaction: `receive_messages` calls `_claim_once`
  per attempt, then waits on `SignalHub` with timeout; no connection is held while waiting.
- Delivery duplicate scenarios are expected under at-least-once; consumers should be
  idempotent using message ID/business key.
- Transactional batch send/delete (performance branch) reduces commits: one transaction
  per batch, while per-entry validation failures still return per-entry outcomes; valid
  entries in a batch commit together. No wire semantics change.
