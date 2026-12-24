# 3. Internals: transactions, long polling, recovery, and failure model

This document follows each operation through its transaction boundaries and the
in-process background components. The key files are:

- `src/postgres_queue/app.py` — HTTP boundary and lifespan
- `src/postgres_queue/service/queues.py` — all queue/message transactions
- `src/postgres_queue/notify.py` — `SignalHub` and `Notifier`
- `src/postgres_queue/maintenance.py` — background cleanup
- `src/postgres_queue/db.py` — async psycopg pool and schema revision check

## 3.1 Process lifecycle

`postgres-queue serve` calls `uvicorn.run(create_app(settings), ...)`. During Starlette
lifespan startup:

1. `Database(app_settings)` opens a psycopg async connection pool
   (`min_size`/`max_size` from `PQ_DB_POOL_MIN_SIZE`/`PQ_DB_POOL_MAX_SIZE`, defaults 1/10).
2. `SignalHub()` creates an in-process wake-up state: per-queue version counters and
   `asyncio.Event` objects.
3. `QueueService(database, settings, hub)` is the service layer object.
4. `Notifier(database_url, hub)` starts a background task that maintains one PostgreSQL
   `LISTEN queue_events` connection and forwards payloads (queue ids) to `hub.notify`.
5. `Maintenance(database, settings)` starts a background cleanup task.
6. If `PQ_ADMIN_ENABLED=true`, a separate small read-only `Database` pool is opened for
   the dashboard; otherwise no admin routes/pool exist.

Shutdown cancels maintenance/notifier tasks and closes pools. No authoritative state is
kept in memory, so the process can restart freely.

## 3.2 Send flow and wake-up path

```text
producer ──SendMessage──▶ app.sqs_endpoint
                              │ verify_sigv4
                              │ dispatch -> _send_message
                              ▼
                         QueueService.send_message
                         BEGIN
                           SELECT queue FOR SHARE
                           check size
                           INSERT message with clock_timestamp()
                           if delay == 0: SELECT pg_notify('queue_events', queue_id)
                         COMMIT
                              │
                              ▼
                    PostgreSQL sends NOTIFY after commit
                              │
           ┌──────────────────┴──────────────────┐
           │ every service instance with Notifier│
           │ LISTEN queue_events                 │
           └──────────────────┬──────────────────┘
                              ▼
                 Notifier._dispatch(payload)
                              ▼
                 SignalHub.notify(queue_id)
                 increments version, sets Event
                              ▼
        waiting long-poll receive loops wake and re-check DB
```

- The notification is transactional: because it is issued inside the send transaction,
  receivers cannot be woken for an uncommitted message. If the transaction rolls back, no
  notification is delivered.
- A notification is only a hint. A waiter may miss it (listener reconnecting, coalesced
  notifications); the receive loop has a time-bounded recheck anyway.
- `pg_notify` is only emitted for immediate messages (`delay == 0`); delayed messages are
  found by time-based rechecks when their `visible_at` passes.
- Batch sends (performance branch) coalesce notifications to one per batch when any
  inserted message is immediately visible.

## 3.3 Receive flow in detail

`receive_messages(queue_name, max_messages, visibility_timeout, wait_seconds)`:

1. `get_queue` reads the active queue (short read).
2. `effective_wait` = request `WaitTimeSeconds` if given, else queue's
   `ReceiveMessageWaitTimeSeconds`; `deadline = loop.time() + effective_wait`.
3. Loop:
   - `seen_version = hub.version(queue_id)` (0 if no hub).
   - `messages = await _claim_once(queue_id, max_messages, visibility_timeout)`.
     If messages were claimed, return them immediately.
   - `remaining = deadline - loop.time()`; if `<= 0`, return empty.
   - `sleep_for = min(poll_interval_seconds, remaining)`.
   - Wait on the hub for `queue_id` version change with timeout `sleep_for` (or plain
     `asyncio.sleep` if no hub), then loop. The hub `wait` is race-safe: it checks whether
     the version already changed before and after setting the event, preventing a lost
     wake-up between the claim check and waiting.

`_claim_once` is a single DB transaction:

```text
BEGIN
  SELECT queue FOR SHARE; if missing -> QueueDoesNotExist
  visibility = request override or queue visibility_timeout
  SELECT up to max_messages due rows
    WHERE queue_id=? AND generation=?
      AND visible_at <= clock_timestamp()
      AND expires_at > clock_timestamp()
    ORDER BY visible_at, id
    FOR UPDATE SKIP LOCKED LIMIT max_messages
  FOR each due row:
    if redrive policy exists and receive_count >= max_receive_count:
        move row to DLQ (reset claim fields, target retention, notify target)
        continue  (counts toward max_messages bound)
    generate receipt handle = token_urlsafe(32)
    UPDATE message
       SET receipt_hash = sha256(handle),
           receipt_issued_at = clock_timestamp(),
           visible_at = clock_timestamp() + visibility,
           receive_count = receive_count + 1,
           first_received_at = COALESCE(first_received_at, clock_timestamp())
       WHERE id = row.id
       RETURNING ...
    append MessageRecord with raw receipt_handle
COMMIT
return messages
```

Key properties:

- **Atomic claim:** the `FOR UPDATE` row locks, updates, and commit happen before the HTTP
  response; another receiver cannot claim the same message concurrently.
- **Lock timeout:** locks are held only for this short claim transaction, not during
  consumer processing or long-poll waits.
- **No ordering promise:** `ORDER BY visible_at, id` is only a deterministic-enough
  internal choice for selecting rows; SQS standard queues promise no ordering.
- **Receipt handle secrecy:** only the SHA-256 hash is stored; raw handle exists only in
  memory/HTTP response and is not logged. `receipt_hash` has a partial unique index.
- **Fencing:** a later receive updates `receipt_hash` to a new hash, so the older handle no
  longer matches in delete/visibility updates (`ReceiptHandleIsInvalid`).

## 3.4 Visibility timeout and lazy expiry

A message is eligible when `visible_at <= clock_timestamp()` and
`expires_at > clock_timestamp()`. Nothing needs to run when a visibility timeout expires:
the condition simply becomes true on the next receive query. A crashed consumer's message
becomes available again after its visibility deadline without any recovery process.

When a message is received again, the claim updates `visible_at`, `receive_count`, and
`receipt_hash` in one transaction. The old handle was already invalidated by replacement
(the hash check fails). A consumer can also release a message earlier with
`ChangeMessageVisibility` (for example timeout 0), which sets `visible_at` to now and
notifies the queue if it became visible.

Retention expiry works the same way: once `expires_at <= clock_timestamp()`, the message
is excluded from claims, delete/visibility matches, and counts. Cleanup later removes
the row; correctness never depends on cleanup timing.

## 3.5 Dead-letter queue (DLQ) flow

A source queue may have `RedrivePolicy` pointing to another active queue (validated as a
same-service ARN and not itself) with `maxReceiveCount`.

When the source queue's `_claim_once` selects due rows:

- If `receive_count >= max_receive_count`, instead of issuing a receipt handle it calls
  `_move_to_dead_letter_queue` inside the same transaction.
- The move updates `queue_id`, `generation`, resets `visible_at = clock_timestamp()`,
  `expires_at = sent_at + target_retention`, `receive_count = 0`,
  `first_received_at = NULL`, clears receipt fields, and issues `pg_notify` for the target
  queue.
- The message is now an ordinary message in the DLQ; its body/attributes/id/sent_at are
  preserved.
- DLQ moves count toward the receiver's `max_messages` limit, so one receive call cannot
  move an unbounded backlog. `ListDeadLetterSourceQueues` queries active queues whose
  `redrive_target_queue_id` equals the DLQ id.
- An active queue referenced as a DLQ target cannot be deleted (`DeleteQueue` rejects
  with `InvalidParameterValue`), preventing dangling targets; clearing the source's
  `RedrivePolicy` allows deletion.
- `RedrivePolicy` only performs automatic dead-lettering; moving messages back (redrive
  tasks) is explicitly deferred.

## 3.6 Purge and delete internals

**PurgeQueue** increments `queues.generation` in one row update. All queries compare
`messages.generation = queues.generation`, so:
- messages sent before purge become immediately ineligible and invisible to counts;
- old receipt handles fail because the message row no longer matches current generation
  (and pre-purge messages are removed by cleanup);
- messages sent after purge receive the new generation and are unaffected.

No mass DELETE is issued on the request path, avoiding table-wide locks and long
transactions.

**DeleteQueue** marks `state = 'deleted'` and sets `deleted_at`. Every active-queue lookup
ignores it, claims stop, old handles fail (`QueueDoesNotExist`/`ReceiptHandleIsInvalid`),
and cleanup removes its messages then its queue row. Creating a queue with the same name
later inserts a new row (new id, generation) so old messages/receipts can never leak into
the new queue.

## 3.7 Notifications and signal hub (race-free wake-up)

`notify.py`:

- `SignalHub` stores a version counter and an `asyncio.Event` per queue_id.
  - `version(queue_id)` reads current counter.
  - `notify(queue_id)` increments version, sets existing Event, then replaces it with a
    fresh Event. Replacing after setting matters: waiters that captured the old event
    were woken; subsequent waiters see the new event and the higher version.
  - `wait(queue_id, seen_version, wait_seconds)` returns immediately if the version has
    changed since the caller checked the DB. Otherwise it grabs the current event,
    double-checks the version (to close the race between the check and event retrieval),
    and awaits it with timeout.
- `Notifier._run` connects a dedicated autocommit psycopg async connection, executes
  `LISTEN queue_events`, and iterates `connection.notifies()`. On exception (connection
  drop), it logs and retries after 0.5s. Payloads are queue ids; invalid payloads are
  ignored with a warning.
- Each service instance has its own `Notifier`/`SignalHub`; PostgreSQL delivers a NOTIFY
  to all listening sessions, so a send on instance A wakes long polls on instance B.
- The time-bounded recheck in `receive_messages` remains the source of truth if a
  notification is missed, duplicated, coalesced, or arrives while no waiter exists.

## 3.8 Maintenance and cleanup

`Maintenance` runs on a background task loop every `PQ_MAINTENANCE_INTERVAL_SECONDS`
(default 30s). `run_once(max_batches=20)` repeats bounded message cleanup batches until a
batch returns fewer than `PQ_MAINTENANCE_BATCH_SIZE` rows (default 500), then cleans
deleted queues. Each batch transaction:

1. Tries global transaction advisory lock; if another instance is cleaning, returns 0.
2. Selects doomed rows (expired, deleted queue, generation mismatch) ordered by
   `expires_at`, limited, `FOR UPDATE OF m SKIP LOCKED`; deletes with CTE `USING doomed`.
3. For deleted queues, clears redrive references between deleted queues, then deletes
   queue rows with no remaining messages.

Because cleanup is bounded and skips locked rows, it does not block active claims/writes
for long and is safe with multiple service instances. Since eligibility checks are lazy,
delayed cleanup never affects delivery semantics; it only frees disk space.

## 3.9 Failure scenarios and guarantees

| Scenario | What happens | Guarantee relied on |
| --- | --- | --- |
| Service crashes after send commit, before response | Message exists; producer sees error/timeout and may retry, creating duplicate | At-least-once; SendMessage has no dedup for standard queues |
| Service crashes after receive commit, before response | Message is hidden (in flight); after visibility timeout it becomes available again | Lazy visibility expiry; no lost message |
| Consumer crashes while processing | Message stays in flight until visibility deadline, then redelivered | Same; consumers must be idempotent |
| Consumer exceeds visibility timeout, another receives | New receipt handle replaces hash; old consumer's delete/visibility fails | Receipt fencing |
| `pg_notify` missed/lost due listener reconnect or coalescing | Long poll still rechecks at poll interval until WaitTimeSeconds deadline | Notification is hint only; DB is truth |
| PostgreSQL crashes/restarts | Committed transactions survive per PostgreSQL durability; in-flight HTTP requests fail and can retry | Durability = PostgreSQL durability; no in-memory state |
| Maintenance hasn't run | Expired/purged/deleted rows still exist physically but are excluded by query predicates | Cleanup is not correctness |
| Two service instances receive same queue concurrently | Row locks + `FOR UPDATE SKIP LOCKED` give disjoint claims | One current receipt per message |
| Two service instances run maintenance | Transaction advisory lock lets only one clean at a time; others return 0 | Safe concurrent maintenance |
| Queue deleted and recreated with same name | Old row state deleted, new row has new id/generation; old messages/handles never reach new queue | Internal identity separate from name; generation filters |

## 3.10 Invariants (from `ARCHITECTURE.md`, worth memorizing)

1. The service knows queues and messages only; no built-in domain/consumer semantics.
2. The service is the only writer to its schema; clients use the wire API.
3. A message belongs to one queue and has at most one current receipt handle.
4. Only the current receipt can acknowledge a message or change its visibility.
5. Every receive commits before the consumer can act on the message.
6. No transaction or row lock is held during long polling or message processing.
7. Visibility, retention, delay, retry eligibility derive from persisted timestamps using
   database time.
8. Notifications never carry delivery guarantees; tables do.
9. Unsupported SQS semantics are rejected, never silently approximated.
10. Delivery is at-least-once; ordering and exactly-once side effects are not promised.
