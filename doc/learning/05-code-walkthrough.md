# 5. Code walkthrough and repository map

This is a reading guide to the actual implementation. Follow a request from HTTP entry to
SQL and back.

## 5.1 Repository layout

```text
src/postgres_queue/
  __main__.py          module entry point (-m)
  cli.py               postgres-queue migrate / serve; uvicorn runner; settings
  config.py            Pydantic Settings (PQ_* env vars, .env), queue URL/ARN helpers
  app.py               Starlette app, routes, lifespan, SQS endpoint, error responses
  db.py                psycopg async pool, schema revision constant/check
  models.py            internal dataclasses (QueueConfig, QueueRecord, MessageInput,
                       MessageRecord, SentMessage, BatchSendOutcome, etc.)
  errors.py            SqsError hierarchy mapping to SQS wire error codes
  checksums.py         MD5 of body and SQS attribute-encoding MD5
  notify.py            SignalHub (in-memory wake state), Notifier (LISTEN connection)
  maintenance.py       bounded background cleanup with advisory lock
  admin.py             optional dashboard routes, Basic auth, JSON serialization
  admin_ui.py          self-contained dashboard HTML/CSS/JS string
  service/
    queues.py          queue/message operations and all queue/message SQL
    overview.py        read-only dashboard overview query + dataclasses
  protocol/
    sigv4.py           SigV4 verification and canonicalization
    schemas.py         strict Pydantic request/response models + validation helpers
    dispatch.py        action table, request validation, handlers, response shapes
migrations/
  versions/0001_initial.py   handwritten SQL schema (queues, messages, indexes, checks)
  env.py                    Alembic configuration using settings.sqlalchemy_database_url
tests/
  unit/               checksums, schemas, SigV4 unit tests
  integration/        real PostgreSQL service tests; admin dashboard HTTP tests
  compatibility/      real boto3/wire tests against a live HTTP service
examples/             runnable boto3 usage scripts (committed)
loadtest/             standalone load test harness + README (results ignored)
doc/
  ARCHITECTURE.md     frozen v1 architecture/guarantees (authoritative)
  INSTALLATION.md     deployment and operations guide
  PERFORMANCE.md      load testing and batch optimization explanation
  learning/           this guide
scripts/data: compose.yaml, compose.dev.yaml, Dockerfile, alembic.ini, pyproject.toml
```

## 5.2 Startup path

1. **CLI** (`cli.py`): parses `migrate` / `serve`. `migrate` runs Alembic upgrade head;
   `serve` runs `uvicorn.run(create_app(settings), host=settings.host, port=settings.port)`.
   `get_settings()` is cached (`config.py`) and reads `PQ_*` env vars plus `.env`.
2. **Settings** (`config.py`): database URL, host/port, public URL, region, account id,
   credentials JSON list, DB pool sizes, poll/maintenance intervals, clock skew, max
   request bytes, optional admin enable/token. Validators enforce URL shape, 12-digit
   account ID, unique access keys, and admin token requirement when admin is enabled.
3. **App creation** (`app.py:create_app`): builds Starlette routes and lifespan.
   If admin enabled, creates a separate small `Database` pool for dashboard reads.
4. **Lifespan**: opens main `Database` pool (and admin pool if enabled), creates
   `SignalHub`, `QueueService`, `Notifier`, `Maintenance`; starts notifier and maintenance
   background tasks unless `enable_background=False` (used by tests).
5. **Shutdown**: cancels background tasks and closes pools.

## 5.3 Request trace: `POST /`

`app.sqs_endpoint` is the single SQS HTTP entry point:

1. Check declared/actual body length against `max_request_bytes`; too large →
   `InvalidParameterValue` 413.
2. Read body bytes.
3. `verify_sigv4(...)` in `protocol/sigv4.py`; returns `access_key_id` or raises
   `AuthError` (403).
4. Read `x-amz-target`; must start with `AmazonSQS.` (otherwise `InvalidAction`);
   extract action name.
5. Parse JSON body (invalid/non-object → `SerializationException`).
6. `dispatch(action, payload, service=app.state.service, settings=..., access_key_id=...)`.
7. Success → `_json_response(result)` (`application/x-amz-json-1.0`, `x-amzn-RequestId`).
8. `SqsError` → `_error_response` with `{"__type": "com.amazonaws.sqs#<Code>", "message": ...}`
   and mapped status. Unexpected exception → log exception (no payload/token logging) and
   return `InternalError` 500.
9. Finally log `sqs_request action=... status=... duration_ms=...` only (no bodies,
   attributes, credentials, receipt handles).

## 5.4 Trace of one operation: `ReceiveMessage`

1. `dispatch._receive_message` (`protocol/dispatch.py`):
   - Reject unsupported `ReceiveRequestAttemptId` as `UnsupportedOperation`.
   - Validate `MaxNumberOfMessages` 1–10, `VisibilityTimeout` 0–43200,
     `WaitTimeSeconds` 0–20.
   - Convert queue URL → queue name via `_queue_name` (`PQ_PUBLIC_URL`/`PQ_ACCOUNT_ID`
     prefix check).
   - Call `service.receive_messages(queue_name, max_messages, visibility_timeout, wait_seconds)`.
2. `QueueService.receive_messages` (`service/queues.py`):
   - Read active queue; calculate deadline; loop claim or wait on hub.
   - `_claim_once` runs one transaction: queue lock share, `SELECT ... FOR UPDATE SKIP
     LOCKED LIMIT max_messages`, DLQ move if budget exhausted, otherwise update receipt
     hash/visibility/count and build `MessageRecord`s. Commit before return.
3. Dispatch renders selected system/message attributes into SQS response dicts
   (`_received_message`); returns `{"Messages": [...]}` or `{}` if empty.

Other operations follow the same structure; use the `14` action handlers in `dispatch.py`
as a map to service methods.

## 5.5 Trace of a producer send and wake-up

- `dispatch._send_message` validates body/delay/attributes/support flags via `_message_input`,
  calls `service.send_message`, formats response with message id/MD5s.
- `service.send_message` inserts with DB time and `pg_notify` for zero delay.
- PostgreSQL delivers notification to `Notifier._run`'s `LISTEN queue_events` connection
  (`notify.py`), payload is queue id → `SignalHub.notify(queue_id)`.
- A blocked `receive_messages` loop in any service instance wakes from `SignalHub.wait`,
  loops to `_claim_once`, and finds the committed row.

## 5.6 Service layer map (`service/queues.py`)

| Method | Responsibility |
| --- | --- |
| `create_queue` | Advisory lock per name, idempotent compare existing configs, validate redrive target, insert queue |
| `get_queue` | Active queue lookup |
| `set_queue_attributes` | `FOR UPDATE` queue, merge patch, validate target, update retention on messages if changed |
| `delete_queue` | Name lock, reject if active DLQ target, mark state deleted |
| `purge_queue` | Increment generation |
| `get_queue_with_counts` | Queue + filtered visible/not-visible/delayed counts |
| `list_queues` | Prefix escaping, keyset pagination |
| `list_dead_letter_source_queues` | Active sources pointing at target |
| `send_message` | Single-message insert + notify |
| `send_message_batch` | One transaction/unnest insert for valid entries + per-entry outcomes |
| `receive_messages` | Long-poll loop around `_claim_once` |
| `_claim_once` | `FOR UPDATE SKIP LOCKED` claim, receipt issuance, DLQ move |
| `_move_to_dead_letter_queue` | Move row to target queue/generation, reset fields, notify |
| `delete_message` / `delete_message_batch` | Delete by current receipt hash; batch one transaction with per-entry outcomes |
| `change_message_visibility` / `change_message_visibility_batch` | Update visibility by current hash; notify if visible; batch one transaction |
| `receive_messages` / helpers | Claim and long-poll |

`errors.py` defines the `SqsError` subclasses used by both service and protocol; error
messages/codes are part of the wire contract, so reuse them instead of inventing strings.

## 5.7 Background components

- **`notify.py`**: `SignalHub` (versions/events, race-safe wait) and `Notifier`
  (`LISTEN queue_events`, reconnect loop, invalid payload ignored). Notifier owns a
  dedicated connection not the main pool.
- **`maintenance.py`**: `Maintenance._run` loop calls `run_once`; bounded message delete
  batches with `pg_try_advisory_xact_lock` and `SKIP LOCKED`; cleans deleted queue rows
  after clearing references between deleted queues. Cleanup only frees space.

## 5.8 Config, DB, and migrations

- **`config.py`**: all settings `PQ_*`; `queue_url(name)`/`queue_arn(name)` centralize URL
  and ARN formatting; `.env` read via pydantic-settings; environment variables win.
- **`db.py`**: `Database` wraps `AsyncConnectionPool`, uses `dict_row`; optional
  `min_size`/`max_size` overrides (used by admin pool); `ping()` checks `SELECT version_num
  FROM alembic_version` against `SCHEMA_REVISION`. If you add a migration, update
  `SCHEMA_REVISION` to the new Alembic head.
- **`migrations/versions/0001_initial.py`**: hand-written SQL creating `queues`, `messages`,
  checks, indexes. Never edit an applied migration; add a new revision and update
  `SCHEMA_REVISION`.
- **Compose**: `compose.yaml` has postgres, one-shot `migrate`, `queue` (env_file `.env`,
  internal host `0.0.0.0`, published `${PQ_BIND_IP}:${PQ_HTTP_PORT}:8000`); `compose.dev.yaml`
  runs dev PostgreSQL (port 55432) only. `Dockerfile` builds wheel into a non-root runtime
  image; sources only `src/`, `migrations/`, `alembic.ini`.
- **Dashboard**: `admin.py` routes with Basic auth (constant-time comparison), calls
  `service/overview.fetch_overview` on the admin pool inside `SET TRANSACTION READ ONLY`
  with statement/lock timeouts; `admin_ui.py` embeds HTML/CSS/JS (no external assets). It is
  only registered when `PQ_ADMIN_ENABLED=true` and requires `PQ_ADMIN_TOKEN`. It never
  returns message bodies/attributes/receipt handles.
- **Protocol helpers**: `protocol/schemas.py` strict request models + attribute policy +
  validation helpers; `protocol/sigv4.py` canonicalization and signature check;
  `protocol/dispatch.py` action handlers and response builder; `checksums.py` MD5 helpers.

## 5.9 Tests and examples

- **Unit tests** (`tests/unit`): checksums, schema/attribute parsing and validation,
  SigV4 (real botocore-signed requests, tampering, skew, unknown key).
- **Integration tests** (`tests/integration`): real PostgreSQL via fixtures in
  `tests/conftest.py`; `test_service_queues.py`, `test_service_messages.py` cover service
  semantics, concurrency, expiry, DLQ, long poll; `test_admin_dashboard.py` covers auth,
  disabled behavior, counts/redrive, expiry, purge/delete exclusion, and non-interference.
- **Compatibility tests** (`tests/compatibility/test_sqs_protocol.py`): real boto3 + real
  HTTP services via `running_service`; every supported action, partial batch failures,
  long polling cross-instance, restart durability, unsupported rejection, bad auth.
- **Examples** (`examples/`): committed boto3 usage scripts; `examples/README.md`
  explains env config; `examples/_config.py` builds the client. The scripts cover basic
  send/receive, a long-poll worker, batch operations, dead-lettering, and queue admin.
- **Load test** (`loadtest/loadtest.py`): standalone boto3 producer/consumer load harness;
  see `loadtest/README.md` and `doc/PERFORMANCE.md`.

## 5.10 Suggested reading order with a pencil

1. `doc/ARCHITECTURE.md` -> `doc/learning/01-system-design.md`.
2. `migrations/versions/0001_initial.py` -> `doc/learning/02-data-model-and-sql.md`.
3. `service/queues.py` top-to-bottom while reading `03-internals-and-failure-model.md`.
   Focus on `_claim_once`, `send_message`, `delete_message`, `purge_queue`,
   `_move_to_dead_letter_queue`.
4. `notify.py` + `maintenance.py` + `app.py` lifespan.
5. `protocol/sigv4.py`, `schemas.py`, `dispatch.py` while reading
   `04-protocol-sigv4-and-compatibility.md`.
6. `tests/compatibility/test_sqs_protocol.py` and `tests/conftest.py` to see how every
   operation is proven against boto3.
7. `loadtest/` + `doc/PERFORMANCE.md`, then `06-interview-guide.md`.

## 5.11 Quick “where is X?” reference

| Question | Look at |
| --- | --- |
| Where are queue config/validation bounds? | `protocol/schemas.py:parse_queue_attributes` |
| Where is the claim query? | `service/queues.py:_claim_once` |
| Where is receipt fencing? | `_claim_once` update + delete/visibility `WHERE receipt_hash = ...` |
| How does purge keep old handles invalid? | `purge_queue` generation bump + every message query `generation = queue.generation` |
| How does long poll wait without DB locks? | `receive_messages` loop + `notify.py:SignalHub.wait` |
| Where is LISTEN/NOTIFY handled? | `notify.py:Notifier` / `pg_notify` calls in `queues.py` |
| How is DLQ chosen/moved? | `service/queues.py:_move_to_dead_letter_queue` |
| Where is cleanup bounded/locked? | `maintenance.py:_cleanup_messages_batch` |
| Where is SigV4 verified? | `protocol/sigv4.py:verify_sigv4` |
| Where are unsupported features rejected? | `protocol/schemas.py`, `dispatch.py`; tests in compatibility suite |
| Where is schema revision checked? | `db.py:ping` / `/readyz` in `app.py` |
| Where is the dashboard auth? | `admin.py:_authorized` |
| Where is batch transaction optimization? | `service/queues.py:send_message_batch/delete_message_batch/change_message_visibility_batch` |
