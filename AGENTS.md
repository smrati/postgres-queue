# AGENTS.md

This file applies to the entire repository. It is the working agreement for coding agents. Design details and guarantees live in [`doc/ARCHITECTURE.md`](doc/ARCHITECTURE.md); setup and deployment steps live in [`README.md`](README.md) and [`doc/INSTALLATION.md`](doc/INSTALLATION.md).

## Sources of truth

- Read `doc/ARCHITECTURE.md` before changing queue behaviour or delivery guarantees.
- The architecture is frozen for v1. Do not change a frozen decision without explicit user approval and an update to the architecture document.
- Keep `README.md` at the project root and detailed documents in `doc/`. Keep `AGENTS.md` at the project root.
- Update documentation when behaviour, configuration, or commands change.

## Project boundaries

The product is a generic, durable, pull-based message queue backed by PostgreSQL, compatible with the supported Amazon SQS standard-queue operations.

- The service knows queues, messages, and receipt handles only. Do not add domain events, consumer registries, handlers, hardcoded queue names, or application-specific logic.
- Standard queues only in v1. Do not silently add FIFO, fair-queue, topic/fan-out, replay, IAM, or other deferred semantics.
- The service is standalone and is the only writer to its PostgreSQL schema. Clients use the SQS-compatible API, not queue tables.
- Unsupported actions, attributes, and parameters must be rejected explicitly. Never accept a request and ignore semantics that are not implemented.

## AWS compatibility is mandatory

The service must remain usable as a drop-in replacement for supported SQS operations through official AWS SDKs and the AWS CLI. A client should need only the endpoint URL and local credentials, not a custom client library or modified request/response handling.

- Implement AWS JSON 1.0, SigV4, SQS action names, headers, error codes, checksum fields, batch formats, and response shapes.
- Do not invent custom request or response fields for supported operations.
- Every supported operation must be exercised through boto3 against a running service. Run an AWS CLI smoke test when the CLI is available.
- Do not replace wire-compatibility tests with mocks.
- Compatibility applies to the supported operation set and standard queues. Reject deferred SQS features explicitly rather than accepting them with different semantics.
- Keep SigV4 verification and queue URL generation compatible with `PQ_PUBLIC_URL`, `PQ_REGION`, and `PQ_ACCOUNT_ID`.

## Fixed technology choices

Use these unless the user explicitly changes the decision:

- Python 3.14+ and `uv` for dependency management and commands. Never use `pip install`.
- Starlette and Uvicorn for the HTTP server.
- psycopg 3 async pool and hand-written SQL. Do not introduce an ORM.
- Pydantic v2 for protocol validation and settings. Keep internal queue models as dataclasses.
- PostgreSQL 16+ with no required extensions.
- Alembic with handwritten SQL migrations.
- pytest, boto3, Ruff, and strict mypy.
- `compose.dev.yaml` for the development PostgreSQL database; `compose.yaml` for the full deployment stack. Keep PostgreSQL separate from the service image.

## Common commands

```bash
# Local development database
docker compose -f compose.dev.yaml up -d postgres

# Install and run
uv sync
cp .env.example .env
uv run postgres-queue migrate
uv run postgres-queue serve

# Checks
uv run pytest
uv run ruff check src tests migrations
uv run ruff format --check src tests migrations
uv run mypy src/postgres_queue

# Full container stack
docker compose up -d --build
```

Add dependencies with `uv add` or `uv add --dev`; do not edit `uv.lock` manually. Do not swap out the fixed libraries or introduce another broker, cache, or queue without explicit approval.

## Code organisation

- `src/postgres_queue/protocol/`: SigV4 verification, strict request schemas, action dispatch, response shapes, and error mapping.
- `src/postgres_queue/service/`: queue and message transactions and SQL, plus the read-only overview query in `overview.py`.
- `src/postgres_queue/admin.py`, `src/postgres_queue/admin_ui.py`: optional read-only health dashboard routes, Basic auth, and self-contained HTML UI.
- `src/postgres_queue/app.py`: HTTP boundary, health endpoints, dashboard route wiring, and lifespan.
- `src/postgres_queue/notify.py`: PostgreSQL listener and in-process waiter hub.
- `src/postgres_queue/maintenance.py`: bounded background cleanup.
- `src/postgres_queue/db.py`: connection pool and schema revision check.
- `migrations/versions/`: Alembic revisions.
- `tests/unit/`, `tests/integration/`, `tests/compatibility/`: unit, real-PostgreSQL, and boto3/wire tests.
- `loadtest/`: standalone boto3 load-test harness and instructions; generated results stay untracked.

Keep protocol validation out of the service layer. Keep raw SQL out of the protocol layer. Internal service types must not depend on Pydantic.

## Queue correctness rules

- A message belongs to one queue and has at most one current receipt handle.
- Only the current receipt handle can acknowledge a message or change its visibility. A handle replaced by a later receive must be rejected.
- Receiving commits the claim before returning. Never hold a database transaction or row lock while waiting on a long poll or while a consumer processes a message.
- Use PostgreSQL `FOR UPDATE SKIP LOCKED` for claim selection. Do not rely on application-side locks for correctness.
- Database time is authoritative. Visibility, delay, retention, and retry eligibility are derived from persisted timestamps.
- Expiry is lazy: a visibility or retention timeout makes a message eligible or ineligible immediately without requiring a background job.
- Cleanup only removes rows; it must never be required to enforce visibility, expiry, purge, or deletion semantics.
- `LISTEN/NOTIFY` is only a wake-up optimization. Workers must still use time-bounded database rechecks; notifications may be coalesced or missed.
- The contract is at-least-once delivery with no ordering guarantee and no send deduplication. Do not claim or imply exactly-once side effects or ordering.
- Dead-lettering is automatic when the receive budget is exhausted. A dead-letter queue is an ordinary queue.

## Database and migration rules

- Migrations are explicit. Service startup must not run migrations automatically.
- Never edit an applied migration; add a new revision instead.
- Update `SCHEMA_REVISION` in `src/postgres_queue/db.py` to match the Alembic head after adding a revision.
- Add indexes and migration coverage when a query or cleanup path needs them.
- Keep all queue state in PostgreSQL. Do not use process memory as a source of truth.

## Testing expectations

- Storage, locking, concurrency, expiry, notification, cleanup, and protocol tests must use real PostgreSQL and real HTTP processes where applicable. Mocks are not a substitute for these tests.
- Protocol changes require boto3 compatibility tests against a running service. Cover valid requests, partial batch failures, malformed input, and unsupported SQS features.
- Bug fixes must include a regression test.
- Before considering work complete, run the full test suite, Ruff, and mypy. State clearly if any check could not be run.

## Security and logging

- Never commit `.env` or real credentials. `.env.example` contains placeholders only.
- Do not log message bodies, message attributes, credentials, or receipt handles.
- Keep the health dashboard disabled by default, require `PQ_ADMIN_TOKEN` when enabled, never log the token, and keep it metadata-only (no message content or receipt handles).
- Keep the development database bound to loopback. Do not expose PostgreSQL by default in the deployment Compose file.
- Preserve constant-time signature comparison and SigV4 clock-skew checks.
- Do not add permissive authentication shortcuts for local testing that could reach a deployed environment.

## Git conventions

- Use Conventional Commits, for example `feat:`, `fix:`, `docs:`, `test:`, and `chore:`.
- Commit only when requested. Do not push unless the user explicitly asks.
- Do not commit generated caches, `.venv`, or local environment files.
