# Performance and load testing

This document explains how to load test `postgres-queue`, how to read the results, and
what changed in the batch-operation optimization. It intentionally does not publish
fixed throughput numbers: results depend on hardware, disk, Docker/PostgreSQL settings,
payload size, batch size, and how many consumers are used. Run the harness in your own
environment for numbers that apply to your deployment.

## Running the load test

The harness is [`loadtest/loadtest.py`](../loadtest/loadtest.py); see
[`loadtest/README.md`](../loadtest/README.md) for all options.

```bash
# from the repository root, with client env vars configured as in examples/.env
uv run python loadtest/loadtest.py --produce-rate 1000 --consume-rate 1000 --duration 60
```

The script creates temporary `loadtest-*` queues, drives real boto3/SQS batch requests,
prints a Markdown summary, and deletes the test queues afterwards. Generated summaries
and `loadtest/results/` are intentionally Git-ignored.

Recommended comparison flow:

1. Run a short smoke test to validate connectivity and cleanup.
2. Run 1,000 msg/s in/out and 2,000 msg/s in/out for 60 seconds each.
3. Run an asymmetric case (for example 2,000 msg/s in, 1,000 msg/s out) to see backlog
   growth and how fast consumers drain the backlog afterwards.
4. Record the environment with each run: CPU/RAM limits, Docker version, PostgreSQL
   settings, commit SHA, payload bytes, batch size, and producer/consumer worker counts.
5. For reference results, run the target stack on a dedicated VM and the load generator
   outside that VM so generator CPU does not compete with the service.

## What the metrics mean

- **Offered vs achieved rate:** planned messages are based on `--produce-rate` and
  `--duration`; sent/deleted counts are actual completed operations. A gap means the
  generator or service could not sustain the offered rate; increase producer/consumer
  workers to distinguish client saturation from server saturation.
- **Latency percentiles:** send, receive, and delete batch request latencies plus
  end-to-end message age at receive time. Rising message age with equal produce/consume
  rates means a backlog is accumulating.
- **Outstanding after drain / drain phase:** messages left once production stops, and
  the max-speed drain rate after the consumer rate cap is lifted.
- **Redeliveries:** messages received more than once (`ApproximateReceiveCount > 1`).
  This is expected under at-least-once delivery if consumers exceed visibility timeouts.
- **Errors:** requests are sent with retries disabled; failures are counted and reported
  rather than hidden.

## Batch-operation optimization

`SendMessageBatch`, `DeleteMessageBatch`, and `ChangeMessageVisibilityBatch` previously
executed each entry as a separate service call: one database connection, transaction,
queue lookup, and commit per message, plus a `pg_notify` per message. A 10-message batch
therefore caused 10 transactions/commits (10 WAL fsyncs) and 10 queue lookups.

The service now executes each batch in one transaction per batch:

- one queue lookup (`SELECT ... FOR SHARE`) per request;
- all valid messages in `SendMessageBatch` inserted in one multi-row insert;
- `DeleteMessageBatch` and `ChangeMessageVisibilityBatch` process entries in one
  transaction and commit once;
- notifications are coalesced to one `pg_notify` per batch when needed.

This reduces database round trips and commit/fsync overhead while keeping the SQS wire
contract unchanged. Per-entry validation failures still appear in the batch `Failed`
list, valid entries still succeed, receipt-handle fencing and visibility/redrive
semantics are preserved, and responses are still sent only after the transaction commits.

The expected improvement is largest for batch-heavy workloads (10 messages per request)
on storage where each commit/fsync is expensive, such as Docker Desktop volumes. Further
possible improvements not included here are set-based claim updates in `ReceiveMessage`,
tuning `PQ_DB_POOL_MAX_SIZE`/PostgreSQL settings, and running multiple service instances.
