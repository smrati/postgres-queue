# Load test

`loadtest.py` runs a concurrent producer/consumer load test against a running
`postgres-queue` service using boto3 over the real SQS HTTP API.

## Setup

Use the same client settings as the examples (from the target project root):

```bash
source examples/.env
```

Or export them directly:

```bash
export PQ_ENDPOINT_URL=http://127.0.0.1:8000
export PQ_REGION=local
export AWS_ACCESS_KEY_ID=local
export AWS_SECRET_ACCESS_KEY=replace-with-a-secret
```

## Run

Smoke test:

```bash
uv run python loadtest/loadtest.py --produce-rate 100 --consume-rate 100 --duration 10
```

1,000 messages/second in and out for 60 seconds:

```bash
uv run python loadtest/loadtest.py --produce-rate 1000 --consume-rate 1000 --duration 60
```

2,000 messages/second in and out for 60 seconds:

```bash
uv run python loadtest/loadtest.py --produce-rate 2000 --consume-rate 2000 --duration 60
```

Mismatch example: 2,000/s in, 1,000/s out for 60 seconds, then drain at max speed:

```bash
uv run python loadtest/loadtest.py --produce-rate 2000 --consume-rate 1000 --duration 60
```

Save a Markdown summary locally (for example under the ignored `loadtest/results/` directory):

```bash
uv run python loadtest/loadtest.py --produce-rate 2000 --consume-rate 2000 --duration 60 \
  --output loadtest/results/run.md
```

## What it does

- Creates uniquely named `loadtest-<timestamp>-<pid>-*` queues with `VisibilityTimeout=60`.
- Producer workers send ~1 KB messages in batches of 10 at the paced offered rate.
- Consumer workers receive up to 10 messages with 1-second long polling and delete them in batches.
  - If `--consume-rate` is omitted, consumers drain as fast as possible.
  - After the producer phase finishes, any rate cap is lifted so remaining backlog drains at max speed.
- Prints a Markdown summary with achieved rates, latency percentiles, message age, redeliveries, errors, and drain rate.
- Deletes its test queues when finished (Ctrl-C safe). Use `--keep` to leave them for inspection.

## Options

| Flag | Default | Meaning |
| --- | --- | --- |
| `--produce-rate` | `1000` | Target messages produced per second |
| `--consume-rate` | unlimited | Optional cap on consumed messages per second |
| `--duration` | `60` | Producer phase duration in seconds |
| `--batch-size` | `10` | Messages per batch (1-10) |
| `--payload-bytes` | `1024` | Approximate message body size |
| `--queues` | `1` | Number of test queues |
| `--producers` | `8` | Producer worker threads |
| `--consumers` | `16` | Consumer worker threads |
| `--drain-timeout` | `120` | Max seconds to wait for backlog to drain |
| `--keep` | off | Do not delete test queues |
| `--output` | none | Write Markdown summary to a file |

## Reading the results

- **Offered vs achieved:** planned/offered rate is what the script tried to send;
  sent/deleted rates are what actually happened. If achieved is below offered, either the
  generator or the service was saturated. Increase worker/consumer counts to distinguish.
- **Latency:** send/receive/delete batch latency percentiles plus message age at receive.
  High message age means the queue is accumulating a backlog.
- **Outstanding after drain / drain phase:** messages left after the producer stops and how
  fast consumers can catch up at max speed.
- **Redeliveries:** `ApproximateReceiveCount > 1`; normally zero with a 60s visibility
  timeout and healthy consumers.
- **Errors:** zero is expected; any error codes indicate failed requests (retries are disabled).

## Caveats

- These are indicative results for your machine, not a hardware-controlled benchmark.
  Results depend heavily on CPU/RAM, Docker Desktop VM limits, disk fsync performance,
  PostgreSQL settings, payload size, batch size, and consumer count.
- For reference numbers, run the target service on a dedicated machine/VM and run the
  load generator outside that VM, then record the environment alongside the results.
- Close the dashboard tab during measured runs if you want to avoid extra overview reads.
- Capture resource usage separately during a run if desired:

  ```bash
  docker stats postgres-queue-postgres-1 postgres-queue-queue-1
  ```
- Test queues use the `loadtest-` prefix and are deleted by the script; do not point a
  benchmark run at a production deployment without accounting for its load.
