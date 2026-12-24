"""Simple concurrent load test for postgres-queue using boto3.

Creates a temporary queue, produces messages at a target rate, consumes them
concurrently, then prints a summarized Markdown report and deletes the queue.

Configuration uses the same environment variables as the examples:
PQ_ENDPOINT_URL, PQ_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY.
"""

from __future__ import annotations

import argparse
import contextlib
import math
import os
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

DEFAULT_ENDPOINT_URL = "http://127.0.0.1:8000"
DEFAULT_REGION = "local"


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        print(f"Missing required environment variable: {name}", file=sys.stderr)
        print("Configure the client first; see examples/README.md.", file=sys.stderr)
        raise SystemExit(2)
    return value


def endpoint_url() -> str:
    return os.environ.get("PQ_ENDPOINT_URL", DEFAULT_ENDPOINT_URL).rstrip("/")


def region() -> str:
    return os.environ.get("PQ_REGION", DEFAULT_REGION)


def create_client(max_pool_connections: int) -> Any:
    return boto3.client(
        "sqs",
        endpoint_url=endpoint_url(),
        region_name=region(),
        aws_access_key_id=_require_env("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=_require_env("AWS_SECRET_ACCESS_KEY"),
        config=Config(
            max_pool_connections=max_pool_connections,
            retries={"max_attempts": 0, "mode": "standard"},
            connect_timeout=5,
            read_timeout=30,
        ),
    )


def error_code(error: Exception) -> str:
    if isinstance(error, ClientError):
        return str(error.response.get("Error", {}).get("Code", "ClientError"))
    return type(error).__name__


def make_body(index: int, payload_bytes: int) -> str:
    prefix = f"{index:020d}:"
    return prefix + "x" * (payload_bytes - len(prefix))


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * p
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


@dataclass
class Stats:
    lock: threading.Lock = field(default_factory=threading.Lock)
    offered: int = 0
    sent_ok: int = 0
    sent_failed: int = 0
    received: int = 0
    deleted_ok: int = 0
    deleted_failed: int = 0
    redeliveries: int = 0
    errors: Counter[str] = field(default_factory=Counter)
    send_latencies_ms: list[float] = field(default_factory=list)
    receive_latencies_ms: list[float] = field(default_factory=list)
    delete_latencies_ms: list[float] = field(default_factory=list)
    message_age_ms: list[float] = field(default_factory=list)

    def record_send(
        self,
        *,
        success: int,
        failed: int,
        latency_ms: float,
        error_codes: list[str],
    ) -> None:
        with self.lock:
            self.sent_ok += success
            self.sent_failed += failed
            self.send_latencies_ms.append(latency_ms)
            for code in error_codes:
                self.errors["send:" + code] += 1

    def record_receive(
        self, latency_ms: float, count: int, ages_ms: list[float], redeliveries: int
    ) -> None:
        with self.lock:
            self.receive_latencies_ms.append(latency_ms)
            self.received += count
            self.redeliveries += redeliveries
            self.message_age_ms.extend(ages_ms)

    def record_delete(
        self, success: int, failed: int, latency_ms: float, error_codes: list[str]
    ) -> None:
        with self.lock:
            self.deleted_ok += success
            self.deleted_failed += failed
            self.delete_latencies_ms.append(latency_ms)
            for code in error_codes:
                self.errors["delete:" + code] += 1

    def record_error(self, phase: str, error: Exception) -> None:
        with self.lock:
            self.errors[f"{phase}:{error_code(error)}"] += 1


@dataclass(frozen=True)
class Options:
    produce_rate: float
    consume_rate: float | None
    duration: float
    batch_size: int
    payload_bytes: int
    queues: int
    producers: int
    consumers: int
    drain_timeout: float
    keep: bool
    output: Path | None


_worker_clients = threading.local()


def worker_client(option_name: str, max_pool_connections: int) -> Any:
    client = getattr(_worker_clients, option_name, None)
    if client is None:
        client = create_client(max_pool_connections)
        setattr(_worker_clients, option_name, client)
    return client


def producer_worker(
    options: Options,
    stats: Stats,
    queue_urls: list[str],
    message_ids: list[int],
    queue_index: int,
    client: Any,
) -> None:
    entries = [
        {"Id": f"m{offset}", "MessageBody": make_body(message_index, options.payload_bytes)}
        for offset, message_index in enumerate(message_ids)
    ]
    started = time.monotonic()
    try:
        response = client.send_message_batch(QueueUrl=queue_urls[queue_index], Entries=entries)
    except Exception as error:
        latency_ms = (time.monotonic() - started) * 1000
        stats.record_send(
            success=0,
            failed=len(entries),
            latency_ms=latency_ms,
            error_codes=[error_code(error)],
        )
        return
    latency_ms = (time.monotonic() - started) * 1000
    successful = response.get("Successful", [])
    failed = response.get("Failed", [])
    stats.record_send(
        success=len(successful),
        failed=len(failed),
        latency_ms=latency_ms,
        error_codes=[str(entry.get("Code", "BatchEntryFailed")) for entry in failed],
    )


def schedule_batches(
    options: Options,
    stats: Stats,
    queue_urls: list[str],
    semaphore: threading.Semaphore,
    executor: Any,
    stop_event: threading.Event,
) -> None:
    total_messages = max(1, int(round(options.produce_rate * options.duration)))
    num_batches = (total_messages + options.batch_size - 1) // options.batch_size
    start = time.monotonic()
    scheduled_messages = 0
    for batch_index in range(num_batches):
        if stop_event.is_set():
            break
        target_time = start + (batch_index * options.batch_size) / options.produce_rate
        delay = target_time - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        if stop_event.is_set():
            break
        acquired = False
        while not stop_event.is_set():
            if semaphore.acquire(timeout=0.25):
                acquired = True
                break
        if not acquired:
            break
        if stop_event.is_set():
            semaphore.release()
            break
        first_message = batch_index * options.batch_size
        size = min(options.batch_size, total_messages - first_message)
        message_ids = list(range(first_message, first_message + size))
        queue_index = batch_index % len(queue_urls)
        scheduled_messages += size
        executor.submit(
            _run_producer_batch,
            options,
            stats,
            queue_urls,
            message_ids,
            queue_index,
            semaphore,
        )
    with stats.lock:
        stats.offered = scheduled_messages


def _run_producer_batch(
    options: Options,
    stats: Stats,
    queue_urls: list[str],
    message_ids: list[int],
    queue_index: int,
    semaphore: threading.Semaphore,
) -> None:
    try:
        client = worker_client("producer", options.producers * 2)
        producer_worker(options, stats, queue_urls, message_ids, queue_index, client)
    finally:
        semaphore.release()


def consume_worker(
    options: Options,
    stats: Stats,
    queue_urls: list[str],
    worker_index: int,
    drain_event: threading.Event,
    stop_event: threading.Event,
    queue_offset: int,
) -> None:
    client = worker_client(f"consumer-{worker_index}", options.consumers * 2)
    queues_total = len(queue_urls)
    current_queue = queue_offset % queues_total
    while not stop_event.is_set():
        queue_index = current_queue
        current_queue = (current_queue + 1) % queues_total
        started = time.monotonic()
        try:
            response = client.receive_message(
                QueueUrl=queue_urls[queue_index],
                MaxNumberOfMessages=options.batch_size,
                WaitTimeSeconds=1,
                MessageSystemAttributeNames=["SentTimestamp", "ApproximateReceiveCount"],
            )
        except Exception as error:
            latency_ms = (time.monotonic() - started) * 1000
            stats.record_receive(latency_ms, 0, [], 0)
            stats.record_error("receive", error)
            continue
        latency_ms = (time.monotonic() - started) * 1000
        messages = response.get("Messages", [])
        if not messages:
            stats.record_receive(latency_ms, 0, [], 0)
            continue

        now_ms = time.time() * 1000
        ages_ms: list[float] = []
        redeliveries = 0
        delete_entries: list[dict[str, str]] = []
        for index, message in enumerate(messages):
            attributes = message.get("Attributes", {})
            sent_timestamp = attributes.get("SentTimestamp")
            if sent_timestamp is not None:
                with contextlib.suppress(ValueError):
                    ages_ms.append(max(0.0, now_ms - float(sent_timestamp)))
            if attributes.get("ApproximateReceiveCount", "1") != "1":
                redeliveries += 1
            delete_entries.append({"Id": f"d{index}", "ReceiptHandle": message["ReceiptHandle"]})
        stats.record_receive(latency_ms, len(messages), ages_ms, redeliveries)

        delete_started = time.monotonic()
        try:
            delete_response = client.delete_message_batch(
                QueueUrl=queue_urls[queue_index], Entries=delete_entries
            )
        except Exception as error:
            delete_latency_ms = (time.monotonic() - delete_started) * 1000
            stats.record_delete(0, len(delete_entries), delete_latency_ms, [error_code(error)])
        else:
            delete_latency_ms = (time.monotonic() - delete_started) * 1000
            failed_entries = delete_response.get("Failed", [])
            stats.record_delete(
                len(delete_response.get("Successful", [])),
                len(failed_entries),
                delete_latency_ms,
                [str(entry.get("Code", "BatchEntryFailed")) for entry in failed_entries],
            )

        if options.consume_rate is not None and not drain_event.is_set():
            per_worker_rate = options.consume_rate / options.consumers
            if per_worker_rate > 0:
                delay = len(messages) / per_worker_rate
                remaining = delay - (time.monotonic() - started)
                if remaining > 0:
                    stop_event.wait(remaining)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--produce-rate", type=float, default=1000.0, help="target messages per second"
    )
    parser.add_argument(
        "--consume-rate",
        type=float,
        default=None,
        help="optional cap on consumed messages per second; default is drain as fast as possible",
    )
    parser.add_argument(
        "--duration", type=float, default=60.0, help="producer phase duration in seconds"
    )
    parser.add_argument(
        "--batch-size", type=int, default=10, help="messages per send/receive/delete batch (1-10)"
    )
    parser.add_argument(
        "--payload-bytes", type=int, default=1024, help="approx message body size in bytes"
    )
    parser.add_argument("--queues", type=int, default=1, help="number of test queues")
    parser.add_argument("--producers", type=int, default=8, help="producer worker threads")
    parser.add_argument("--consumers", type=int, default=16, help="consumer worker threads")
    parser.add_argument(
        "--drain-timeout", type=float, default=120.0, help="max seconds to drain after producing"
    )
    parser.add_argument("--keep", action="store_true", help="do not delete test queues at the end")
    parser.add_argument(
        "--output", type=Path, default=None, help="write Markdown summary to this path"
    )
    return parser


def parse_options(argv: list[str] | None = None) -> Options:
    args = build_parser().parse_args(argv)
    if args.produce_rate <= 0:
        raise SystemExit("--produce-rate must be positive")
    if args.consume_rate is not None and args.consume_rate <= 0:
        raise SystemExit("--consume-rate must be positive")
    if args.duration <= 0:
        raise SystemExit("--duration must be positive")
    if not 1 <= args.batch_size <= 10:
        raise SystemExit("--batch-size must be between 1 and 10")
    if args.payload_bytes < 64:
        raise SystemExit("--payload-bytes must be at least 64")
    if args.queues < 1:
        raise SystemExit("--queues must be at least 1")
    if args.producers < 1 or args.consumers < 1:
        raise SystemExit("--producers and --consumers must be at least 1")
    if args.drain_timeout < 0:
        raise SystemExit("--drain-timeout cannot be negative")
    return Options(
        produce_rate=args.produce_rate,
        consume_rate=args.consume_rate,
        duration=args.duration,
        batch_size=args.batch_size,
        payload_bytes=args.payload_bytes,
        queues=args.queues,
        producers=args.producers,
        consumers=args.consumers,
        drain_timeout=args.drain_timeout,
        keep=args.keep,
        output=args.output,
    )


def format_number(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    return f"{value:,.{digits}f}"


def percentile_row(name: str, values: list[float]) -> str:
    return (
        f"| {name} | {format_number(percentile(values, 0.50), 1)} "
        f"| {format_number(percentile(values, 0.95), 1)} "
        f"| {format_number(percentile(values, 0.99), 1)} "
        f"| {format_number(max(values) if values else None, 1)} |"
    )


def build_summary(
    options: Options,
    stats: Stats,
    *,
    queue_urls: list[str],
    started_at: datetime,
    producer_elapsed: float,
    drain_elapsed: float,
    drained_messages: int,
    drain_timed_out: bool,
) -> str:
    offered_seconds = options.duration
    sent_rate = stats.sent_ok / producer_elapsed if producer_elapsed > 0 else 0.0
    consumed_rate = stats.deleted_ok / producer_elapsed if producer_elapsed > 0 else 0.0
    drain_rate = drained_messages / drain_elapsed if drain_elapsed > 0 else 0.0
    outstanding = stats.sent_ok - stats.deleted_ok - stats.deleted_failed
    consume_cap = (
        f"{format_number(options.consume_rate)} msg/s"
        if options.consume_rate is not None
        else "unlimited (drain as fast as possible)"
    )
    offered_messages = int(round(options.produce_rate * offered_seconds))
    submitted_rate = stats.offered / producer_elapsed if producer_elapsed > 0 else 0.0
    lines = [
        "# Load test result",
        "",
        f"- Started (UTC): {started_at.isoformat()}",
        f"- Endpoint: `{endpoint_url()}`",
        f"- Queues: {len(queue_urls)}, batch size: {options.batch_size}, "
        f"payload: {options.payload_bytes} bytes",
        f"- Workers: {options.producers} producers, {options.consumers} consumers",
        f"- Offered produce rate: {format_number(options.produce_rate)} msg/s "
        f"for {options.duration:g}s",
        f"- Consume cap: {consume_cap}",
        f"- Producer phase elapsed: {producer_elapsed:.2f}s",
        "",
        "## Throughput",
        "",
        "| Metric | Count | Rate (msg/s) |",
        "| --- | ---: | ---: |",
        f"| Planned messages | {offered_messages:,} | {format_number(options.produce_rate)} |",
        f"| Submitted messages | {stats.offered:,} | {format_number(submitted_rate)} |",
        f"| Sent successfully | {stats.sent_ok:,} | {format_number(sent_rate)} |",
        f"| Send failures | {stats.sent_failed:,} | n/a |",
        f"| Received | {stats.received:,} | n/a |",
        f"| Deleted successfully | {stats.deleted_ok:,} | {format_number(consumed_rate)} |",
        f"| Delete failures | {stats.deleted_failed:,} | n/a |",
        f"| Outstanding after drain | {max(0, outstanding):,} | n/a |",
        f"| Redeliveries observed | {stats.redeliveries:,} | n/a |",
        "",
        "## Latency (milliseconds)",
        "",
        "| Operation | p50 | p95 | p99 | max |",
        "| --- | ---: | ---: | ---: | ---: |",
        percentile_row("SendMessageBatch", stats.send_latencies_ms),
        percentile_row("ReceiveMessage", stats.receive_latencies_ms),
        percentile_row("DeleteMessageBatch", stats.delete_latencies_ms),
        percentile_row("Message age at receive", stats.message_age_ms),
        "",
        "## Drain phase",
        "",
        f"- Drained messages: {drained_messages:,} in {drain_elapsed:.2f}s "
        f"({format_number(drain_rate)} msg/s)",
        f"- Drain timed out: {'yes' if drain_timed_out else 'no'}",
        "",
        "## Errors",
        "",
    ]
    if stats.errors:
        for name, count in sorted(stats.errors.items()):
            lines.append(f"- `{name}`: {count}")
    else:
        lines.append("- None")
    lines.extend(
        [
            "",
            "## Test queues",
            "",
        ]
    )
    for url in queue_urls:
        lines.append(f"- {url.rsplit('/', 1)[-1]}: `{url}`")
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    options = parse_options(argv)
    client = create_client(options.producers * 2 + 2)
    run_id = f"{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}-{os.getpid()}"
    queue_urls = [
        client.create_queue(
            QueueName=f"loadtest-{run_id}-{index}",
            Attributes={"VisibilityTimeout": "60"},
        )["QueueUrl"]
        for index in range(options.queues)
    ]
    stats = Stats()
    started_at = datetime.now(UTC)
    stop_event = threading.Event()
    drain_event = threading.Event()
    drain_started = 0.0
    drain_ended = 0.0
    drained_messages = 0
    producer_elapsed = 0.0
    drain_timed_out = False
    consumer_threads: list[threading.Thread] = []

    print(f"Created {len(queue_urls)} test queue(s); starting load test...")
    try:
        for index in range(options.consumers):
            thread = threading.Thread(
                target=consume_worker,
                args=(options, stats, queue_urls, index, drain_event, stop_event, index),
                daemon=True,
            )
            thread.start()
            consumer_threads.append(thread)

        producer_started = time.monotonic()
        semaphore = threading.Semaphore(max(1, options.producers * 4))
        with ThreadPoolExecutor(max_workers=options.producers) as executor:
            schedule_batches(options, stats, queue_urls, semaphore, executor, stop_event)
        producer_elapsed = time.monotonic() - producer_started

        drain_event.set()
        drain_started = time.monotonic()
        with stats.lock:
            deleted_before_drain = stats.deleted_ok
        drain_deadline = drain_started + options.drain_timeout
        while time.monotonic() < drain_deadline:
            with stats.lock:
                outstanding = stats.sent_ok - stats.deleted_ok - stats.deleted_failed
            if outstanding <= 0:
                break
            time.sleep(0.05)
        drain_ended = time.monotonic()
        with stats.lock:
            drained_messages = stats.deleted_ok - deleted_before_drain
            drain_timed_out = (stats.sent_ok - stats.deleted_ok - stats.deleted_failed) > 0
        stop_event.set()
        for thread in consumer_threads:
            thread.join(timeout=3)
    except KeyboardInterrupt:
        print("\nInterrupted; stopping and cleaning up...")
        stop_event.set()
        drain_event.set()
        for thread in consumer_threads:
            thread.join(timeout=2)
        producer_elapsed = max(producer_elapsed, 0.0)
        drain_ended = time.monotonic() if drain_started else drain_ended
    finally:
        stop_event.set()
        for thread in consumer_threads:
            thread.join(timeout=1)
        if options.keep:
            print(f"Keeping test queues: {[url.rsplit('/', 1)[-1] for url in queue_urls]}")
        else:
            for url in queue_urls:
                try:
                    client.delete_queue(QueueUrl=url)
                except Exception as error:
                    print(
                        f"Failed to delete test queue {url}: {error_code(error)}",
                        file=sys.stderr,
                    )
            print("Deleted test queue(s).")

    if producer_elapsed <= 0 and stats.sent_ok == 0:
        return
    summary = build_summary(
        options,
        stats,
        queue_urls=queue_urls,
        started_at=started_at,
        producer_elapsed=producer_elapsed,
        drain_elapsed=max(0.0, drain_ended - drain_started) if drain_started else 0.0,
        drained_messages=drained_messages,
        drain_timed_out=drain_timed_out,
    )
    print()
    print(summary)
    if options.output is not None:
        options.output.parent.mkdir(parents=True, exist_ok=True)
        options.output.write_text(summary)
        print(f"Wrote summary to {options.output}")


if __name__ == "__main__":
    main()
