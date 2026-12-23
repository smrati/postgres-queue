"""Shared client configuration for the example scripts.

The examples behave like any external SQS client: they only need boto3 and a
reachable service endpoint. Configure them with environment variables:

- PQ_ENDPOINT_URL: where the service is reachable (must match the server's PQ_PUBLIC_URL)
- PQ_REGION: must match the server's PQ_REGION
- AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY: one entry from the server's PQ_CREDENTIALS
"""

from __future__ import annotations

import os
import sys
import uuid
from typing import Any

import boto3
from botocore.config import Config

DEFAULT_ENDPOINT_URL = "http://127.0.0.1:8000"
DEFAULT_REGION = "local"


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        print(f"Missing required environment variable: {name}", file=sys.stderr)
        print("See examples/README.md for client configuration.", file=sys.stderr)
        raise SystemExit(2)
    return value


def endpoint_url() -> str:
    return os.environ.get("PQ_ENDPOINT_URL", DEFAULT_ENDPOINT_URL).rstrip("/")


def region() -> str:
    return os.environ.get("PQ_REGION", DEFAULT_REGION)


def create_client() -> Any:
    """Build a boto3 SQS client pointed at the configured service endpoint."""
    return boto3.client(
        "sqs",
        endpoint_url=endpoint_url(),
        region_name=region(),
        aws_access_key_id=_require_env("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=_require_env("AWS_SECRET_ACCESS_KEY"),
        config=Config(retries={"max_attempts": 0, "mode": "standard"}),
    )


def unique_queue_name(prefix: str) -> str:
    """Return a demo queue name that will not collide with previous runs."""
    return f"demo-{prefix}-{uuid.uuid4().hex[:6]}"
