from __future__ import annotations

import os
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import boto3
import psycopg
import pytest
import uvicorn
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from botocore.config import Config

from postgres_queue.app import create_app
from postgres_queue.config import Credential, Settings
from postgres_queue.db import Database
from postgres_queue.notify import SignalHub
from postgres_queue.service.queues import QueueService

ROOT = Path(__file__).resolve().parents[1]
TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql://postgres:postgres@127.0.0.1:55432/postgres_queue_test",
)
ACCESS_KEY = "test-access-key"
SECRET_KEY = "test-secret-key"


def _admin_url(database_url: str) -> str:
    parts = urlsplit(database_url)
    return urlunsplit((parts.scheme, parts.netloc, "/postgres", parts.query, parts.fragment))


def _database_name(database_url: str) -> str:
    return urlsplit(database_url).path.lstrip("/")


@pytest.fixture(scope="session")
def test_database_url() -> str:
    name = _database_name(TEST_DATABASE_URL)
    admin = _admin_url(TEST_DATABASE_URL)
    with psycopg.connect(admin, autocommit=True) as connection:
        exists = connection.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (name,)
        ).fetchone()
        if exists is None:
            connection.execute(f'CREATE DATABASE "{name}"')

    alembic_config = AlembicConfig(str(ROOT / "alembic.ini"))
    alembic_config.set_main_option("script_location", str(ROOT / "migrations"))
    alembic_config.set_main_option(
        "sqlalchemy.url",
        "postgresql+psycopg://" + TEST_DATABASE_URL.removeprefix("postgresql://"),
    )
    alembic_command.upgrade(alembic_config, "head")
    return TEST_DATABASE_URL


@pytest.fixture(autouse=True)
def clean_database(test_database_url: str) -> Iterator[None]:
    with psycopg.connect(test_database_url, autocommit=True) as connection:
        connection.execute("TRUNCATE queues, messages RESTART IDENTITY CASCADE")
    yield


@pytest.fixture
def settings(test_database_url: str) -> Settings:
    return Settings(
        database_url=test_database_url,
        public_url="http://testserver",
        region="local",
        account_id="000000000000",
        credentials=[Credential(access_key_id=ACCESS_KEY, secret_access_key=SECRET_KEY)],
        poll_interval_seconds=0.05,
        maintenance_interval_seconds=0.2,
        maintenance_batch_size=50,
    )


@pytest.fixture
def admin_token() -> str:
    return "test-dashboard-token"


@pytest.fixture
async def database(settings: Settings) -> Iterator[Database]:
    database = Database(settings)
    await database.open()
    yield database
    await database.close()


@pytest.fixture
def service(database: Database, settings: Settings) -> QueueService:
    return QueueService(database, settings, SignalHub())


@dataclass(frozen=True)
class LiveService:
    endpoint_url: str
    settings: Settings


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextmanager
def running_service(
    test_database_url: str,
    *,
    public_url: str | None = None,
    admin_enabled: bool = False,
    admin_token: str = "",
) -> Iterator[LiveService]:
    port = _free_port()
    endpoint_url = f"http://127.0.0.1:{port}"
    live_settings = Settings(
        database_url=test_database_url,
        host="127.0.0.1",
        port=port,
        public_url=public_url or endpoint_url,
        region="local",
        account_id="000000000000",
        credentials=[Credential(access_key_id=ACCESS_KEY, secret_access_key=SECRET_KEY)],
        poll_interval_seconds=0.05,
        maintenance_interval_seconds=0.1,
        maintenance_batch_size=50,
        admin_enabled=admin_enabled,
        admin_token=admin_token,
    )
    config = uvicorn.Config(
        create_app(live_settings),
        host="127.0.0.1",
        port=port,
        log_level="warning",
        access_log=False,
        lifespan="on",
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        if not thread.is_alive():
            raise RuntimeError("Live test service exited during startup")
        time.sleep(0.01)
    if not server.started:
        raise RuntimeError("Live test service did not start")
    try:
        yield LiveService(endpoint_url=endpoint_url, settings=live_settings)
    finally:
        server.should_exit = True
        thread.join(timeout=10)


@pytest.fixture
def live_service(clean_database: None, test_database_url: str) -> Iterator[LiveService]:
    with running_service(test_database_url) as service:
        yield service


@pytest.fixture
def sqs(live_service: LiveService):
    client = boto3.client(
        "sqs",
        endpoint_url=live_service.endpoint_url,
        region_name="local",
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(retries={"max_attempts": 0, "mode": "standard"}),
    )
    try:
        yield client
    finally:
        client.close()
