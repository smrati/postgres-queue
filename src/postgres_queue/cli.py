from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

import uvicorn
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig

from postgres_queue.app import create_app
from postgres_queue.config import Settings, get_settings


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )


def _project_root() -> Path:
    candidates = [Path.cwd(), Path(__file__).resolve().parents[2]]
    for candidate in candidates:
        if (candidate / "alembic.ini").is_file() and (candidate / "migrations").is_dir():
            return candidate
    raise RuntimeError(
        "Cannot find alembic.ini and migrations; run from the project directory "
        "or set the working directory to the directory containing them."
    )


def _alembic_config(settings: Settings) -> AlembicConfig:
    root = _project_root()
    config = AlembicConfig(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "migrations"))
    config.set_main_option("sqlalchemy.url", settings.sqlalchemy_database_url)
    return config


def _run_migrate(settings: Settings) -> None:
    alembic_command.upgrade(_alembic_config(settings), "head")


def _run_serve(settings: Settings) -> None:
    uvicorn.run(
        create_app(settings),
        host=settings.host,
        port=settings.port,
        log_config=None,
        access_log=False,
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="postgres-queue")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("migrate", help="Apply database migrations")
    serve_parser = subparsers.add_parser("serve", help="Run the queue service")
    serve_parser.add_argument("--host", default=None)
    serve_parser.add_argument("--port", type=int, default=None)
    args = parser.parse_args(argv)

    _configure_logging()
    settings = get_settings()
    if args.command == "migrate":
        _run_migrate(settings)
    elif args.command == "serve":
        if args.host is not None:
            settings = settings.model_copy(update={"host": args.host})
        if args.port is not None:
            settings = settings.model_copy(update={"port": args.port})
        _run_serve(settings)


if __name__ == "__main__":
    main()
