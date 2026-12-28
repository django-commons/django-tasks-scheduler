import logging
import os
import sys
from argparse import ArgumentParser, ArgumentTypeError
from typing import Any

import click
from django.core.management.base import BaseCommand, CommandError

from scheduler.helpers.db import close_db_connections
from scheduler.settings import SCHEDULER_CONFIG, logger
from scheduler.types import Broker, ConnectionErrorTypes
from scheduler.worker import create_worker, pool
from scheduler.worker.pool import WorkerPool
from scheduler.worker.worker import StopReason

VERBOSITY_TO_LOG_LEVEL = {
    0: logging.CRITICAL,
    1: logging.WARNING,
    2: logging.INFO,
    3: logging.DEBUG,
}

WORKER_ARGUMENTS = {
    "queues",
    "name",
    "connection",
    "maintenance_interval",
    "job_monitoring_interval",
    "dequeue_strategy",
    "disable_default_exception_handler",
    "fork_job_execution",
    "with_scheduler",
    "burst",
    "worker_ttl",
}


def _parse_bool(value: str) -> bool:
    """Parses a boolean option. `type=bool` would read every non-empty string - "false" and "0" included - as True."""
    if value.lower() in {"true", "1", "yes", "on"}:
        return True
    if value.lower() in {"false", "0", "no", "off"}:
        return False
    raise ArgumentTypeError(f"expected true or false, got {value!r}")


def register_sentry(sentry_dsn: str, **opts: Any) -> None:
    try:
        import sentry_sdk
    except ImportError:
        logger.error("Sentry SDK not installed. Skipping Sentry Integration")
        return

    try:
        from scheduler.helpers.sentry_integration import SentryIntegration
    except ImportError:
        # Reported separately, and with the traceback: reporting this as a missing SDK hid a broken
        # import inside the integration itself, leaving `--sentry-dsn` silently reporting nothing.
        logger.error("Could not import the Sentry integration. Skipping Sentry Integration", exc_info=True)
        return

    sentry_sdk.init(sentry_dsn, integrations=[SentryIntegration()], **opts)


class Command(BaseCommand):
    """Runs scheduler workers on specified queues.
    Note that all queues passed into a single scheduler_worker command must share the same connection.

    Example usage:
    python manage.py scheduler_worker high medium low
    """

    args = "<queue queue ...>"

    def _add_sentry_args(self, parser: ArgumentParser) -> None:
        parser.add_argument("--sentry-dsn", action="store", dest="sentry_dsn", help="Sentry DSN to use")
        parser.add_argument("--sentry-debug", action="store_true", dest="sentry_debug", help="Enable Sentry debug mode")
        parser.add_argument("--sentry-ca-certs", action="store", dest="sentry_ca_certs", help="Path to CA certs file")

    def _add_work_args(self, parser: ArgumentParser) -> None:
        parser.add_argument(
            "--burst", action="store_true", dest="burst", default=False, help="Run worker in burst mode"
        )
        parser.add_argument(
            "--max-jobs",
            action="store",
            default=None,
            dest="max_jobs",
            type=int,
            help="Maximum number of jobs to execute before terminating worker",
        )
        parser.add_argument(
            "--max-idle-time",
            action="store",
            default=None,
            dest="max_idle_time",
            type=int,
            help="Maximum number of seconds to wait for new job before terminating worker",
        )
        parser.add_argument(
            "--without-scheduler",
            action="store_false",
            default=True,
            dest="with_scheduler",
            help="Run worker without scheduler, default to with scheduler",
        )

    def add_arguments(self, parser: ArgumentParser) -> None:
        parser.add_argument(
            "--workers",
            action="store",
            type=int,
            dest="workers",
            default=1,
            help="Number of workers to run, each in its own process (default: 1)",
        )
        parser.add_argument(
            "--pid", action="store", dest="pidfile", default=None, help="file to write the worker`s pid into"
        )
        parser.add_argument("--name", action="store", dest="name", default=None, help="Name of the worker")
        parser.add_argument(
            "--worker-ttl",
            action="store",
            type=int,
            dest="worker_ttl",
            default=None,
            help="Seconds a worker is considered alive without a heartbeat (default: DEFAULT_WORKER_TTL)",
        )
        parser.add_argument(
            "--fork-job-execution",
            action="store",
            default=True,
            dest="fork_job_execution",
            type=_parse_bool,
            help="Fork job execution to another process: true (default) or false",
        )
        parser.add_argument(
            "queues",
            nargs="*",
            type=str,
            help="The queues to work on, separated by space, all queues should be using the same redis",
        )
        self._add_sentry_args(parser)
        self._add_work_args(parser)

    @staticmethod
    def _check_number_of_workers(workers: int) -> None:
        if workers < 1:
            raise CommandError(f"--workers must be at least 1, got {workers}")
        if workers == 1:
            return
        if SCHEDULER_CONFIG.BROKER == Broker.FAKEREDIS:
            raise CommandError(
                "--workers above 1 does not work with fakeredis: its data is not shared between processes"
            )
        if not pool.can_fork():
            raise CommandError("--workers above 1 needs `os.fork`, which this platform does not have")

    def handle(self, **options: Any) -> None:
        workers: int = options.pop("workers", 1)
        self._check_number_of_workers(workers)
        queues = options.pop("queues", [])
        if not queues:
            queues = [
                "default",
            ]
        click.echo(f"Starting worker for queues {queues}")
        if pidfile := options.pop("pidfile"):
            with open(os.path.expanduser(pidfile), "w") as fp:
                fp.write(str(os.getpid()))

        # Verbosity is defined by default in BaseCommand for all commands
        verbosity = options.pop("verbosity", 3)
        log_level = VERBOSITY_TO_LOG_LEVEL.get(verbosity, logging.INFO)
        logger.setLevel(log_level)

        init_options = {k: v for k, v in options.items() if k in WORKER_ARGUMENTS}
        if init_options.get("worker_ttl") is None:  # not given: the worker uses SCHEDULER_CONFIG.DEFAULT_WORKER_TTL
            init_options.pop("worker_ttl", None)

        def run_worker(name: str | None) -> StopReason | None:
            w = create_worker(*queues, **{**init_options, "name": name})

            # Close any opened DB connection before any fork. The worker closes them again
            # before each fork, so an ORM call made while working cannot reach a child.
            close_db_connections()

            # Check whether sentry is enabled
            if options.get("sentry_dsn") is not None:
                sentry_opts = {"ca_certs": options.get("sentry_ca_certs"), "debug": options.get("sentry_debug")}
                dsn: str = options.get("sentry_dsn")  # type: ignore
                register_sentry(dsn, **sentry_opts)

            max_jobs: int | None = options.get("max_jobs", None)
            max_idle_time: int | None = options.get("max_idle_time", None)
            w.work(max_jobs=max_jobs, max_idle_time=max_idle_time)
            return w.stop_reason

        name: str | None = init_options.pop("name", None)
        try:
            if workers == 1:
                run_worker(name)
                return
            exit_code = WorkerPool(queues, workers, run_worker, name).run()
        except ConnectionErrorTypes as e:
            click.echo(str(e), err=True)
            sys.exit(1)
        if exit_code != 0:
            sys.exit(exit_code)
