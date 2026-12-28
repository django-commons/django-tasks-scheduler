"""Running several workers from one command.

The supervisor forks the workers, replaces those that crash and passes on signals. It starts no threads and runs neither
jobs nor ORM code, so it is always safe for it to fork.
"""

import contextlib
import dataclasses
import logging
import os
import random
import signal
import socket
import sys
import time
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from types import FrameType

from scheduler.helpers.db import close_db_connections
from scheduler.helpers.queues.getters import get_queue_connection
from scheduler.redis_models import WorkerModel
from scheduler.settings import logger
from scheduler.types import ConnectionErrorTypes, TimeoutErrorTypes

from .worker import StopReason, get_queues

# Seconds until a crashed worker is replaced. It doubles with each crash in a row.
FIRST_RESTART_DELAY = 1.0
MAX_RESTART_DELAY = 60.0
# Seconds after which a worker counts as having started well, so its crash is not one in a row.
STABLE_AFTER = 60.0
MAX_CRASHES_IN_A_ROW = 10

POLL_INTERVAL = 0.1
_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)


def can_fork() -> bool:
    return hasattr(os, "fork")


class RestartPolicy:
    def __init__(self) -> None:
        self._crashes = 0

    def next_delay(self, ran_for: float) -> float | None:
        """Returns the seconds to wait before replacing a crashed worker, None to give up.

        :param ran_for: Seconds between the worker's start and its crash
        """
        if ran_for >= STABLE_AFTER:
            self._crashes = 0
            return FIRST_RESTART_DELAY
        self._crashes += 1
        if self._crashes >= MAX_CRASHES_IN_A_ROW:
            return None
        return min(FIRST_RESTART_DELAY * 2.0 ** (self._crashes - 1), MAX_RESTART_DELAY)


@dataclasses.dataclass(slots=True)
class _Slot:
    """One of the pool's workers, and those that replace it."""

    number: int
    policy: RestartPolicy = dataclasses.field(default_factory=RestartPolicy)
    generation: int = 0
    name: str = ""
    pid: int | None = None  # None if no worker is running
    started_at: float = 0.0
    start_at: float | None = None  # when to start a worker, None if none is to be started


class WorkerPool:
    def __init__(
        self,
        queue_names: Sequence[str],
        size: int,
        run_worker: Callable[[str], StopReason | None] | None,
        name: str | None = None,
    ) -> None:
        """
        :param run_worker: Runs the worker with the given name until it stops, and returns why it did. It is called in the
            worker's own process.
        :param name: What the workers' names start with, by default the hostname and the process ID
        :raises QueueConnectionDiscrepancyError: If the queues are not on the same broker
        """
        get_queues(*queue_names)
        self._queue_name = queue_names[0]
        self._run_worker = run_worker
        self._base_name = (name or f"{socket.gethostname()}-{os.getpid()}").replace("/", ".")
        self._slots = [_Slot(number) for number in range(1, size + 1)]
        self._received_signals: deque[int] = deque()
        self._stopping = False
        self._gave_up = False

    def run(self) -> int:
        """Runs the workers until all have stopped.

        :returns: The exit code, 1 if a worker kept crashing
        """
        self._existing_names()  # a broker that cannot be reached is reported here, before any worker starts
        for slot in self._slots:
            slot.start_at = time.monotonic()
        with self._handle_signals():
            try:
                while self._step():
                    time.sleep(POLL_INTERVAL)
            finally:
                self._stop_remaining()  # only if something went wrong here
        logger.info("All workers have stopped")
        return 1 if self._gave_up else 0

    def _step(self) -> bool:
        """Returns whether there are workers left, running or to be started."""
        while self._received_signals:
            self._pass_on(self._received_signals.popleft())
        self._reap()
        for slot in self._slots:
            if slot.start_at is not None and slot.start_at <= time.monotonic():
                self._start(slot)
        return any(slot.pid is not None or slot.start_at is not None for slot in self._slots)

    def _on_signal(self, signum: int, frame: FrameType | None) -> None:
        self._received_signals.append(signum)

    @contextlib.contextmanager
    def _handle_signals(self) -> Iterator[None]:
        previous = {signum: signal.signal(signum, self._on_signal) for signum in _STOP_SIGNALS}
        try:
            yield
        finally:
            for signum, handler in previous.items():
                signal.signal(signum, handler)

    def _pass_on(self, signum: int) -> None:
        """Has every worker stop: the first signal lets it finish its job, the second does not."""
        logger.info(f"Got signal {signal.Signals(signum).name}, passing it on to the workers")
        self._stopping = True
        for slot in self._slots:
            slot.start_at = None
            if slot.pid is not None:
                os.kill(slot.pid, signum)  # it exists: only `_reap` lets go of the pid of a worker that has ended

    def _start(self, slot: _Slot) -> None:
        name = self._next_name(slot)
        slot.start_at = None
        slot.started_at = time.monotonic()
        close_db_connections()
        sys.stdout.flush()
        sys.stderr.flush()
        # A signal has to wait until the child has its own handlers, or it would only reach its copy of the pool.
        signal.pthread_sigmask(signal.SIG_BLOCK, _STOP_SIGNALS)
        try:
            pid = os.fork()
            if pid == 0:
                self._run_child(name)
            slot.pid = pid
        finally:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
        logger.info(f"Started worker {name} with PID {pid}")

    def _run_child(self, name: str) -> None:
        """Runs a worker in the forked process, and ends the process."""
        exit_code = 1
        try:
            for signum in _STOP_SIGNALS:
                signal.signal(signum, signal.SIG_DFL)  # until the worker installs its own handlers
            signal.pthread_sigmask(signal.SIG_UNBLOCK, _STOP_SIGNALS)
            random.seed()  # or all workers would shuffle their queues the same way
            if self._run_worker is not None and self._run_worker(name) != StopReason.ERROR:
                exit_code = 0
        except SystemExit as e:
            exit_code = e.code if isinstance(e.code, int) else int(e.code is not None)
        except BaseException:
            logger.exception(f"Worker {name} crashed")
        finally:
            # Skips the clean-up of the process this was forked from, but not what is still to be sent or written.
            with contextlib.suppress(Exception):
                if "sentry_sdk" in sys.modules:
                    sys.modules["sentry_sdk"].flush()
                logging.shutdown()
                sys.stdout.flush()
                sys.stderr.flush()
            os._exit(exit_code)

    def _reap(self) -> None:
        """Deals with the workers that have ended."""
        while True:
            try:
                # Any child: as the first process of a container, this also inherits the jobs of crashed workers.
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return
            if pid == 0:
                return
            slot = next((slot for slot in self._slots if slot.pid == pid), None)
            if slot is not None:
                slot.pid = None
                self._on_worker_ended(slot, os.waitstatus_to_exitcode(status))

    def _on_worker_ended(self, slot: _Slot, exit_code: int) -> None:
        self._delete_record(slot.name)
        if exit_code == 0 or self._stopping:
            logger.info(f"Worker {slot.name} has stopped")
            return
        reason = f"exit code {exit_code}" if exit_code > 0 else f"signal {-exit_code}"
        delay = slot.policy.next_delay(time.monotonic() - slot.started_at)
        if delay is None:
            self._gave_up = True
            logger.error(f"Worker {slot.name} crashed ({reason}). It keeps crashing, so it is not replaced any more")
            return
        logger.warning(f"Worker {slot.name} crashed ({reason}), replacing it in {delay:g} seconds")
        slot.start_at = time.monotonic() + delay

    def _next_name(self, slot: _Slot) -> str:
        """Returns a name that was not used before: a job of the crashed worker may still be updating the old record."""
        try:
            existing = self._existing_names()
        except (*ConnectionErrorTypes, *TimeoutErrorTypes) as e:
            logger.warning(f"Could not check which worker names are in use: {e}")
            existing = set()
        while True:
            slot.generation += 1
            slot.name = f"{self._base_name}.{slot.number}.{slot.generation}"
            if slot.name not in existing:
                return slot.name

    def _existing_names(self) -> set[str]:
        with contextlib.closing(get_queue_connection(self._queue_name)) as connection:
            return set(WorkerModel.all_names(connection))

    def _delete_record(self, name: str) -> None:
        """Deletes the worker's record if it did not get to do so itself, so that it is no longer listed."""
        try:
            with contextlib.closing(get_queue_connection(self._queue_name)) as connection:
                worker = WorkerModel.get(name, connection)
                if worker is not None and worker.death is None:
                    worker.delete(connection)
        except (*ConnectionErrorTypes, *TimeoutErrorTypes) as e:
            logger.warning(f"Could not delete the record of worker {name}, which expires on its own: {e}")

    def _stop_remaining(self) -> None:
        for slot in self._slots:
            if slot.pid is not None:
                os.kill(slot.pid, signal.SIGTERM)
        for slot in self._slots:
            if slot.pid is not None:
                os.waitpid(slot.pid, 0)
                slot.pid = None
