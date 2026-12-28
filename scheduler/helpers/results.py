"""Waiting for the outcome of a job.

`scheduler/__init__.py` imports this module before Django is set up, so whatever needs Django is imported when it is used.
"""

import logging
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

from scheduler.types import ConnectionType

if TYPE_CHECKING:
    from scheduler.redis_models import JobModel, Result
    from scheduler.redis_models.job import JobStatus

logger = logging.getLogger("scheduler")

MAX_POLL_INTERVAL = 1.0


class JobResultError(Exception):
    """`wait_for_result` has no return value to give."""

    def __init__(self, job_name: str, message: str) -> None:
        super().__init__(f"Job {job_name} {message}")
        self.job_name = job_name


class JobFailedError(JobResultError):
    """The job failed. `exc_string` is the traceback."""

    def __init__(self, job_name: str, exc_string: str | None) -> None:
        super().__init__(job_name, f"failed:\n{exc_string}" if exc_string else "failed")
        self.exc_string = exc_string


class JobCanceledError(JobResultError):
    """The job was canceled, or stopped while it was running."""


class JobWaitTimeoutError(JobResultError):
    """The job was not done in time. It is left as it is, and may still finish."""


class JobNotFoundError(JobResultError):
    """The job or its result no longer exists."""


def poll(timeout: float | None, poll_interval: float) -> Iterator[None]:
    """Yields until `timeout` seconds have passed, sleeping in between, first for `poll_interval` seconds and then for
    longer. It yields at least once, and once more at the very end."""
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        yield
        delay = poll_interval
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            delay = min(delay, remaining)
        time.sleep(delay)
        poll_interval = min(poll_interval * 2, MAX_POLL_INTERVAL)


def warn_if_waiting_inside_job(awaited: str) -> None:
    from scheduler.helpers.queues import get_current_job

    current_job = get_current_job()
    if current_job is not None:
        logger.warning(
            f"Waiting for {awaited} inside job {current_job.name}: if all workers wait like this, none is left to "
            f"run the jobs they wait for"
        )


def wait_for_result(
    job: "JobModel",
    timeout: float | None,
    poll_interval: float = 0.1,
    connection: ConnectionType | None = None,
) -> Any:
    """Waits until a job is done and returns its return value.

    :param job: The job, as returned when it was enqueued
    :param timeout: Seconds to wait, None to wait for as long as it takes
    :param poll_interval: Seconds until the job is checked again. It doubles each time, up to a second.
    :param connection: Broker connection the job was enqueued through, if not the one configured for its queue
    :raises JobFailedError: If the job failed
    :raises JobCanceledError: If the job was canceled or stopped
    :raises JobWaitTimeoutError: If the job is not done in time
    :raises JobNotFoundError: If the job or its result no longer exists
    :raises ValueError: If the job's result is not kept (`result_ttl=0`)
    """
    from scheduler.helpers.queues import get_queue
    from scheduler.redis_models import JobStatus

    if job.success_ttl == 0:
        raise ValueError(f"The result of job {job.name} is not kept (result_ttl=0), so it cannot be waited for")
    warn_if_waiting_inside_job(f"job {job.name}")
    if connection is None:
        connection = get_queue(job.queue_name).connection

    status = None
    for _ in poll(timeout, poll_interval):
        status, result = _read_outcome(job.name, connection)
        if status is None:
            raise JobNotFoundError(job.name, "does not exist, it was deleted or has expired")
        if status in (JobStatus.CANCELED, JobStatus.STOPPED):
            raise JobCanceledError(job.name, f"was {status.value}")
        if status == JobStatus.FAILED:
            raise JobFailedError(job.name, result.exc_string if result is not None else None)
        if status == JobStatus.FINISHED:
            if result is None:
                raise JobNotFoundError(job.name, "is finished, but its result has expired")
            return result.return_value
    current = status.value if status is not None else "unknown"
    raise JobWaitTimeoutError(job.name, f"was not done within {timeout} seconds, it is {current}")


def _read_outcome(job_name: str, connection: ConnectionType) -> tuple["JobStatus | None", "Result | None"]:
    """Reads a job's status and latest result together, so that the result of a finished job is that of its last run."""
    from scheduler.redis_models import JobModel, JobStatus, Result, as_str

    with connection.pipeline() as pipeline:
        pipeline.hget(JobModel.key_for(job_name), "status")
        Result.queue_fetch_latest(pipeline, job_name)
        status, entries = pipeline.execute()
    return (None if status is None else JobStatus(as_str(status))), Result.from_entries(entries)
