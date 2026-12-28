"""Jobs enqueued together and tracked as one piece of work. Create a group with `Queue.enqueue_group`.

`scheduler/__init__.py` imports this module before Django is set up, so whatever needs Django is imported when it is used.
"""

import dataclasses
from collections.abc import Iterable
from datetime import datetime
from typing import TYPE_CHECKING, Any, Union, cast

from scheduler.helpers.results import JobNotFoundError, JobWaitTimeoutError, poll, warn_if_waiting_inside_job
from scheduler.types import ConnectionType, PipelineType

if TYPE_CHECKING:
    from scheduler.helpers.queues import Queue
    from scheduler.redis_models.job import JobStatus

# Seconds the group's records are kept after the latest outcome, and once every job is done.
UNFINISHED_TTL = 30 * 24 * 60 * 60
FINISHED_TTL = 24 * 60 * 60


def group_keys(name: str) -> tuple[str, str, str]:
    """Returns the keys of the group's own record, of its job names, and of the outcomes by job name.

    The outcomes are kept apart from the jobs, which expire. Unlike with counters, saving one twice does no harm.
    """
    return f":groups:{name}", f":groups:{name}:jobs", f":groups:{name}:outcomes"


@dataclasses.dataclass(frozen=True, slots=True)
class GroupProgress:
    total: int
    finished: int
    failed: int
    canceled: int  # or stopped, or deleted before they were done

    @property
    def done(self) -> bool:
        return self.finished + self.failed + self.canceled >= self.total


@dataclasses.dataclass(frozen=True, slots=True)
class GroupJobResult:
    job_name: str
    status: "JobStatus | None"  # None if the job is not done
    return_value: Any = None
    exc_string: str | None = None
    expired: bool = False  # whether the job had a result that no longer exists


@dataclasses.dataclass(frozen=True, slots=True)
class JobGroup:
    name: str
    queue: "Queue"
    total: int
    created_at: datetime

    @classmethod
    def get(cls, name: str, queue: Union["Queue", str] = "default") -> "JobGroup | None":
        """Returns the group, or None if it does not exist or has expired.

        :param queue: The group's queue, or any other on the same broker
        """
        from scheduler.helpers.queues import get_queue
        from scheduler.redis_models import as_str

        if isinstance(queue, str):
            queue = get_queue(queue)
        values = cast(
            list[bytes | None], queue.connection.hmget(group_keys(name)[0], ["queue_name", "total", "created_at"])
        )
        queue_name, total, created_at = map(as_str, values)
        if queue_name is None or total is None or created_at is None:
            return None
        return cls(name, queue.on_same_broker(queue_name), int(total), datetime.fromisoformat(created_at))

    def job_names(self) -> list[str]:
        """Returns the names of the group's jobs, in the order they were given."""
        from scheduler.redis_models import as_str

        names = cast(list[bytes], self.queue.connection.lrange(group_keys(self.name)[1], 0, -1))
        return [as_str(name) for name in names]

    def progress(self) -> GroupProgress:
        """Returns how many of the group's jobs are done, by outcome."""
        from scheduler.redis_models.job import JobStatus

        statuses = list(read_outcomes(self.queue.connection, [self.name]).values())
        finished, failed = statuses.count(JobStatus.FINISHED), statuses.count(JobStatus.FAILED)
        return GroupProgress(self.total, finished, failed, len(statuses) - finished - failed)

    def wait(self, timeout: float | None, poll_interval: float = 0.1) -> None:
        """Waits until every job is done, whether it succeeded or not.

        :param timeout: Seconds to wait, None to wait for as long as it takes
        :param poll_interval: Seconds until the group is checked again. It doubles each time, up to a second.
        :raises JobWaitTimeoutError: If the jobs are not all done in time
        :raises JobNotFoundError: If the group no longer exists
        """
        warn_if_waiting_inside_job(f"group {self.name}")
        group_key, _, outcomes_key = group_keys(self.name)
        done = 0
        for _ in poll(timeout, poll_interval):
            with self.queue.connection.pipeline() as pipeline:
                pipeline.exists(group_key)
                pipeline.hlen(outcomes_key)
                exists, done = pipeline.execute()
            if not exists:
                raise JobNotFoundError(f"group {self.name}", "does not exist, it has expired")
            if done >= self.total:
                return
        raise JobWaitTimeoutError(
            f"group {self.name}", f"was not done within {timeout} seconds, {done} of {self.total} jobs are"
        )

    def results(self) -> list[GroupJobResult]:
        """Returns the outcome of each job, in the order they were given."""
        from scheduler.redis_models import Result
        from scheduler.redis_models.job import JobStatus

        connection = self.queue.connection
        outcomes = read_outcomes(connection, [self.name])
        saved = Result.fetch_latest_many(connection, list(outcomes))
        results = []
        for job_name in self.job_names():
            status = outcomes.get(job_name)
            # Without an outcome, there may be the result of an attempt that is being retried.
            if status is None or job_name not in saved:
                expired = status in (JobStatus.FINISHED, JobStatus.FAILED)
                results.append(GroupJobResult(job_name, status, expired=expired))
            else:
                result = saved[job_name]
                results.append(GroupJobResult(job_name, status, result.return_value, result.exc_string))
        return results

    def cancel(self) -> int:
        """Cancels the jobs that have not started.

        :returns: How many were canceled
        """
        outcomes = read_outcomes(self.queue.connection, [self.name])
        return self.queue.cancel_unstarted_jobs([name for name in self.job_names() if name not in outcomes], self.name)


def read_outcomes(connection: ConnectionType, group_names: Iterable[str]) -> dict[str, "JobStatus"]:
    """Returns how each job of the groups that is done has ended, by job name."""
    from scheduler.redis_models import as_str
    from scheduler.redis_models.job import JobStatus

    with connection.pipeline() as pipeline:
        for group_name in group_names:
            pipeline.hgetall(group_keys(group_name)[2])
        replies = pipeline.execute()
    return {as_str(name): JobStatus(as_str(status)) for reply in replies for name, status in reply.items()}


def save_outcome(pipeline: PipelineType, group_name: str, job_name: str, status: "JobStatus") -> None:
    """Queues the commands recording that one of the group's jobs is done on `pipeline`."""
    from scheduler.redis_models.job import JobStatus

    outcomes_key = group_keys(group_name)[2]
    if status == JobStatus.CANCELED:  # or deleted, possibly after it was done
        pipeline.hsetnx(outcomes_key, job_name, status.value)
    else:
        pipeline.hset(outcomes_key, job_name, status.value)
    set_expiry(pipeline, group_name, UNFINISHED_TTL)


def remove_outcome(pipeline: PipelineType, group_name: str, job_name: str) -> None:
    """Queues the commands recording that one of the group's jobs is to run again on `pipeline`."""
    pipeline.hdel(group_keys(group_name)[2], job_name)
    set_expiry(pipeline, group_name, UNFINISHED_TTL)


def set_expiry(pipeline: PipelineType, group_name: str, ttl: int) -> None:
    for key in group_keys(group_name):
        pipeline.expire(key, ttl)


def expire_done_groups(connection: ConnectionType, group_names: Iterable[str]) -> None:
    """Shortens how long those of the groups are kept that have no unfinished jobs left."""
    group_names = list(group_names)
    if not group_names:
        return
    with connection.pipeline() as pipeline:
        for name in group_names:
            group_key, _, outcomes_key = group_keys(name)
            pipeline.hget(group_key, "total")
            pipeline.hlen(outcomes_key)
        replies = pipeline.execute()
        for name, total, done in zip(group_names, replies[::2], replies[1::2]):
            if total is not None and done >= int(total):
                set_expiry(pipeline, name, FINISHED_TTL)
        pipeline.execute()
