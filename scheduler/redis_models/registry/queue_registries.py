from datetime import UTC, datetime
from typing import ClassVar, cast

from scheduler.helpers.utils import current_timestamp
from scheduler.types import ConnectionType

from .. import as_str
from ..job import JobModel
from .base_registry import JobNamesRegistry


class QueuedJobRegistry(JobNamesRegistry):
    _element_key_template: ClassVar[str] = ":registry:{}:queued_jobs"

    def cleanup(self, connection: ConnectionType, timestamp: float | None = None) -> None:
        """This method is only here to prevent errors because this method is automatically called by `count()`
        and `all()` methods implemented in JobIdsRegistry."""
        pass

    def compact(self, connection: ConnectionType) -> None:
        """Removes the names of jobs that no longer exist, in three round trips however long the queue is."""
        job_names = self.all(connection)
        found = JobModel.exists_many(job_names, connection)
        missing_names = [name for name, exists in zip(job_names, found) if not exists]
        if missing_names:
            connection.zrem(self._key, *missing_names)

    def empty(self, connection: ConnectionType) -> None:
        """Deletes the jobs that are in the queue now. Jobs released because of that stay in it."""
        from scheduler.helpers.queues import Queue

        Queue(connection=connection, name=self.name).purge_jobs(self.all(connection))


class UnstartedJobRegistry(JobNamesRegistry):
    """Not a state a job can be in: the names of queued jobs, kept until they finish or maintenance drops them.

    Taking a job removes it from the queue before anything else records it, so if the worker is interrupted right then, this
    is the only trace of it. The score is when maintenance first found the job missing, 0 if it has not.
    """

    _element_key_template: ClassVar[str] = ":registry:{}:unstarted_jobs"

    def cleanup(self, connection: ConnectionType, timestamp: float | None = None) -> None:
        """Entries do not expire, their scores are not expiry times."""


class WorkerWakeupRegistry(JobNamesRegistry):
    """Not a registry of jobs: a worker blocks on this along with its queues, so adding an entry wakes it up."""

    _element_key_template: ClassVar[str] = ":workers:wakeup:{}"

    def wake_up(self, connection: ConnectionType) -> None:
        with connection.pipeline() as pipeline:
            self.add(pipeline, "wakeup", 0)
            pipeline.expire(self._key, 60)  # a worker that is not blocking has no use for it
            pipeline.execute()


class FinishedJobRegistry(JobNamesRegistry):
    _element_key_template: ClassVar[str] = ":registry:{}:finished_jobs"


class FailedJobRegistry(JobNamesRegistry):
    _element_key_template: ClassVar[str] = ":registry:{}:failed_jobs"


class CanceledJobRegistry(JobNamesRegistry):
    _element_key_template: ClassVar[str] = ":registry:{}:canceled_jobs"

    def cleanup(self, connection: ConnectionType, timestamp: float | None = None) -> None:
        """This method is only here to prevent errors because this method is automatically called by `count()`
        and `all()` methods implemented in JobIdsRegistry."""
        pass


class DeferredJobRegistry(JobNamesRegistry):
    """Jobs waiting for other jobs, scored by when they were created."""

    _element_key_template: ClassVar[str] = ":registry:{}:deferred_jobs"

    def cleanup(self, connection: ConnectionType, timestamp: float | None = None) -> None:
        """This method is only here to prevent errors because this method is automatically called by `count()`
        and `all()` methods implemented in JobIdsRegistry."""
        pass


class ScheduledJobRegistry(JobNamesRegistry):
    _element_key_template: ClassVar[str] = ":registry:{}:scheduled_jobs"

    def cleanup(self, connection: ConnectionType, timestamp: float | None = None) -> None:
        """This method is only here to prevent errors because this method is automatically called by `count()`
        and `all()` methods implemented in JobIdsRegistry."""
        pass

    def schedule(self, connection: ConnectionType, job_name: str, scheduled_datetime: datetime) -> int:
        """Adds job_name to registry, scored by its execution time (in UTC).
        If datetime has no tzinfo, it will assume localtimezone.

        :param connection: Broker connection
        :param job_name: Job name to schedule
        :param scheduled_datetime: datetime to schedule job
        """
        # Without a timezone, it is in the server's: `astimezone` applies the offset in effect on that date, which in a
        # timezone with daylight saving is not always the current one.
        if not scheduled_datetime.tzinfo:
            scheduled_datetime = scheduled_datetime.astimezone()

        timestamp = scheduled_datetime.timestamp()
        return self.add(connection=connection, job_name=job_name, score=timestamp)

    def get_jobs_to_schedule(self, connection: ConnectionType, timestamp: int, chunk_size: int = 1000) -> list[str]:
        """Gets a list of job names that should be scheduled.

        :param connection: Broker connection
        :param timestamp: timestamp/score of jobs in SortedSet.
        :param chunk_size: Max results to return.
        :returns: A list of job names
        """
        jobs_to_schedule = cast(
            list[bytes], connection.zrangebyscore(self._key, 0, max=timestamp, start=0, num=chunk_size)
        )
        return [as_str(job_name) for job_name in jobs_to_schedule]

    def get_scheduled_time(self, connection: ConnectionType, job_name: str) -> datetime | None:
        """Returns datetime (UTC) at which job is scheduled to be enqueued

        :param connection: Broker connection
        :param job_name: Job name
        :returns: The scheduled time as datetime object, or None if job is not found
        """

        score = cast(float | None, connection.zscore(self._key, job_name))
        if not score:
            return None

        return datetime.fromtimestamp(score, tz=UTC)


class ActiveJobRegistry(JobNamesRegistry):
    """Registry of currently executing jobs. Each queue maintains a ActiveJobRegistry."""

    _element_key_template: ClassVar[str] = ":registry:{}:active"

    def get_job_names_before(self, connection: ConnectionType, timestamp: float | None) -> list[tuple[str, float]]:
        """Returns job names whose score is lower than a timestamp timestamp.

        Returns names for jobs with an expiry time earlier than timestamp,
        specified as seconds since the Unix epoch.
        timestamp defaults to calltime if unspecified.
        """
        score = timestamp or current_timestamp()
        jobs_before = cast(list[tuple[bytes, float]], connection.zrangebyscore(self._key, 0, score, withscores=True))
        return [(as_str(job_name), score) for (job_name, score) in jobs_before]
