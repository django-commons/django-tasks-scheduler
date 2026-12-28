import asyncio
import contextvars
import dataclasses
import itertools
import sys
import traceback
from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime, timedelta
from typing import Any, ClassVar, cast

from scheduler.helpers.callback import Callback
from scheduler.helpers.retry import Retry
from scheduler.helpers.sequences import Step
from scheduler.helpers.utils import current_timestamp, utcnow
from scheduler.redis_models import (
    ActiveJobRegistry,
    CanceledJobRegistry,
    DeferredJobRegistry,
    DequeueInterrupted,
    FailedJobRegistry,
    FinishedJobRegistry,
    JobModel,
    JobNamesRegistry,
    JobStatus,
    QueuedJobRegistry,
    Result,
    ResultType,
    ScheduledJobRegistry,
    SchedulerLock,
    UnstartedJobRegistry,
    WorkerWakeupRegistry,
    as_str,
)
from scheduler.settings import SCHEDULER_CONFIG, QueueNotFoundError, get_queue_configuration, logger
from scheduler.types import ConnectionType, FunctionReferenceType, PipelineType, Self, WatchErrorTypes

# Seconds a queued job may be missing from the queue without having started, before it counts as lost.
LOST_JOB_GRACE_PERIOD = 60

# Jobs handled per transaction when there are many.
BATCH_SIZE = 1000


class InvalidJobOperation(Exception):
    pass


class NoSuchJobError(Exception):
    pass


class NoSuchRegistryError(Exception):
    pass


@dataclasses.dataclass(slots=True)
class _DependentsPlan:
    """What ending some jobs means for the jobs waiting for them."""

    released: list[JobModel]  # have nothing left to wait for
    canceled: list[JobModel]
    satisfied: dict[str, set[str]]  # by waiting job, the jobs it no longer waits for
    handled: dict[str, set[str]]  # by ended job, the dependents that need not be looked at again


def _watch(pipeline: PipelineType, keys: Sequence[str]) -> None:
    """Has executing the pipeline raise a `WatchError` if one of the keys is changed from now on."""
    cast(Any, pipeline).watch(*keys)  # neither library types it


# The released jobs of synchronous queues that are still to run, while one of them is running.
_released_jobs_var: contextvars.ContextVar[deque[tuple["Queue", JobModel]] | None] = contextvars.ContextVar(
    "_released_jobs_var", default=None
)

_job_stack_var: contextvars.ContextVar[tuple[JobModel, ...]] = contextvars.ContextVar("_job_stack_var", default=())


def queue_perform_job(job_model: JobModel, connection: ConnectionType) -> Any:
    """The main execution method. Invokes the job function with the job arguments.

    :returns: The job's return value
    """
    job_model.persist(connection=connection)
    current_stack = _job_stack_var.get()
    token = _job_stack_var.set((*current_stack, job_model))

    try:
        result = job_model.func(*job_model.args, **job_model.kwargs)
        if asyncio.iscoroutine(result):
            result = asyncio.run(result)
        job_model.callable_returned = True
        # Save once the job's code has run - for a coroutine that is only now - so `meta` changes it made are kept.
        job_model.save(connection=connection, save_all=True)
        job_model.call_success_callback(job_model, connection, result)
        return result
    except Exception as e:
        logger.error(f"Job {job_model.name} failed with exception: {e}", exc_info=True)
        if not Queue(connection=connection, name=job_model.queue_name).will_retry(job_model):
            job_model.call_failure_callback(job_model, connection, *sys.exc_info())
        raise
    finally:
        _job_stack_var.reset(token)


def get_current_job() -> JobModel | None:
    """Returns the job that is currently being executed, or ``None`` when called outside a job context.

    This is meant to be called from within a job's callable, e.g. to update ``job.meta`` to report progress.
    The job is persisted automatically once the callable returns, so mutating ``job.meta`` is enough::

        from scheduler.worker import get_current_job

        def my_task():
            job = get_current_job()
            job.meta["progress"] = 0.5
    """
    stack = _job_stack_var.get()
    return stack[-1] if stack else None


class Queue:
    REGISTRIES: ClassVar[dict[str, str]] = {
        "finished": "finished_job_registry",
        "failed": "failed_job_registry",
        "scheduled": "scheduled_job_registry",
        "active": "active_job_registry",
        "canceled": "canceled_job_registry",
        "queued": "queued_job_registry",
        "deferred": "deferred_job_registry",
    }
    # The fields of the queue's totals counting the jobs that ended with each status.
    OUTCOMES: ClassVar[dict[JobStatus, str]] = {
        JobStatus.FINISHED: "successful",
        JobStatus.FAILED: "failed",
        JobStatus.STOPPED: "stopped",
    }

    def __init__(self, connection: ConnectionType, name: str, is_async: bool = True) -> None:
        """Initializes a Queue object.

        :param name: The queue name
        :param connection: Broker connection
        :param is_async: Whether jobs should run "async" (using the worker).
        """
        self.connection: ConnectionType = connection
        self.name = name
        self._is_async = is_async
        self.queued_job_registry = QueuedJobRegistry(name=self.name)
        self.active_job_registry = ActiveJobRegistry(name=self.name)
        self.failed_job_registry = FailedJobRegistry(name=self.name)
        self.finished_job_registry = FinishedJobRegistry(name=self.name)
        self.scheduled_job_registry = ScheduledJobRegistry(name=self.name)
        self.canceled_job_registry = CanceledJobRegistry(name=self.name)
        self.deferred_job_registry = DeferredJobRegistry(name=self.name)
        self.unstarted_job_registry = UnstartedJobRegistry(name=self.name)
        self.totals_key = f":queue:{self.name}:totals"

    def __len__(self) -> int:
        return self.count

    @property
    def is_async(self) -> bool:
        return self._is_async

    @property
    def scheduler_pid(self) -> int | None:
        lock = SchedulerLock(self.name)
        token = as_str(lock.value(self.connection))
        if token is None:
            return None
        # The token is `<pid>:<random>`; older versions stored the bare pid.
        return int(token.split(":", 1)[0])

    def clean_registries(self, timestamp: float | None = None) -> None:
        """Remove abandoned jobs from registry and add them to FailedJobRegistry.

        Removes jobs with an expiry time earlier than current_timestamp, specified as seconds since the Unix epoch.
        Removed jobs are added to the global failed job queue.
        """
        before_score = timestamp or current_timestamp()
        self.queued_job_registry.compact(self.connection)
        started_jobs: list[tuple[str, float]] = self.active_job_registry.get_job_names_before(
            self.connection, before_score
        )

        # `job_score` is already the job's expiry: `prepare_for_execution` scores the active registry
        # entry with `started_at + timeout`, and nothing refreshes it afterwards (a job with no timeout
        # is instead scored by the monitoring worker's heartbeats). So
        # `get_job_names_before` has done the whole comparison, and re-testing `job_score + timeout`
        # here would count the timeout twice, holding a job back until `started_at + 2 * timeout`.
        for job_name, _job_score in started_jobs:
            job = JobModel.get(job_name, connection=self.connection)
            if job is None:
                self.active_job_registry.delete(connection=self.connection, job_name=job_name)
                continue

            # Only the callback is conditional. Every abandoned job is moved to the failed registry,
            # which is what this method documents and what it did while `has_failure_callback` was a
            # bound method and the guard was therefore always true. Skipping the move for a job with
            # no failure callback would drop it from the active registry in the sweep below without
            # recording it anywhere, leaving `status=STARTED` and nothing visible in the admin.
            if job.has_failure_callback:
                self.run_failure_callback(job, traceback.extract_stack())

            logger.warning(f"Queue cleanup: Moving job to {self.failed_job_registry.key} (due to AbandonedJobError)")
            exc_string = f"Moved to {self.failed_job_registry.key}, due to AbandonedJobError, at {utcnow()}"
            self.job_handle_failure(JobStatus.FAILED, job, exc_string)

        for registry in self.REGISTRIES.values():
            getattr(self, registry).cleanup(connection=self.connection, timestamp=before_score)
        self._requeue_lost_jobs()
        self._settle_vanished_jobs()

    def _settle_vanished_jobs(self) -> None:
        """Cancels the jobs waiting for a job that no longer exists - or releases them, if they allow for failures.

        Deleting a job does so already, so this is for jobs that disappeared in another way.
        """
        deferred = self.deferred_job_registry.all(self.connection)
        if not deferred:
            return
        waiting_on = self._read_sets([JobModel.waiting_on_key(name) for name in deferred])
        awaited = sorted(set().union(*waiting_on))
        found = JobModel.exists_many(awaited, self.connection)
        vanished = {name for name, exists in zip(awaited, found) if not exists}
        if not vanished:
            return
        logger.warning(f"Queue cleanup: jobs are waiting for jobs that no longer exist: {', '.join(sorted(vanished))}")
        with self.connection.pipeline() as pipeline:
            for name, awaited_names in zip(deferred, waiting_on):
                for vanished_name in awaited_names & vanished:
                    pipeline.sadd(JobModel.dependents_key(vanished_name), name)
            pipeline.execute()
        self._end_jobs(lambda _: dict.fromkeys(vanished, JobStatus.CANCELED), lambda _: None)

    def _requeue_lost_jobs(self) -> None:
        """Queues again the jobs whose worker was interrupted between taking them from the queue and starting them.

        Such a job is still marked as queued, but is in no registry. So is, for a moment, a job that a worker is about to
        start: a job only counts as lost if it was already missing `LOST_JOB_GRACE_PERIOD` seconds ago.
        """
        tracked = self.unstarted_job_registry.all_with_timestamps(self.connection)
        if not tracked:
            return
        with self.connection.pipeline() as pipeline:
            for job_name, _ in tracked:
                pipeline.hget(JobModel.key_for(job_name), "status")
                self.queued_job_registry.exists(pipeline, job_name)
                self.active_job_registry.exists(pipeline, job_name)
            replies = pipeline.execute()

        now = current_timestamp()
        settled, lost = [], []
        with self.connection.pipeline() as pipeline:
            for i, (job_name, missing_since) in enumerate(tracked):
                status, queued_rank, active_rank = replies[i * 3 : i * 3 + 3]
                if status is None or as_str(status) != JobStatus.QUEUED.value:  # gone, started or canceled
                    settled.append(job_name)
                elif queued_rank is not None or active_rank is not None:
                    continue
                elif missing_since == 0:
                    self.unstarted_job_registry.add(pipeline, job_name, now, update_existing_only=True)
                elif now - missing_since >= LOST_JOB_GRACE_PERIOD:
                    lost.append(job_name)
            self.unstarted_job_registry.delete_many(pipeline, settled)
            pipeline.execute()

        for job in JobModel.get_many(lost, connection=self.connection):
            if job is not None:
                logger.warning(
                    f"Queue cleanup: job {job.name} was taken from the queue but never started, queueing it again"
                )
                self.enqueue_job(job, at_front=job.at_front)

    def run_failure_callback(self, job: JobModel, *args: Any) -> None:
        """Runs the failure callback of a job that did not get to do so itself, unless it will be retried.

        An error in the callback is only logged. It must not stop the worker, nor keep the job from being moved out of the
        active registry: it would still be there to stop the next worker too.
        """
        if self.will_retry(job):
            return
        logger.debug(f"Running failure callbacks for {job.name}")
        try:
            job.call_failure_callback(job, self.connection, *args)
        except Exception:
            logger.exception(f"Job {job.name}: error while executing failure callback")

    def first_queued_job_name(self) -> str | None:
        return self.queued_job_registry.get_first(self.connection)

    @property
    def count(self) -> int:
        """Returns a count of all messages in the queue."""
        return sum(self.registry_counts().values())

    def registry_counts(self) -> dict[str, int]:
        """Returns the number of jobs in each registry, by registry name, cleaning them up first - in one round trip."""
        registries: list[JobNamesRegistry] = [getattr(self, attr) for attr in self.REGISTRIES.values()]
        timestamp = current_timestamp()
        with self.connection.pipeline() as pipeline:
            for registry in registries:
                registry.cleanup(pipeline, timestamp)  # some registries queue no command here
            for registry in registries:
                pipeline.zcard(registry.key)
            counts = pipeline.execute()[-len(registries) :]
        return dict(zip(self.REGISTRIES, counts))

    def get_registry(self, name: str) -> JobNamesRegistry:
        name = name.lower()
        if name in Queue.REGISTRIES:
            return getattr(self, Queue.REGISTRIES[name])  # type: ignore
        raise NoSuchRegistryError(f"Unknown registry name {name}")

    def get_all_job_names(self) -> list[str]:
        all_job_names = []
        all_job_names.extend(self.queued_job_registry.all(self.connection))
        all_job_names.extend(self.finished_job_registry.all(self.connection))
        all_job_names.extend(self.active_job_registry.all(self.connection))
        all_job_names.extend(self.failed_job_registry.all(self.connection))
        all_job_names.extend(self.scheduled_job_registry.all(self.connection))
        all_job_names.extend(self.canceled_job_registry.all(self.connection))
        all_job_names.extend(self.deferred_job_registry.all(self.connection))
        found = JobModel.exists_many(all_job_names, self.connection)
        return [job_name for job_name, exists in zip(all_job_names, found) if exists]

    def pending_job_names(self, job_names: Iterable[str]) -> set[str]:
        """Returns those of `job_names` that are scheduled, queued or running, checking them all in one round trip."""
        job_names = list(job_names)
        if not job_names:
            return set()
        registries = (self.scheduled_job_registry, self.queued_job_registry, self.active_job_registry)
        with self.connection.pipeline() as pipeline:
            for job_name in job_names:
                for registry in registries:
                    registry.exists(pipeline, job_name)
            ranks = pipeline.execute()
        # One rank per (job, registry) pair, in order: a job is pending if it has a rank in any of the registries.
        n = len(registries)
        return {
            name for i, name in enumerate(job_names) if any(rank is not None for rank in ranks[i * n : (i + 1) * n])
        }

    def get_all_jobs(self) -> list[JobModel]:
        job_names = self.get_all_job_names()
        return [job for job in JobModel.get_many(job_names, connection=self.connection) if job is not None]

    def create_and_enqueue_job(
        self,
        func: FunctionReferenceType,
        args: tuple[Any, ...] | list[Any] | None = None,
        kwargs: dict[str, Any] | None = None,
        when: datetime | None = None,
        timeout: int | None = None,
        result_ttl: int | None = None,
        job_info_ttl: int | None = None,
        description: str | None = None,
        name: str | None = None,
        at_front: bool = False,
        meta: dict[str, Any] | None = None,
        on_success: Callback | None = None,
        on_failure: Callback | None = None,
        on_stopped: Callback | None = None,
        task_type: str | None = None,
        scheduled_task_id: int | None = None,
        retry: Retry | None = None,
        depends_on: JobModel | Iterable[JobModel] | None = None,
        allow_failure: bool = False,
    ) -> JobModel:
        """Creates a job to represent the delayed function call and enqueues it.
        :param when: When to schedule the job (None to enqueue immediately)
        :param func: The reference to the function
        :param args: The `*args` to pass to the function
        :param kwargs: The `**kwargs` to pass to the function
        :param timeout: Function timeout
        :param result_ttl: Result time to live
        :param job_info_ttl: Time to live
        :param description: The job description
        :param name: The job name
        :param at_front: Whether to enqueue the job at the front
        :param meta: Metadata to attach to the job
        :param on_success: Callback for on success
        :param on_failure: Callback for on failure
        :param on_stopped: Callback for on stopped
        :param task_type: The task type
        :param scheduled_task_id: The scheduled task id
        :param retry: How often to run the job again when it fails
        :param depends_on: A job, or several, that must succeed before this one starts
        :param allow_failure: Whether to start once they are done even if they have not succeeded
        :returns: The enqueued Job
        :raises NoSuchJobError: If a job in `depends_on` does not exist
        :raises InvalidJobOperation: If a job in `depends_on` was canceled, unless `allow_failure` is set
        """
        dependencies = self._dependency_names(depends_on)
        if dependencies and when is not None:
            raise ValueError("A job cannot have both `depends_on` and `when`")
        status = JobStatus.QUEUED if when is None else JobStatus.SCHEDULED
        job_model = JobModel.create(
            connection=self.connection,
            func=func,
            args=args,
            kwargs=kwargs,
            result_ttl=result_ttl,
            job_info_ttl=job_info_ttl,
            description=description,
            name=name,
            meta=meta,
            status=status,
            timeout=timeout,
            on_success=on_success,
            on_failure=on_failure,
            on_stopped=on_stopped,
            queue_name=self.name,
            task_type=task_type,
            scheduled_task_id=scheduled_task_id,
            at_front=at_front,  # read by the scheduler when a scheduled job comes due
            retry=retry,
            depends_on=dependencies or None,
            allow_failure=allow_failure,
            save=False,
        )
        if dependencies:
            job_model = self._enqueue_after(job_model, dependencies)
        elif when is None:
            job_model = self.enqueue_job(job_model, at_front=at_front)
        elif isinstance(when, datetime):
            job_model.save(connection=self.connection)
            self.scheduled_job_registry.schedule(self.connection, job_model.name, when)
        else:
            raise TypeError(f"Invalid type for when=`{when}`")
        return job_model

    def _dependency_names(self, depends_on: JobModel | Iterable[JobModel] | None) -> list[str]:
        if depends_on is None:
            return []
        jobs = list(depends_on) if isinstance(depends_on, Iterable) else [depends_on]
        if not all(isinstance(job, JobModel) for job in jobs):
            raise TypeError(f"`depends_on` must be a job or a list of jobs, but received {depends_on!r}")
        for queue_name in {job.queue_name for job in jobs} - {self.name}:
            if not self._shares_broker_with(queue_name):
                raise ValueError(f"A job on queue {self.name} cannot wait for one on {queue_name}, on another broker")
        return list(dict.fromkeys(job.name for job in jobs))

    def _shares_broker_with(self, queue_name: str) -> bool:
        try:
            return get_queue_configuration(self.name).same_connection_params(get_queue_configuration(queue_name))
        except QueueNotFoundError:  # not from the settings, so there is nothing to compare
            return True

    def _enqueue_after(self, job: JobModel, dependencies: list[str]) -> JobModel:
        """Saves a new job that starts after others, or enqueues it if they are done already."""
        self._prepare_new_job(job)
        while True:
            with self.connection.pipeline() as pipeline:
                # Whatever ends or deletes a job changes its record, so it cannot do so unnoticed from here on.
                _watch(pipeline, [JobModel.key_for(name) for name in dependencies])
                waiting_on = self._unfinished_dependencies(job, dependencies)
                pipeline.multi()
                if waiting_on:
                    self._defer_in(pipeline, job, waiting_on)
                else:
                    self._release_in(pipeline, job)
                try:
                    pipeline.execute()
                except WatchErrorTypes:
                    job._save_all = True  # nothing was saved
                    continue
            break
        if not waiting_on and not self._is_async:
            self._run_released([(self, job)])
        return job

    def _unfinished_dependencies(self, job: JobModel, dependencies: list[str]) -> list[str]:
        """Returns those of `dependencies` that the new job has to wait for."""
        with self.connection.pipeline() as pipeline:
            for name in dependencies:
                pipeline.hmget(JobModel.key_for(name), ["status", "queue_name"])
            found = [[as_str(value) for value in values] for values in pipeline.execute()]
            for name, (_, queue_name) in zip(dependencies, found):
                queue = Queue(self.connection, queue_name or self.name)
                for registry in (
                    queue.queued_job_registry,
                    queue.unstarted_job_registry,
                    queue.active_job_registry,
                    queue.scheduled_job_registry,
                    queue.deferred_job_registry,
                ):
                    registry.exists(pipeline, name)
            ranks = pipeline.execute()

        waiting_on = []
        for i, (name, (status, _)) in enumerate(zip(dependencies, found)):
            if status is None:
                raise NoSuchJobError(f"No such job: {name}")
            if status == JobStatus.FINISHED.value:
                continue
            if status == JobStatus.CANCELED.value:
                if not job.allow_failure:
                    raise InvalidJobOperation(f"Cannot run a job after {name}, which was canceled")
            elif status in (JobStatus.FAILED.value, JobStatus.STOPPED.value):
                if not job.allow_failure:
                    waiting_on.append(name)
            elif all(rank is None for rank in ranks[i * 5 : i * 5 + 5]):  # deleted, its data is only kept for a while
                raise NoSuchJobError(f"No such job: {name}, it was deleted")
            else:
                waiting_on.append(name)
        return waiting_on

    def _defer_in(self, pipeline: PipelineType, job: JobModel, waiting_on: Sequence[str]) -> None:
        """Queues the commands saving a new job that waits for others on `pipeline`."""
        job.status = JobStatus.DEFERRED
        job._save_in(pipeline)
        self.deferred_job_registry.add(pipeline, job.name, current_timestamp())
        pipeline.sadd(JobModel.waiting_on_key(job.name), *waiting_on)
        for name in waiting_on:
            pipeline.sadd(JobModel.dependents_key(name), job.name)

    def _release_in(self, pipeline: PipelineType, job: JobModel) -> None:
        """Queues the commands enqueueing a job that is new, or was waiting for others, on `pipeline`.

        On a synchronous queue, the caller has to run it afterwards.
        """
        job.status = JobStatus.QUEUED
        job.enqueued_at = utcnow()
        job._save_in(pipeline)
        self.deferred_job_registry.delete(pipeline, job.name)
        pipeline.delete(JobModel.waiting_on_key(job.name))
        if self._is_async:
            self._add_to_queue(job.name, pipeline, job.at_front)

    def _prepare_new_job(self, job: JobModel) -> None:
        """Called before saving a new job that does not go through `enqueue_job`. The Sentry integration extends it."""

    def _create_jobs(self, steps: Iterable[Step], options: dict[str, Any]) -> list[JobModel]:
        """Returns a job for each step, without saving them."""
        for option in ("name", "when", "depends_on"):
            if option in options:
                raise TypeError(f"`{option}` cannot be set for several jobs at once")
        jobs = []
        for step in steps:
            if not isinstance(step, Step):
                raise TypeError(f"Expected a call created with `step`, but received {step!r}")
            job = JobModel.create(
                connection=self.connection,
                queue_name=self.name,
                func=cast(Any, step.func),
                args=step.args,
                kwargs=step.kwargs,
                save=False,
                **options,
            )
            self._prepare_new_job(job)
            jobs.append(job)
        return jobs

    def enqueue_chain(self, steps: Iterable[Step], **options: Any) -> list[JobModel]:
        """Enqueues a job for each step, each starting once the one before has succeeded.

        :param options: Options for every job, as for `create_and_enqueue_job`, except `name`, `when` and `depends_on`
        :returns: The jobs, in order
        """
        jobs = self._create_jobs(steps, options)
        if not jobs:
            raise ValueError("A chain needs at least one step")
        # All in one transaction, so the first job cannot finish before the others wait for it.
        with self.connection.pipeline() as pipeline:
            for previous, job in itertools.pairwise(jobs):
                job.depends_on = [previous.name]
                self._defer_in(pipeline, job, job.depends_on)
            self._release_in(pipeline, jobs[0])
            pipeline.execute()
        if self._is_async:
            return jobs
        self._run_released([(self, jobs[0])])
        # Other instances of the jobs were run.
        return [saved or job for saved, job in zip(JobModel.get_many([j.name for j in jobs], self.connection), jobs)]

    def _read_sets(self, keys: Sequence[str]) -> list[set[str]]:
        """Returns the members of each of the sets, reading them in one round trip."""
        with self.connection.pipeline() as pipeline:
            for key in keys:
                pipeline.smembers(key)
            return [{as_str(member) for member in members} for members in pipeline.execute()]

    def related_job_names(self, job_name: str) -> tuple[list[str], list[str]]:
        """Returns the names of the jobs that a job still waits for, and of those waiting for it."""
        keys = [JobModel.waiting_on_key(job_name), JobModel.dependents_key(job_name)]
        waiting_on, dependents = map(sorted, self._read_sets(keys))
        # The dependents may include jobs that stopped waiting.
        still_waiting = self._read_sets([JobModel.waiting_on_key(name) for name in dependents])
        return waiting_on, [name for name, awaited in zip(dependents, still_waiting) if job_name in awaited]

    def _end_jobs(
        self,
        decide: Callable[[PipelineType], dict[str, JobStatus]],
        write: Callable[[PipelineType], None],
    ) -> None:
        """Records that jobs have ended and releases or cancels the jobs waiting for them, in one transaction.

        Nothing can come between the two that way, such as the worker dying. If another process changes what the
        transaction is based on, such as by ending another job that the same job waits for, it starts over.

        :param decide: Returns how each job ended, `JobStatus.CANCELED` if it will not run. It may watch keys on the
            pipeline it is given.
        :param write: Queues the commands recording it on the pipeline it is given. Like `decide`, it may be called
            several times.
        """
        while True:
            with self.connection.pipeline() as pipeline:
                plan = self._plan_dependents(pipeline, decide(pipeline))
                pipeline.multi()
                write(pipeline)
                self._apply_plan(pipeline, plan)
                try:
                    pipeline.execute()
                except WatchErrorTypes:
                    continue
            break
        to_run = [(self._queue_of(job), job) for job in plan.released]
        self._run_released([(queue, job) for queue, job in to_run if not queue.is_async])

    def _plan_dependents(self, pipeline: PipelineType, ended: dict[str, JobStatus]) -> _DependentsPlan:
        """Works out what happens to the jobs waiting for the `ended` ones, watching everything that it depends on."""
        outcomes = dict(ended)
        jobs: dict[str, JobModel | None] = {}
        waiting_on: dict[str, set[str]] = {}
        canceled: list[JobModel] = []
        satisfied: dict[str, set[str]] = defaultdict(set)
        handled: dict[str, set[str]] = defaultdict(set)
        level = list(ended)
        while level:  # canceling a job cancels those waiting for it in turn
            _watch(pipeline, [JobModel.dependents_key(name) for name in level])
            dependents = self._read_sets([JobModel.dependents_key(name) for name in level])
            unread = sorted(set().union(*dependents) - jobs.keys())
            if unread:
                _watch(pipeline, [JobModel.waiting_on_key(name) for name in unread])
                waiting_on.update(zip(unread, self._read_sets([JobModel.waiting_on_key(name) for name in unread])))
                jobs.update(zip(unread, JobModel.get_many(unread, self.connection)))
            next_level = []
            for name, dependent_names in zip(level, dependents):
                for dependent_name in sorted(dependent_names):
                    job = jobs[dependent_name]
                    if job is None or dependent_name in outcomes or name not in waiting_on[dependent_name]:
                        pass  # it no longer waits
                    elif outcomes[name] == JobStatus.FINISHED or job.allow_failure:
                        satisfied[dependent_name].add(name)
                    elif outcomes[name] == JobStatus.CANCELED:
                        outcomes[dependent_name] = JobStatus.CANCELED
                        canceled.append(job)
                        next_level.append(dependent_name)
                    else:
                        continue  # it waits for the job to be requeued and succeed
                    handled[name].add(dependent_name)
            level = next_level
        satisfied = {name: names for name, names in satisfied.items() if name not in outcomes}
        released = [job for name in satisfied if satisfied[name] == waiting_on[name] and (job := jobs[name])]
        return _DependentsPlan(released=released, canceled=canceled, satisfied=satisfied, handled=handled)

    def _apply_plan(self, pipeline: PipelineType, plan: _DependentsPlan) -> None:
        for name, dependent_names in plan.handled.items():
            pipeline.srem(JobModel.dependents_key(name), *dependent_names)
        for name, awaited_names in plan.satisfied.items():
            pipeline.srem(JobModel.waiting_on_key(name), *awaited_names)
        for job in plan.canceled:
            queue = self._queue_of(job)
            job.status = JobStatus.CANCELED
            job._save_in(pipeline)
            queue._remove_from_registries(job.name, pipeline)
            queue.canceled_job_registry.add(pipeline, job.name, 0)
        for job in plan.released:
            self._queue_of(job)._release_in(pipeline, job)

    def _queue_of(self, job: JobModel) -> "Queue":
        """Returns the job's queue, which is on the same broker."""
        if job.queue_name == self.name:
            return self
        try:
            is_async = get_queue_configuration(job.queue_name).ASYNC
        except QueueNotFoundError:
            is_async = True
        return Queue(self.connection, job.queue_name, is_async=is_async)

    @staticmethod
    def _run_released(released: list[tuple["Queue", JobModel]]) -> None:
        """Runs released jobs of synchronous queues. Each may release others, which run after it, not within it, as a long
        chain would exceed the recursion limit."""
        to_run = _released_jobs_var.get()
        if to_run is not None:
            to_run.extend(released)
            return
        to_run = deque(released)
        token = _released_jobs_var.set(to_run)
        try:
            while to_run:
                queue, job = to_run.popleft()
                queue.run_sync(job)
                job.expire(ttl=job.job_info_ttl, connection=queue.connection)
        finally:
            _released_jobs_var.reset(token)

    def job_handle_success(self, job: JobModel, result: Any, job_info_ttl: int, result_ttl: int) -> None:
        """Saves and cleanup job after successful execution"""
        self._save_outcome(
            job, JobStatus.FINISHED, self.finished_job_registry, job_info_ttl, result_ttl, return_value=result
        )

    def job_handle_failure(self, status: JobStatus, job: JobModel, exc_string: str, in_place: bool = False) -> None:
        """Saves the outcome of a job that failed or was stopped, or has it run again if it has retries left.

        :param in_place: Whether the caller runs the retry itself, right away, so it must not be queued.
        """
        # Does not set job status since the job might be stopped
        if status == JobStatus.FAILED and self.will_retry(job):
            self._save_retry(job, exc_string, in_place)
            return
        ttl = SCHEDULER_CONFIG.DEFAULT_FAILURE_TTL
        self._save_outcome(job, status, self.failed_job_registry, ttl, ttl, exc_string=exc_string)

    def will_retry(self, job: JobModel) -> bool:
        """Returns whether the job runs again if it has failed.

        Not if its callable has returned, as the work is done, nor if the job was canceled, stopped or deleted meanwhile.
        """
        if job.attempt >= job.max_retries or job.callable_returned:
            return False
        with self.connection.pipeline() as pipeline:
            pipeline.hget(JobModel.key_for(job.name), "callable_returned")
            # Canceling and deleting remove the job from both. It is only in the second if its process died before starting.
            self.active_job_registry.exists(pipeline, job.name)
            self.unstarted_job_registry.exists(pipeline, job.name)
            callable_returned, active_rank, unstarted_rank = pipeline.execute()
        if callable_returned is not None and int(callable_returned):
            return False
        return active_rank is not None or unstarted_rank is not None

    def _save_retry(self, job: JobModel, exc_string: str, in_place: bool) -> None:
        """Saves a failed attempt's result and has the job run again, in one transaction.

        If the job was in no registry for a moment, the scheduler would find its task without a pending job and schedule
        another one, starting a second chain.
        """
        intervals = job.retry_intervals or [0]
        delay = 0 if in_place else intervals[min(job.attempt, len(intervals) - 1)]
        ttl = SCHEDULER_CONFIG.DEFAULT_FAILURE_TTL
        now = utcnow()
        with self.connection.pipeline() as pipeline:
            Result.create(
                self.connection,
                job.name,
                job.worker_name,
                ResultType.FAILED,
                ttl,
                exc_string=exc_string,
                pipeline=pipeline,
            )
            job.status = JobStatus.FAILED
            job.ended_at = now
            self._add_to_totals(job, pipeline)

            job.attempt += 1
            job.started_at = None
            job.ended_at = None
            job.worker_name = None
            self.active_job_registry.delete(pipeline, job.name)
            if delay > 0:
                job.status = JobStatus.SCHEDULED
                self.unstarted_job_registry.delete(pipeline, job.name)
                self.scheduled_job_registry.schedule(pipeline, job.name, now + timedelta(seconds=delay))
            else:
                job.status = JobStatus.QUEUED
                job.enqueued_at = now
                if not in_place:
                    self._add_to_queue(job.name, pipeline, job.at_front)
            job._save_in(pipeline)
            pipeline.execute()
        logger.info(f"Job {job.name} failed, retry {job.attempt} of {job.max_retries} in {delay} seconds")

    def _save_outcome(
        self,
        job: JobModel,
        status: JobStatus,
        new_registry: JobNamesRegistry,
        job_info_ttl: int,
        result_ttl: int,
        return_value: Any = None,
        exc_string: str | None = None,
    ) -> None:
        """Saves the job's status, registry and result, and releases the jobs waiting for it, in one transaction.

        So no one sees a done job without a result, and no job is left waiting for a done one.
        """
        result_type = ResultType.SUCCESSFUL if status == JobStatus.FINISHED else ResultType.FAILED
        dirty_fields, save_all = set(job._dirty_fields), job._save_all

        def write(pipeline: PipelineType) -> None:
            job._dirty_fields, job._save_all = set(dirty_fields), save_all  # a discarded attempt has cleared them
            job.after_execution(
                job_info_ttl,
                status,
                pipeline=pipeline,
                prev_registry=self.active_job_registry,
                new_registry=new_registry,
            )
            Result.create(
                self.connection,
                job.name,
                job.worker_name,
                result_type,
                result_ttl,
                return_value=return_value,
                exc_string=exc_string,
                pipeline=pipeline,
            )
            self.unstarted_job_registry.delete(pipeline, job.name)
            self._add_to_totals(job, pipeline)

        self._end_jobs(lambda _: {job.name: status}, write)

    def _add_to_totals(self, job: JobModel, pipeline: PipelineType) -> None:
        """Counts a job that ended in the queue's totals, which never expire, unlike the jobs and the workers."""
        pipeline.hincrby(self.totals_key, self.OUTCOMES[job.status], 1)
        if job.started_at is None or job.ended_at is None:
            return
        # Never negative: the times may come from different machines.
        run_seconds = max(0.0, (job.ended_at - job.started_at).total_seconds())
        if job.timeout > 0:  # an abandoned job is only noticed some time after it ended
            run_seconds = min(run_seconds, job.timeout)
        pipeline.hincrbyfloat(self.totals_key, "run_seconds", run_seconds)
        if job.enqueued_at is not None:
            wait_seconds = max(0.0, (job.started_at - job.enqueued_at).total_seconds())
            pipeline.hincrbyfloat(self.totals_key, "wait_seconds", wait_seconds)

    def run_sync(self, job: JobModel) -> JobModel:
        """Run a job synchronously, meaning on the same process the method was called. Retries follow without delay."""
        while True:
            job.prepare_for_execution("sync", self.active_job_registry, self.connection)
            try:
                # What the job itself enqueues runs right away, not after the released jobs.
                token = _released_jobs_var.set(None)
                try:
                    result = queue_perform_job(job, self.connection)
                finally:
                    _released_jobs_var.reset(token)
                self.job_handle_success(job, result=result, job_info_ttl=job.job_info_ttl, result_ttl=job.success_ttl)
            except Exception as e:
                logger.warning(f"Job {job.name} failed with exception: {e}")
                exc_string = "".join(traceback.format_exception(*sys.exc_info()))
                self.job_handle_failure(JobStatus.FAILED, job, exc_string, in_place=True)
            if job.status != JobStatus.QUEUED:
                return job

    @classmethod
    def dequeue_any(
        cls,
        queues: list[Self],
        timeout: int | None,
        connection: ConnectionType,
        wakeup_registry: WorkerWakeupRegistry | None = None,
    ) -> tuple[JobModel | None, Self | None]:
        """Class method returning a Job instance at the front of the given set of Queues, where the order of the queues
        is important.

        When all the Queues are empty, depending on the `timeout` argument, either blocks execution of this function
        for the duration of the timeout or until new messages arrive on any of the queues, or returns None.

        :param queues: List of Queue objects
        :param timeout: Timeout for the pop operation
        :param connection: Broker Connection
        :param wakeup_registry: Registry whose entries interrupt the wait, ahead of any job
        :raises DequeueInterrupted: If an entry was added to `wakeup_registry`
        :returns: Tuple of Job, Queue
        """

        registries: list[JobNamesRegistry] = [q.queued_job_registry for q in queues]
        if wakeup_registry is not None:
            registries.insert(0, wakeup_registry)
        while True:
            # No compacting first: that checked every queued job on every dequeue. A popped job whose data has expired
            # is skipped below instead, and maintenance compacts the queues periodically.
            registry_key, job_name = JobNamesRegistry.pop(connection, registries, timeout)
            if job_name is None:
                return None, None
            if wakeup_registry is not None and registry_key == wakeup_registry.key:
                raise DequeueInterrupted

            queue = next(filter(lambda q: q.queued_job_registry.key == registry_key, queues), None)
            if queue is None:
                logger.warning(f"Could not find queue for registry key {registry_key} in queues")
                return None, None

            job = JobModel.get(job_name, connection=connection)
            if job is None:
                continue
            return job, queue
        return None, None

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.name!r})"

    def __str__(self) -> str:
        return f"<{self.__class__.__name__} {self.name}>"

    def _remove_from_registries(self, job_name: str, connection: ConnectionType) -> None:
        """Removes the job from all registries besides failed_job_registry"""
        self.finished_job_registry.delete(connection=connection, job_name=job_name)
        self.scheduled_job_registry.delete(connection=connection, job_name=job_name)
        self.active_job_registry.delete(connection=connection, job_name=job_name)
        self.canceled_job_registry.delete(connection=connection, job_name=job_name)
        self.queued_job_registry.delete(connection=connection, job_name=job_name)
        # A deleted job's data is kept for a while, still marked as queued: it must not be taken for a lost job.
        self.unstarted_job_registry.delete(connection=connection, job_name=job_name)
        self.deferred_job_registry.delete(connection=connection, job_name=job_name)
        connection.delete(JobModel.waiting_on_key(job_name))

    def cancel_job(self, job_name: str) -> None:
        """Cancels the given job, which will prevent the job from ever running (or inspected).

        This method merely exists as a high-level API call to cancel jobs without worrying about the internals required
        to implement job cancellation.

        :param job_name: The job name to cancel.
        :raises NoSuchJobError: If the job does not exist.
        :raises InvalidJobOperation: If the job has already been canceled.
        """
        job: JobModel

        def decide(pipeline: PipelineType) -> dict[str, JobStatus]:
            nonlocal job
            _watch(pipeline, [JobModel.key_for(job_name)])
            found = JobModel.get(job_name, connection=self.connection)
            if found is None:
                raise NoSuchJobError(f"No such job: {job_name}")
            if found.status == JobStatus.CANCELED:
                raise InvalidJobOperation(f"Cannot cancel already canceled job: {found.name}")
            job = found
            has_not_run = job.status in (JobStatus.QUEUED, JobStatus.SCHEDULED, JobStatus.DEFERRED)
            return {job_name: JobStatus.CANCELED if has_not_run else JobStatus.STOPPED}

        def write(pipeline: PipelineType) -> None:
            canceled = job.status in (JobStatus.QUEUED, JobStatus.DEFERRED)
            job.set_field("status", JobStatus.CANCELED if canceled else JobStatus.STOPPED, connection=pipeline)
            self._remove_from_registries(job_name, connection=pipeline)
            if canceled:
                self.canceled_job_registry.add(pipeline, job_name, 0)
            else:
                expires_at = current_timestamp() + SCHEDULER_CONFIG.DEFAULT_FAILURE_TTL
                self.finished_job_registry.add(pipeline, job_name, expires_at)

        self._end_jobs(decide, write)

    def delete_jobs(self, job_names: Sequence[str], expire_job_model: bool = True) -> None:
        """Deletes the given jobs from the queue and all its registries in one transaction.

        :param expire_job_model: Whether the jobs are gone for good, which cancels the jobs waiting for them. False if the
            caller enqueues them again.
        """
        if not job_names:
            return
        job_models = JobModel.get_many(job_names, connection=self.connection) if expire_job_model else []

        def write(pipeline: PipelineType) -> None:
            for job_name in job_names:
                self._remove_from_registries(job_name, connection=pipeline)
                self.failed_job_registry.delete(connection=pipeline, job_name=job_name)
            for job_model in job_models:
                if job_model is None:
                    continue
                if job_model.job_info_ttl < 0:  # nothing to expire, but `_enqueue_after` relies on the record changing
                    job_model.set_field("job_info_ttl", job_model.job_info_ttl, connection=pipeline)
                job_model.expire(ttl=job_model.job_info_ttl, connection=pipeline)

        if expire_job_model:
            self._end_jobs(lambda _: dict.fromkeys(job_names, JobStatus.CANCELED), write)
            return
        with self.connection.pipeline() as pipeline:
            write(pipeline)
            pipeline.execute()

    def purge_jobs(self, job_names: Sequence[str]) -> None:
        """Deletes the given jobs along with their data, which `delete_jobs` keeps for a while."""
        for start in range(0, len(job_names), BATCH_SIZE):
            self._purge_batch(job_names[start : start + BATCH_SIZE])

    def _purge_batch(self, job_names: Sequence[str]) -> None:
        jobs = JobModel.get_many(job_names, connection=self.connection)

        def write(pipeline: PipelineType) -> None:
            for job_name, job in zip(job_names, jobs):
                self._remove_from_registries(job_name, connection=pipeline)
                self.failed_job_registry.delete(connection=pipeline, job_name=job_name)
                if job is not None:
                    job._delete_in(pipeline)
                else:  # there may be a record that cannot be read
                    pipeline.delete(JobModel.key_for(job_name))

        self._end_jobs(lambda _: dict.fromkeys(job_names, JobStatus.CANCELED), write)

    def delete_job(self, job_name: str, expire_job_model: bool = True) -> None:
        """Deletes the given job from the queue and all its registries"""
        self.delete_jobs([job_name], expire_job_model=expire_job_model)

    def enqueue_job(
        self, job_model: JobModel, pipeline: PipelineType | None = None, at_front: bool = False
    ) -> JobModel:
        """Enqueues a job for delayed execution, without waiting for the jobs it depends on.

        If Queue is instantiated with is_async=False, the job is executed immediately.
        :param job_model: The job redis model
        :param pipeline: The Broker Pipeline
        :param at_front: Should the job be enqueued at the front

        :returns: The enqueued JobModel
        """

        pipe: PipelineType = pipeline if pipeline is not None else self.connection.pipeline()
        job_model.started_at = None
        job_model.ended_at = None
        job_model.callable_returned = False
        job_model.status = JobStatus.QUEUED
        job_model.enqueued_at = utcnow()
        job_model.save(connection=pipe)
        self.failed_job_registry.delete(connection=pipe, job_name=job_model.name)
        self.deferred_job_registry.delete(connection=pipe, job_name=job_model.name)
        pipe.delete(JobModel.waiting_on_key(job_model.name))

        if self._is_async:
            self.scheduled_job_registry.delete(connection=pipe, job_name=job_model.name)
            self._add_to_queue(job_model.name, pipe, at_front)
            pipe.execute()
            logger.debug(f"Pushed job {job_model.name} into {self.name} queued-jobs registry")
        else:  # sync mode
            pipe.execute()
            job_model = self.run_sync(job_model)
            job_model.expire(ttl=job_model.job_info_ttl, connection=pipe)
            pipe.execute()

        return job_model

    def _add_to_queue(self, job_name: str, pipeline: PipelineType, at_front: bool) -> None:
        score = current_timestamp()
        if at_front:
            first = cast(
                list[tuple[bytes, float]],
                self.connection.zrange(self.queued_job_registry.key, 0, 0, withscores=True),
            )
            if first:
                score = int(first[0][1]) - 1
        self.queued_job_registry.add(connection=pipeline, score=score, job_name=job_name)
        self.unstarted_job_registry.add(connection=pipeline, score=0, job_name=job_name)
