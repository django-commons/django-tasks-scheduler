import base64
import dataclasses
import inspect
import math
import pickle
import secrets
from collections.abc import Callable
from datetime import datetime
from enum import Enum
from typing import Any, ClassVar, cast, overload

from scheduler.helpers import utils
from scheduler.helpers.callback import Callback
from scheduler.helpers.retry import Retry
from scheduler.redis_models.base import HashModel, as_str
from scheduler.settings import SCHEDULER_CONFIG, logger
from scheduler.types import ConnectionType, FunctionReferenceType, PipelineType, Self

from ..helpers.utils import current_timestamp
from .registry.base_registry import JobNamesRegistry

MAX_JOB_NAME_LENGTH = 128  # what `Task.job_name` holds


class TimeoutFormatError(Exception):
    pass


class JobStatus(str, Enum):
    """The Status of Job within its lifecycle at any given time.

    (scheduled | deferred) -> queued -> (canceled | started -> (finished | failed | stopped))

    A failed job with retries left goes back to scheduled or queued instead.
    """

    DEFERRED = "deferred"  # Job is waiting for other jobs
    SCHEDULED = "scheduled"  # Job is scheduled to be queued at a later time
    QUEUED = "queued"  # Job is waiting to be processed
    CANCELED = "canceled"  # Job was canceled before being processed
    STARTED = "started"  # Job is currently being processed
    FINISHED = "finished"  # Job has been processed successfully
    FAILED = "failed"  # Job has been processed but failed
    STOPPED = "stopped"  # Job was stopped while being processed


@dataclasses.dataclass(slots=True, kw_only=True)
class JobModel(HashModel):
    _list_key: ClassVar[str] = ":jobs:ALL:"
    _children_key_template: ClassVar[str] = ":{}:jobs:"
    _element_key_template: ClassVar[str] = ":jobs:{}"
    _task_key_template: ClassVar[str] = ":task:{}:jobs:"
    _non_serializable_fields: ClassVar[set[str]] = {"args", "kwargs"}

    args: list[Any] | tuple[Any, ...]
    kwargs: dict[str, str]

    queue_name: str
    description: str
    func_name: str

    timeout: int = SCHEDULER_CONFIG.DEFAULT_JOB_TIMEOUT
    success_ttl: int = SCHEDULER_CONFIG.DEFAULT_SUCCESS_TTL
    job_info_ttl: int = SCHEDULER_CONFIG.DEFAULT_JOB_TTL
    at_front: bool = False
    last_heartbeat: datetime | None = None
    worker_name: str | None = None
    started_at: datetime | None = None
    enqueued_at: datetime | None = None
    ended_at: datetime | None = None
    success_callback_name: str | None = None
    success_callback_timeout: int | None = SCHEDULER_CONFIG.CALLBACK_TIMEOUT
    failure_callback_name: str | None = None
    failure_callback_timeout: int | None = SCHEDULER_CONFIG.CALLBACK_TIMEOUT
    stopped_callback_name: str | None = None
    stopped_callback_timeout: int | None = SCHEDULER_CONFIG.CALLBACK_TIMEOUT
    task_type: str | None = None
    scheduled_task_id: int | None = None
    max_retries: int = 0
    retry_intervals: list[int] | None = None  # seconds before each retry, the last one repeats
    attempt: int = 0  # retries used so far
    callable_returned: bool = False  # the job's work is done, so it must not be retried whatever fails afterwards
    depends_on: list[str] | None = None  # names of the jobs it was created to start after
    allow_failure: bool = False  # whether it starts once they are done even if they have not succeeded
    group: str | None = None  # name of the `JobGroup` it belongs to
    status: JobStatus
    created_at: datetime
    meta: dict[str, str]

    @staticmethod
    def dependents_key(name: str) -> str:
        """Key of the set of jobs to look at when the job ends: those waiting for it. Some may have stopped waiting."""
        return f":jobs:{name}:dependents"

    @staticmethod
    def waiting_on_key(name: str) -> str:
        """Key of the set of jobs that the job still waits for. It exists as long as the job is deferred, and no longer."""
        return f":jobs:{name}:waiting_on"

    def __hash__(self) -> int:
        return hash(self.name)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, self.__class__) and self.name == other.name

    def __str__(self) -> str:
        return f"{self.name}: {self.description}"

    def get_status(self, connection: ConnectionType) -> JobStatus:
        status: JobStatus = self.get_field("status", connection=connection)
        return status

    @property
    def is_queued(self) -> bool:
        return self.status == JobStatus.QUEUED

    @property
    def is_deferred(self) -> bool:
        return self.status == JobStatus.DEFERRED

    @property
    def is_canceled(self) -> bool:
        return self.status == JobStatus.CANCELED

    @property
    def is_started(self) -> bool:
        return self.status == JobStatus.STARTED

    @property
    def is_failed(self) -> bool:
        return self.status == JobStatus.FAILED

    @property
    def func(self) -> Callable[..., Any]:
        return utils.callable_func(self.func_name)

    @property
    def is_scheduled_task(self) -> bool:
        return self.scheduled_task_id is not None

    @property
    def has_failure_callback(self) -> bool:
        return self.failure_callback_name is not None

    def expire(self, ttl: int, connection: ConnectionType) -> None:
        """Expire the Job Model if ttl >= 0"""
        if ttl == 0:
            self.delete(connection=connection)
        elif ttl > 0:
            connection.expire(self._key, ttl)

    def persist(self, connection: ConnectionType) -> None:
        with connection.pipeline() as pipeline:
            pipeline.persist(self._key)
            pipeline.execute()

    def _index_keys(self) -> list[str]:
        keys = HashModel._index_keys(self)
        if self.scheduled_task_id is not None:
            keys.append(self._task_key_template.format(self.scheduled_task_id))
        return keys

    @classmethod
    def get_jobs_for_task(cls, task_id: int | str, connection: ConnectionType) -> list[Self]:
        """Returns the task's jobs that still exist, dropping the names of expired ones from the task's index."""
        key = cls._task_key_template.format(task_id)
        job_names = cls._task_job_names(key, connection)
        jobs = cls.get_many(job_names, connection=connection)
        expired_names = [name for name, job in zip(job_names, jobs) if job is None]
        if expired_names:
            connection.srem(key, *expired_names)
        return [job for job in jobs if job is not None]

    @classmethod
    def prune_task_index(cls, task_id: int | str, connection: ConnectionType) -> None:
        """Drops the names of expired jobs from the task's index.

        A job's hash expires on its own, but its name stays in the index until removed, so without pruning the index of
        a recurring task would grow by one name per run.
        """
        key = cls._task_key_template.format(task_id)
        job_names = cls._task_job_names(key, connection)
        found = cls.exists_many(job_names, connection)
        expired_names = [name for name, exists in zip(job_names, found) if not exists]
        if expired_names:
            connection.srem(key, *expired_names)

    @staticmethod
    def _task_job_names(key: str, connection: ConnectionType) -> list[str]:
        return [name for name in map(as_str, cast(set[bytes], connection.smembers(key))) if name is not None]

    def prepare_for_execution(
        self,
        worker_name: str,
        registry: JobNamesRegistry,
        connection: ConnectionType,
        heartbeat_ttl: int | None = None,
    ) -> None:
        """Prepares the job for execution, setting the worker name, heartbeat information, status, and other metadata
        before execution begins.
        :param worker_name: The name of the worker
        :param registry: The registry to add the job to
        :param connection: The connection to the broker
        :param heartbeat_ttl: For a job without a timeout, the seconds until it counts as abandoned unless its registry
            entry is extended. None if nothing will extend it, in which case it never counts as abandoned.
            For a job that may be retried, the seconds after its timeout in which it is certain to be stopped.
        """
        self.worker_name = worker_name
        self.last_heartbeat = utils.utcnow()
        self.started_at = self.last_heartbeat
        self.status = JobStatus.STARTED
        # The score is when the job counts as abandoned.
        if self.timeout != -1:
            score = self.last_heartbeat.timestamp() + self.timeout
            if self.max_retries > 0:
                # A hung job is only killed some time after its timeout. Retrying it before would run it twice at once.
                score += (heartbeat_ttl or 60) + 30
        elif heartbeat_ttl is not None:
            score = self.last_heartbeat.timestamp() + heartbeat_ttl
        else:
            score = math.inf
        registry.add(connection, self.name, score)
        self.save(connection=connection)

    def after_execution(
        self,
        job_info_ttl: int,
        status: JobStatus,
        pipeline: PipelineType,
        prev_registry: JobNamesRegistry | None = None,
        new_registry: JobNamesRegistry | None = None,
    ) -> None:
        """After the job is executed, update the status, heartbeat, and other metadata.

        The updates are only queued on `pipeline`, for the caller to execute along with saving the job's result.
        """
        self.status = status
        self.ended_at = utils.utcnow()
        self.last_heartbeat = self.ended_at
        if prev_registry is not None:
            prev_registry.delete(pipeline, self.name)
        if new_registry is not None and job_info_ttl != 0:
            new_registry.add(pipeline, self.name, current_timestamp() + job_info_ttl)
        self._save_in(pipeline)

    def call_failure_callback(self, *args: Any, **kwargs: Any) -> Any | None:
        if self.failure_callback_name is None:
            return None
        logger.debug(f"Running failure callback for {self.name}")
        callback = Callback(self.failure_callback_name, self.failure_callback_timeout)
        return callback(*args, **kwargs)

    def call_success_callback(self, *args: Any, **kwargs: Any) -> Any | None:
        if self.success_callback_name is None:
            return None
        logger.debug(f"Running success callback for {self.name}")
        callback = Callback(self.success_callback_name, self.success_callback_timeout)
        return callback(*args, **kwargs)

    def call_stopped_callback(self, *args: Any, **kwargs: Any) -> Any | None:
        if self.stopped_callback_name is None:
            return None
        logger.debug(f"Running stopped callbacks for {self.name}")
        callback = Callback(self.stopped_callback_name, self.stopped_callback_timeout)
        return callback(*args, **kwargs)

    def get_call_string(self) -> str:
        return _get_call_string(self.func_name, self.args, self.kwargs)

    def serialize(self, with_nones: bool = False) -> dict[str, str]:
        """Serialize the job model to a dictionary."""
        res = super(JobModel, self).serialize(with_nones=with_nones)
        res["args"] = base64.encodebytes(pickle.dumps(self.args)).decode("utf-8")
        res["kwargs"] = base64.encodebytes(pickle.dumps(self.kwargs)).decode("utf-8")
        return res

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Self:
        """Deserialize the job model from a dictionary."""
        res = super(JobModel, cls).deserialize(data)
        res.args = pickle.loads(base64.decodebytes(data["args"].encode("utf-8")))
        res.kwargs = pickle.loads(base64.decodebytes(data["kwargs"].encode("utf-8")))
        return res

    @classmethod
    def create(
        cls,
        connection: ConnectionType,
        func: FunctionReferenceType,
        queue_name: str,
        args: list[Any] | tuple[Any, ...] | None = None,
        kwargs: dict[str, Any] | None = None,
        result_ttl: int | None = None,
        job_info_ttl: int | None = None,
        status: JobStatus = JobStatus.QUEUED,
        description: str | None = None,
        timeout: int | None = None,
        name: str | None = None,
        task_type: str | None = None,
        scheduled_task_id: int | None = None,
        meta: dict[str, Any] | None = None,
        *,
        on_success: Callback | None = None,
        on_failure: Callback | None = None,
        on_stopped: Callback | None = None,
        at_front: bool = False,
        retry: Retry | None = None,
        depends_on: list[str] | None = None,
        allow_failure: bool = False,
        save: bool = True,
    ) -> Self:
        """Creates a new job-model for the given function, arguments, and keyword arguments.
        :param save: Whether to save it. If not, the caller has to.
        :returns: A job-model instance.
        """
        args = args or []
        kwargs = kwargs or {}
        timeout = _parse_timeout(timeout) or SCHEDULER_CONFIG.DEFAULT_JOB_TIMEOUT
        if timeout == 0:
            raise ValueError("0 timeout is not allowed. Use -1 for infinite timeout")
        job_info_ttl = _parse_timeout(job_info_ttl if job_info_ttl is not None else SCHEDULER_CONFIG.DEFAULT_JOB_TTL)
        result_ttl = _parse_timeout(result_ttl if result_ttl is not None else SCHEDULER_CONFIG.DEFAULT_SUCCESS_TTL)
        if not isinstance(args, (tuple, list)):
            raise TypeError(f"{args!r} is not a valid args list")
        if not isinstance(kwargs, dict):
            raise TypeError(f"{kwargs!r} is not a valid kwargs dict")
        if on_success and not isinstance(on_success, Callback):
            raise ValueError("on_success must be a Callback object")
        if on_failure and not isinstance(on_failure, Callback):
            raise ValueError("on_failure must be a Callback object")
        if on_stopped and not isinstance(on_stopped, Callback):
            raise ValueError("on_stopped must be a Callback object")
        if retry and not isinstance(retry, Retry):
            raise ValueError("retry must be a Retry object")
        if name is not None and JobModel.exists(name, connection=connection):
            raise ValueError(f"Job with name {name} already exists")
        if name is None:
            name = generate_job_name(queue_name, scheduled_task_id)

        if inspect.ismethod(func):
            _func_name = func.__name__

        elif inspect.isfunction(func) or inspect.isbuiltin(func):
            _func_name = f"{func.__module__}.{func.__qualname__}"
        elif isinstance(func, str):
            _func_name = as_str(func)
        elif not inspect.isclass(func) and callable(func):  # a callable class instance
            _func_name = "__call__"
        else:
            raise TypeError(f"Expected a callable or a string, but got: {func}")
        description = description or _get_call_string(func, args or [], kwargs or {}, max_length=75)
        job_info_ttl = job_info_ttl if job_info_ttl is not None else SCHEDULER_CONFIG.DEFAULT_JOB_TTL
        model = cls(
            created_at=utils.utcnow(),
            name=name,
            queue_name=queue_name,
            description=description,
            func_name=_func_name,
            args=args or [],
            kwargs=kwargs or {},
            at_front=at_front,
            task_type=task_type,
            scheduled_task_id=scheduled_task_id,
            success_callback_name=on_success.name if on_success else None,
            success_callback_timeout=on_success.timeout if on_success else None,
            failure_callback_name=on_failure.name if on_failure else None,
            failure_callback_timeout=on_failure.timeout if on_failure else None,
            stopped_callback_name=on_stopped.name if on_stopped else None,
            stopped_callback_timeout=on_stopped.timeout if on_stopped else None,
            max_retries=retry.max if retry else 0,
            retry_intervals=cast(list[int], retry.intervals) if retry else None,
            depends_on=depends_on,
            allow_failure=allow_failure,
            success_ttl=result_ttl,
            job_info_ttl=job_info_ttl,
            timeout=timeout,
            status=status,
            last_heartbeat=None,
            meta=dict(meta or {}),
            worker_name=None,
            enqueued_at=None,
            started_at=None,
            ended_at=None,
        )
        if save:
            model.save(connection=connection)
        return model


def generate_job_name(queue_name: str, task_id: int | None = None, reserve: int = 0) -> str:
    """Returns a unique job name, starting with the queue's name and the time.

    :param reserve: Number of characters that the caller is going to append

    The time comes before the random part because jobs queued in the same second run in the order of their names.
    """
    suffix = f":{task_id or ''}:{utils.utcnow().strftime('%Y%m%d%H%M%S%f')}:{secrets.token_hex(4)}"
    return queue_name[: MAX_JOB_NAME_LENGTH - len(suffix) - reserve] + suffix


def _get_call_string(
    func_name: str | Callable[..., Any], args: Any, kwargs: dict[Any, Any], max_length: int | None = None
) -> str:
    """
    Returns a string representation of the call, formatted as a regular
    Python function invocation statement. If max_length is not None, truncate
    arguments with representation longer than max_length.

    :param func_name: The function name
    :param args: The function arguments
    :param kwargs: The function kwargs
    :param max_length: The max length of the return string
    :return: A string representation of the function call
    """
    arg_list = [as_str(_truncate_long_string(repr(arg), max_length)) for arg in args]

    list_kwargs = [f"{k}={as_str(_truncate_long_string(repr(v), max_length))}" for k, v in kwargs.items()]
    arg_list += sorted(list_kwargs)
    args = ", ".join(arg_list)

    return f"{func_name}({args})"


def _truncate_long_string(data: str, max_length: int | None = None) -> str:
    """Truncate arguments with representation longer than max_length"""
    if max_length is None:
        return data
    return (data[:max_length] + "...") if len(data) > max_length else data


@overload
def _parse_timeout(timeout: float | str) -> int: ...


@overload
def _parse_timeout(timeout: float | str | None) -> int | None: ...


def _parse_timeout(timeout: float | str | None) -> int | None:
    """Transfer all kinds of timeout format to an integer representing seconds"""
    if timeout is None or isinstance(timeout, int):
        return timeout
    try:
        return int(timeout)
    except ValueError:
        digit, unit = str(timeout)[:-1], str(timeout)[-1:].lower()
        unit_second = {"d": 86400, "h": 3600, "m": 60, "s": 1}
        try:
            return int(digit) * unit_second[unit]
        except (ValueError, KeyError):
            raise TimeoutFormatError(
                "Timeout must be an integer or a string representing an integer, or "
                'a string with format: digits + unit, unit can be "d", "h", "m", "s", '
                'such as "1h", "23m".'
            )
