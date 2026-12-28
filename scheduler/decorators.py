from collections.abc import Callable, Iterable, Sequence
from functools import wraps
from typing import TYPE_CHECKING, Any, TypeVar, Union

from scheduler.helpers.callback import Callback
from scheduler.helpers.retry import Retry
from scheduler.helpers.sequences import step
from scheduler.types import ConnectionType

if TYPE_CHECKING:
    from scheduler.helpers.queues import Queue
    from scheduler.redis_models import JobModel

JOB_METHODS_LIST: list[str] = []

_F = TypeVar("_F", bound=Callable[..., Any])


class job:
    def __init__(
        self,
        queue: Union["Queue", str, None] = None,
        connection: ConnectionType | None = None,
        timeout: int | None = None,
        result_ttl: int | None = None,
        job_info_ttl: int | None = None,
        at_front: bool = False,
        meta: dict[Any, Any] | None = None,
        description: str | None = None,
        on_failure: Callback | None = None,
        on_success: Callback | None = None,
        on_stopped: Callback | None = None,
        retry: Retry | None = None,
    ):
        """A decorator that adds a ``delay`` method to the decorated function, which in turn creates a RQ job when
        called, and a ``delay_many`` method creating one for each list of arguments. Accepts a required ``queue`` argument that can be either a ``Queue`` instance or a string
        denoting the queue name.  For example::


        >>> @job(queue='default')
        >>> def simple_add(x, y):
        >>>    return x + y
        >>> ...
        >>> # Puts `simple_add` function into queue
        >>> simple_add.delay(1, 2)

        :param queue: The queue to use, can be the Queue class itself, or the queue name (str)
        :type queue: Union['Queue', str]
        :param connection: Broker Connection to enqueue through, instead of the one configured for the queue
        :param timeout: Job timeout
        :param result_ttl: Result time to live
        :param job_info_ttl: Time to live for job info
        :param at_front: Whether to enqueue the job at front of the queue
        :param meta: Arbitrary metadata about the job
        :param description: Job description
        :param on_failure: Callback to run on failure
        :param on_success: Callback to run on success
        :param on_stopped: Callback to run when stopped
        :param retry: How often to run the job again when it fails
        """
        from scheduler.helpers.queues import get_queue

        if queue is None:
            queue = "default"
        self.queue = get_queue(queue) if isinstance(queue, str) else queue
        self.connection = connection
        self.timeout = timeout
        self.result_ttl = result_ttl
        self.job_info_ttl = job_info_ttl
        self.meta = meta
        self.at_front = at_front
        self.description = description
        self.on_success = on_success
        self.on_failure = on_failure
        self.on_stopped = on_stopped
        self.retry = retry

    def __call__(self, f: _F) -> _F:
        @wraps(f)
        def delay(*args: Any, **kwargs: Any) -> "JobModel":
            job_name = kwargs.pop("job_name", None)
            at_front = kwargs.pop("at_front", self.at_front)
            return self._get_queue().create_and_enqueue_job(
                f, args=args, kwargs=kwargs, name=job_name, **{**self._job_options(), "at_front": at_front}
            )

        def delay_many(args_list: Iterable[Sequence[Any]]) -> list["JobModel"]:
            """Enqueues a job for each list of positional arguments, in few round trips."""
            steps = []
            for args in args_list:
                if not isinstance(args, (tuple, list)):
                    raise TypeError(f"Expected a tuple or list of arguments for each job, but received {args!r}")
                steps.append(step(f, *args))
            return self._get_queue().enqueue_many(steps, **self._job_options())

        JOB_METHODS_LIST.append(f"{f.__module__}.{f.__name__}")
        f.delay = delay  # type: ignore[attr-defined]
        f.delay_many = delay_many  # type: ignore[attr-defined]
        return f

    def _get_queue(self) -> "Queue":
        from scheduler.helpers.queues import Queue, get_queue

        queue = get_queue(self.queue) if isinstance(self.queue, str) else self.queue
        if self.connection is not None:
            queue = Queue(connection=self.connection, name=queue.name, is_async=queue.is_async)
        return queue

    def _job_options(self) -> dict[str, Any]:
        return {
            "timeout": self.timeout,
            "result_ttl": self.result_ttl,
            "job_info_ttl": self.job_info_ttl,
            "at_front": self.at_front,
            "meta": self.meta,
            "description": self.description,
            "on_failure": self.on_failure,
            "on_success": self.on_success,
            "on_stopped": self.on_stopped,
            "retry": self.retry,
        }
