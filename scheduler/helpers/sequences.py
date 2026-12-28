"""Describing jobs to enqueue several at once.

`scheduler/__init__.py` imports this module before Django is set up, so whatever needs Django is imported when it is used.
"""

import dataclasses
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Union

if TYPE_CHECKING:
    from scheduler.helpers.queues import Queue
    from scheduler.redis_models import JobModel


@dataclasses.dataclass(frozen=True, slots=True)
class Step:
    """A call for a job to make. Create it with `step`."""

    func: str | Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]


def step(func: str | Callable[..., Any], /, *args: Any, **kwargs: Any) -> Step:
    """Describes a job calling `func(*args, **kwargs)`, for `chain`, without enqueueing it."""
    return Step(func, args, kwargs)


def chain(*steps: Step, queue: Union["Queue", str] = "default", **options: Any) -> list["JobModel"]:
    """Enqueues a job for each step, each starting once the one before has succeeded.

    :param steps: The calls to make, in order, created with `step`
    :param queue: The queue, or its name
    :param options: Options for every job, as for `Queue.create_and_enqueue_job`, except `name`, `when` and `depends_on`
    :returns: The jobs, in order
    """
    from scheduler.helpers.queues import get_queue

    return (get_queue(queue) if isinstance(queue, str) else queue).enqueue_chain(steps, **options)
