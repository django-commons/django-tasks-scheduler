import importlib.metadata

__version__ = importlib.metadata.version("django-tasks-scheduler")

__all__ = [
    "Retry",
    "job",
    "wait_for_result",
]

from scheduler.decorators import job
from scheduler.helpers.results import wait_for_result
from scheduler.helpers.retry import Retry
