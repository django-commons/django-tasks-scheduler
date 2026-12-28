import math
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from typing import Any, Optional, overload

import croniter
from django.conf import settings as django_settings
from django.contrib import admin
from django.contrib.contenttypes.fields import GenericRelation
from django.core.exceptions import ValidationError
from django.core.mail import mail_admins
from django.db import models
from django.db.models import F
from django.templatetags.tz import utc
from django.urls import reverse
from django.utils import timezone
from django.utils.safestring import mark_safe
from django.utils.translation import gettext_lazy as _

from scheduler import settings
from scheduler.helpers.callback import Callback
from scheduler.helpers.queues import Queue, get_queue
from scheduler.helpers.retry import Retry
from scheduler.redis_models import JobModel
from scheduler.redis_models.job import generate_job_name
from scheduler.settings import QueueNotFoundError, get_queue_names, logger
from scheduler.types import TASK_TYPES, ConnectionErrorTypes, ConnectionType

from ..helpers import utils
from .args import TaskArg, TaskKwarg

# Fields that `_schedule()` may change. Everything that writes back a task it read before a run finished - the
# completion callbacks and the scheduler loop - restricts itself to these, so a stale instance cannot restore an old
# job name or roll back the outcome counters.
_SCHEDULING_FIELDS = ("job_name", "scheduled_time", "repeat")

# Fields the run machinery owns. The completion callbacks maintain them and the admin marks them read-only, so they
# are never edited through a form and a save may re-read them instead of writing back what the instance holds -
# which, for an instance read before a run finished, is a stale job name and stale counters.
_RUN_STATE_FIELDS = ("job_name", "successful_runs", "last_successful_run", "failed_runs", "last_failed_run")

# Fields a job is created from: when an edit changes one of them, the task's pending job is out of date.
_JOB_FIELDS = (
    "enabled",
    "task_type",
    "queue",
    "at_front",
    "timeout",
    "result_ttl",
    "scheduled_time",
    "cron_string",
    "interval",
    "interval_unit",
    "max_retries",
    "retry_intervals",
)


def _get_task_for_job(job: JobModel) -> Optional["Task"]:
    if job.task_type is None or job.scheduled_task_id is None:
        return None
    return Task.objects.filter(id=job.scheduled_task_id).first()


def _complete_run(task: "Task", job: JobModel, connection: ConnectionType, failed: bool) -> None:
    """Record the outcome of a finished job and, when that job owned the task's recurring chain, schedule its
    successor.

    :param task: The task the job belongs to, read from the database by the caller.
    :param job: The job that just finished.
    :param connection: Broker connection of the job's queue.
    :param failed: Whether the job failed.
    """
    now = timezone.now()
    if failed:
        counters: dict[str, Any] = {"failed_runs": F("failed_runs") + 1, "last_failed_run": now}
    else:
        counters = {"successful_runs": F("successful_runs") + 1, "last_successful_run": now}
    # Increment in the database rather than through this instance: another run of the same task may be finishing
    # concurrently, and a read-modify-write here would drop its result.
    Task.objects.filter(id=task.id).update(updated_at=now, **counters)
    JobModel.prune_task_index(task.id, connection)

    if task.job_name != job.name:
        # This job is not the task's pending execution - it is a manual "Enqueue now" run, or a leftover duplicate.
        # The scheduled job is still waiting, so scheduling a successor here would start a second recurring chain
        # that then sustains itself forever.
        logger.debug(f"Job {job.name} is not the scheduled run of task {task.name}, not scheduling a successor")
        return

    if not task._schedule(exclude_job_name=job.name) and task.job_name == job.name:
        task.job_name = None
    task.save(schedule_job=False, clean=False, update_fields=_SCHEDULING_FIELDS)


def failure_callback(job: JobModel, connection: ConnectionType, result: Any, *args: Any, **kwargs: Any) -> None:
    task = _get_task_for_job(job)
    if task is None:
        logger.warning(f"Could not find task for job {job.name}")
        return
    _complete_run(task, job, connection, failed=True)
    try:
        mail_admins(
            f"Task {task.id}/{task.name} has failed",
            "See django-admin for logs",
        )
    except Exception:
        logger.exception(f"Could not email the admins that task {task.name} has failed")


def success_callback(job: JobModel, connection: ConnectionType, result: Any, *args: Any, **kwargs: Any) -> None:
    task = _get_task_for_job(job)
    if task is None:
        logger.warning(f"Could not find task for job {job.name}")
        return
    _complete_run(task, job, connection, failed=False)


def get_queue_choices() -> list[tuple[str, str]]:
    queue_names = get_queue_names()
    return [(queue, queue) for queue in queue_names]


class TaskType(models.TextChoices):
    CRON = "CronTaskType", _("Cron Task")
    REPEATABLE = "RepeatableTaskType", _("Repeatable Task")
    ONCE = "OnceTaskType", _("Run once")


class Task(models.Model):
    class TimeUnits(models.TextChoices):
        SECONDS = "seconds", _("seconds")
        MINUTES = "minutes", _("minutes")
        HOURS = "hours", _("hours")
        DAYS = "days", _("days")
        WEEKS = "weeks", _("weeks")

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    name = models.CharField(_("name"), max_length=128, unique=True, help_text=_("Name of the job"))
    task_type = models.CharField(_("Task type"), max_length=32, choices=TaskType, default=TaskType.ONCE)
    callable = models.CharField(_("callable"), max_length=2048)
    callable_args = GenericRelation(TaskArg, related_query_name="args")
    callable_kwargs = GenericRelation(TaskKwarg, related_query_name="kwargs")
    enabled = models.BooleanField(
        _("enabled"),
        default=True,
        help_text=_(
            "Should job be scheduled? This field is useful to keep past jobs that should no longer be scheduled"
        ),
    )
    queue = models.CharField(_("queue"), max_length=255, choices=get_queue_choices, help_text=_("Queue name"))
    job_name = models.CharField(
        _("job name"), max_length=128, editable=False, blank=True, null=True, help_text=_("Current job_name on queue")
    )
    at_front = models.BooleanField(
        _("At front"),
        default=False,
        help_text=_("When queuing the job, add it in the front of the queue"),
    )
    timeout = models.IntegerField(
        _("timeout"),
        blank=True,
        null=True,
        help_text=_(
            "Timeout specifies the maximum runtime, in seconds, for the job "
            "before it'll be considered 'lost'. Blank uses the default "
            "timeout."
        ),
    )
    result_ttl = models.IntegerField(
        _("result ttl"),
        blank=True,
        null=True,
        help_text=mark_safe(
            """The TTL value (in seconds) of the job result.<br/>
               -1: Result never expires, you should delete jobs manually. <br/>
                0: Result gets deleted immediately. <br/>
                >0: Result expires after n seconds."""
        ),
    )
    max_retries = models.PositiveIntegerField(
        _("max retries"),
        default=0,
        help_text=_("How many times to run the job again if it fails, before the run counts as failed"),
    )
    retry_intervals = models.CharField(
        _("retry intervals"),
        max_length=255,
        blank=True,
        default="",
        help_text=_(
            "Seconds to wait before each retry, separated by commas, such as 10,60,300. The last one repeats. "
            "Blank retries right away."
        ),
    )
    failed_runs = models.PositiveIntegerField(
        _("failed runs"),
        default=0,
        help_text=_("Number of times the task has failed"),
    )
    successful_runs = models.PositiveIntegerField(
        _("successful runs"),
        default=0,
        help_text=_("Number of times the task has succeeded"),
    )
    last_successful_run = models.DateTimeField(
        _("last successful run"),
        blank=True,
        null=True,
        help_text=_("Last time the task has succeeded"),
    )
    last_failed_run = models.DateTimeField(
        _("last failed run"),
        blank=True,
        null=True,
        help_text=_("Last time the task has failed"),
    )
    interval = models.PositiveIntegerField(
        _("interval"),
        blank=True,
        null=True,
        help_text=_("Interval for repeatable task"),
    )
    interval_unit = models.CharField(
        _("interval unit"),
        max_length=12,
        choices=TimeUnits.choices,
        default=TimeUnits.HOURS,
        blank=True,
        null=True,
    )
    repeat = models.PositiveIntegerField(
        _("repeat"),
        blank=True,
        null=True,
        help_text=_("Number of times to run the job. Leaving this blank means it will run forever."),
    )
    scheduled_time = models.DateTimeField(_("scheduled time"), blank=True, null=True)
    cron_string = models.CharField(
        _("cron string"),
        max_length=64,
        blank=True,
        null=True,
        help_text=mark_safe(
            """Define the schedule in a crontab like syntax.
            Times are in the TIME_ZONE of your Django settings. Use <a href="https://crontab.guru/">crontab.guru</a> to create a cron string."""
        ),
    )

    def callable_func(self) -> Callable[..., Any]:
        """Translate callable string to callable"""
        return utils.callable_func(self.callable)

    @admin.display(boolean=True, description=_("is scheduled?"))
    def is_scheduled(self) -> bool:
        """Check whether a next job for this task is queued/scheduled to be executed"""
        if self.job_name is None:  # no job_id => is not scheduled
            return False
        return self.job_name in self.rqueue.pending_job_names([self.job_name])

    @admin.display(description="Callable")
    def function_string(self) -> str:
        # Built from `display_value()` rather than the parsed args: rendering or logging a task must not call its
        # callable arguments.
        args_list = [arg.display_value() for arg in self.callable_args.all()]
        kwargs_list = [f"{kwarg.key}={kwarg.display_value()}" for kwarg in self.callable_kwargs.all()]
        return self.callable + f"({', '.join(args_list + kwargs_list)})"

    def parse_args(self) -> list[Any]:
        """Parse args for running the job"""
        args = self.callable_args.all()
        return [arg.value() for arg in args]

    def parse_kwargs(self) -> dict[str, Any]:
        """Parse kwargs for running the job"""
        kwargs = self.callable_kwargs.all()
        return dict([kwarg.value() for kwarg in kwargs])

    def _enqueue_args(self) -> dict[str, Any]:
        """Args for Queue.enqueue_call.
        Set all arguments for Queue.enqueue. Particularly:
        - set job timeout and ttl
        - ensure a callback to reschedule the job next iteration.
        - Set job-id to proper format
        - set job meta
        """
        res: dict[str, Any] = {
            "meta": {},
            "task_type": self.task_type,
            "scheduled_task_id": self.id,
            "on_success": Callback(success_callback),
            "on_failure": Callback(failure_callback),
            "name": generate_job_name(self.queue, self.id),
        }
        if self.at_front:
            res["at_front"] = self.at_front
        if self.timeout:
            res["timeout"] = self.timeout
        if self.result_ttl is not None:
            res["result_ttl"] = self.result_ttl
        if self.max_retries:
            res["retry"] = Retry(self.max_retries, self._parse_retry_intervals())
        if self.task_type == TaskType.REPEATABLE:
            res["meta"]["interval"] = self.interval_seconds()
            res["meta"]["repeat"] = self.repeat
        return res

    def _parse_retry_intervals(self) -> list[int]:
        """:raises ValueError: If they are not all whole numbers of at least 0"""
        intervals = [int(value) for value in self.retry_intervals.split(",")] if self.retry_intervals.strip() else [0]
        if min(intervals) < 0:
            raise ValueError("Retry intervals cannot be negative")
        return intervals

    @property
    def rqueue(self) -> Queue:
        """Returns django-queue for job"""
        return get_queue(self.queue)

    def enqueue_to_run(self) -> bool:
        """Enqueue task to run now as a different instance from the scheduled task."""
        kwargs = self._enqueue_args()
        self.rqueue.create_and_enqueue_job(run_task, args=(self.task_type, self.id), when=None, **kwargs)
        return True

    def unschedule(self) -> bool:
        """Remove a job from django-queue.

        If a job is queued to be executed or scheduled to be executed, it will remove it.
        """
        if self.job_name is not None:
            self.rqueue.delete_job(self.job_name)
            self.job_name = None
        self.save(schedule_job=False, clean=False)
        return True

    def _next_schedule(self) -> tuple[datetime | None, int | None]:
        """Returns when the task runs next and how many repeats it has left then, without changing the task.

        A repeatable task whose scheduled time has passed moves forward by whole intervals, spending a repeat on each.
        """
        if self.task_type == TaskType.CRON:
            return get_next_cron_time(self.cron_string), self.repeat
        now = timezone.now()
        if self.task_type == TaskType.REPEATABLE and self.scheduled_time is not None and self.scheduled_time < now:
            gap = math.ceil((now.timestamp() - self.scheduled_time.timestamp()) / self.interval_seconds())
            if self.repeat is None or self.repeat >= gap:
                repeat = (self.repeat - gap) if self.repeat is not None else None
                return self.scheduled_time + timedelta(seconds=self.interval_seconds() * gap), repeat
        return self.scheduled_time, self.repeat

    def _schedule_time(self) -> datetime | None:
        return _as_schedule_time(self._next_schedule()[0])

    def to_dict(self) -> dict[str, Any]:
        """Export model to dictionary, so it can be saved as external file backup"""
        interval_unit = str(self.interval_unit) if self.interval_unit else None
        scheduled_time, repeat = self._next_schedule()
        schedule_time = _as_schedule_time(scheduled_time)
        res = {
            "model": str(self.task_type),
            "name": self.name,
            "callable": self.callable,
            "callable_args": [{"arg_type": arg.arg_type, "val": arg.val} for arg in self.callable_args.all()],
            "callable_kwargs": [
                {"arg_type": arg.arg_type, "key": arg.key, "val": arg.val} for arg in self.callable_kwargs.all()
            ],
            "enabled": self.enabled,
            "queue": self.queue,
            "repeat": repeat,
            "at_front": self.at_front,
            "timeout": self.timeout,
            "result_ttl": self.result_ttl,
            "max_retries": self.max_retries,
            "retry_intervals": self.retry_intervals,
            "cron_string": getattr(self, "cron_string", None),
            "scheduled_time": schedule_time.isoformat() if schedule_time is not None else None,
            "interval": getattr(self, "interval", None),
            "interval_unit": interval_unit,
            "successful_runs": getattr(self, "successful_runs", None),
            "failed_runs": getattr(self, "failed_runs", None),
            "last_successful_run": getattr(self, "last_successful_run", None),
            "last_failed_run": getattr(self, "last_failed_run", None),
        }
        return res

    def get_absolute_url(self) -> str:
        model = self._meta.model.__name__.lower()
        return reverse(f"admin:scheduler_{model}_change", args=[self.id])

    def __str__(self) -> str:
        func = self.function_string()
        return f"{self.task_type}[{self.name}={func}]"

    def _schedule(self, exclude_job_name: str | None = None) -> bool:
        """Schedule the next execution for the task to run.

        :param exclude_job_name: Name of a job that should not count as this task's pending execution. The completion
            callbacks pass the job that is finishing: it is still in the active registry while they run, so without
            this the task would look like it is already scheduled and never get a successor.
        :returns: True if a job was scheduled, False otherwise.
        """
        if self.job_name != exclude_job_name and self.is_scheduled():
            logger.debug(f"Task {self.name} already scheduled")
            return False
        if not self.enabled:
            logger.debug(f"Task {self!s} disabled, enable task before scheduling")
            return False
        scheduled_time, repeat = self._next_schedule()
        if scheduled_time is None:
            logger.debug(f"Task {self!s} has no scheduled time, not scheduling")
            return False
        schedule_time = _as_schedule_time(scheduled_time)
        if self.task_type in {TaskType.REPEATABLE, TaskType.ONCE} and schedule_time < timezone.now():
            logger.debug(f"Task {self!s} scheduled time is in the past, not scheduling")
            return False
        self.scheduled_time, self.repeat = scheduled_time, repeat
        kwargs = self._enqueue_args()
        job = self.rqueue.create_and_enqueue_job(run_task, args=(self.task_type, self.id), when=schedule_time, **kwargs)
        self.job_name = job.name
        return True

    def _refresh_run_state(self) -> dict[str, Any] | None:
        """Re-read the fields the run machinery owns, so saving a stale instance cannot undo a finished run.

        :returns: The saved values of `_JOB_FIELDS`, read along with them. None if the task has no database row - it is
            unsaved, or was deleted underneath us.
        """
        if self.pk is None:
            return None
        current = Task.objects.filter(pk=self.pk).values(*_RUN_STATE_FIELDS, *_JOB_FIELDS).first()
        if current is None:
            return None
        for field_name in _RUN_STATE_FIELDS:
            setattr(self, field_name, current[field_name])
        return {field_name: current[field_name] for field_name in _JOB_FIELDS}

    def _outdated_job(
        self, saved: dict[str, Any] | None, update_fields: Iterable[str] | None
    ) -> tuple[str, str] | None:
        """Returns the queue and name of the pending job, if the save about to happen makes it out of date.

        Only a job still waiting for its time counts. One that is queued or running is due already: replacing it would
        lose that run, and the next one is scheduled from the saved row anyway.

        :param saved: The current values of `_JOB_FIELDS` in the database, None if the task has no row.
        :param update_fields: The fields about to be written, None for all.
        """
        if saved is None or self.job_name is None:
            return None
        written = _JOB_FIELDS if update_fields is None else set(_JOB_FIELDS).intersection(update_fields)
        if self.task_type == TaskType.CRON:  # its scheduled time is derived from the cron string
            written = set(written) - {"scheduled_time"}
        if all(_comparable(getattr(self, field)) == _comparable(saved[field]) for field in written):
            return None
        try:
            queue = get_queue(saved["queue"])
            if not queue.scheduled_job_registry.exists(queue.connection, self.job_name):
                return None
        except (QueueNotFoundError, *ConnectionErrorTypes) as e:
            # The task may be moving off a queue that was removed or is down, which must not prevent the move.
            logger.warning(f"Could not check job {self.job_name} on queue {saved['queue']}: {e}")
            return None
        return saved["queue"], self.job_name

    def save(self, **kwargs: Any) -> None:
        should_clean = kwargs.pop("clean", True)
        schedule_job = kwargs.pop("schedule_job", True)
        if should_clean:
            self.clean()
        outdated_job = None
        if schedule_job:
            outdated_job = self._outdated_job(self._refresh_run_state(), kwargs.get("update_fields"))
        if update_fields := kwargs.get("update_fields"):
            kwargs["update_fields"] = set(update_fields).union({"updated_at"})
        super().save(**kwargs)
        # Schedule only once the row is written: a new task needs its id for the job, and a write that fails must not
        # leave a job behind. The scheduling fields get their own write, since `update_fields` may not include them;
        # a task that is already scheduled - the usual case - needs no second write.
        if not schedule_job:
            return
        outdated_job_name = outdated_job[1] if outdated_job is not None else None
        scheduled = self._schedule(exclude_job_name=outdated_job_name)
        # Without a successor, only disabling the task removes its job: a schedule that has just come due must still run.
        unscheduled = outdated_job is not None and not scheduled and not self.enabled
        if unscheduled:
            self.job_name = None
        if outdated_job is not None and (scheduled or unscheduled):
            queue_name, job_name = outdated_job
            get_queue(queue_name).delete_job(job_name)
        if scheduled or unscheduled:
            super().save(update_fields=(*_SCHEDULING_FIELDS, "updated_at"))

    def reschedule_if_needed(self) -> bool:
        """Give the task a pending job if it has none, writing back only the scheduling fields.

        Used by the scheduler loop, which works from instances read before the loop started: a full-row save there
        would restore an old job name a completion callback has since replaced, adding a second recurring chain.

        :returns: True if a job was scheduled, False otherwise.
        """
        if self._refresh_run_state() is None:  # deleted since it was read
            return False
        scheduled = self._schedule()
        if scheduled:
            self.save(schedule_job=False, clean=False, update_fields=_SCHEDULING_FIELDS)
        return scheduled

    def delete(self, *args: Any, **kwargs: Any) -> tuple[int, dict[str, int]]:
        # Not `unschedule()`, which would first save the row this is about to delete.
        if self.job_name is not None:
            self.rqueue.delete_job(self.job_name)
        return super().delete(*args, **kwargs)

    def interval_seconds(self) -> float:
        if self.interval_unit is None or self.interval is None:
            raise ValueError(f"Task {self.name} has no interval")
        return timedelta(**{self.interval_unit: self.interval}).total_seconds()

    def clean_callable(self) -> None:
        try:
            utils.callable_func(self.callable)
        except Exception:
            raise ValidationError(
                {"callable": ValidationError(_("Invalid callable, must be importable"), code="invalid")}
            )

    def clean_queue(self) -> None:
        queue_names = get_queue_names()
        if self.queue not in queue_names:
            raise ValidationError(
                {"queue": ValidationError(f"Invalid queue, must be one of: {', '.join(queue_names)}", code="invalid")}
            )

    def clean_interval_unit(self) -> None:
        config = settings.SCHEDULER_CONFIG
        if config.SCHEDULER_INTERVAL > self.interval_seconds():
            raise ValidationError(
                _("Job interval is set lower than %(queue)r queue's interval. minimum interval is %(interval)s"),
                code="invalid",
                params={"queue": self.queue, "interval": config.SCHEDULER_INTERVAL},
            )

    def clean_result_ttl(self) -> None:
        """Throws an error if there are repeats left to run and the result_ttl won't last until the next scheduled time.
        :return: None
        """
        if self.result_ttl and self.result_ttl != -1 and self.result_ttl < self.interval_seconds() and self.repeat:
            raise ValidationError(
                _(
                    "Job result_ttl must be either indefinite (-1) or "
                    "longer than the interval, %(interval)s seconds, to ensure rescheduling."
                ),
                code="invalid",
                params={"interval": self.interval_seconds()},
            )

    def clean_retry_intervals(self) -> None:
        try:
            self._parse_retry_intervals()
        except ValueError:
            raise ValidationError(
                {
                    "retry_intervals": ValidationError(
                        _("Must be whole numbers of seconds separated by commas, such as 10,60,300"), code="invalid"
                    )
                }
            )

    def clean_cron_string(self) -> None:
        if self.cron_string is None:
            raise ValidationError({"cron_string": ValidationError(_("Cron string is required"), code="invalid")})
        try:
            croniter.croniter(self.cron_string)
        except ValueError as e:
            raise ValidationError({"cron_string": ValidationError(_(str(e)), code="invalid")})

    def clean(self) -> None:
        if self.task_type not in TaskType.values:
            raise ValidationError(
                {"task_type": ValidationError(_("Invalid task type"), code="invalid")},
            )
        self.clean_queue()
        self.clean_callable()
        self.clean_retry_intervals()
        if self.task_type == TaskType.CRON:
            self.clean_cron_string()
        if self.task_type == TaskType.REPEATABLE:
            self.clean_interval_unit()
            self.clean_result_ttl()
        if self.task_type == TaskType.REPEATABLE and self.scheduled_time is None:
            self.scheduled_time = timezone.now() + timedelta(seconds=2)
        if self.task_type == TaskType.ONCE:
            if self.scheduled_time is None:
                raise ValidationError(
                    {"scheduled_time": ValidationError(_("Scheduled time is required"), code="invalid")}
                )
            if self.scheduled_time < timezone.now():
                raise ValidationError(
                    {"scheduled_time": ValidationError(_("Scheduled time must be in the future"), code="invalid")}
                )


def _comparable(value: Any) -> Any:
    """Drops a time's microseconds, which the admin form does not keep, so posting it back unchanged is no change."""
    return value.replace(microsecond=0) if isinstance(value, datetime) else value


@overload
def _as_schedule_time(value: datetime) -> datetime: ...


@overload
def _as_schedule_time(value: None) -> None: ...


def _as_schedule_time(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return utc(value) if django_settings.USE_TZ else value


def get_next_cron_time(cron_string: str | None) -> datetime | None:
    """Returns when a cron string is due next, reading it in Django's `TIME_ZONE`.

    When the clocks go back, an hour is repeated. Only a cron string that runs every hour, or every few hours, runs in both.

    :returns: The time in UTC, or a naive local time if `USE_TZ` is False
    """
    if cron_string is None:
        return None
    # Not the current timezone, which `timezone.activate()` changes.
    itr = croniter.croniter(cron_string, utils.utcnow().astimezone(timezone.get_default_timezone()))
    runs_hourly = itr.expressions[1].startswith("*")
    next_time: datetime = itr.get_next(datetime)
    while next_time.fold == 1 and not runs_hourly:
        next_time = itr.get_next(datetime)
    # A naive time keeps its `fold`, so it still tells the two passes of the repeated hour apart.
    return next_time.astimezone(UTC) if django_settings.USE_TZ else next_time.replace(tzinfo=None)


def get_scheduled_task(task_type_str: str, task_id: int) -> Task:
    if task_type_str not in TASK_TYPES:
        raise ValueError(f"Job Model {task_type_str} does not exist, choices are {TASK_TYPES}")
    try:
        task_type = TaskType(task_type_str)
    except ValueError:
        raise ValueError(f"Invalid task type {task_type_str}")
    task = Task.objects.filter(task_type=task_type, id=task_id).first()
    if task is None:
        raise ValueError(f"Job {task_type}:{task_id} does not exist")
    return task


def run_task(task_model: str, task_id: int) -> Any:
    """Run a scheduled job"""
    if isinstance(task_id, str):
        task_id = int(task_id)
    scheduled_task = get_scheduled_task(task_model, task_id)
    logger.debug(f"Running task {scheduled_task!s}")
    args = scheduled_task.parse_args()
    kwargs = scheduled_task.parse_kwargs()
    res = scheduled_task.callable_func()(*args, **kwargs)
    return res
