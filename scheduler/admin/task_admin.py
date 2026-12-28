from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Any

from django import forms
from django.contrib import admin, messages
from django.contrib.admin.views.main import ChangeList
from django.contrib.contenttypes.admin import GenericStackedInline
from django.db.models import QuerySet
from django.http import HttpRequest, HttpResponse
from django.utils import formats, timezone
from django.utils.html import format_html, format_html_join
from django.utils.safestring import SafeString, mark_safe
from django.utils.timezone import is_naive
from django.utils.translation import gettext_lazy as _

from scheduler.decorators import JOB_METHODS_LIST
from scheduler.helpers.queues import get_queue
from scheduler.models import Task, TaskArg, TaskKwarg, TaskType
from scheduler.redis_models import JobModel, Result
from scheduler.settings import SCHEDULER_CONFIG, logger
from scheduler.types import ConnectionErrorTypes


def job_execution_of(job: JobModel, task: Task) -> bool:
    return job.scheduled_task_id == task.id and job.task_type == task.task_type


def get_job_executions_for_task(queue_name: str, scheduled_task: Task) -> list[JobModel]:
    if scheduled_task.id is None:
        return []
    queue = get_queue(queue_name)
    job_list = JobModel.get_jobs_for_task(scheduled_task.id, connection=queue.connection)
    res = sorted(
        filter(lambda j: job_execution_of(j, scheduled_task), job_list), key=lambda j: j.created_at, reverse=True
    )
    return res


def _check_scheduled(tasks: Iterable[Task]) -> None:
    """Sets `_is_scheduled` on each task, checking the tasks against the broker in one round trip per queue rather
    than one per task."""
    tasks_by_queue: dict[str, list[Task]] = defaultdict(list)
    for task in tasks:
        tasks_by_queue[task.queue].append(task)
    for queue_name, queue_tasks in tasks_by_queue.items():
        try:
            pending = get_queue(queue_name).pending_job_names(task.job_name for task in queue_tasks if task.job_name)
        except ConnectionErrorTypes as e:
            logger.warning(f"Could not check whether tasks on queue {queue_name} are scheduled: {e}")
            pending = set()
        for task in queue_tasks:
            task._is_scheduled = task.job_name in pending  # type: ignore[attr-defined]


def _delete_pending_jobs(queryset: QuerySet[Task]) -> list[Task]:
    """Deletes the pending jobs of the queryset's tasks, with one broker call per queue rather than one per task.

    :returns: The tasks, read with only the fields needed here.
    """
    tasks = list(queryset.prefetch_related(None).only("id", "queue", "job_name"))
    job_names_by_queue: dict[str, list[str]] = defaultdict(list)
    for task in tasks:
        if task.job_name is not None:
            job_names_by_queue[task.queue].append(task.job_name)
    for queue_name, job_names in job_names_by_queue.items():
        get_queue(queue_name).delete_jobs(job_names)
    return tasks


class JobArgInline(GenericStackedInline):
    model = TaskArg
    extra = 0
    fieldsets = ((None, {"fields": ("arg_type", "val")}),)


class JobKwargInline(GenericStackedInline):
    model = TaskKwarg
    extra = 0
    fieldsets = ((None, {"fields": ("key", ("arg_type", "val"))}),)


def get_message_bit(rows_updated: int) -> str:
    message_bit = "1 task was" if rows_updated == 1 else f"{rows_updated} tasks were"
    return message_bit


class JobMethodsDatalistWidget(forms.TextInput):
    """Text input that offers autocomplete suggestions from the ``@job``-registered callables.

    The suggestions come from ``JOB_METHODS_LIST`` (populated by the ``@job`` decorator), but because ``callable``
    accepts any importable dotted path the field stays free-text - an HTML ``<datalist>`` suggests without
    restricting input (issue #252).
    """

    datalist_id = "id_callable_job_methods"

    def __init__(self, attrs: dict[str, Any] | None = None) -> None:
        super().__init__({**(attrs or {}), "list": self.datalist_id, "autocomplete": "off"})

    def render(self, name: str, value: Any, attrs: dict[str, Any] | None = None, renderer: Any = None) -> SafeString:
        text_input = super().render(name, value, attrs=attrs, renderer=renderer)
        options = format_html_join("", '<option value="{}"></option>', ((method,) for method in JOB_METHODS_LIST))
        datalist = format_html('<datalist id="{}">{}</datalist>', self.datalist_id, options)
        return mark_safe(text_input + datalist)


@admin.register(Task)
class TaskAdmin(admin.ModelAdmin):  # type: ignore[type-arg]
    """TaskAdmin admin view for all task models."""

    def get_queryset(self, request: HttpRequest) -> QuerySet[Task]:
        return super().get_queryset(request).prefetch_related("callable_args", "callable_kwargs")

    def formfield_for_dbfield(self, db_field: Any, request: HttpRequest, **kwargs: Any) -> Any:
        # Offer autocomplete suggestions for the `callable` field from the @job-registered callables (issue #252).
        if db_field.name == "callable":
            kwargs["widget"] = JobMethodsDatalistWidget
        return super().formfield_for_dbfield(db_field, request, **kwargs)

    class Media:
        js = ("admin/js/jquery.init.js", "admin/js/select-fields.js")

    save_on_top = True
    change_form_template = "admin/scheduler/change_form.html"
    actions = ["disable_selected", "enable_selected", "enqueue_job_now"]
    inlines = [JobArgInline, JobKwargInline]
    list_filter = ("enabled", "task_type", "queue")
    list_display = (
        "enabled",
        "name",
        "function_string",
        "is_scheduled",
        "queue",
        "task_schedule",
        "next_run",
        "successful_runs",
        "last_successful_run",
        "failed_runs",
        "last_failed_run",
    )
    list_display_links = ("name",)
    readonly_fields = (
        "job_name",
        "successful_runs",
        "last_successful_run",
        "failed_runs",
        "last_failed_run",
    )
    # radio_fields = {"task_type": admin.HORIZONTAL}
    fieldsets = (
        (
            None,
            {
                "fields": (
                    "name",
                    "callable",
                    ("enabled", "timeout", "result_ttl"),
                    ("max_retries", "retry_intervals"),
                    "task_type",
                )
            },
        ),
        (
            None,
            {"fields": ("scheduled_time",), "classes": ("tasktype-OnceTaskType",)},
        ),
        (
            None,
            {"fields": ("cron_string",), "classes": ("tasktype-CronTaskType",)},
        ),
        (
            None,
            {
                "fields": (
                    (
                        "interval",
                        "interval_unit",
                    ),
                    "repeat",
                ),
                "classes": ("tasktype-RepeatableTaskType",),
            },
        ),
        (_("Queue settings"), {"fields": (("queue", "at_front"), "job_name")}),
        (
            _("Previous runs info"),
            {"fields": (("successful_runs", "last_successful_run"), ("failed_runs", "last_failed_run"))},
        ),
    )

    @admin.display(description="Schedule")
    def task_schedule(self, o: Task) -> str:
        if o.task_type == TaskType.ONCE.value:
            if o.scheduled_time is None:
                return ""
            if timezone.is_naive(o.scheduled_time):
                local_time = timezone.make_aware(o.scheduled_time, timezone.get_current_timezone())
            else:
                local_time = timezone.localtime(o.scheduled_time)
            return f"Run once: {formats.date_format(local_time, 'DATETIME_FORMAT')}"
        elif o.task_type == TaskType.CRON.value:
            return f"Cron: {o.cron_string}"
        else:  # if o.task_type == TaskType.REPEATABLE.value:
            if o.interval is None or o.interval_unit is None:
                return ""
            return f"Repeatable: {o.interval} {o.get_interval_unit_display()}"

    def get_changelist_instance(self, request: HttpRequest) -> ChangeList:
        changelist = super().get_changelist_instance(request)
        _check_scheduled(changelist.result_list)
        return changelist

    @admin.display(boolean=True, description=_("is scheduled?"))
    def is_scheduled(self, o: Task) -> bool:
        scheduled = getattr(o, "_is_scheduled", None)
        return o.is_scheduled() if scheduled is None else scheduled

    @admin.display(description="Next run")
    def next_run(self, o: Task) -> str | datetime:
        # Display only: rendering the list must not write. The scheduler loop keeps `scheduled_time` current.
        res = o.scheduled_time
        if res is None:
            return str(_("Not scheduled"))
        if is_naive(res):
            res = timezone.make_aware(res, timezone.get_current_timezone())
        return res

    def change_view(
        self, request: HttpRequest, object_id: str, form_url: str = "", extra_context: dict[str, Any] | None = None
    ) -> HttpResponse:
        obj = self.get_object(request, object_id)
        if obj is None:  # the admin reports a missing object itself
            return super().change_view(request, object_id, form_url, extra_context=extra_context)
        extra = extra_context or {}
        try:
            execution_list = get_job_executions_for_task(obj.queue, obj)
        except ConnectionErrorTypes as e:
            logger.warning(f"Could not get job executions: {e}")
            execution_list = []
        paginator = self.get_paginator(
            request,
            execution_list,  # type: ignore[arg-type]  # any sequence paginates, not only a queryset
            SCHEDULER_CONFIG.EXECUTIONS_IN_PAGE,
        )
        page_number = request.GET.get("p", 1)
        page_obj = paginator.get_page(page_number)
        page_range = paginator.get_elided_page_range(page_obj.number)
        try:
            latest_results = Result.fetch_latest_many(get_queue(obj.queue).connection, [job.name for job in page_obj])
        except ConnectionErrorTypes as e:
            logger.warning(f"Could not get job results: {e}")
            latest_results = {}

        extra.update(
            {
                "pagination_required": paginator.count > SCHEDULER_CONFIG.EXECUTIONS_IN_PAGE,
                "executions": page_obj,
                "latest_results": latest_results,
                "page_range": page_range,
                "page_var": "p",
            }
        )

        return super().change_view(request, object_id, form_url, extra_context=extra)

    def delete_queryset(self, request: HttpRequest, queryset: QuerySet[Task]) -> None:
        _delete_pending_jobs(queryset)
        super().delete_queryset(request, queryset)

    @admin.action(description=_("Disable selected %(verbose_name_plural)s"), permissions=("change",))
    def disable_selected(self, request: HttpRequest, queryset: QuerySet[Task]) -> None:
        tasks = _delete_pending_jobs(queryset.filter(enabled=True))
        rows_updated = Task.objects.filter(id__in=[task.id for task in tasks]).update(
            enabled=False, job_name=None, updated_at=timezone.now()
        )

        level = messages.WARNING if not rows_updated else messages.INFO
        self.message_user(
            request, f"{get_message_bit(rows_updated)} successfully disabled and unscheduled.", level=level
        )

    @admin.action(description=_("Enable selected %(verbose_name_plural)s"), permissions=("change",))
    def enable_selected(self, request: HttpRequest, queryset: QuerySet[Task]) -> None:
        rows_updated = 0
        for obj in queryset.filter(enabled=False).iterator(chunk_size=2000):
            obj.enabled = True
            obj.save()
            rows_updated += 1

        level = messages.WARNING if not rows_updated else messages.INFO
        self.message_user(request, f"{get_message_bit(rows_updated)} successfully enabled and scheduled.", level=level)

    @admin.action(description="Enqueue now", permissions=("change",))
    def enqueue_job_now(self, request: HttpRequest, queryset: QuerySet[Task]) -> None:
        task_names = []
        for task in queryset:
            task.enqueue_to_run()
            task_names.append(task.name)
        self.message_user(
            request,
            f"The following jobs have been enqueued: {', '.join(task_names)}",
        )
