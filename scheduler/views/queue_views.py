import dataclasses
from datetime import UTC, datetime
from math import ceil
from typing import Any

from django.contrib import admin
from django.contrib.admin.views.decorators import staff_member_required
from django.http import HttpRequest, HttpResponse, HttpResponseNotFound, JsonResponse
from django.shortcuts import render
from django.views.decorators.cache import never_cache

from scheduler import settings
from scheduler.helpers.queues import Queue, get_all_workers
from scheduler.helpers.queues.queue_logic import NoSuchRegistryError
from scheduler.redis_models import JobModel, JobNamesRegistry, ScheduledJobRegistry, WorkerModel
from scheduler.settings import get_queue_names, logger
from scheduler.types import ConnectionErrorTypes
from scheduler.views.helpers import _call_strings, get_queue


def _get_registry_job_list(
    queue: Queue, registry: JobNamesRegistry, page: int
) -> tuple[list[JobModel], int, range, dict[str, float]]:
    """Returns the page's jobs, the registry's size, the page range, and the page's registry scores by job name."""
    items_per_page = settings.SCHEDULER_CONFIG.EXECUTIONS_IN_PAGE
    num_jobs = registry.count(queue.connection)
    job_list: list[JobModel] = []

    if num_jobs == 0:
        return job_list, num_jobs, range(1, 1), {}

    last_page = ceil(num_jobs / items_per_page)
    page_range = range(1, last_page + 1)
    offset = items_per_page * (page - 1)
    scores = dict(registry.all_with_timestamps(queue.connection, offset, offset + items_per_page - 1))
    job_names = list(scores)
    jobs = JobModel.get_many(job_names, connection=queue.connection)
    registry.delete_many(queue.connection, [name for name, job in zip(job_names, jobs) if job is None])
    valid_jobs = [job for job in jobs if job is not None]

    return valid_jobs, num_jobs, page_range, scores


@never_cache
@staff_member_required
def list_registry_jobs(request: HttpRequest, queue_name: str, registry_name: str) -> HttpResponse:
    queue = get_queue(queue_name)
    try:
        registry = queue.get_registry(registry_name)
    except NoSuchRegistryError:
        return HttpResponseNotFound()
    title = registry_name.capitalize()
    page = int(request.GET.get("page", 1))
    job_list, num_jobs, page_range, scores = _get_registry_job_list(queue, registry, page)
    # A scheduled job's score is the time it is due; the other registries score by other things.
    scheduled_times = (
        {name: datetime.fromtimestamp(score, tz=UTC) for name, score in scores.items()}
        if isinstance(registry, ScheduledJobRegistry)
        else {}
    )

    context_data = {
        **admin.site.each_context(request),
        "queue": queue,
        "registry_name": registry_name,
        "registry": registry,
        "jobs": job_list,
        "call_strings": _call_strings(job_list),
        "scheduled_times": scheduled_times,
        "num_jobs": num_jobs,
        "page": page,
        "page_range": page_range,
        "job_status": title,
    }
    return render(request, "admin/scheduler/jobs.html", context_data)


@never_cache
@staff_member_required
def queue_workers(request: HttpRequest, queue_name: str) -> HttpResponse:
    queue = get_queue(queue_name)
    queue.clean_registries()

    all_workers = WorkerModel.all(queue.connection)
    worker_list = [worker for worker in all_workers if queue.name in worker.queue_names]

    context_data = {
        **admin.site.each_context(request),
        "queue": queue,
        "workers": worker_list,
    }
    return render(request, "admin/scheduler/queue_workers.html", context_data)


def _may_read_stats(request: HttpRequest) -> bool:
    """Whether the request is from a staff user, or has a token that `TOKEN_VALIDATION_METHOD` accepts."""
    auth_token = request.headers.get("Authorization")
    token_validation_func = settings.SCHEDULER_CONFIG.TOKEN_VALIDATION_METHOD
    return bool(
        request.user.is_staff
        or (auth_token and token_validation_func is not None and token_validation_func(auth_token))
    )


def stats_json(request: HttpRequest) -> JsonResponse | HttpResponseNotFound:
    if not _may_read_stats(request):
        return HttpResponseNotFound()
    return JsonResponse(get_statistics())


@never_cache
def metrics(request: HttpRequest) -> HttpResponse:
    """The figures of all queues, for Prometheus."""
    if not _may_read_stats(request):
        return HttpResponseNotFound()
    try:
        from prometheus_client import CollectorRegistry
        from prometheus_client.exposition import choose_encoder

        from scheduler.helpers.metrics import SchedulerCollector
    except ImportError as e:
        logger.warning(f"Metrics need the prometheus extra, `pip install django-tasks-scheduler[prometheus]`: {e}")
        return HttpResponseNotFound()

    registry = CollectorRegistry()
    registry.register(SchedulerCollector())
    encoder, content_type = choose_encoder(request.headers.get("Accept", ""))
    return HttpResponse(encoder(registry), content_type=content_type)


def _queue_address(queue_name: str) -> dict[str, Any]:
    """Returns where the queue's broker is, leaving out credentials."""
    connection_kwargs = get_queue(queue_name).connection.connection_pool.connection_kwargs
    config = settings.get_queue_configuration(queue_name)
    return {
        # A Unix socket has a path instead of a host, and the host behind sentinels is only known by its master name.
        "host": config.MASTER_NAME
        if config.SENTINELS
        else connection_kwargs.get("path") or connection_kwargs.get("host"),
        "port": None if config.SENTINELS else connection_kwargs.get("port"),
        "db": connection_kwargs.get("db"),
    }


@never_cache
@staff_member_required
def stats(request: HttpRequest) -> HttpResponse:
    statistics = get_statistics(run_maintenance_tasks=True)
    for queue_data in statistics["queues"]:
        queue_data["address"] = _queue_address(queue_data["name"])
    context_data = {**admin.site.each_context(request), **statistics}
    return render(request, "admin/scheduler/stats.html", context_data)


@dataclasses.dataclass
class QueueData:
    name: str
    queued_jobs: int
    oldest_job_timestamp: str | None
    scheduler_pid: int | None
    workers: int
    finished_jobs: int
    started_jobs: int
    failed_jobs: int
    scheduled_jobs: int
    canceled_jobs: int
    deferred_jobs: int


def get_statistics(run_maintenance_tasks: bool = False) -> dict[str, list[dict[str, Any]]]:
    queue_names = get_queue_names()
    queues: list[QueueData] = []
    queue_workers_count: dict[str, int] = dict.fromkeys(queue_names, 0)
    workers = get_all_workers()
    for worker in workers:
        for queue_name in worker.queue_names:
            if queue_name not in queue_workers_count:
                logger.warning(f"Worker {worker.name} is working on queue {queue_name} which is not defined")
                queue_workers_count[queue_name] = 0
            queue_workers_count[queue_name] += 1
    for queue_name in queue_names:
        try:
            queue = get_queue(queue_name, fail_fast=True)
            if run_maintenance_tasks:
                queue.clean_registries()

            # Raw access to the first item from left of the broker list.
            # This might not be accurate since new job can be added from the left
            # with `at_front` parameters.
            # Ideally rq should supports Queue.oldest_job

            last_job_name = queue.first_queued_job_name()
            last_job = JobModel.get(last_job_name, connection=queue.connection) if last_job_name else None
            if last_job and last_job.enqueued_at:
                oldest_job_timestamp = last_job.enqueued_at.isoformat()
            else:
                oldest_job_timestamp = None

            counts = queue.registry_counts()
            queue_data = QueueData(
                name=queue.name,
                queued_jobs=counts["queued"],
                oldest_job_timestamp=oldest_job_timestamp,
                scheduler_pid=queue.scheduler_pid,
                workers=queue_workers_count[queue.name],
                finished_jobs=counts["finished"],
                started_jobs=counts["active"],
                failed_jobs=counts["failed"],
                scheduled_jobs=counts["scheduled"],
                canceled_jobs=counts["canceled"],
                deferred_jobs=counts["deferred"],
            )
            queues.append(queue_data)
        except ConnectionErrorTypes as e:
            logger.error(f"Could not connect for queue {queue_name}: {e}")
            continue

    return {"queues": [dataclasses.asdict(q) for q in queues]}
