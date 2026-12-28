from enum import Enum
from html import escape

from django.contrib import admin, messages
from django.contrib.admin.views.decorators import staff_member_required
from django.http import HttpRequest, HttpResponse
from django.http.response import HttpResponseBadRequest
from django.shortcuts import redirect, render
from django.views.decorators.cache import never_cache

from scheduler.helpers.queues import InvalidJobOperation
from scheduler.redis_models import Result
from scheduler.settings import logger
from scheduler.views.helpers import _find_job
from scheduler.worker.commands import StopJobCommand, send_command


class JobDetailAction(str, Enum):
    DELETE = "delete"
    ENQUEUE = "enqueue"
    REQUEUE = "requeue"
    CANCEL = "cancel"


@never_cache
@staff_member_required
def job_detail(request: HttpRequest, job_name: str) -> HttpResponse:
    queue, job = _find_job(job_name)
    if job is None or queue is None:
        messages.warning(request, f"Job {escape(job_name)} does not exist, maybe its TTL has passed")
        return redirect("queues_home")
    try:
        _ = job.func_name
        data_is_valid = True
    except Exception:
        data_is_valid = False

    try:
        last_result = Result.fetch_latest(queue.connection, job.name)
    except AttributeError:
        last_result = None

    waiting_on, dependents = queue.related_job_names(job.name)
    context_data = {
        **admin.site.each_context(request),
        "job": job,
        "waiting_on": waiting_on,
        "dependents": dependents,
        "last_result": last_result,
        "results": Result.all(connection=queue.connection, parent=job.name),
        "queue": queue,
        "data_is_valid": data_is_valid,
    }
    return render(request, "admin/scheduler/job_detail.html", context_data)


@never_cache
@staff_member_required
def job_action(request: HttpRequest, job_name: str, action: str) -> HttpResponse:
    queue, job = _find_job(job_name)
    if job is None or queue is None:
        messages.warning(request, f"Job {escape(job_name)} does not exist, maybe its TTL has passed")
        return redirect("queues_home")
    if action not in [item.value for item in JobDetailAction]:
        return HttpResponseBadRequest(f"Action {escape(action)} is not supported")

    if request.method != "POST":
        context_data = {
            **admin.site.each_context(request),
            "job": job,
            "queue": queue,
            "action": action,
        }
        return render(request, "admin/scheduler/single_job_action.html", context_data)

    try:
        if action == JobDetailAction.DELETE:
            queue.delete_job(job.name)
            messages.info(request, f"You have successfully deleted {job.name}")
            return redirect("queue_registry_jobs", queue.name, "queued")
        elif action in (JobDetailAction.ENQUEUE, JobDetailAction.REQUEUE):
            queue.delete_job(job.name, expire_job_model=False)
            job.attempt = 0  # requeued by hand, so it gets all its retries again
            queue.enqueue_job(job)
            messages.info(request, f"You have successfully enqueued {job.name}")
            return redirect("job_details", job_name)
        elif action == JobDetailAction.CANCEL:
            if job.worker_name is not None:  # a job that has not started has no worker to stop it
                send_command(
                    connection=queue.connection, command=StopJobCommand(job_name=job.name, worker_name=job.worker_name)
                )
            queue.cancel_job(job.name)
            messages.info(request, f"You have successfully cancelled {job.name}")
            return redirect("job_details", job_name)
    except InvalidJobOperation as e:
        logger.warning(f"Could not perform action: {e}")
        messages.warning(request, f"Could not perform action: {e}")
    return redirect("job_details", job_name)
