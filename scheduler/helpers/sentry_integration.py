from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from importlib import import_module
from typing import TYPE_CHECKING, Any

import sentry_sdk
from sentry_sdk.consts import OP, VERSION
from sentry_sdk.integrations import Integration, _check_minimum_version
from sentry_sdk.utils import (
    capture_internal_exceptions,
    ensure_integration_enabled,
    event_from_exception,
    parse_version,
)

import scheduler
from scheduler.helpers.queues import Queue
from scheduler.helpers.timeouts import JobTimeoutException
from scheduler.redis_models import JobModel
from scheduler.types import PipelineType
from scheduler.worker import Worker

if TYPE_CHECKING:
    # `sentry_sdk._types` defines these under `TYPE_CHECKING` only; importing them at runtime raises
    # ImportError, which `register_sentry` used to swallow as "Sentry SDK not installed".
    from sentry_sdk._types import Event, EventProcessor, ExcInfo

# SDK 3 replaced transactions with streamed spans, and removed `sentry_sdk.tracing`.
SENTRY_SDK_MAJOR = int(VERSION.split(".")[0])

# The SDK, untyped: for calls that exist in, or have the signature of, only one of the supported major versions.
_versioned_sdk: Any = sentry_sdk


class SentryIntegration(Integration):
    identifier = "rq"
    origin = f"auto.queue.{identifier}"

    @staticmethod
    def setup_once() -> None:
        version = parse_version(scheduler.__version__)
        _check_minimum_version(SentryIntegration, version)

        old_perform_job = Worker.worker_perform_job

        @ensure_integration_enabled(SentryIntegration, old_perform_job)
        def sentry_patched_perform_job(self: Any, job: JobModel, queue: Queue) -> bool:
            with _versioned_sdk.new_scope() as scope:
                scope.clear_breadcrumbs()
                scope.add_event_processor(_make_event_processor(job))

                with _trace_job(job, queue):
                    rv = old_perform_job(self, job, queue)

            if self._is_job_execution_process:
                # We're inside the forked job execution process, which is about to call `os._exit`.
                # Make sure that our events get sent out.
                sentry_sdk.get_client().flush()

            return rv

        Worker.worker_perform_job = sentry_patched_perform_job  # type: ignore[method-assign]

        old_handle_exception = Worker.handle_exception

        def sentry_patched_handle_exception(self: Worker, job: Any, *exc_info: Any, **kwargs: Any) -> Any:
            retry = hasattr(job, "retries_left") and job.retries_left and job.retries_left > 0
            failed = job.is_failed
            if failed and not retry:
                _capture_exception(exc_info)

            return old_handle_exception(self, job, *exc_info, **kwargs)

        Worker.handle_exception = sentry_patched_handle_exception  # type: ignore[method-assign]

        old_enqueue_job = Queue.enqueue_job

        @ensure_integration_enabled(SentryIntegration, old_enqueue_job)
        def sentry_patched_enqueue_job(
            self: Queue, job_model: Any, pipeline: PipelineType | None = None, at_front: bool = False
        ) -> Any:
            _add_trace_headers(job_model)
            return old_enqueue_job(self, job_model, pipeline=pipeline, at_front=at_front)

        Queue.enqueue_job = sentry_patched_enqueue_job  # type: ignore[method-assign]

        old_prepare_new_job = Queue._prepare_new_job

        @ensure_integration_enabled(SentryIntegration, old_prepare_new_job)
        def sentry_patched_prepare_new_job(self: Queue, job: JobModel) -> None:
            _add_trace_headers(job)
            old_prepare_new_job(self, job)

        Queue._prepare_new_job = sentry_patched_prepare_new_job  # type: ignore[method-assign]

        _ignore_logger("rq.worker")


def _add_trace_headers(job: Any) -> None:
    """Has the job continue the current trace, if any, when it runs."""
    scope = sentry_sdk.get_current_scope()
    if scope.span is not None:
        # A new dict, not an update in place: assigning marks the field as changed, without which an already saved job
        # doesn't write it.
        headers = dict(scope.iter_trace_propagation_headers())
        job.meta = {**job.meta, "_sentry_trace_headers": headers}


def _trace_job(job: JobModel, queue: Queue) -> AbstractContextManager[None]:
    """Context manager tracing a job run, continuing the trace the job was enqueued in, if any."""
    # `JobModel.meta` is typed `dict[str, str]`, but the headers are stored in it as a nested dict.
    meta: dict[str, Any] = job.meta
    headers: dict[str, Any] = meta.get("_sentry_trace_headers") or {}
    if SENTRY_SDK_MAJOR >= 3:
        return _trace_job_as_span(job, queue, headers)
    return _trace_job_as_transaction(job, headers)


@contextmanager
def _trace_job_as_span(job: JobModel, queue: Queue, headers: dict[str, Any]) -> Iterator[None]:
    """Sentry SDK 3."""
    from sentry_sdk.consts import SPANDATA
    from sentry_sdk.traces import SegmentNameSource

    sentry_sdk.continue_trace(headers)
    _versioned_sdk.get_current_scope().set_custom_sampling_context({"rq_job": job})
    with sentry_sdk.start_span(
        name=job.func_name,
        attributes={
            "sentry.op": OP.QUEUE_PROCESS,
            "sentry.origin": SentryIntegration.origin,
            "sentry.segment.name.source": SegmentNameSource.TASK,
            SPANDATA.MESSAGING_MESSAGE_ID: job.name,
            SPANDATA.MESSAGING_DESTINATION_NAME: queue.name,
            "code.function.name": job.func_name,
        },
        parent_span=None,
    ):
        yield


@contextmanager
def _trace_job_as_transaction(job: JobModel, headers: dict[str, Any]) -> Iterator[None]:
    """Sentry SDK 2."""
    from sentry_sdk.tracing import TransactionSource

    transaction = _versioned_sdk.continue_trace(
        headers,
        op=OP.QUEUE_TASK_RQ,
        name=job.func_name,
        source=TransactionSource.TASK,
        origin=SentryIntegration.origin,
    )
    with _versioned_sdk.start_transaction(transaction, custom_sampling_context={"rq_job": job}):
        yield


def _ignore_logger(name: str) -> None:
    """Keep a logger's records out of events and breadcrumbs. SDK 3 gave `ignore_logger` another meaning."""
    sentry_logging: Any = import_module("sentry_sdk.integrations.logging")

    if SENTRY_SDK_MAJOR >= 3:
        sentry_logging.ignore_logger_for_events(name)
    else:
        sentry_logging.ignore_logger(name)


def _make_event_processor(job: JobModel) -> "EventProcessor":
    # Holds the job itself: `JobModel` has slots and no `__weakref__`, so `weakref.ref(job)` raises. The
    # processor lives on the scope of a single job run, so it doesn't keep the job alive for long.
    def event_processor(event: "Event", hint: dict[str, Any]) -> "Event":
        with capture_internal_exceptions():
            extra = event.setdefault("extra", {})
            extra["job"] = job.serialize()

        if "exc_info" in hint:
            with capture_internal_exceptions():
                if issubclass(hint["exc_info"][0], JobTimeoutException):
                    event["fingerprint"] = ["django-tasks-scheduler", "JobTimeoutException", job.func_name]

        return event

    return event_processor


def _capture_exception(exc_info: "ExcInfo", **kwargs: Any) -> None:
    # SDK 3 reads the client's options itself, and no longer accepts them.
    options: dict[str, Any] = {} if SENTRY_SDK_MAJOR >= 3 else {"client_options": sentry_sdk.get_client().options}

    event, hint = event_from_exception(exc_info, mechanism={"type": "rq", "handled": False}, **options)

    sentry_sdk.capture_event(event, hint=hint)
