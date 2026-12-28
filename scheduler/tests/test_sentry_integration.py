import importlib
import unittest
from typing import Any

from scheduler import chain, step
from scheduler.helpers.queues import Queue, get_queue
from scheduler.management.commands.scheduler_worker import register_sentry
from scheduler.redis_models import JobModel, JobStatus
from scheduler.tests import conf  # noqa: F401  -- applies FAKEREDIS=True when running this module alone
from scheduler.tests.jobs import failing_job, test_job
from scheduler.tests.testtools import SchedulerBaseCase
from scheduler.worker import Worker, create_worker

try:
    import sentry_sdk
    from sentry_sdk import integrations as sentry_integrations
    from sentry_sdk.consts import VERSION
    from sentry_sdk.transport import Transport

    SENTRY_SDK_INSTALLED = True
    SENTRY_SDK_MAJOR = int(VERSION.split(".")[0])
except ImportError:
    SENTRY_SDK_INSTALLED = False
    SENTRY_SDK_MAJOR = 0
    Transport = object

FAILING_JOB = "scheduler.tests.jobs.failing_job"
TEST_JOB = "scheduler.tests.jobs.test_job"


@unittest.skipUnless(SENTRY_SDK_INSTALLED, "sentry-sdk is not installed (it is the optional `sentry` extra)")
class SentryIntegrationImportTest(unittest.TestCase):
    def test_the_integration_module_can_be_imported(self) -> None:
        """`register_sentry` swallows ImportError, so an unimportable integration is invisible at runtime.

        It pointed at `scheduler.timeouts`, a module that does not exist, so every `scheduler_worker
        --sentry-dsn` run reported "Sentry SDK not installed" and sent nothing, SDK installed or not.
        """
        module = importlib.import_module("scheduler.helpers.sentry_integration")

        self.assertTrue(hasattr(module, "SentryIntegration"))


class RecordingTransport(Transport):
    """Keeps what the SDK would have sent, so the tests cover the real SDK up to the network."""

    def __init__(self, options: dict[str, Any] | None = None) -> None:
        super().__init__(options)
        self.items: list[tuple[str | None, Any]] = []

    def capture_envelope(self, envelope: Any) -> None:
        self.items.extend((item.type, item.payload.json) for item in envelope.items)

    def events(self) -> list[dict[str, Any]]:
        return [payload for item_type, payload in self.items if item_type == "event"]

    def traces(self) -> list[dict[str, Any]]:
        """Root spans as name/op/origin/source/trace_id: SDK 2 sends transactions, SDK 3 streams spans."""
        res = []
        for item_type, payload in self.items:
            if item_type == "transaction":
                context = payload["contexts"]["trace"]
                res.append(
                    {
                        "name": payload["transaction"],
                        "op": context["op"],
                        "origin": context["origin"],
                        "source": payload["transaction_info"]["source"],
                        "trace_id": context["trace_id"],
                    }
                )
            elif item_type == "span":
                for span in payload["items"]:
                    if not span["is_segment"]:
                        continue
                    attributes = {k: v["value"] for k, v in span["attributes"].items()}
                    res.append(
                        {
                            "name": span["name"],
                            "op": attributes.get("sentry.op"),
                            "origin": attributes.get("sentry.origin"),
                            "source": attributes.get("sentry.segment.name.source"),
                            "trace_id": span["trace_id"],
                        }
                    )
        return res


@unittest.skipUnless(SENTRY_SDK_INSTALLED, "sentry-sdk is not installed (it is the optional `sentry` extra)")
class SentryIntegrationTest(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        # `setup_once` patches these classes for the life of the process; undo it so other tests run unpatched.
        for cls, name in (
            (Worker, "worker_perform_job"),
            (Worker, "handle_exception"),
            (Queue, "enqueue_job"),
            (Queue, "_prepare_new_job"),
        ):
            self.addCleanup(setattr, cls, name, getattr(cls, name))
        self.addCleanup(sentry_integrations._processed_integrations.discard, "rq")
        self.addCleanup(sentry_integrations._installed_integrations.discard, "rq")
        self.addCleanup(sentry_sdk.get_global_scope().set_client, None)

        self.sampling_contexts: list[dict[str, Any]] = []
        self.transport = RecordingTransport()
        register_sentry(
            "https://key@sentry.invalid/1",
            transport=self.transport,
            traces_sampler=self._sample,
            # Only the scheduler's own integration: the default ones patch Django, logging and more, for good.
            default_integrations=False,
            auto_enabling_integrations=False,
        )

    def _sample(self, sampling_context: dict[str, Any]) -> float:
        self.sampling_contexts.append(sampling_context)
        return 1.0

    def _run_worker(self) -> None:
        create_worker("default", burst=True, fork_job_execution=False, with_scheduler=False).work()
        sentry_sdk.flush()

    def test_a_job_still_runs(self) -> None:
        """Tracing took a weak reference to the job, which `JobModel` doesn't support: every job crashed."""
        queue = get_queue("default")
        job = queue.create_and_enqueue_job(test_job)

        self._run_worker()

        self.assertEqual(JobStatus.FINISHED, JobModel.get(job.name, connection=queue.connection).status)

    def test_a_failing_job_is_reported_once_with_its_details(self) -> None:
        job = get_queue("default").create_and_enqueue_job(failing_job)

        self._run_worker()

        events = self.transport.events()
        self.assertEqual(1, len(events))
        self.assertEqual("ValueError", events[0]["exception"]["values"][-1]["type"])
        self.assertEqual(
            {"type": "rq", "handled": False},
            {k: events[0]["exception"]["values"][-1]["mechanism"][k] for k in ("type", "handled")},
        )
        self.assertEqual(job.name, events[0]["extra"]["job"]["name"])
        self.assertEqual(FAILING_JOB, events[0]["extra"]["job"]["func_name"])

    def test_a_job_run_is_traced(self) -> None:
        get_queue("default").create_and_enqueue_job(test_job)

        self._run_worker()

        traces = self.transport.traces()
        self.assertEqual([TEST_JOB], [trace["name"] for trace in traces])
        self.assertEqual("queue.process" if SENTRY_SDK_MAJOR >= 3 else "queue.task.rq", traces[0]["op"])
        self.assertEqual("auto.queue.rq", traces[0]["origin"])
        self.assertEqual("task", traces[0]["source"])
        self.assertEqual([], self.transport.events())

    def test_the_traces_sampler_receives_the_job(self) -> None:
        job = get_queue("default").create_and_enqueue_job(test_job)

        self._run_worker()

        self.assertEqual([job.name], [context["rq_job"].name for context in self.sampling_contexts])

    def test_a_job_continues_the_trace_it_was_enqueued_in(self) -> None:
        start = sentry_sdk.start_span if SENTRY_SDK_MAJOR >= 3 else sentry_sdk.start_transaction
        with start(name="enqueuing"):
            get_queue("default").create_and_enqueue_job(test_job)

        self._run_worker()

        trace_ids = {trace["name"]: trace["trace_id"] for trace in self.transport.traces()}
        self.assertEqual({"enqueuing", TEST_JOB}, set(trace_ids))
        self.assertEqual(trace_ids["enqueuing"], trace_ids[TEST_JOB])

    def test_the_jobs_of_a_chain_continue_the_trace_they_were_enqueued_in(self) -> None:
        start = sentry_sdk.start_span if SENTRY_SDK_MAJOR >= 3 else sentry_sdk.start_transaction
        with start(name="enqueuing"):
            chain(step(test_job), step(test_job))

        self._run_worker()

        traces = self.transport.traces()
        self.assertEqual(3, len(traces))
        self.assertEqual(1, len({trace["trace_id"] for trace in traces}))

    def test_enqueuing_leaves_the_callers_meta_alone(self) -> None:
        """`@job(meta=...)` passes the same dict on every `delay()`, so headers added to it reach later jobs."""
        meta = {"key": "value"}
        start = sentry_sdk.start_span if SENTRY_SDK_MAJOR >= 3 else sentry_sdk.start_transaction
        with start(name="enqueuing"):
            get_queue("default").create_and_enqueue_job(test_job, meta=meta)

        self.assertEqual({"key": "value"}, meta)

    def test_jobs_enqueued_separately_do_not_share_a_trace(self) -> None:
        get_queue("default").create_and_enqueue_job(test_job)
        get_queue("default").create_and_enqueue_job(test_job)

        self._run_worker()

        self.assertEqual(2, len({trace["trace_id"] for trace in self.transport.traces()}))
