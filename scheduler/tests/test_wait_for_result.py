import subprocess
import sys
import threading
import time
from unittest import mock

from django.test import tag

from scheduler import wait_for_result
from scheduler.helpers.queues import get_queue
from scheduler.helpers.results import (
    JobCanceledError,
    JobFailedError,
    JobNotFoundError,
    JobResultError,
    JobWaitTimeoutError,
)
from scheduler.redis_models import JobModel, JobStatus
from scheduler.tests import conf  # noqa: F401
from scheduler.tests.jobs import failing_job, test_args_kwargs, test_job
from scheduler.tests.testtools import SchedulerBaseCase, run_worker_in_process
from scheduler.worker import create_worker


def wait_inside_a_job():
    job = get_queue("default").create_and_enqueue_job(test_job)
    try:
        wait_for_result(job, timeout=0)
    except JobWaitTimeoutError:
        return "timed out"


class WaitForResultTest(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")

    def _work(self, **kwargs) -> None:
        create_worker("default", name="worker", burst=True, with_scheduler=False, **kwargs).work()

    def test_finished__returns_the_value(self):
        job = self.queue.create_and_enqueue_job(test_job)
        nothing = self.queue.create_and_enqueue_job("scheduler.tests.jobs.enqueue_jobs")
        self._work()

        self.assertEqual(2, wait_for_result(job, timeout=1))
        self.assertIsNone(wait_for_result(nothing, timeout=1))

    def test_failed__raises_with_the_traceback(self):
        job = self.queue.create_and_enqueue_job(failing_job)
        self._work()

        with self.assertRaises(JobFailedError) as cm:
            wait_for_result(job, timeout=1)

        self.assertIn("ValueError", cm.exception.exc_string)
        self.assertEqual(job.name, cm.exception.job_name)
        self.assertIn(job.name, str(cm.exception))

    def test_canceled_or_stopped__raises(self):
        canceled = self.queue.create_and_enqueue_job(test_job)
        self.queue.cancel_job(canceled.name)
        stopped = self.queue.create_and_enqueue_job(test_job)
        stopped.prepare_for_execution("worker", self.queue.active_job_registry, self.queue.connection)
        self.queue.job_handle_failure(JobStatus.STOPPED, stopped, "stopped")
        for job in (canceled, stopped):
            with self.subTest(job.name), self.assertRaises(JobCanceledError):
                wait_for_result(job, timeout=1)

    def test_not_done_in_time__raises_and_leaves_the_job_alone(self):
        job = self.queue.create_and_enqueue_job(test_job)
        started = time.monotonic()

        with self.assertRaises(JobWaitTimeoutError):
            wait_for_result(job, timeout=0.3)

        self.assertTrue(0.3 <= time.monotonic() - started < 1)
        self.assertTrue(self.queue.queued_job_registry.exists(self.queue.connection, job.name))

    def test_deleted_while_waiting__raises(self):
        job = self.queue.create_and_enqueue_job(test_job)
        timer = threading.Timer(0.2, lambda: job.delete(self.queue.connection))
        timer.start()
        self.addCleanup(timer.join)

        with self.assertRaises(JobNotFoundError):
            wait_for_result(job, timeout=5)

    def test_result_expired__raises(self):
        job = self.queue.create_and_enqueue_job(test_job)
        self._work()
        self.queue.connection.delete(f":job-results:{job.name}:")

        with self.assertRaises(JobNotFoundError):
            wait_for_result(job, timeout=1)

    def test_errors_share_a_base_class(self):
        for error in (JobFailedError, JobCanceledError, JobWaitTimeoutError, JobNotFoundError):
            self.assertTrue(issubclass(error, JobResultError))

    def test_requeued_job__waits_for_the_new_run(self):
        job = self.queue.create_and_enqueue_job(failing_job)
        self._work()
        job = JobModel.get(job.name, self.queue.connection)
        job.func_name = "scheduler.tests.jobs.test_job"
        self.queue.enqueue_job(job)

        with self.assertRaises(JobWaitTimeoutError):  # not the old failure
            wait_for_result(job, timeout=0)
        self._work()
        self.assertEqual(2, wait_for_result(job, timeout=1))

    def test_result_that_is_not_kept__raises_right_away(self):
        job = self.queue.create_and_enqueue_job(test_job, result_ttl=0)
        with self.assertRaises(ValueError):
            wait_for_result(job, timeout=None)

    def test_synchronous_queue(self):
        job = get_queue("async").create_and_enqueue_job(test_args_kwargs, args=("a",))
        self.assertEqual("test_args_kwargs('a')", wait_for_result(job, timeout=0))

    def test_other_connection(self):
        other = get_queue("test3").connection  # another database
        queue = type(self.queue)(connection=other, name="default")
        job = queue.create_and_enqueue_job(test_job)

        with self.assertRaises(JobNotFoundError):
            wait_for_result(job, timeout=0)
        with self.assertRaises(JobWaitTimeoutError):
            wait_for_result(job, timeout=0, connection=other)

    def test_inside_a_job__warns(self):
        job = self.queue.create_and_enqueue_job(wait_inside_a_job)
        with self.assertLogs("scheduler", "WARNING") as logs:
            self._work(fork_job_execution=False)

        self.assertEqual("timed out", wait_for_result(job, timeout=1))
        self.assertIn("inside job", "".join(logs.output))

    def test_polls_less_often_the_longer_it_waits(self):
        job = self.queue.create_and_enqueue_job(test_job)
        clock = [0.0]
        sleeps = []

        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds

        with (
            mock.patch("scheduler.helpers.results.time.sleep", side_effect=sleep),
            mock.patch("scheduler.helpers.results.time.monotonic", side_effect=lambda: clock[0]),
            self.assertRaises(JobWaitTimeoutError),
        ):
            wait_for_result(job, timeout=3)

        self.assertEqual([0.1, 0.2, 0.4, 0.8, 1.0, 0.5], [round(seconds, 5) for seconds in sleeps])

    def test_importing_the_package_does_not_need_django_to_be_set_up(self):
        code = "import scheduler; scheduler.wait_for_result; scheduler.job"
        subprocess.run([sys.executable, "-c", code], check=True, env={"PYTHONPATH": ":".join(sys.path)})


@tag("multiprocess")
class WaitForResultMultiprocessTest(SchedulerBaseCase):
    def test_waits_for_a_worker_in_another_process(self):
        process, _ = run_worker_in_process("django_tasks_scheduler_test")
        self.addCleanup(process.join)
        self.addCleanup(process.kill)

        job = get_queue("django_tasks_scheduler_test").create_and_enqueue_job("scheduler.tests.jobs.two_seconds_job")

        self.assertIsNone(wait_for_result(job, timeout=10))
