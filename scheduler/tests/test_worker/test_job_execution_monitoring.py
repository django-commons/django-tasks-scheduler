"""The worker must kill a job execution process that hangs past its timeout.

The monitor loop runs in the parent, and the only copy of the job it has is the one it
dequeued before forking. `started_at` is recorded by the child, in its own copy and in the
broker, so the parent's copy never has one - the loop has nothing to measure the job's
working time from but the fork itself.
"""

import signal
from datetime import timedelta
from unittest import mock

from django.core import mail
from django.test import override_settings

from scheduler.helpers.callback import Callback
from scheduler.helpers.queues import get_queue
from scheduler.helpers.timeouts import JobExecutionMonitorTimeoutException
from scheduler.helpers.utils import utcnow
from scheduler.models import TaskType
from scheduler.redis_models import JobModel, JobStatus, WorkerModel
from scheduler.tests import conf  # noqa: F401
from scheduler.tests.jobs import long_job
from scheduler.tests.testtools import SchedulerBaseCase, task_factory
from scheduler.worker import create_worker

JOB_EXECUTION_PROCESS_PID = 424242


def seen(exception):
    pass


def failure_callback_with_exc_info(job, connection, exc_type, exc_value, traceback):
    seen(exc_value)


class _Clock:
    """A stand-in for `utcnow` that only moves when a test moves it."""

    def __init__(self) -> None:
        self.now = utcnow()

    def __call__(self):
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class JobExecutionMonitoringTest(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")
        self.worker = create_worker("default", name="test-monitoring", burst=True, with_scheduler=False)
        self.worker.worker_start()
        self.worker._model.job_execution_process_pid = JOB_EXECUTION_PROCESS_PID
        self.clock = _Clock()
        self.working_time_seen_by_the_broker = None

    def _enqueue_job(self, timeout: int) -> JobModel:
        job = self.queue.create_and_enqueue_job(long_job, timeout=timeout)
        self.assertIsNone(job.started_at, "test setup: the parent's copy should have no started_at")
        return job

    def _monitor(self, job: JobModel, hangs_for: list[float]):
        """Run the real monitor loop against a child that outlives one wait per entry in `hangs_for`.

        Only the two things the parent cannot do in a test are replaced: waiting on a real
        pid, and killing one. Each hanging wait burns its seconds on the clock and reports the
        child still running, which is what the death penalty around it does in production; a
        final wait lets the loop finish if the child was never killed.
        """

        def still_running(seconds: float):
            def wait():
                self.clock.advance(seconds)
                raise JobExecutionMonitorTimeoutException("job execution process still running")

            return wait

        def gone():
            # Read back what the loop published, before the loop resets it on the way out.
            model = WorkerModel.get(self.worker.name, connection=self.queue.connection)
            self.working_time_seen_by_the_broker = model.current_job_working_time
            return JOB_EXECUTION_PROCESS_PID, 0

        waits = iter([still_running(seconds) for seconds in hangs_for] + [gone])

        with (
            mock.patch.object(self.worker, "_kill_job_execution_process") as kill,
            mock.patch.object(self.worker, "_wait_for_job_execution_process", side_effect=lambda: next(waits)()),
            mock.patch("scheduler.worker.worker.utcnow", self.clock),
        ):
            self.worker.monitor_job_execution_process(job, self.queue)
        return kill

    def _reload(self, job: JobModel) -> JobModel:
        return JobModel.get(job.name, connection=self.queue.connection)

    def test_a_child_still_running_past_its_timeout_is_killed(self):
        job = self._enqueue_job(timeout=60)

        kill = self._monitor(job, hangs_for=[121])  # past timeout + 60

        kill.assert_called_once()

    def test_time_hung_accumulates_across_monitoring_intervals(self):
        # The real shape of it: the monitor wakes every job_monitoring_interval seconds, and
        # no single wait is longer than the timeout. The deadline is only reached by adding
        # them up, so the clock has to run from the fork and not from the current wait.
        job = self._enqueue_job(timeout=60)

        kill = self._monitor(job, hangs_for=[30, 30, 30, 31])  # 121 total, no single wait past 60

        kill.assert_called_once()
        self.assertEqual(121.0, self.working_time_seen_by_the_broker)

    def test_the_job_a_killed_child_was_running_is_marked_failed(self):
        job = self._enqueue_job(timeout=60)

        self._monitor(job, hangs_for=[121])

        self.assertEqual(JobStatus.FAILED, self._reload(job).status)

    def test_the_working_time_is_published_to_the_broker_while_the_child_runs(self):
        # The admin and the worker's own kill decision both read this. Left at 0, a hung
        # child looks idle and can never outstay its timeout.
        job = self._enqueue_job(timeout=600)

        self._monitor(job, hangs_for=[45])

        self.assertEqual(45.0, self.working_time_seen_by_the_broker)

    def test_a_child_within_its_timeout_is_left_alone(self):
        job = self._enqueue_job(timeout=600)

        kill = self._monitor(job, hangs_for=[121])

        kill.assert_not_called()

    def test_a_job_with_no_timeout_is_never_killed(self):
        job = self._enqueue_job(timeout=-1)

        kill = self._monitor(job, hangs_for=[60 * 60 * 24])

        kill.assert_not_called()

    def _active_score(self, job: JobModel) -> float | None:
        return self.queue.connection.zscore(self.queue.active_job_registry.key, job.name)

    def test_a_running_job_with_no_timeout_is_kept_out_of_the_abandoned_jobs(self):
        job = self._enqueue_job(timeout=-1)
        self.queue.active_job_registry.add(self.queue.connection, job.name, self.clock.now.timestamp() + 1)

        self._monitor(job, hangs_for=[30, 30])

        self.assertEqual(self.clock.now.timestamp() + self.worker.job_monitoring_interval + 60, self._active_score(job))

    def test_monitoring_does_not_put_a_finished_job_back_in_the_active_registry(self):
        job = self._enqueue_job(timeout=-1)

        self._monitor(job, hangs_for=[30])

        self.assertIsNone(self._active_score(job))

    def test_monitoring_leaves_the_expiry_of_a_job_with_a_timeout_alone(self):
        job = self._enqueue_job(timeout=600)
        self.queue.active_job_registry.add(self.queue.connection, job.name, 12345)

        self._monitor(job, hangs_for=[30])

        self.assertEqual(12345, self._active_score(job))

    def _monitor_dying_child(self, job: JobModel) -> None:
        """Run the monitor loop against a child that is killed while running `job`."""
        job_in_child = self._reload(job)
        job_in_child.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.queue.connection)
        with mock.patch.object(
            self.worker, "_wait_for_job_execution_process", return_value=(JOB_EXECUTION_PROCESS_PID, signal.SIGKILL)
        ):
            self.worker.monitor_job_execution_process(job, self.queue)

    def test_a_dead_child_counts_as_a_failed_run_of_its_task(self):
        """#450"""
        task = task_factory(TaskType.CRON)
        job = self._reload(JobModel.get(task.job_name, connection=self.queue.connection))
        self.queue.scheduled_job_registry.delete(self.queue.connection, job.name)

        with override_settings(ADMINS=["admin@example.com"]):
            self._monitor_dying_child(job)

        task.refresh_from_db()
        self.assertEqual(1, task.failed_runs)
        self.assertIsNotNone(task.last_failed_run)
        self.assertEqual(1, len(mail.outbox))
        self.assertNotEqual(job.name, task.job_name)
        self.assertTrue(task.is_scheduled())
        self.assertEqual(JobStatus.FAILED, self._reload(job).status)

    def test_a_dead_child_calls_the_failure_callback_as_an_exception_would(self):
        job = self.queue.create_and_enqueue_job(long_job, on_failure=Callback(failure_callback_with_exc_info))
        with mock.patch("scheduler.tests.test_worker.test_job_execution_monitoring.seen") as seen_exceptions:
            self._monitor_dying_child(job)

        seen_exceptions.assert_called_once()
        self.assertIn("signal 9", str(seen_exceptions.call_args.args[0]))

    def test_a_failing_callback_does_not_stop_the_worker(self):
        job = self.queue.create_and_enqueue_job(long_job, on_failure=Callback(failure_callback_with_exc_info))
        with mock.patch(
            "scheduler.tests.test_worker.test_job_execution_monitoring.seen", side_effect=ValueError("callback")
        ):
            self._monitor_dying_child(job)

        self.assertEqual(JobStatus.FAILED, self._reload(job).status)
