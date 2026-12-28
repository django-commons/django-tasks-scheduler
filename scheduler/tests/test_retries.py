import json
import os
import signal
import tempfile
from unittest import mock

from django.core.exceptions import ValidationError
from django.core.management import call_command
from django.test import SimpleTestCase
from django.urls import reverse

from scheduler import Retry, job, wait_for_result
from scheduler.helpers.callback import Callback
from scheduler.helpers.queues import get_current_job, get_queue
from scheduler.helpers.utils import current_timestamp, utcnow
from scheduler.models import Task, TaskType
from scheduler.redis_models import JobModel, JobStatus, Result
from scheduler.tests.jobs import failing_job, test_job
from scheduler.tests.testtools import SchedulerBaseCase, requires_forking_worker, task_factory
from scheduler.worker import create_worker


def succeed_on_third_attempt():
    attempt = get_current_job().attempt
    if attempt < 2:
        raise ValueError(f"attempt {attempt}")
    return "done"


def die_on_first_attempt():
    if get_current_job().attempt == 0:
        os.kill(os.getpid(), signal.SIGKILL)
    return "survived"


def cancel_itself_and_fail():
    get_queue("default").cancel_job(get_current_job().name)
    raise ValueError


def delete_itself_and_fail():
    get_queue("default").delete_job(get_current_job().name)
    raise ValueError


def count_failure(job, connection, *args):
    connection.incr("failures")


def count_success(job, connection, result):
    connection.incr("successes")


def failing_success_callback(job, connection, result):
    raise ValueError("callback")


TWO_RETRIES = Retry(max=2)


class RetryTest(SimpleTestCase):
    def test_intervals(self):
        self.assertEqual([0], Retry(max=1).intervals)
        self.assertEqual([5], Retry(max=3, intervals=5).intervals)
        self.assertEqual([1, 2], Retry(max=3, intervals=(1, 2)).intervals)

    def test_invalid(self):
        for kwargs in (
            {"max": 0},
            {"max": -1},
            {"max": True},
            {"max": "3"},
            {"max": 1, "intervals": []},
            {"max": 1, "intervals": -1},
            {"max": 1, "intervals": [1, -1]},
            {"max": 1, "intervals": "10"},
            {"max": 1, "intervals": [1.5]},
        ):
            with self.subTest(kwargs), self.assertRaises(ValueError):
                Retry(**kwargs)


class RetriesTestCase(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")
        self.connection = self.queue.connection

    def _enqueue(self, func, retry=TWO_RETRIES, **kwargs) -> JobModel:
        return self.queue.create_and_enqueue_job(
            func, retry=retry, on_failure=Callback(count_failure), on_success=Callback(count_success), **kwargs
        )

    def _start(self, job: JobModel) -> None:
        """Takes the job from the queue and starts it, as a worker does."""
        self.connection.zrem(self.queue.queued_job_registry.key, job.name)
        job.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.connection)

    def _work(self, **kwargs) -> None:
        worker = create_worker("default", name="worker", burst=True, with_scheduler=False, **kwargs)
        worker.work()

    def _reload(self, job: JobModel) -> JobModel:
        return JobModel.get(job.name, self.connection)

    def _calls(self) -> tuple[int, int]:
        return int(self.connection.get("failures") or 0), int(self.connection.get("successes") or 0)

    def _registries(self, job: JobModel) -> list[str]:
        return [
            name for name in self.queue.REGISTRIES if self.queue.get_registry(name).exists(self.connection, job.name)
        ]


class TestRetries(RetriesTestCase):
    def test_success_after_failures(self):
        job = self._enqueue(succeed_on_third_attempt)
        self._work()

        self.assertEqual("done", wait_for_result(job, timeout=0))
        self.assertEqual((0, 1), self._calls())
        self.assertEqual(2, self._reload(job).attempt)

    def test_all_attempts_fail(self):
        job = self._enqueue(failing_job)
        self._work()

        self.assertEqual(JobStatus.FAILED, self._reload(job).status)
        self.assertEqual(["failed"], self._registries(job))
        self.assertEqual((1, 0), self._calls())
        results = Result.all(self.connection, job.name)
        self.assertEqual(3, len(results))
        for result in results:
            self.assertIn("ValueError", result.exc_string)
            self.assertEqual("worker", result.worker_name)
        self.assertEqual(b"3", self.connection.hget(self.queue.totals_key, "failed"))

    def test_without_retries__fails_at_once(self):
        job = self._enqueue(failing_job, retry=None)
        self._work()

        self.assertEqual(1, len(Result.all(self.connection, job.name)))
        self.assertEqual((1, 0), self._calls())

    def test_delays__last_one_repeats(self):
        job = self._enqueue(failing_job, retry=Retry(max=3, intervals=[10, 60]))
        for attempt, delay in enumerate((10, 60, 60), start=1):
            self._work()
            job = self._reload(job)
            self.assertEqual((JobStatus.SCHEDULED, attempt), (job.status, job.attempt))
            self.assertIsNone(job.started_at)
            self.assertIsNone(job.worker_name)
            self.assertEqual(["scheduled"], self._registries(job))
            due = self.queue.scheduled_job_registry.get_scheduled_time(self.connection, job.name)
            self.assertAlmostEqual(delay, (due - utcnow()).total_seconds(), delta=3)
            self.assertEqual((0, 0), self._calls())
            self.queue.enqueue_job(job)  # as the scheduler does once it is due
        self._work()
        self.assertEqual(JobStatus.FAILED, self._reload(job).status)

    def test_callback_fails_after_the_callable_returned__not_retried(self):
        job = self.queue.create_and_enqueue_job(
            test_job, retry=Retry(max=2), on_success=Callback(failing_success_callback)
        )
        self._work()

        self.assertEqual(JobStatus.FAILED, self._reload(job).status)
        self.assertEqual(1, len(Result.all(self.connection, job.name)))

    def test_process_dies_after_the_callable_returned__not_retried(self):
        job = self._enqueue(test_job)
        self._start(job)
        parents_copy = self._reload(job)
        job.set_field("callable_returned", True, self.connection)

        self._monitor_dead_process(parents_copy)

        self.assertEqual(JobStatus.FAILED, self._reload(job).status)

    def test_saving_the_job_fails_after_the_callable_returned__not_retried(self):
        job = self._enqueue(test_job)
        self._start(job)
        self.assertTrue(self.queue.will_retry(job))
        job.callable_returned = True  # and the broker does not know
        self.assertFalse(self.queue.will_retry(job))

    def test_canceled_or_deleted_while_running__not_retried(self):
        for func in (cancel_itself_and_fail, delete_itself_and_fail):
            with self.subTest(func.__name__):
                job = self._enqueue(func)
                self._work()
                self.assertEqual(0, self._reload(job).attempt)
                self.assertNotIn("queued", self._registries(job))

    def test_stopped__not_retried(self):
        job = self._enqueue(test_job)
        self._start(job)
        self.queue.job_handle_failure(JobStatus.STOPPED, job, "stopped")

        self.assertEqual(JobStatus.STOPPED, self._reload(job).status)

    def _monitor_dead_process(self, job: JobModel) -> None:
        worker = create_worker("default", name="parent", with_scheduler=False)
        with mock.patch.object(worker, "_wait_for_job_execution_process", return_value=(1, 9)):
            worker.monitor_job_execution_process(job, self.queue)

    def test_process_dies__retried(self):
        job = self._enqueue(test_job)
        parents_copy = self._reload(job)
        self._start(job)
        self._monitor_dead_process(parents_copy)

        self.assertEqual((JobStatus.QUEUED, 1), (self._reload(job).status, self._reload(job).attempt))
        self.assertEqual(["queued"], self._registries(job))
        self.assertEqual((0, 0), self._calls())

    @requires_forking_worker
    def test_process_is_killed__retried(self):
        job = self._enqueue(die_on_first_attempt)
        self._work()

        self.assertEqual("survived", wait_for_result(job, timeout=0))
        self.assertEqual(1, self._reload(job).attempt)
        self.assertEqual((0, 1), self._calls())

    def test_process_dies_before_starting_the_job__retried(self):
        job = self._enqueue(test_job)
        self.connection.zrem(self.queue.queued_job_registry.key, job.name)
        self._monitor_dead_process(self._reload(job))

        self.assertEqual(["queued"], self._registries(job))
        self.assertEqual(1, self._reload(job).attempt)

    def test_process_dies_after_saving_the_retry__not_counted_twice(self):
        job = self._enqueue(test_job)
        parents_copy = self._reload(job)
        self._start(job)
        self.queue.job_handle_failure(JobStatus.FAILED, job, "error")
        self._start(self._reload(job))  # another worker has already taken the retry

        self._monitor_dead_process(parents_copy)

        self.assertEqual((JobStatus.STARTED, 1), (self._reload(job).status, self._reload(job).attempt))
        self.assertEqual(["active"], self._registries(job))

    def test_abandoned__retried_but_not_before_it_must_have_been_killed(self):
        job = self._enqueue(test_job, timeout=100)
        self.connection.zrem(self.queue.queued_job_registry.key, job.name)
        worker = create_worker("default", name="worker", with_scheduler=False)
        interval = worker.job_monitoring_interval
        job.prepare_for_execution(
            "worker", self.queue.active_job_registry, self.connection, heartbeat_ttl=interval + 60
        )

        # The worker kills a hung job at the first check that is over 60 seconds past its timeout.
        self.queue.clean_registries(current_timestamp() + 100 + 60 + interval)
        self.assertEqual(["active"], self._registries(job))

        self.queue.clean_registries(current_timestamp() + 100 + 60 + interval + 60)
        self.assertEqual(["queued"], self._registries(job))
        self.assertEqual(1, self._reload(job).attempt)
        self.assertEqual((0, 0), self._calls())

    def test_abandoned_without_retries__score_is_the_timeout(self):
        job = self._enqueue(test_job, retry=None, timeout=100)
        job.prepare_for_execution("worker", self.queue.active_job_registry, self.connection, heartbeat_ttl=90)
        score = self.connection.zscore(self.queue.active_job_registry.key, job.name)
        self.assertAlmostEqual(utcnow().timestamp() + 100, score, delta=3)

    def test_lost_before_it_started__not_an_attempt(self):
        job = self._enqueue(failing_job)
        self._start(job)
        self.queue.job_handle_failure(JobStatus.FAILED, job, "error")
        self.connection.zrem(self.queue.queued_job_registry.key, job.name)  # taken by a worker that is then killed
        self.queue.clean_registries()
        with mock.patch("scheduler.helpers.queues.queue_logic.LOST_JOB_GRACE_PERIOD", 0):
            self.queue.clean_registries()

        self.assertEqual(["queued"], self._registries(job))
        self.assertEqual(1, self._reload(job).attempt)

    def test_worker_counts_every_attempt(self):
        self._enqueue(failing_job)
        worker = create_worker("default", name="worker", burst=True, with_scheduler=False)
        with mock.patch.object(type(worker), "teardown"):
            worker.work()
        worker.refresh()
        self.assertEqual(3, worker._model.failed_job_count)
        self.assertGreater(worker._model.total_working_time_ms, 0)

    def test_synchronous_queue__retries_without_delay(self):
        queue = get_queue("async")
        done = queue.create_and_enqueue_job(succeed_on_third_attempt, retry=Retry(max=2, intervals=1000))
        failed = queue.create_and_enqueue_job(failing_job, retry=Retry(max=2, intervals=1000))

        self.assertEqual("done", wait_for_result(done, timeout=0))
        self.assertEqual(JobStatus.FAILED, JobModel.get(failed.name, queue.connection).status)
        self.assertEqual(3, len(Result.all(queue.connection, failed.name)))
        self.assertEqual([], queue.scheduled_job_registry.all(queue.connection))
        self.assertEqual([], queue.queued_job_registry.all(queue.connection))

    def test_decorator(self):
        @job("default", retry=Retry(max=4, intervals=[1, 2]))
        def decorated():
            pass

        stored = self._reload(decorated.delay())
        self.assertEqual((4, [1, 2], 0), (stored.max_retries, stored.retry_intervals, stored.attempt))

    def test_not_a_retry_object(self):
        with self.assertRaises(ValueError):
            self.queue.create_and_enqueue_job(test_job, retry=3)


class TestRetriesInAdmin(RetriesTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.client.login(username="admin", password="admin")

    def test_requeued_by_hand__gets_all_retries_again(self):
        requeue_views = (
            lambda name: self.client.post(reverse("job_detail_action", args=[name, "requeue"])),
            lambda name: self.client.post(
                reverse("queue_job_actions", args=["default"]), {"action": "requeue", "job_names": [name]}
            ),
            lambda name: self.client.post(reverse("queue_registry_action", args=["default", "failed", "requeue"])),
        )
        for requeue in requeue_views:
            job = self._enqueue(failing_job)
            self._work()
            self.assertEqual(2, self._reload(job).attempt)

            requeue(job.name)

            self.assertEqual((JobStatus.QUEUED, 0), (self._reload(job).status, self._reload(job).attempt))
            self._work()
            self.assertEqual(6, len(Result.all(self.connection, job.name)))
            self.queue.delete_job(job.name)

    def test_job_page_shows_the_attempt(self):
        job = self._enqueue(failing_job, retry=Retry(max=3, intervals=100))
        self._work()
        self.assertContains(self.client.get(reverse("job_details", args=[job.name])), "2 of 4")

        job = self._enqueue(test_job, retry=None)
        self.assertNotContains(self.client.get(reverse("job_details", args=[job.name])), "Attempt:")


class TestTaskRetries(RetriesTestCase):
    def _pending_jobs(self, task: Task) -> list[str]:
        jobs = JobModel.get_jobs_for_task(task.id, self.connection)
        return [job.name for job in jobs if set(self._registries(job)) & {"queued", "scheduled", "active"}]

    @mock.patch("scheduler.models.task.mail_admins")
    def test_recurring_task__always_has_exactly_one_pending_job(self, mail_admins):
        for task_type in (TaskType.REPEATABLE, TaskType.CRON):
            with self.subTest(task_type):
                mail_admins.reset_mock()
                task = task_factory(
                    task_type,
                    queue="default",
                    callable_name="scheduler.tests.jobs.failing_job",
                    max_retries=2,
                    retry_intervals="0, 60",
                )
                job_name = task.job_name

                self.queue.enqueue_job(JobModel.get(job_name, self.connection))
                self._work(fork_job_execution=False)  # the first retry has no delay, so it runs as well

                task.refresh_from_db()
                self.assertFalse(task.reschedule_if_needed())  # as the scheduler does on every loop
                self.assertEqual((job_name, 0), (task.job_name, task.failed_runs))
                self.assertEqual([job_name], self._pending_jobs(task))
                self.assertEqual(2, JobModel.get(job_name, self.connection).attempt)
                mail_admins.assert_not_called()

                self.queue.enqueue_job(JobModel.get(job_name, self.connection))
                self._work(fork_job_execution=False)

                task.refresh_from_db()
                self.assertFalse(task.reschedule_if_needed())
                self.assertEqual(1, task.failed_runs)
                mail_admins.assert_called_once()
                self.assertNotEqual(job_name, task.job_name)
                self.assertEqual([task.job_name], self._pending_jobs(task))
                self.assertEqual(0, JobModel.get(task.job_name, self.connection).attempt)

    def test_disabling_the_task_drops_the_pending_retry(self):
        task = task_factory(
            TaskType.CRON,
            queue="default",
            callable_name="scheduler.tests.jobs.failing_job",
            max_retries=2,
            retry_intervals="60",
        )
        self.queue.enqueue_job(JobModel.get(task.job_name, self.connection))
        self._work(fork_job_execution=False)
        self.assertEqual(1, len(self._pending_jobs(task)))

        task.enabled = False
        task.save()

        self.assertEqual([], self._pending_jobs(task))

    def test_editing_retries_replaces_the_pending_job(self):
        task = task_factory(TaskType.CRON, queue="default")
        job = JobModel.get(task.job_name, self.connection)
        self.assertEqual((0, None), (job.max_retries, job.retry_intervals))

        task.max_retries, task.retry_intervals = 3, "10,20"
        task.save()

        self.assertNotEqual(job.name, task.job_name)
        job = JobModel.get(task.job_name, self.connection)
        self.assertEqual((3, [10, 20]), (job.max_retries, job.retry_intervals))

    def test_invalid_intervals(self):
        for value in ("a", "10,", "10;20", "-1", "1.5"):
            with self.subTest(value), self.assertRaises(ValidationError) as cm:
                task_factory(TaskType.CRON, queue="default", retry_intervals=value)
            self.assertIn("retry_intervals", cm.exception.message_dict)

    def test_export_and_import(self):
        task = task_factory(TaskType.CRON, queue="default", max_retries=3, retry_intervals="10,60")
        exported = json.loads(json.dumps(task.to_dict(), default=str))
        old_export = {k: v for k, v in exported.items() if k not in ("max_retries", "retry_intervals")}
        for tasks, expected in (([exported], (3, "10,60")), ([old_export], (0, ""))):
            with tempfile.NamedTemporaryFile("w", suffix=".json") as file:
                json.dump(tasks, file)
                file.flush()
                call_command("import", filename=file.name, update=True)
            imported = Task.objects.get(name=task.name)
            self.assertEqual(expected, (imported.max_retries, imported.retry_intervals))

    def test_admin_form(self):
        self.client.login(username="admin", password="admin")
        task = task_factory(TaskType.CRON, queue="default")
        res = self.client.get(reverse("admin:scheduler_task_change", args=[task.id]))
        self.assertContains(res, 'name="max_retries"')
        self.assertContains(res, 'name="retry_intervals"')
