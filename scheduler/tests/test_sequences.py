import threading
from unittest import mock

from django.test import SimpleTestCase
from django.urls import reverse

from scheduler import Retry, chain, job, step, wait_for_result
from scheduler.helpers.callback import Callback
from scheduler.helpers.queues import InvalidJobOperation, get_current_job, get_queue
from scheduler.helpers.queues.queue_logic import NoSuchJobError
from scheduler.helpers.results import JobWaitTimeoutError
from scheduler.helpers.utils import current_timestamp
from scheduler.redis_models import JobModel, JobStatus, Result
from scheduler.tests.jobs import failing_job, test_args_kwargs, test_job
from scheduler.tests.testtools import SchedulerBaseCase
from scheduler.views import get_statistics
from scheduler.worker import create_worker


def record(name):
    get_queue("default").connection.rpush("ran", name)
    return name


def record_and_fail_once(name):
    record(name)
    if get_queue("default").connection.incr("failures") == 1:
        raise ValueError


def read_previous_result():
    current = get_current_job()
    return Result.fetch_latest(get_queue("default").connection, current.depends_on[0]).return_value + 1


def chain_inside_a_job():
    jobs = chain(step(record, "inner 1"), step(record, "inner 2"), queue="async")
    record(f"inner {jobs[-1].status.value}")


class SequenceTestCase(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")
        self.connection = self.queue.connection
        get_queue("async").connection.flushdb()

    def _enqueue(self, func=test_job, *args, queue=None, **kwargs) -> JobModel:
        return (self.queue if queue is None else queue).create_and_enqueue_job(func, args=args, **kwargs)

    def _start(self, job: JobModel) -> JobModel:
        """Takes the job from the queue and starts it, as a worker does."""
        queue = get_queue(job.queue_name)
        self.assertEqual(1, self.connection.zrem(queue.queued_job_registry.key, job.name), f"{job.name} is not queued")
        job = self._reload(job)
        job.prepare_for_execution("worker", queue.active_job_registry, connection=self.connection)
        return job

    def _succeed(self, job: JobModel) -> None:
        job = self._start(job)
        get_queue(job.queue_name).job_handle_success(job, 1, job_info_ttl=60, result_ttl=60)

    def _fail(self, job: JobModel, status=JobStatus.FAILED) -> None:
        job = self._start(job)
        get_queue(job.queue_name).job_handle_failure(status, job, "error")

    def _work(self, *queue_names) -> None:
        create_worker(*(queue_names or ("default",)), name="worker", burst=True, with_scheduler=False).work()

    def _reload(self, job: JobModel) -> JobModel:
        return JobModel.get(job.name, self.connection)

    def _ran(self) -> list[str]:
        return [name.decode() for name in self.connection.lrange("ran", 0, -1)]

    def _registries(self, job: JobModel) -> list[str]:
        queue = get_queue(job.queue_name)
        return [name for name in queue.REGISTRIES if queue.get_registry(name).exists(self.connection, job.name)]

    def assertState(self, job: JobModel, status: JobStatus, registry: str) -> None:
        self.assertEqual((status, [registry]), (self._reload(job).status, self._registries(job)))
        waiting_on = self.connection.exists(JobModel.waiting_on_key(job.name))
        self.assertEqual(status == JobStatus.DEFERRED, bool(waiting_on))
        tracked = get_queue(job.queue_name).unstarted_job_registry.exists(self.connection, job.name)
        self.assertEqual(status in (JobStatus.QUEUED, JobStatus.STARTED), tracked)

    def assertDeferred(self, job: JobModel) -> None:
        self.assertState(job, JobStatus.DEFERRED, "deferred")

    def assertQueued(self, job: JobModel) -> None:
        self.assertState(job, JobStatus.QUEUED, "queued")

    def assertCanceled(self, job: JobModel) -> None:
        self.assertState(job, JobStatus.CANCELED, "canceled")


class TestDependsOn(SequenceTestCase):
    def test_starts_after_the_other_job_succeeded(self):
        first = self._enqueue()
        second = self._enqueue(depends_on=first)
        self.assertEqual([first.name], second.depends_on)
        self.assertDeferred(second)

        self._succeed(first)

        self.assertQueued(second)
        self.assertIsNotNone(self._reload(second).enqueued_at)
        self.assertEqual([], self.connection.keys("*:dependents"))

    def test_fan_out(self):
        first = self._enqueue()
        others = [self._enqueue(depends_on=first) for _ in range(3)]
        self._succeed(first)
        for other in others:
            self.assertQueued(other)

    def test_waits_for_several__in_either_order(self):
        for order in ((0, 1), (1, 0)):
            with self.subTest(order=order):
                jobs = [self._enqueue(), self._enqueue()]
                last = self._enqueue(depends_on=[*jobs, jobs[0]])
                self.assertEqual([j.name for j in jobs], last.depends_on)
                self._succeed(jobs[order[0]])
                self.assertDeferred(last)
                self._succeed(jobs[order[1]])
                self.assertQueued(last)

    def test_waits_for_several__finishing_at_the_same_moment(self):
        for _ in range(10):
            jobs = [self._start(self._enqueue()), self._start(self._enqueue())]
            last = self._enqueue(depends_on=jobs)
            barrier = threading.Barrier(2)

            def finish(job, barrier=barrier):
                queue = get_queue("default")
                barrier.wait()
                queue.job_handle_success(job, 1, job_info_ttl=60, result_ttl=60)

            threads = [threading.Thread(target=finish, args=(job,)) for job in jobs]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertQueued(last)

    def test_other_job_finishes_while_the_outcome_is_being_saved(self):
        first, second = self._start(self._enqueue()), self._start(self._enqueue())
        last = self._enqueue(depends_on=[first, second])
        add_to_totals = self.queue._add_to_totals

        def finish_second_first(*args):
            self.queue._add_to_totals = add_to_totals
            get_queue("default").job_handle_success(second, 2, job_info_ttl=60, result_ttl=60)
            add_to_totals(*args)

        self.queue._add_to_totals = finish_second_first
        self.queue.job_handle_success(first, 1, job_info_ttl=60, result_ttl=60)

        self.assertQueued(last)
        self.assertEqual(b"2", self.connection.hget(self.queue.totals_key, "successful"))
        # The first attempt was discarded, but the second one saved all of the job's fields and only one result.
        saved = self._reload(first)
        self.assertEqual(JobStatus.FINISHED, saved.status)
        self.assertIsNotNone(saved.ended_at)
        self.assertEqual(1, len(Result.all(self.connection, first.name)))

    def test_outcome_and_release_are_saved_together(self):
        first = self._enqueue()
        second = self._enqueue(depends_on=first)
        started = self._start(first)
        with mock.patch.object(self.queue, "_add_to_totals", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            self.queue.job_handle_success(started, 1, job_info_ttl=60, result_ttl=60)
        self.assertState(first, JobStatus.STARTED, "active")
        self.assertDeferred(second)

        # The worker died there: maintenance fails the job, and once it is requeued and succeeds the rest continues.
        self.queue.clean_registries(current_timestamp() + 10_000)
        self.assertState(first, JobStatus.FAILED, "failed")
        self.assertDeferred(second)
        self.queue.enqueue_job(self._reload(first))
        self._succeed(first)
        self.assertQueued(second)

    def test_depends_on_finished_job__starts_right_away(self):
        first = self._enqueue()
        self._succeed(first)
        self.assertQueued(self._enqueue(depends_on=first))

    def test_depends_on_failed_job(self):
        first = self._enqueue()
        self._fail(first)
        self.assertDeferred(self._enqueue(depends_on=first))
        self.assertQueued(self._enqueue(depends_on=first, allow_failure=True))

    def test_depends_on_canceled_job(self):
        first = self._enqueue()
        self.queue.cancel_job(first.name)
        with self.assertRaises(InvalidJobOperation):
            self._enqueue(name="second", depends_on=first)
        self.assertFalse(JobModel.exists("second", self.connection))
        self.assertQueued(self._enqueue(depends_on=first, allow_failure=True))

    def test_depends_on_missing_or_deleted_job(self):
        expired, deleted, kept = self._enqueue(), self._enqueue(), self._enqueue(job_info_ttl=-1)
        expired.delete(self.connection)
        self.queue.delete_job(deleted.name)  # its data is kept for a while
        self.queue.delete_job(kept.name)
        for missing in (expired, deleted, kept):
            with self.assertRaises(NoSuchJobError):
                self._enqueue(name="second", depends_on=missing)
            self.assertFalse(JobModel.exists("second", self.connection))

    def test_invalid_arguments(self):
        from scheduler.helpers.utils import utcnow

        first = self._enqueue()
        with self.assertRaises(ValueError):
            self._enqueue(depends_on=first, when=utcnow())
        for invalid in (first.name, [first.name], 1):
            with self.assertRaises(TypeError):
                self._enqueue(depends_on=invalid)

    def test_job_on_another_queue(self):
        other_queue = get_queue("django_tasks_scheduler_test")
        first = self._enqueue(queue=other_queue)
        second = self._enqueue(depends_on=first)
        self._succeed(first)
        self.assertQueued(second)

    def test_job_on_another_broker(self):
        first = self._enqueue(queue=get_queue("test3"))
        with self.assertRaises(ValueError):
            self._enqueue(depends_on=first)

    def test_with_worker__passing_a_result(self):
        first = self._enqueue()
        second = self._enqueue(read_previous_result, depends_on=first)
        self._work()
        self.assertEqual(3, wait_for_result(second, timeout=0))

    def test_wait_for_result__times_out(self):
        second = self._enqueue(depends_on=self._enqueue())
        with self.assertRaisesMessage(JobWaitTimeoutError, "deferred"):
            wait_for_result(second, timeout=0.01)

    def test_at_front(self):
        first = self._enqueue()
        urgent = self._enqueue(depends_on=first, at_front=True)
        self._enqueue()
        self._succeed(first)
        self.assertEqual(urgent.name, self.queue.first_queued_job_name())


class TestUnsuccessfulStep(SequenceTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.first = self._enqueue()
        self.second = self._enqueue(depends_on=self.first)
        self.third = self._enqueue(depends_on=self.second)
        self.regardless = self._enqueue(depends_on=self.first, allow_failure=True)
        self.after_second = self._enqueue(depends_on=self.second, allow_failure=True)

    def test_fails_with_retries_left(self):
        first = self._enqueue(retry=Retry(max=1))
        second = self._enqueue(depends_on=first)
        regardless = self._enqueue(depends_on=first, allow_failure=True)
        self._fail(first)
        self.assertDeferred(second)
        self.assertDeferred(regardless)
        self._fail(first)
        self.assertDeferred(second)
        self.assertQueued(regardless)

    def test_fails_for_good__continues_once_requeued(self):
        for status in (JobStatus.FAILED, JobStatus.STOPPED):
            with self.subTest(status=status):
                first = self._enqueue()
                second = self._enqueue(depends_on=first)
                regardless = self._enqueue(depends_on=first, allow_failure=True)
                self._fail(first, status)
                self.assertDeferred(second)
                self.assertQueued(regardless)

                self.queue.delete_job(first.name, expire_job_model=False)  # as the requeue action does
                self.queue.enqueue_job(self._reload(first))
                self.assertDeferred(second)
                self._succeed(first)
                self.assertQueued(second)

    def test_stopped_while_running(self):
        self._start(self.first)
        self.queue.cancel_job(self.first.name)
        self.assertEqual(JobStatus.STOPPED, self._reload(self.first).status)
        self.assertDeferred(self.second)
        self.assertQueued(self.regardless)

    def assertRestCanceled(self) -> None:
        self.assertCanceled(self.second)
        self.assertCanceled(self.third)
        self.assertQueued(self.regardless)
        self.assertQueued(self.after_second)
        self.assertEqual([], self.connection.keys("*:dependents"))

    def test_canceled(self):
        self.queue.cancel_job(self.first.name)
        self.assertCanceled(self.first)
        self.assertRestCanceled()

    def test_canceled__while_waiting_itself(self):
        self.queue.cancel_job(self.second.name)
        self.assertCanceled(self.second)
        self.assertCanceled(self.third)
        self.assertQueued(self.after_second)
        self._succeed(self.first)
        self.assertCanceled(self.second)

    def test_canceled__while_scheduled(self):
        from datetime import timedelta

        from scheduler.helpers.utils import utcnow

        first = self._enqueue(when=utcnow() + timedelta(days=1))
        second = self._enqueue(depends_on=first)
        self.queue.cancel_job(first.name)
        self.assertCanceled(second)

    def test_deleted(self):
        self.queue.delete_job(self.first.name)
        self.assertRestCanceled()

    def test_deleted__along_with_the_rest(self):
        self.queue.delete_jobs([self.first.name, self.second.name])
        self.assertEqual([], self._registries(self.second))
        self.assertCanceled(self.third)
        self.assertQueued(self.after_second)

    def test_deleted_after_failing(self):
        self._fail(self.first)
        self.queue.delete_job(self.first.name)
        self.assertRestCanceled()

    def test_queue_emptied(self):
        self.queue.queued_job_registry.empty(self.connection)
        self.assertFalse(JobModel.exists(self.first.name, self.connection))
        self.assertRestCanceled()

    def test_queue_emptied_from_the_admin(self):
        self.client.login(username="admin", password="admin")
        self.client.post(reverse("queue_registry_action", args=["default", "queued", "empty"]))
        self.assertFalse(JobModel.exists(self.first.name, self.connection))
        self.assertRestCanceled()

    def test_deferred_jobs_emptied_from_the_admin(self):
        self.client.login(username="admin", password="admin")
        self.client.post(reverse("queue_registry_action", args=["default", "deferred", "empty"]))
        self.assertEqual([], self.queue.deferred_job_registry.all(self.connection))
        self._succeed(self.first)
        self.assertEqual([], self.queue.queued_job_registry.all(self.connection))

    def test_vanished__canceled_by_maintenance(self):
        self.connection.delete(JobModel.key_for(self.first.name))
        self.queue.clean_registries()
        self.assertRestCanceled()

    def test_maintenance_leaves_waiting_jobs_alone(self):
        self.queue.clean_registries()
        self.assertDeferred(self.second)
        self.assertDeferred(self.regardless)

    def test_requeued_from_the_admin(self):
        self.client.login(username="admin", password="admin")
        self.client.post(reverse("job_detail_action", args=[self.first.name, "requeue"]))
        self.assertQueued(self.first)
        self.assertDeferred(self.second)
        self.assertDeferred(self.regardless)

    def test_waiting_job_enqueued_by_hand__runs_once(self):
        self.client.login(username="admin", password="admin")
        self.client.post(reverse("job_detail_action", args=[self.second.name, "enqueue"]))
        self.assertQueued(self.second)
        self._succeed(self.second)
        self._succeed(self.first)
        self.assertState(self.second, JobStatus.FINISHED, "finished")


class TestChain(SequenceTestCase):
    def test_runs_in_order(self):
        jobs = chain(step(record, "1"), step(record, name="2"), step(record, "3"), queue="default")
        self.assertEqual([None, [jobs[0].name], [jobs[1].name]], [j.depends_on for j in jobs])
        self.assertQueued(jobs[0])
        self.assertDeferred(jobs[2])
        self._work()
        self.assertEqual(["1", "2", "3"], self._ran())

    def test_failed_step_requeued__rest_continues(self):
        jobs = chain(step(record, "1"), step(record_and_fail_once, "2"), step(record, "3"))
        self._work()
        self.assertEqual(["1", "2"], self._ran())
        self.assertDeferred(jobs[2])
        self.queue.enqueue_job(self._reload(jobs[1]))
        self._work()
        self.assertEqual(["1", "2", "2", "3"], self._ran())

    def test_options_apply_to_every_step(self):
        jobs = chain(step(failing_job), step(record, "2"), timeout=7, allow_failure=True)
        self.assertEqual([7, 7], [j.timeout for j in jobs])
        self._work()
        self.assertEqual(["2"], self._ran())

    def test_invalid(self):
        with self.assertRaises(ValueError):
            chain()
        with self.assertRaises(TypeError):
            chain(record)
        for option in ("name", "when", "depends_on"):
            with self.assertRaises(TypeError):
                chain(step(test_job), **{option: None})

    def test_bad_step__enqueues_nothing(self):
        with self.assertRaises(Exception):
            chain(step(test_job), step(test_job, lambda: None))
        self.assertEqual([], self.queue.get_all_job_names())

    def test_sync_queue(self):
        jobs = chain(step(record, "1"), step(record, "2"), step(record, "3"), queue="async")
        self.assertEqual(["1", "2", "3"], self._ran())
        self.assertEqual([JobStatus.FINISHED] * 3, [j.status for j in jobs])

    def test_sync_queue__rest_stays_deferred_after_a_failure(self):
        jobs = chain(step(record, "1"), step(failing_job), step(record, "3"), queue="async")
        self.assertEqual(["1"], self._ran())
        self.assertEqual([JobStatus.FINISHED, JobStatus.FAILED, JobStatus.DEFERRED], [j.status for j in jobs])

    def test_sync_queue__long_chain(self):
        jobs = chain(*[step(test_job) for _ in range(300)], queue="async")
        self.assertEqual(JobStatus.FINISHED, jobs[-1].status)

    def test_sync_queue__chain_inside_a_step(self):
        chain(step(chain_inside_a_job), step(record, "outer 2"), queue="async")
        self.assertEqual(["inner 1", "inner 2", "inner finished", "outer 2"], self._ran())


class TestStep(SimpleTestCase):
    def test_keeps_arguments(self):
        created = step(test_args_kwargs, 1, func="x", to="ops")
        self.assertEqual(
            (test_args_kwargs, (1,), {"func": "x", "to": "ops"}), (created.func, created.args, created.kwargs)
        )


class TestDeferredInTheAdmin(SequenceTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.client.login(username="admin", password="admin")
        self.first = self._enqueue()
        self.second = self._enqueue(depends_on=self.first)

    def test_statistics(self):
        statistics = next(q for q in get_statistics()["queues"] if q["name"] == "default")
        self.assertEqual((1, 1), (statistics["queued_jobs"], statistics["deferred_jobs"]))
        res = self.client.get(reverse("queues_home"))
        self.assertContains(res, "Deferred Jobs")
        self.assertContains(res, reverse("queue_registry_jobs", args=["default", "deferred"]))

    def test_registry_page(self):
        res = self.client.get(reverse("queue_registry_jobs", args=["default", "deferred"]))
        self.assertContains(res, self.second.name)

    def test_job_page_links_both_ways(self):
        first_url, second_url = (reverse("job_details", args=[j.name]) for j in (self.first, self.second))
        self.assertContains(self.client.get(first_url), second_url)
        self.assertContains(self.client.get(second_url), first_url)

    def test_cancel_from_the_job_page(self):
        action_url = reverse("job_detail_action", args=[self.second.name, "cancel"])
        self.assertContains(self.client.get(reverse("job_details", args=[self.second.name])), action_url)
        self.client.post(action_url)
        self.assertCanceled(self.second)


class TestWithDecorator(SequenceTestCase):
    def test_delay_then_depends_on(self):
        with mock.patch("scheduler.decorators.JOB_METHODS_LIST", []):
            first = job("default")(returns_text).delay()
        second = self._enqueue(depends_on=first, on_success=Callback(_on_success))
        self._work()
        self.assertEqual(JobStatus.FINISHED, self._reload(second).status)
        self.assertEqual(["callback"], self._ran())


def returns_text():
    return "decorated"


def _on_success(job, connection, result):
    record("callback")
