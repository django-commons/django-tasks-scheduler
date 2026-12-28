import threading
from datetime import timedelta
from unittest import mock

from scheduler import JobGroup, Retry, job, step, wait_for_result
from scheduler.helpers import groups
from scheduler.helpers.groups import GroupProgress
from scheduler.helpers.queues import InvalidJobOperation, get_queue
from scheduler.helpers.queues.queue_logic import NoSuchJobError
from scheduler.helpers.results import JobNotFoundError, JobWaitTimeoutError
from scheduler.helpers.utils import utcnow
from scheduler.redis_models import JobModel, JobStatus
from scheduler.redis_models.job import MAX_JOB_NAME_LENGTH
from scheduler.tests.jobs import failing_job, test_args_kwargs, test_job
from scheduler.tests.testtools import SchedulerBaseCase
from scheduler.worker import create_worker

DAY = 24 * 60 * 60


def double(value):
    get_queue("default").connection.rpush("ran", value)
    return value * 2


def add(value, extra=0):
    return double(value) + extra


class GroupsTestCase(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")
        self.connection = self.queue.connection
        get_queue("async").connection.flushdb()

    def _work(self, **kwargs) -> None:
        worker = create_worker("default", name="worker", burst=True, with_scheduler=False, fork_job_execution=False)
        worker.work(**kwargs)

    def _ran(self) -> list[int]:
        return [int(value) for value in self.connection.lrange("ran", 0, -1)]

    def _reload(self, name: str) -> JobModel | None:
        return JobModel.get(name, self.connection)


class TestEnqueueMany(GroupsTestCase):
    def test_many_jobs__few_round_trips__in_order(self):
        pipeline_cls = type(self.connection.pipeline())
        execute = pipeline_cls.execute
        calls = []

        def spy(pipeline, *args, **kwargs):
            calls.append(len(pipeline))
            return execute(pipeline, *args, **kwargs)

        with (
            mock.patch.object(pipeline_cls, "execute", spy),
            mock.patch.object(
                type(self.connection),
                "execute_command",
                autospec=True,
                side_effect=type(self.connection).execute_command,
            ) as commands,
        ):
            jobs = self.queue.enqueue_many(step(test_args_kwargs, i) for i in range(2500))

        self.assertLessEqual(len(calls) + commands.call_count, 5)
        names = [j.name for j in jobs]
        self.assertEqual(2500, len(set(names)))
        self.assertEqual(names, self.queue.queued_job_registry.all(self.connection))
        self.assertEqual(2500, self.queue.unstarted_job_registry.count(self.connection))
        saved = JobModel.get_many(names, self.connection)
        self.assertEqual(list(range(2500)), [j.args[0] for j in saved])
        self.assertEqual({JobStatus.QUEUED}, {j.status for j in saved})

    def test_names(self):
        jobs = self.queue.enqueue_many([step(test_job)] * 2)
        self.assertEqual([":000000", ":000001"], [j.name[-7:] for j in jobs])
        self.assertEqual(jobs[0].name[:-7], jobs[1].name[:-7])
        long_queue = get_queue("async")
        long_queue.name = "q" * 200
        self.assertLessEqual(
            max(len(j.name) for j in long_queue._create_jobs([step(test_job)] * 2, {})), MAX_JOB_NAME_LENGTH
        )

    def test_two_calls_at_the_same_moment(self):
        with mock.patch("scheduler.helpers.utils.utcnow", return_value=utcnow()):
            for _ in range(2):
                self.queue.enqueue_many([step(test_job)] * 10)
        self.assertEqual(20, len(self.queue.get_all_job_names()))

    def test_bad_argument__enqueues_nothing(self):
        steps = [step(test_args_kwargs, i) for i in range(1500)]
        steps[1200] = step(test_args_kwargs, lambda: None)
        with self.assertRaises(Exception):
            self.queue.enqueue_many(steps)
        with self.assertRaises(Exception):
            self.queue.enqueue_group(steps)
        self.assertEqual([], self.connection.keys("*"))

    def test_broker_fails_partway__earlier_batches_stay(self):
        real_pipeline = self.connection.pipeline
        pipelines = []

        def pipeline(*args, **kwargs):
            pipelines.append(real_pipeline(*args, **kwargs))
            if len(pipelines) == 2:
                pipelines[-1].execute = mock.Mock(side_effect=ConnectionError)
            return pipelines[-1]

        with mock.patch.object(self.connection, "pipeline", pipeline), self.assertRaises(ConnectionError):
            self.queue.enqueue_many([step(test_job)] * 1500)
        self.assertEqual(1000, self.queue.queued_job_registry.count(self.connection))

    def test_options(self):
        jobs = self.queue.enqueue_many([step(test_job), step(double, value=2)], timeout=60, meta={"a": "b"})
        self.assertEqual([(60, {"a": "b"})] * 2, [(j.timeout, j.meta) for j in jobs])
        for option in ("name", "when", "depends_on", "allow_failure"):
            with self.assertRaises(TypeError):
                self.queue.enqueue_many([step(test_job)], **{option: None})
        with self.assertRaises(TypeError):
            self.queue.enqueue_many([test_job])
        self.assertEqual([], self.queue.enqueue_many([]))

    def test_at_front__keeps_the_order(self):
        self.queue.create_and_enqueue_job(double, args=(99,))
        self.queue.enqueue_many([step(double, i) for i in range(5)], at_front=True)
        self._work()
        self.assertEqual([0, 1, 2, 3, 4, 99], self._ran())

    def test_sync_queue(self):
        jobs = get_queue("async").enqueue_many([step(double, i) for i in range(3)])
        self.assertEqual([0, 1, 2], self._ran())
        self.assertEqual([JobStatus.FINISHED] * 3, [j.status for j in jobs])

    def test_delay_many(self):
        with mock.patch("scheduler.decorators.JOB_METHODS_LIST", []):
            decorated = job("default", timeout=7, at_front=True)(add)
        jobs = decorated.delay_many([(1,), [2, 10]])
        self.assertEqual([(7, True)] * 2, [(j.timeout, j.at_front) for j in jobs])
        self._work()
        self.assertEqual([2, 14], [wait_for_result(j, timeout=0) for j in jobs])
        for invalid in ([1], ["ab"]):
            with self.assertRaises(TypeError):
                decorated.delay_many(invalid)


class TestGroup(GroupsTestCase):
    def _group(self, *steps, **kwargs) -> JobGroup:
        return self.queue.enqueue_group(steps or [step(double, i) for i in range(3)], **kwargs)

    def assertProgress(self, group, finished=0, failed=0, canceled=0):
        progress = group.progress()
        self.assertEqual(GroupProgress(progress.total, finished, failed, canceled), progress)
        self.assertEqual(progress.done, finished + failed + canceled == progress.total)

    def _ttls(self, group) -> set[int]:
        return {self.connection.ttl(key) for key in groups.group_keys(group.name) if self.connection.exists(key)}

    def test_progress_and_results(self):
        group = self._group(step(double, 1), step(failing_job), step(double, value=3), name="mixed")
        self.assertEqual(3, group.progress().total)
        self.assertProgress(group)
        self.assertEqual([None] * 3, [r.status for r in group.results()])
        self._work(max_jobs=1)
        self.assertProgress(group, finished=1)
        self._work()
        self.assertProgress(group, finished=2, failed=1)

        group.wait(timeout=0)
        first, second, third = group.results()
        self.assertEqual(
            (JobStatus.FINISHED, 2, None, False), (first.status, first.return_value, first.exc_string, first.expired)
        )
        self.assertEqual((JobStatus.FAILED, None), (second.status, second.return_value))
        self.assertIn("ValueError", second.exc_string)
        self.assertEqual(6, third.return_value)
        self.assertEqual(group.job_names(), [r.job_name for r in (first, second, third)])

    def test_get(self):
        group = self._group(name="named")
        found = JobGroup.get("named", queue="default")
        self.assertEqual((group.name, group.total, group.created_at), (found.name, found.total, found.created_at))
        self.assertEqual("default", found.queue.name)
        # The queue only tells which broker it is on.
        self.assertEqual("default", JobGroup.get("named", queue="django_tasks_scheduler_test").queue.name)
        self.assertIsNone(JobGroup.get("other"))

    def test_names(self):
        self.assertNotEqual(self._group().name, self._group().name)
        self._group(name="taken")
        count = len(self.queue.get_all_job_names())
        with self.assertRaises(ValueError):
            self._group(name="taken")
        self.assertEqual(count, len(self.queue.get_all_job_names()))
        with self.assertRaises(ValueError):
            self.queue.enqueue_group([])

    def test_records_exist_before_the_first_job(self):
        pipeline_cls = type(self.connection.pipeline())
        execute = pipeline_cls.execute
        seen = []

        def spy(pipeline, *args, **kwargs):
            res = execute(pipeline, *args, **kwargs)
            group_exists = bool(self.connection.exists(groups.group_keys("early")[0]))
            seen.append((group_exists, self.queue.queued_job_registry.count(self.connection)))
            return res

        with mock.patch.object(pipeline_cls, "execute", spy):
            self._group(name="early")
        self.assertEqual([(True, 0), (True, 3)], seen)

    def test_retry__only_the_last_attempt_counts(self):
        group = self._group(step(failing_job), retry=Retry(max=1))
        self._work(max_jobs=1)
        self.assertProgress(group)
        self._work()
        self.assertProgress(group, failed=1)

    def test_canceled_deleted_and_stopped_jobs(self):
        group = self._group()
        canceled, deleted, stopped = group.job_names()
        self.queue.cancel_job(canceled)
        self.assertProgress(group, canceled=1)
        self.queue.delete_job(deleted)
        self.assertProgress(group, canceled=2)
        job = self._reload(stopped)
        job.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.connection)
        self.queue.cancel_job(stopped)
        self.assertProgress(group, canceled=3)
        self.assertEqual(
            [(JobStatus.CANCELED, False), (JobStatus.CANCELED, False), (JobStatus.STOPPED, False)],
            [(r.status, r.expired) for r in group.results()],
        )

    def test_queue_emptied(self):
        group = self._group()
        self.queue.queued_job_registry.empty(self.connection)
        self.assertProgress(group, canceled=3)

    def test_deleting_a_done_job_keeps_its_outcome(self):
        group = self._group()
        self._work()
        self.queue.delete_jobs(group.job_names())
        self.assertProgress(group, finished=3)

    def test_requeued_job_is_no_longer_done(self):
        group = self._group(step(failing_job), step(double, 1))
        self._work()
        self.assertProgress(group, finished=1, failed=1)
        failed = group.job_names()[0]
        self.queue.delete_job(failed, expire_job_model=False)  # as the requeue action does
        self.queue.enqueue_job(self._reload(failed))
        self.assertProgress(group, finished=1)
        self.assertIsNone(group.results()[0].status)
        self.assertGreater(min(self._ttls(group)), 29 * DAY)
        self._work()
        self.assertProgress(group, finished=1, failed=1)

    def test_after_the_jobs_expired(self):
        group = self._group(result_ttl=0)
        self._work()
        self.assertEqual([None] * 3, [self._reload(name) for name in group.job_names()])
        self.assertProgress(group, finished=3)
        self.assertEqual(
            [(JobStatus.FINISHED, None, True)] * 3, [(r.status, r.return_value, r.expired) for r in group.results()]
        )

    def test_expiry(self):
        group = self._group()
        self.assertGreater(min(self._ttls(group)), 29 * DAY)
        self._work(max_jobs=1)
        self.assertGreater(min(self._ttls(group)), 29 * DAY)
        self._work()
        self.assertEqual(3, len([key for key in groups.group_keys(group.name) if self.connection.exists(key)]))
        self.assertLessEqual(max(self._ttls(group)), DAY)

    def test_wait(self):
        group = self._group()
        with self.assertRaisesMessage(JobWaitTimeoutError, "0 of 3"):
            group.wait(timeout=0.01)
        thread = threading.Timer(0.1, lambda: [self.queue.cancel_job(name) for name in group.job_names()])
        thread.start()
        group.wait(timeout=10)
        thread.join()
        self.connection.delete(*groups.group_keys(group.name))
        with self.assertRaises(JobNotFoundError):
            group.wait(timeout=None)

    def test_cancel(self):
        group = self._group(*[step(double, i) for i in range(4)])
        done, running, waiting, retrying = group.job_names()
        self._work(max_jobs=1)
        self.connection.zrem(self.queue.queued_job_registry.key, running, retrying)
        self._reload(running).prepare_for_execution("w", self.queue.active_job_registry, connection=self.connection)
        self.queue.scheduled_job_registry.schedule(self.connection, retrying, utcnow() + timedelta(days=1))
        self._reload(retrying).set_field("status", JobStatus.SCHEDULED, self.connection)
        after = self.queue.create_and_enqueue_job(test_job, depends_on=self._reload(waiting))

        self.assertEqual(2, group.cancel())

        self.assertEqual(
            [JobStatus.FINISHED, None, JobStatus.CANCELED, JobStatus.CANCELED], [r.status for r in group.results()]
        )
        self.assertEqual(JobStatus.STARTED, self._reload(running).status)
        self.assertEqual(JobStatus.FINISHED, self._reload(done).status)
        self.assertEqual(JobStatus.CANCELED, self._reload(after.name).status)
        for name in (waiting, retrying):
            self.assertEqual(JobStatus.CANCELED, self._reload(name).status)
            self.assertTrue(self.queue.canceled_job_registry.exists(self.connection, name))
            self.assertFalse(self.queue.unstarted_job_registry.exists(self.connection, name))
        self.assertEqual([], self.queue.queued_job_registry.all(self.connection))

    def test_cancel__jobs_that_were_never_enqueued(self):
        group = self._group()
        for name in group.job_names()[1:]:  # as if the broker had failed partway
            self._reload(name).delete(self.connection)
            self.connection.zrem(self.queue.queued_job_registry.key, name)
        self._work()
        self.assertProgress(group, finished=1)
        group.cancel()
        self.assertProgress(group, finished=1, canceled=2)

    def test_sync_queue(self):
        group = get_queue("async").enqueue_group([step(double, i) for i in range(3)])
        self.assertProgress(group, finished=3)
        self.assertEqual([0, 2, 4], [r.return_value for r in group.results()])


class TestAfterGroup(GroupsTestCase):
    def _after(self, group, **kwargs) -> JobModel:
        return self.queue.create_and_enqueue_job(double, args=(100,), depends_on=group, **kwargs)

    def test_runs_after_every_job(self):
        group = self.queue.enqueue_group([step(double, i) for i in range(3)])
        extra = self.queue.create_and_enqueue_job(double, args=(3,))
        last = self._after([group, extra])
        self.assertEqual([*group.job_names(), extra.name], last.depends_on)
        self._work()
        self.assertEqual([0, 1, 2, 3, 100], self._ran())

    def test_allow_failure(self):
        group = self.queue.enqueue_group([step(failing_job), step(double, 1)])
        last, regardless = self._after(group), self._after(group, allow_failure=True)
        self._work()
        self.assertEqual(JobStatus.DEFERRED, self._reload(last.name).status)
        self.assertEqual(JobStatus.FINISHED, self._reload(regardless.name).status)

    def test_group_done_already__its_jobs_expired(self):
        group = self.queue.enqueue_group([step(double, 1)] * 2, result_ttl=0)
        self._work()
        self.assertEqual(JobStatus.QUEUED, self._after(group).status)

    def test_group_with_a_deleted_job(self):
        group = self.queue.enqueue_group([step(double, 1)] * 2)
        self.queue.queued_job_registry.empty(self.connection)
        with self.assertRaises(InvalidJobOperation):
            self._after(group)
        self.assertEqual(JobStatus.QUEUED, self._after(group, allow_failure=True).status)

    def test_group_that_failed__its_jobs_vanished(self):
        group = self.queue.enqueue_group([step(failing_job)])
        self._work()
        self._reload(group.job_names()[0]).delete(self.connection)
        with self.assertRaises(NoSuchJobError):
            self._after(group)

    def test_expired_group(self):
        group = self.queue.enqueue_group([step(double, 1)])
        self.connection.delete(*groups.group_keys(group.name))
        with self.assertRaises(NoSuchJobError):
            self._after(group)

    def test_group_on_another_broker(self):
        group = get_queue("test3").enqueue_group([step(double, 1)])
        with self.assertRaises(ValueError):
            self._after(group)
