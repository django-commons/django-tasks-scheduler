"""A job whose worker is interrupted between taking it from the queue and starting it must still run (#456)."""

import os
import signal
from unittest import mock

import time_machine
from redis.exceptions import ConnectionError as RedisConnectionError

from scheduler.helpers.queues import get_queue
from scheduler.helpers.utils import current_timestamp
from scheduler.models import TaskType
from scheduler.redis_models import JobModel, JobStatus
from scheduler.tests import conf  # noqa: F401
from scheduler.tests.jobs import test_job
from scheduler.tests.testtools import SchedulerBaseCase, task_factory
from scheduler.worker import create_worker


class LostJobsTest(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue("default")
        self.connection = self.queue.connection

    def _pop(self) -> str:
        """Takes the next job from the queue, as a worker does before it is interrupted."""
        return self.connection.zpopmin(self.queue.queued_job_registry.key)[0][0].decode()

    def _maintain(self, seconds_later: int) -> list[str]:
        with time_machine.travel(self.start + seconds_later, tick=False):
            self.queue.clean_registries()
        return self.queue.queued_job_registry.all(self.connection)

    def _tracked(self) -> list[str]:
        return self.queue.unstarted_job_registry.all(self.connection)

    def _work_interrupted_after_the_pop(self, interrupt) -> None:
        worker = create_worker("default", name="interrupted", burst=True, with_scheduler=False)
        get = JobModel.get
        calls = []

        def interrupted_get(name, connection):
            calls.append(name)
            if len(calls) == 1:
                interrupt()
            return get(name, connection=connection)

        with mock.patch.object(JobModel, "get", side_effect=interrupted_get):
            worker.work()

    def test_job_is_queued_again_and_runs(self):
        def lose_connection():
            raise RedisConnectionError("blip")

        interruptions = {
            "stopped": lambda: os.kill(os.getpid(), signal.SIGTERM),
            "connection error": lose_connection,
        }
        handlers = {signum: signal.getsignal(signum) for signum in (signal.SIGINT, signal.SIGTERM)}
        self.addCleanup(lambda: [signal.signal(signum, handler) for signum, handler in handlers.items()])
        for name, interrupt in interruptions.items():
            with self.subTest(name):
                self.start = current_timestamp()
                job = self.queue.create_and_enqueue_job(test_job)
                self._work_interrupted_after_the_pop(interrupt)
                self.assertEqual([], self.queue.queued_job_registry.all(self.connection))

                self.assertEqual([], self._maintain(1))  # first noticed: a worker may just be about to start it
                self.assertEqual([job.name], self._maintain(100))

                create_worker("default", name="next", burst=True, with_scheduler=False).work()
                self.assertEqual(JobStatus.FINISHED, JobModel.get(job.name, self.connection).status)
                self.assertEqual([], self._tracked())

    def test_job_about_to_start_is_left_alone(self):
        self.start = current_timestamp()
        self.queue.create_and_enqueue_job(test_job)
        self._pop()

        self.assertEqual([], self._maintain(1))
        self.assertEqual([], self._maintain(30))

    def test_waiting_running_and_finished_jobs_are_not_queued_again(self):
        self.start = current_timestamp()
        waiting = self.queue.create_and_enqueue_job(test_job)
        self.assertEqual([waiting.name], self._maintain(1))
        self.assertEqual([waiting.name], self._maintain(5000))

        self._pop()
        waiting.prepare_for_execution("worker", self.queue.active_job_registry, self.connection)
        self.connection.zadd(self.queue.active_job_registry.key, {waiting.name: self.start + 10**6})
        self.assertEqual([], self._maintain(1))
        self.assertEqual([], self._maintain(5000))

        self.queue.job_handle_success(waiting, result=1, job_info_ttl=100, result_ttl=100)
        self.assertEqual([], self._tracked())

    def test_canceled_and_deleted_jobs_are_not_queued_again(self):
        self.start = current_timestamp()
        canceled, deleted = (self.queue.create_and_enqueue_job(test_job) for _ in range(2))
        self.queue.cancel_job(canceled.name)
        self.queue.delete_job(deleted.name)

        self.assertEqual([], self._tracked())
        self.assertEqual([], self._maintain(1))
        self.assertEqual([], self._maintain(5000))
        self.assertEqual([], self._tracked())

    def test_job_keeps_its_place_at_the_front(self):
        self.start = current_timestamp()
        lost = self.queue.create_and_enqueue_job(test_job, at_front=True)
        self._pop()
        waiting = self.queue.create_and_enqueue_job(test_job)
        self._maintain(1)

        self.assertEqual([lost.name, waiting.name], self._maintain(100))

    def test_recurring_task_does_not_get_a_second_chain(self):
        self.start = current_timestamp()
        task = task_factory(TaskType.CRON)
        lost = JobModel.get(task.job_name, self.connection)
        self.queue.enqueue_job(lost)
        self._pop()
        task.reschedule_if_needed()  # what the scheduler does when it finds the task without a pending job
        successor = task.job_name
        self.assertNotEqual(lost.name, successor)
        self._maintain(1)
        self.assertEqual([lost.name], self._maintain(100))

        create_worker("default", name="next", burst=True, with_scheduler=False).work()

        task.refresh_from_db()
        self.assertEqual(successor, task.job_name)
        self.assertEqual([successor], self.queue.scheduled_job_registry.all(self.connection))

    def test_round_trips_do_not_grow_with_the_number_of_jobs(self):
        def round_trips() -> int:
            pipeline_cls = type(self.connection.pipeline())
            with mock.patch.object(pipeline_cls, "execute", autospec=True, side_effect=pipeline_cls.execute) as execute:
                self.queue.clean_registries()
            return execute.call_count

        self.queue.create_and_enqueue_job(test_job)
        one = round_trips()
        for _ in range(20):
            self.queue.create_and_enqueue_job(test_job)
        self.assertEqual(one, round_trips())
