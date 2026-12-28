import multiprocessing
import os
import signal
import socket
import tempfile
import time
from unittest import mock

from django.core.management import CommandError, call_command
from django.test import SimpleTestCase, tag

from scheduler.helpers.queues import get_queue
from scheduler.redis_models import JobModel, JobStatus, WorkerModel
from scheduler.settings import SCHEDULER_CONFIG
from scheduler.tests import conf  # noqa: F401
from scheduler.tests.jobs import test_job
from scheduler.tests.testtools import SchedulerBaseCase, requires_forking_worker
from scheduler.types import Broker
from scheduler.worker import create_worker, pool
from scheduler.worker.commands import ShutdownCommand, send_command
from scheduler.worker.pool import RestartPolicy, WorkerPool
from scheduler.worker.worker import StopReason

QUEUE = "django_tasks_scheduler_test"


def slow_job(seconds):
    connection = get_queue(QUEUE).connection
    connection.incr("running")
    time.sleep(seconds)
    connection.decr("running")
    connection.incr("completed")


class TestRestartPolicy(SimpleTestCase):
    def test_delays_double_up_to_a_minute__then_gives_up(self):
        policy = RestartPolicy()
        delays = [policy.next_delay(ran_for=0.1) for _ in range(10)]
        self.assertEqual([1, 2, 4, 8, 16, 32, 60, 60, 60, None], delays)

    def test_reset_once_a_worker_ran_for_a_minute(self):
        policy = RestartPolicy()
        for _ in range(9):
            policy.next_delay(ran_for=59)
        self.assertEqual(1, policy.next_delay(ran_for=60))
        self.assertEqual([1, 2], [policy.next_delay(ran_for=1) for _ in range(2)])


class TestStopReason(SchedulerBaseCase):
    def _worker(self, **kwargs):
        return create_worker("default", name="worker", fork_job_execution=False, with_scheduler=False, **kwargs)

    def test_burst(self):
        worker = self._worker(burst=True)
        self.assertIsNone(worker.stop_reason)
        worker.work()
        self.assertEqual(StopReason.BURST_DONE, worker.stop_reason)

    def test_max_jobs(self):
        get_queue("default").create_and_enqueue_job(test_job)
        worker = self._worker()
        worker.work(max_jobs=1)
        self.assertEqual(StopReason.MAX_JOBS, worker.stop_reason)

    def test_max_idle_time(self):
        worker = self._worker()
        worker.work(max_idle_time=1)
        self.assertEqual(StopReason.MAX_IDLE_TIME, worker.stop_reason)

    def test_requested(self):
        for stop in (
            lambda worker: worker.request_stop(signal.SIGTERM, None),
            lambda worker: (_ for _ in ()).throw(SystemExit),
        ):
            worker = self._worker()
            with mock.patch.object(
                worker, "dequeue_job_and_maintain_ttl", side_effect=lambda *_, w=worker, s=stop: s(w)
            ):
                try:
                    worker.work()
                except SystemExit:
                    pass
            self.assertEqual(StopReason.REQUESTED, worker.stop_reason)

    def test_error(self):
        import redis

        for error in (RuntimeError, redis.TimeoutError):
            worker = self._worker()
            with mock.patch.object(worker, "dequeue_job_and_maintain_ttl", side_effect=error):
                self.assertFalse(worker.work())
            self.assertEqual(StopReason.ERROR, worker.stop_reason)


class TestNames(SchedulerBaseCase):
    def _names(self, worker_pool, count=1):
        return [worker_pool._next_name(slot) for slot in worker_pool._slots for _ in range(count)]

    def test_number_and_generation(self):
        self.assertEqual(
            ["web.1.1", "web.1.2", "web.2.1", "web.2.2"], self._names(WorkerPool([QUEUE], 2, None, "web"), 2)
        )

    def test_default_base(self):
        name = f"{socket.gethostname()}-{os.getpid()}.1.1".replace("/", ".")
        self.assertEqual([name], self._names(WorkerPool([QUEUE], 1, None)))

    def test_name_in_use_is_skipped(self):
        create_worker(QUEUE, name="web.1.1")
        self.assertEqual(["web.1.2", "web.2.1"], self._names(WorkerPool([QUEUE], 2, None, "web")))


class TestOptions(SchedulerBaseCase):
    def test_invalid_number(self):
        for workers in ("0", "-1", "many"):
            with self.assertRaises(CommandError):
                call_command("scheduler_worker", QUEUE, "--workers", workers)
        with self.assertRaises(CommandError):
            call_command("scheduler_worker", QUEUE, workers=0)

    def test_fakeredis(self):
        with (
            mock.patch.object(SCHEDULER_CONFIG, "BROKER", Broker.FAKEREDIS),
            self.assertRaisesMessage(CommandError, "fakeredis"),
        ):
            call_command("scheduler_worker", QUEUE, "--workers", "2")

    @requires_forking_worker
    def test_without_fork(self):
        with mock.patch.object(pool, "can_fork", return_value=False), self.assertRaisesMessage(CommandError, "fork"):
            call_command("scheduler_worker", QUEUE, "--workers", "2")

    @mock.patch("scheduler.management.commands.scheduler_worker.WorkerPool")
    @mock.patch("scheduler.management.commands.scheduler_worker.create_worker")
    def test_one_worker__no_pool(self, mock_create_worker, mock_pool):
        call_command("scheduler_worker", QUEUE, "--workers", "1", "--burst")
        mock_create_worker.assert_called_once_with(
            QUEUE, name=None, fork_job_execution=True, burst=True, with_scheduler=True
        )
        mock_pool.assert_not_called()

    @requires_forking_worker
    def test_queues_on_different_brokers__reported_before_starting(self):
        with mock.patch("os.fork") as fork, self.assertRaises(Exception):
            call_command("scheduler_worker", QUEUE, "test3", "--workers", "2")
        fork.assert_not_called()

    @requires_forking_worker
    def test_broker_down__reported_before_starting(self):
        with mock.patch("os.fork") as fork, self.assertRaises(SystemExit) as raised:
            call_command("scheduler_worker", "test", "--workers", "2")
        self.assertEqual(1, raised.exception.code)
        fork.assert_not_called()


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@tag("multiprocess")
class TestPool(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        self.queue = get_queue(QUEUE)
        self.connection = self.queue.connection
        self.pids: set[int] = set()

    def _run(self, *args, workers=3) -> multiprocessing.Process:
        arguments = (
            "scheduler_worker",
            QUEUE,
            "--workers",
            str(workers),
            "--name",
            "web",
            "--without-scheduler",
            *args,
        )
        process = multiprocessing.Process(target=call_command, args=arguments)
        process.start()
        self.addCleanup(self._clean_up, process)
        return process

    def _clean_up(self, process) -> None:
        for pid in {process.pid, *self.pids}:
            if _alive(pid):
                os.kill(pid, signal.SIGKILL)
        process.join()

    def _workers(self) -> dict[str, WorkerModel]:
        workers = {worker.name: worker for worker in WorkerModel.all(self.connection)}
        self.pids |= {worker.pid for worker in workers.values()}
        return workers

    def _wait_until(self, condition, timeout=10) -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            self.assertLess(time.monotonic(), deadline, "timed out")
            time.sleep(0.05)

    def _wait_for_workers(self, *names) -> None:
        def ready():
            workers = self._workers()
            return set(names) == set(workers) and all(w.state in ("idle", "busy") for w in workers.values())

        self._wait_until(ready)

    def _count(self, key) -> int:
        return int(self.connection.get(key) or 0)

    def assertAllStopped(self, process, exit_code=0) -> None:
        process.join(10)
        self.assertEqual(exit_code, process.exitcode)
        self.assertEqual([], [pid for pid in self.pids if _alive(pid)])
        self.assertEqual({}, self._workers())

    def test_runs_jobs_at_the_same_time__first_signal_lets_them_finish(self):
        with tempfile.NamedTemporaryFile() as pidfile:
            process = self._run("--pid", pidfile.name)
            self._wait_for_workers("web.1.1", "web.2.1", "web.3.1")
            self.assertEqual(str(process.pid).encode(), pidfile.read())
        self.queue.enqueue_many([pool_step(1.5)] * 3)
        self._wait_until(lambda: self._count("running") == 3)
        os.kill(process.pid, signal.SIGTERM)
        self.assertAllStopped(process)
        self.assertEqual(3, self._count("completed"))

    def test_second_signal_stops_running_jobs(self):
        process = self._run(workers=2)
        self._wait_for_workers("web.1.1", "web.2.1")
        self.queue.enqueue_many([pool_step(60)] * 2)
        self._wait_until(lambda: self._count("running") == 2)
        self.pids |= {worker.job_execution_process_pid for worker in self._workers().values()}
        os.kill(process.pid, signal.SIGTERM)
        time.sleep(1.5)  # a second signal within a second is ignored
        self.assertTrue(process.is_alive())
        os.kill(process.pid, signal.SIGTERM)
        self.assertAllStopped(process)
        self.assertEqual(0, self._count("completed"))

    def test_killed_worker_is_replaced(self):
        with mock.patch.object(pool, "FIRST_RESTART_DELAY", 0.1):
            process = self._run(workers=2)
        self._wait_for_workers("web.1.1", "web.2.1")
        os.kill(self._workers()["web.2.1"].pid, signal.SIGKILL)
        self._wait_for_workers("web.1.1", "web.2.2")
        os.kill(process.pid, signal.SIGINT)
        self.assertAllStopped(process)

    def test_worker_that_always_crashes__gives_up(self):
        with (
            mock.patch.object(pool, "FIRST_RESTART_DELAY", 0.01),
            mock.patch("scheduler.worker.worker.Worker.bootstrap", side_effect=RuntimeError),
        ):
            process = self._run(workers=2)
        self.assertAllStopped(process, exit_code=1)

    def test_burst(self):
        jobs = self.queue.enqueue_many([pool_step(0.1)] * 6)
        self.assertAllStopped(self._run("--burst"))
        self.assertEqual(
            {JobStatus.FINISHED}, {j.status for j in JobModel.get_many([j.name for j in jobs], self.connection)}
        )

    def test_shutdown_command_is_not_undone(self):
        with mock.patch.object(pool, "FIRST_RESTART_DELAY", 0.01):
            process = self._run(workers=2)
        self._wait_for_workers("web.1.1", "web.2.1")
        send_command(self.connection, ShutdownCommand(worker_name="web.1.1"))
        self._wait_for_workers("web.2.1")
        time.sleep(0.5)
        self.assertEqual(["web.2.1"], list(self._workers()))
        send_command(self.connection, ShutdownCommand(worker_name="web.2.1"))
        self.assertAllStopped(process)


def pool_step(seconds):
    from scheduler import step

    return step(slow_job, seconds)
