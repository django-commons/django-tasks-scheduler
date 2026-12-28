import json
import os
import signal
from threading import Thread
from time import sleep
from unittest import mock

from redis.exceptions import ConnectionError as RedisConnectionError

from scheduler.helpers.queues import get_queue
from scheduler.tests.jobs import test_job, two_seconds_job

from ...helpers.callback import Callback
from ...helpers.utils import utcnow
from ...redis_models import JobModel, JobStatus, WorkerModel
from ...redis_models.worker import WorkerStatus
from ...worker import create_worker
from ...worker.commands import KillWorkerCommand, ResumeWorkCommand, StopJobCommand, SuspendWorkCommand, send_command
from ...worker.commands.worker_commands import WorkerCommand
from ..test_views.base import BaseTestCase
from ..testtools import requires_forking_worker


def _callback_func():
    pass


def callback_func():
    pass


class WorkerCommandsTest(BaseTestCase):
    def _wait_for(self, condition, message: str) -> None:
        for _ in range(100):
            if condition():
                return
            sleep(0.05)
        self.fail(message)

    def _start_worker(self, name: str, **kwargs) -> Thread:
        """Starts an idle worker which stops by itself after one job, and waits until it blocks on its queue."""
        worker = create_worker("default", name=name, with_scheduler=False, **kwargs)
        thread = Thread(target=worker.work, kwargs={"max_jobs": 1}, name=name, daemon=True)
        thread.start()
        self._wait_for(lambda: self._worker_model(name).state == WorkerStatus.IDLE, "worker did not start")
        sleep(0.2)
        return thread

    @staticmethod
    def _worker_model(name: str) -> WorkerModel:
        return WorkerModel.get(name, connection=get_queue("default").connection)

    def test_suspend_command__burst_worker_exits_without_running_jobs(self):
        # Arrange
        worker_name = "burst-suspended"
        queue = get_queue("default")
        job = queue.create_and_enqueue_job(test_job)
        worker = create_worker("default", name=worker_name, burst=True, with_scheduler=False)
        # Act
        SuspendWorkCommand(worker_name=worker_name).process_command(queue.connection)
        worker.work()

        # Assert
        self.assertTrue(worker._model.is_suspended)
        self.assertTrue(JobModel.get(job.name, connection=queue.connection).is_queued)

    def test_suspend_and_resume__idle_worker(self):
        # Arrange
        worker_name = "idle-suspended"
        queue = get_queue("default")
        thread = self._start_worker(worker_name, job_monitoring_interval=1)

        # Act: suspend
        send_command(queue.connection, SuspendWorkCommand(worker_name=worker_name))
        self._wait_for(
            lambda: self._worker_model(worker_name).state == WorkerStatus.SUSPENDED, "idle worker was not suspended"
        )
        suspended_at = utcnow()
        job = queue.create_and_enqueue_job(test_job)

        # Assert: it stays alive, and takes no job
        self._wait_for(
            lambda: self._worker_model(worker_name).last_heartbeat > suspended_at, "suspended worker sent no heartbeat"
        )
        self.assertTrue(self._worker_model(worker_name).is_suspended)
        self.assertTrue(JobModel.get(job.name, connection=queue.connection).is_queued)

        # Act: resume
        send_command(queue.connection, ResumeWorkCommand(worker_name=worker_name))
        thread.join(10)

        # Assert
        self.assertFalse(thread.is_alive())
        self.assertEqual(JobStatus.FINISHED, JobModel.get(job.name, connection=queue.connection).status)

    def test_suspend_command__survives_the_broker_being_unreachable(self):
        worker = create_worker("default", name="suspended-outage", with_scheduler=False)
        worker._model.set_field("is_suspended", True, connection=worker.connection)
        responses = [RedisConnectionError("down"), None]

        def refresh():
            error = responses.pop(0)
            if error is not None:
                raise error
            worker._model.is_suspended = False

        with (
            mock.patch.object(worker, "refresh", side_effect=refresh),
            mock.patch("scheduler.worker.worker.time.sleep"),
        ):
            worker._check_for_suspension(burst=False)

        self.assertEqual([], responses)

    def test_heartbeat__keeps_fields_set_by_commands(self):
        """Commands write to the worker's record from another thread, through another copy of the model."""
        worker = create_worker("default", name="heartbeat", with_scheduler=False)
        other_copy = self._worker_model("heartbeat")
        other_copy.set_field("is_suspended", True, connection=worker.connection)
        other_copy.set_field("stopped_job_name", "job", connection=worker.connection)

        worker._model.heartbeat(worker.connection)

        self.assertTrue(self._worker_model("heartbeat").is_suspended)
        self.assertEqual("job", self._worker_model("heartbeat").stopped_job_name)

    def test_create_worker__does_not_inherit_suspension_from_a_dead_worker(self):
        worker = create_worker("default", name="reused-name", with_scheduler=False)
        worker._model.set_field("is_suspended", True, connection=worker.connection)
        worker._model.delete(worker.connection)

        create_worker("default", name="reused-name", with_scheduler=False)

        self.assertFalse(self._worker_model("reused-name").is_suspended)

    def test_kill_worker_command__signals_only_the_worker_process(self):
        command = KillWorkerCommand(worker_name="any")
        with mock.patch("os.kill") as kill, mock.patch("os.killpg") as killpg:
            # Commands are processed in the listener's thread, where signal handlers cannot be installed.
            thread = Thread(target=command.process_command, args=(get_queue("default").connection,))
            thread.start()
            thread.join()

        kill.assert_called_once_with(os.getpid(), signal.SIGTERM)
        killpg.assert_not_called()

    def test_stop_job_command__signals_only_a_group_led_by_the_job_process(self):
        """#453"""
        queue = get_queue("default")
        job = queue.create_and_enqueue_job(test_job)
        worker = create_worker("default", name="stop-job-group", with_scheduler=False)
        worker._model.current_job_name = job.name
        worker._model.job_execution_process_pid = 1234
        worker._model.save(queue.connection)
        command = StopJobCommand(worker_name="stop-job-group", job_name=job.name)
        for pgid, expected in ((1234, [mock.call(1234, signal.SIGTERM)]), (99, [])):
            with (
                self.subTest(pgid=pgid),
                mock.patch("os.getpgid", return_value=pgid),
                mock.patch("os.killpg") as killpg,
            ):
                command.process_command(queue.connection)
                self.assertEqual(expected, killpg.mock_calls)

    def test_stop_worker_command__bad_worker_name(self):
        # Arrange
        worker_name = "test"
        queue = get_queue("default")
        job = queue.create_and_enqueue_job(test_job)
        self.assertTrue(job.is_queued)
        worker = create_worker("default", name=worker_name, burst=True, with_scheduler=False)
        worker.bootstrap()
        # Act
        send_command(queue.connection, SuspendWorkCommand(worker_name=worker_name + "1"))
        worker.work()

        # Assert
        self.assertFalse(worker._model.is_suspended)
        job = JobModel.get(job.name, connection=queue.connection)
        self.assertFalse(job.is_queued)

    def test_every_command_is_registered_by_importing_the_package(self):
        """A worker imports `scheduler.worker.commands` and nothing deeper.

        Commands self-register on import, so one whose module the package never imports is unreachable:
        the listener rejects its payload with "Invalid command". `suspend` and `resume` were in that
        state, and importing their module directly from the tests hid it.
        """
        for command_name in ("suspend", "resume", "stop-job", "shutdown", "kill-worker"):
            with self.subTest(command=command_name):
                payload = {"command": command_name, "worker_name": "test", "job_name": "some-job"}

                command = WorkerCommand.from_payload(payload)

                self.assertEqual(command_name, command.command_name)

    @requires_forking_worker
    @mock.patch("scheduler.redis_models.job.JobModel.call_stopped_callback")
    def test_stop_job_command__success(self, mock_stopped_callback):
        # Arrange
        worker_name = "test"
        queue = get_queue("default")
        job = queue.create_and_enqueue_job(two_seconds_job, on_stopped=Callback(callback_func))
        self.assertTrue(job.is_queued)
        worker = create_worker("default", name=worker_name, burst=True, with_scheduler=False)
        worker.bootstrap()

        # Act
        t = Thread(target=worker.work, args=(0,), name="worker-thread")
        t.start()
        for _ in range(100):
            if WorkerModel.get(worker.name, connection=queue.connection).current_job_name == job.name:
                break
            sleep(0.05)
        command = StopJobCommand(worker_name=worker_name, job_name=job.name)
        command_payload = json.dumps(command.command_payload())
        worker._command_listener.handle_payload({"data": command_payload})
        worker.monitor_job_execution_process(job, queue)

        # Assert
        t.join()
        job = JobModel.get(job.name, connection=queue.connection)
        worker = WorkerModel.get(worker.name, connection=queue.connection)
        self.assertEqual(worker.stopped_job_name, job.name)
        self.assertIsNone(worker.current_job_name)
        self.assertEqual(job.status, JobStatus.STOPPED)
        mock_stopped_callback.assert_called()
