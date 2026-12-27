from time import sleep

from django.test import tag

from scheduler.helpers.queues import get_queue
from scheduler.redis_models import JobModel, JobStatus, WorkerModel
from scheduler.tests.jobs import long_job, two_seconds_job

from ...redis_models.worker import WorkerStatus
from ...worker.commands import KillWorkerCommand, StopJobCommand, SuspendWorkCommand, send_command
from .. import testtools
from ..test_views.base import BaseTestCase


@tag("multiprocess")
class WorkerCommandsTest(BaseTestCase):
    def test_kill_job_command__current_job(self):
        # Arrange
        queue = get_queue("django_tasks_scheduler_test")
        job = queue.create_and_enqueue_job(long_job)
        self.assertTrue(job.is_queued)
        process, worker_name = testtools.run_worker_in_process("django_tasks_scheduler_test")
        sleep(0.1)
        job = JobModel.get(job.name, connection=queue.connection)
        self.assertEqual(JobStatus.STARTED, job.status)

        # Act
        send_command(queue.connection, StopJobCommand(worker_name=worker_name, job_name=job.name))
        process.terminate()
        process.join(2)
        process.kill()

        # Assert
        job = JobModel.get(job.name, connection=queue.connection)
        worker_model = WorkerModel.get(worker_name, connection=queue.connection)
        self.assertEqual(job.name, worker_model.stopped_job_name)
        self.assertEqual(job.name, worker_model.current_job_name)
        self.assertEqual(0, worker_model.completed_jobs)
        self.assertEqual(0, worker_model.failed_job_count)
        self.assertEqual(0, worker_model.successful_job_count)
        self.assertEqual(JobStatus.STOPPED, job.status)
        self.assertNotIn(job.name, queue.queued_job_registry.all(queue.connection))

    def test_kill_job_command__different_job(self):
        # Arrange
        queue = get_queue("django_tasks_scheduler_test")
        job = queue.create_and_enqueue_job(two_seconds_job)
        self.assertTrue(job.is_queued)
        process, worker_name = testtools.run_worker_in_process("django_tasks_scheduler_test")
        sleep(0.2)
        job = JobModel.get(job.name, connection=queue.connection)
        self.assertEqual(JobStatus.STARTED, job.status)

        # Act
        send_command(queue.connection, StopJobCommand(worker_name=worker_name, job_name=job.name + "1"))
        sleep(0.1)
        process.kill()
        process.join()
        # Assert
        job = JobModel.get(job.name, connection=queue.connection)
        self.assertEqual(JobStatus.STARTED, job.status)
        self.assertNotIn(job.name, queue.queued_job_registry.all(queue.connection))
        worker_model = WorkerModel.get(worker_name, connection=queue.connection)
        self.assertEqual(0, worker_model.completed_jobs)
        self.assertEqual(0, worker_model.failed_job_count)
        self.assertEqual(0, worker_model.successful_job_count)
        self.assertIsNone(worker_model.stopped_job_name)
        self.assertEqual(job.name, worker_model.current_job_name)

    def test_kill_worker_command(self):
        queue = get_queue("django_tasks_scheduler_test")
        process, worker_name = testtools.run_worker_in_process("django_tasks_scheduler_test")
        self.addCleanup(process.kill)
        sleep(0.5)
        # act
        send_command(queue.connection, KillWorkerCommand(worker_name=worker_name))
        process.join(5)
        # assert
        self.assertEqual(0, process.exitcode)  # None if the worker is still running
        worker_model = WorkerModel.get(worker_name, connection=queue.connection)
        self.assertIsNotNone(worker_model.shutdown_requested_date)
        self.assertIsNotNone(worker_model.death)

    def test_kill_worker_command__suspended_worker(self):
        queue = get_queue("django_tasks_scheduler_test")
        process, worker_name = testtools.run_worker_in_process("django_tasks_scheduler_test")
        self.addCleanup(process.kill)
        sleep(0.5)
        send_command(queue.connection, SuspendWorkCommand(worker_name=worker_name))
        sleep(0.5)
        self.assertEqual(WorkerStatus.SUSPENDED, WorkerModel.get(worker_name, connection=queue.connection).state)
        # act
        send_command(queue.connection, KillWorkerCommand(worker_name=worker_name))
        process.join(5)
        # assert
        self.assertEqual(0, process.exitcode)
