"""The Prometheus page, and the per-queue totals behind it."""

import builtins
import sys
from datetime import timedelta
from unittest import mock

from django.contrib.auth.models import User
from django.urls import reverse
from prometheus_client import CollectorRegistry
from prometheus_client.parser import text_string_to_metric_families

from scheduler.helpers.metrics import SchedulerCollector
from scheduler.helpers.queues import Queue, get_queue
from scheduler.helpers.utils import utcnow
from scheduler.redis_models import JobModel, JobStatus, SchedulerLock
from scheduler.settings import SCHEDULER_CONFIG
from scheduler.tests import conf
from scheduler.tests.jobs import failing_job, test_job
from scheduler.tests.testtools import SchedulerBaseCase
from scheduler.types import QueueConfiguration
from scheduler.worker import create_worker

QUEUES = {
    "default": QueueConfiguration(HOST="localhost", PORT=conf.BROKER_PORT, DB=0),
    "low": QueueConfiguration(HOST="localhost", PORT=conf.BROKER_PORT, DB=0),
}
DOWN = QueueConfiguration(HOST="localhost", PORT=1, DB=0, CONNECTION_KWARGS={"retry": None})


class MetricsTestCase(SchedulerBaseCase):
    def setUp(self) -> None:
        super().setUp()
        patcher = mock.patch("scheduler.settings._QUEUES", dict(QUEUES))
        self.queues = patcher.start()
        self.addCleanup(patcher.stop)
        self.queue = get_queue("default")
        self.connection = self.queue.connection
        self.client.login(username="admin", password="admin")

    def scrape(self) -> dict[tuple[str, ...], float]:
        """The page's samples, keyed by name followed by the label values in the order of the label names."""
        res = self.client.get(reverse("scheduler_metrics"))
        self.assertEqual(200, res.status_code)
        return {
            (sample.name, *(sample.labels[label] for label in sorted(sample.labels))): sample.value
            for family in text_string_to_metric_families(res.content.decode())
            for sample in family.samples
        }


class TestTotals(MetricsTestCase):
    def _started_job(self, **kwargs) -> JobModel:
        job = self.queue.create_and_enqueue_job(test_job, **kwargs)
        job.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.connection)
        return job

    def test_every_outcome_is_counted_and_outlives_the_worker(self):
        self.queue.create_and_enqueue_job(test_job)
        self.queue.create_and_enqueue_job(test_job)
        self.queue.create_and_enqueue_job(failing_job)
        create_worker("default", name="gone", burst=True, with_scheduler=False).work()
        self.queue.job_handle_failure(JobStatus.STOPPED, self._started_job(), "stopped")

        samples = self.scrape()

        outcomes = {
            o: samples["scheduler_jobs_completed_total", o, "default"] for o in ("successful", "failed", "stopped")
        }
        self.assertEqual({"successful": 2, "failed": 1, "stopped": 1}, outcomes)
        self.assertEqual(0, samples["scheduler_jobs_completed_total", "successful", "low"])
        self.assertEqual(0, samples["scheduler_workers", "busy"])

    def test_run_and_wait_seconds(self):
        for run_seconds in (5, 7.5):
            job = self._started_job()
            job.started_at = utcnow() - timedelta(seconds=run_seconds)
            job.enqueued_at = job.started_at - timedelta(seconds=30)
            self.queue.job_handle_success(job, result=None, job_info_ttl=100, result_ttl=100)

        samples = self.scrape()

        self.assertAlmostEqual(12.5, samples["scheduler_job_run_seconds_total", "default"], delta=0.5)
        self.assertAlmostEqual(60, samples["scheduler_job_wait_seconds_total", "default"], delta=0.5)

    def test_time_until_an_abandoned_job_was_noticed_is_not_run_time(self):
        job = self._started_job(timeout=10)
        job.started_at = utcnow() - timedelta(hours=5)

        self.queue.job_handle_failure(JobStatus.FAILED, job, "abandoned")

        self.assertEqual(10, self.scrape()["scheduler_job_run_seconds_total", "default"])

    def test_clocks_that_disagree_do_not_lower_the_totals(self):
        job = self._started_job()
        job.enqueued_at = utcnow() + timedelta(seconds=60)
        job.started_at = utcnow() + timedelta(seconds=30)

        self.queue.job_handle_success(job, result=None, job_info_ttl=100, result_ttl=100)

        samples = self.scrape()
        self.assertEqual(0, samples["scheduler_job_run_seconds_total", "default"])
        self.assertEqual(0, samples["scheduler_job_wait_seconds_total", "default"])

    def test_job_whose_process_died_counts_its_run_time(self):
        job = self.queue.create_and_enqueue_job(test_job)
        parents_copy = JobModel.get(job.name, self.connection)
        job.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.connection)
        job.set_field("started_at", utcnow() - timedelta(seconds=20), self.connection)
        worker = create_worker("default", name="parent", with_scheduler=False)

        with mock.patch.object(worker, "_wait_for_job_execution_process", return_value=(1, 9)):
            worker.monitor_job_execution_process(parents_copy, self.queue)

        samples = self.scrape()
        self.assertEqual(1, samples["scheduler_jobs_completed_total", "failed", "default"])
        self.assertAlmostEqual(20, samples["scheduler_job_run_seconds_total", "default"], delta=1)


class TestMetricsPage(MetricsTestCase):
    def test_jobs_by_status(self):
        for _ in range(2):
            self.queue.create_and_enqueue_job(test_job)
        self.queue.create_and_enqueue_job(test_job, when=utcnow() + timedelta(hours=1))
        self.queue.cancel_job(self.queue.create_and_enqueue_job(test_job).name)
        now = utcnow().timestamp()
        self.connection.zadd(self.queue.failed_job_registry.key, {"kept": now + 100, "expired": now - 100})
        self.connection.zadd(self.queue.finished_job_registry.key, {"kept": now + 100, "expired": now - 100})

        samples = self.scrape()

        counts = {status: samples["scheduler_jobs", "default", status] for status in Queue.REGISTRIES}
        self.assertEqual(
            {"queued": 2, "scheduled": 1, "canceled": 1, "failed": 1, "finished": 1, "active": 0, "deferred": 0}, counts
        )
        self.assertEqual(0, samples["scheduler_jobs", "low", "queued"])
        self.assertEqual(1, samples["scheduler_queue_up", "default"])

    def test_oldest_queued_job_age(self):
        job = self.queue.create_and_enqueue_job(test_job)
        job.set_field("enqueued_at", utcnow() - timedelta(minutes=5), self.connection)

        samples = self.scrape()

        self.assertAlmostEqual(300, samples["scheduler_oldest_queued_job_age_seconds", "default"], delta=2)
        self.assertEqual(0, samples["scheduler_oldest_queued_job_age_seconds", "low"])

    def test_workers_and_scheduler(self):
        create_worker("default", "low", name="both", with_scheduler=False).worker_start()
        create_worker("default", name="one", with_scheduler=False).worker_start()
        SchedulerLock("low").acquire("1:token", connection=self.connection, expire=60)

        samples = self.scrape()

        self.assertEqual(2, samples["scheduler_queue_workers", "default"])
        self.assertEqual(1, samples["scheduler_queue_workers", "low"])
        self.assertEqual(2, samples["scheduler_workers", "started"])
        self.assertEqual(0, samples["scheduler_workers", "idle"])
        self.assertEqual(0, samples["scheduler_scheduler_running", "default"])
        self.assertEqual(1, samples["scheduler_scheduler_running", "low"])

    def test_unreachable_broker_reports_only_that_it_is_down(self):
        self.queues.update({"down": DOWN, "down2": DOWN})
        reached = []
        get = get_queue

        def spy(name, fail_fast=False):
            reached.append((name, fail_fast))
            return get(name, fail_fast=fail_fast)

        in_memory = SCHEDULER_CONFIG.BROKER.value == "fakeredis"
        with mock.patch("scheduler.helpers.metrics.get_queue", side_effect=spy):
            if in_memory:  # the in-memory broker is always reachable
                from redis.exceptions import ConnectionError as RedisConnectionError

                snapshot = SchedulerCollector._read_workers

                def read_workers(connection):
                    if reached[-1][0].startswith("down"):
                        raise RedisConnectionError("down")
                    return snapshot(connection)

                with mock.patch.object(SchedulerCollector, "_read_workers", side_effect=read_workers):
                    samples = self.scrape()
            else:
                samples = self.scrape()

        self.assertEqual(
            {("scheduler_queue_up", "down"): 0, ("scheduler_queue_up", "down2"): 0},
            {key: value for key, value in samples.items() if key[-1].startswith("down") or key[1].startswith("down")},
        )
        self.assertEqual(1, samples["scheduler_queue_up", "default"])
        # Each broker that is down costs a timeout, so it is tried once and not once per queue.
        self.assertEqual([("default", True), ("low", True), ("down", True)], reached)

    def test_scrape_leaves_an_abandoned_job_for_maintenance(self):
        job = self.queue.create_and_enqueue_job(test_job)
        self.connection.zrem(self.queue.queued_job_registry.key, job.name)
        job.prepare_for_execution("worker", self.queue.active_job_registry, connection=self.connection)
        self.connection.zadd(self.queue.active_job_registry.key, {job.name: 1000})

        samples = self.scrape()

        self.assertEqual(1, samples["scheduler_jobs", "default", "active"])
        self.assertEqual(1000, self.connection.zscore(self.queue.active_job_registry.key, job.name))
        self.queue.clean_registries()
        self.assertEqual(JobStatus.FAILED, JobModel.get(job.name, self.connection).status)

    def test_round_trips_do_not_grow_with_the_number_of_jobs(self):
        def round_trips() -> int:
            pipeline_cls = type(self.connection.pipeline())
            with (
                mock.patch.object(
                    pipeline_cls, "execute", autospec=True, side_effect=pipeline_cls.execute
                ) as pipelines,
                mock.patch.object(
                    type(self.connection),
                    "execute_command",
                    autospec=True,
                    side_effect=type(self.connection).execute_command,
                ) as commands,
            ):
                list(SchedulerCollector().collect())
            return pipelines.call_count + commands.call_count

        self.queue.create_and_enqueue_job(test_job)
        one = round_trips()
        for _ in range(20):
            self.queue.create_and_enqueue_job(test_job)
        self.assertEqual(one, round_trips())


class TestAccess(MetricsTestCase):
    def _status(self, **kwargs) -> int:
        return self.client.get(reverse("scheduler_metrics"), **kwargs).status_code

    def test_staff_only(self):
        self.assertEqual(200, self._status())
        self.client.logout()
        self.assertEqual(404, self._status())
        self.client.force_login(User.objects.create_user("not-staff"))
        self.assertEqual(404, self._status())

    def test_token(self):
        self.client.logout()
        self.assertEqual(404, self._status(headers={"Authorization": "Bearer valid"}))  # no tokens by default
        with mock.patch.object(SCHEDULER_CONFIG, "TOKEN_VALIDATION_METHOD", lambda token: token == "Bearer valid"):
            for url_name in ("scheduler_metrics", "queues_home_json"):
                with self.subTest(url_name):
                    url = reverse(url_name)
                    self.assertEqual(200, self.client.get(url, headers={"Authorization": "Bearer valid"}).status_code)
                    self.assertEqual(404, self.client.get(url, headers={"Authorization": "Bearer no"}).status_code)
                    self.assertEqual(404, self.client.get(url).status_code)


class TestPrometheusClient(MetricsTestCase):
    def test_without_the_extra__not_found(self):
        import_ = builtins.__import__

        def without_prometheus(name, *args, **kwargs):
            if name.startswith("prometheus_client"):
                raise ModuleNotFoundError(f"No module named {name!r}", name="prometheus_client")
            return import_(name, *args, **kwargs)

        modules = {name: module for name, module in sys.modules.items() if name != "scheduler.helpers.metrics"}
        with (
            mock.patch.dict(sys.modules, modules, clear=True),
            mock.patch("builtins.__import__", side_effect=without_prometheus),
            self.assertLogs("scheduler", "WARNING") as logs,
        ):
            res = self.client.get(reverse("scheduler_metrics"))

        self.assertEqual(404, res.status_code)
        self.assertIn("django-tasks-scheduler[prometheus]", "".join(logs.output))

    def test_registering_does_not_contact_the_broker(self):
        with mock.patch("scheduler.helpers.metrics.get_queue") as get_queue_mock:
            CollectorRegistry(auto_describe=True).register(SchedulerCollector())
        get_queue_mock.assert_not_called()

    def test_described_metrics_are_the_collected_ones(self):
        collector = SchedulerCollector()
        self.assertEqual(
            [(m.name, m.type, m.documentation) for m in collector.describe()],
            [(m.name, m.type, m.documentation) for m in collector.collect()],
        )

    def test_openmetrics_format(self):
        res = self.client.get(
            reverse("scheduler_metrics"), headers={"Accept": "application/openmetrics-text; version=1.0.0"}
        )
        self.assertIn("application/openmetrics-text", res["Content-Type"])
        self.assertTrue(res.content.endswith(b"# EOF\n"))
