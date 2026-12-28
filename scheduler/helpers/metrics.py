"""Prometheus metrics, read from the brokers whenever they are collected.

Needs the `prometheus` extra: importing this module without it raises an `ImportError`.
"""

import dataclasses
from collections import Counter
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric

from scheduler.helpers.queues import Queue, get_queue
from scheduler.helpers.queues.getters import get_broker_id
from scheduler.helpers.utils import current_timestamp, utcnow
from scheduler.redis_models import JobModel, SchedulerLock, WorkerModel, as_str
from scheduler.redis_models.worker import WorkerStatus
from scheduler.settings import get_queue_names, logger
from scheduler.types import ConnectionErrorTypes, ConnectionType, TimeoutErrorTypes


@dataclasses.dataclass(slots=True, kw_only=True)
class _QueueSnapshot:
    job_counts: dict[str, int]
    oldest_queued_job_age: float
    scheduler_running: bool
    totals: dict[str, float]


class SchedulerCollector:
    """Collects the metrics of all configured queues.

    Reading must not change anything, as it happens every few seconds: counting jobs with `Queue.registry_counts()`, for
    example, would drop abandoned jobs before maintenance can mark them as failed.
    """

    def describe(self) -> list[Metric]:
        """Tells a registry the metrics' names. Without this, registering would collect them, contacting the brokers."""
        return list(_Families().all())

    def collect(self) -> Iterator[Metric]:
        families = _Families()
        worker_states: Counter[str] = Counter()
        # By broker, None for one that is down: it is tried only once, as each attempt may take until the timeout.
        workers_by_broker: dict[str, list[WorkerModel] | None] = {}
        for queue_name in get_queue_names():
            broker_id = get_broker_id(queue_name)
            if broker_id in workers_by_broker and workers_by_broker[broker_id] is None:
                families.queue_up.add_metric([queue_name], 0)
                continue
            try:
                queue = get_queue(queue_name, fail_fast=True)
                workers = workers_by_broker.get(broker_id)
                if workers is None:
                    workers = self._read_workers(queue.connection)
                    worker_states.update(worker.state.value for worker in workers)
                    workers_by_broker[broker_id] = workers
                snapshot = self._read_queue(queue)
            except (*ConnectionErrorTypes, *TimeoutErrorTypes) as e:
                logger.error(f"Could not connect for queue {queue_name}: {e}")
                workers_by_broker[broker_id] = None
                families.queue_up.add_metric([queue_name], 0)
                continue
            families.add_queue(queue_name, snapshot, sum(queue_name in worker.queue_names for worker in workers))
        for state in WorkerStatus:
            families.workers.add_metric([state.value], worker_states[state.value])
        yield from families.all()

    @staticmethod
    def _read_workers(connection: ConnectionType) -> list[WorkerModel]:
        return WorkerModel.all(connection)

    @staticmethod
    def _read_queue(queue: Queue) -> _QueueSnapshot:
        """Reads a queue's figures in two round trips, however many jobs it has."""
        expiring_registries = (queue.finished_job_registry, queue.failed_job_registry)
        with queue.connection.pipeline() as pipeline:
            for attr in queue.REGISTRIES.values():
                registry = getattr(queue, attr)
                if registry in expiring_registries:  # leave out expired jobs, which maintenance has yet to remove
                    pipeline.zcount(registry.key, f"({current_timestamp()}", "+inf")
                else:
                    pipeline.zcard(registry.key)
            pipeline.zrange(queue.queued_job_registry.key, 0, 0)
            SchedulerLock(queue.name).value(pipeline)
            pipeline.hgetall(queue.totals_key)
            *counts, first_queued, scheduler_token, totals = pipeline.execute()

        oldest_age = 0.0
        if first_queued:
            enqueued_at: Any = queue.connection.hget(JobModel.key_for(as_str(first_queued[0])), "enqueued_at")
            if enqueued_at is not None:
                oldest_age = max(0.0, (utcnow() - datetime.fromisoformat(as_str(enqueued_at))).total_seconds())
        return _QueueSnapshot(
            job_counts=dict(zip(queue.REGISTRIES, counts)),
            oldest_queued_job_age=oldest_age,
            scheduler_running=scheduler_token is not None,
            totals={as_str(field): float(value) for field, value in totals.items()},
        )


class _Families:
    """The metrics, without any samples until `add_queue` is called."""

    def __init__(self) -> None:
        self.queue_up = GaugeMetricFamily(
            "scheduler_queue_up", "Whether the queue's broker could be reached", labels=["queue"]
        )
        self.jobs = GaugeMetricFamily("scheduler_jobs", "Jobs in the queue, by status", labels=["queue", "status"])
        self.oldest_queued_job_age = GaugeMetricFamily(
            "scheduler_oldest_queued_job_age_seconds",
            "How long the next job to run has been waiting, 0 if none is",
            labels=["queue"],
        )
        self.queue_workers = GaugeMetricFamily(
            "scheduler_queue_workers", "Workers listening to the queue", labels=["queue"]
        )
        self.workers = GaugeMetricFamily("scheduler_workers", "Workers, by state", labels=["state"])
        self.scheduler_running = GaugeMetricFamily(
            "scheduler_scheduler_running", "Whether a worker is scheduling the queue's jobs", labels=["queue"]
        )
        self.jobs_completed = CounterMetricFamily(
            "scheduler_jobs_completed", "Jobs that ended, by outcome", labels=["queue", "outcome"]
        )
        self.job_run_seconds = CounterMetricFamily(
            "scheduler_job_run_seconds", "Time spent running jobs", labels=["queue"]
        )
        self.job_wait_seconds = CounterMetricFamily(
            "scheduler_job_wait_seconds", "Time jobs waited in the queue before they started", labels=["queue"]
        )

    def all(self) -> Iterator[Metric]:
        yield from vars(self).values()

    def add_queue(self, name: str, snapshot: _QueueSnapshot, workers: int) -> None:
        self.queue_up.add_metric([name], 1)
        for status, count in snapshot.job_counts.items():
            self.jobs.add_metric([name, status], count)
        self.oldest_queued_job_age.add_metric([name], snapshot.oldest_queued_job_age)
        self.queue_workers.add_metric([name], workers)
        self.scheduler_running.add_metric([name], int(snapshot.scheduler_running))
        for outcome in Queue.OUTCOMES.values():
            self.jobs_completed.add_metric([name, outcome], snapshot.totals.get(outcome, 0))
        self.job_run_seconds.add_metric([name], snapshot.totals.get("run_seconds", 0))
        self.job_wait_seconds.add_metric([name], snapshot.totals.get("wait_seconds", 0))
