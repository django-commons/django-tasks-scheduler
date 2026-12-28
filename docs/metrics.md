# Prometheus metrics

A page with the figures of all your queues, for [Prometheus](https://prometheus.io/) to scrape.

## Setup

1. Install the `prometheus` extra:
   ```shell
   pip install django-tasks-scheduler[prometheus]
   ```
   Without it, the page returns 404.

2. Allow Prometheus to read the page. It is open to staff users, and to requests with an `Authorization` header that your
   `TOKEN_VALIDATION_METHOD` accepts. The method receives the whole header, including `Bearer`:
   ```python
   # settings.py
   import os
   import secrets
   from scheduler.types import SchedulerConfiguration


   def is_valid_token(header: str) -> bool:
       return secrets.compare_digest(header.encode(), f"Bearer {os.environ['METRICS_TOKEN']}".encode())


   SCHEDULER_CONFIG = SchedulerConfiguration(
       TOKEN_VALIDATION_METHOD=is_valid_token,
   )
   ```
   The same token gives access to the JSON statistics.

3. Add the page to your Prometheus configuration. The path depends on where you included `scheduler.urls`:
   ```yaml
   scrape_configs:
     - job_name: django-tasks-scheduler
       metrics_path: /scheduler/metrics
       authorization:
         credentials: <METRICS_TOKEN>
       static_configs:
         - targets: ["example.com"]
   ```

The figures come from the broker, so every web process gives the same answer. If you have several, scrape only one of them,
or the address of your load balancer.

## Metrics

| Metric                                    | Type    | Labels             | Meaning                                                            |
|-------------------------------------------|---------|--------------------|--------------------------------------------------------------------|
| `scheduler_queue_up`                      | gauge   | `queue`            | 1 if the queue's broker could be reached, else 0                   |
| `scheduler_jobs`                          | gauge   | `queue`, `status`  | Jobs that are `queued`, `scheduled`, `active`, `finished`, `failed`, `canceled` or `deferred` |
| `scheduler_oldest_queued_job_age_seconds` | gauge   | `queue`            | How long the next job to run has been waiting, 0 if none is        |
| `scheduler_queue_workers`                 | gauge   | `queue`            | Workers listening to the queue                                     |
| `scheduler_workers`                       | gauge   | `state`            | Workers by state, such as `idle`, `busy` or `suspended`            |
| `scheduler_scheduler_running`             | gauge   | `queue`            | 1 if a worker is scheduling the queue's jobs, else 0               |
| `scheduler_jobs_completed_total`          | counter | `queue`, `outcome` | Jobs that ended as `successful`, `failed` or `stopped`             |
| `scheduler_job_run_seconds_total`         | counter | `queue`            | Time spent running jobs                                            |
| `scheduler_job_wait_seconds_total`        | counter | `queue`            | Time jobs waited in the queue before they started                  |

- A queue whose broker can't be reached only has `scheduler_queue_up`.
- Finished and failed jobs leave `scheduler_jobs` when they expire. Use the counters to follow them over time.
- A job that is [retried](usage.md#retrying-failed-jobs) counts as `failed` once for each attempt that failed.
- The counters are kept in the broker, whether or not you use the page. They start at zero when you upgrade your workers,
  and again if the broker's data is lost.

Average run time of a queue's jobs:

```
sum by (queue) (rate(scheduler_job_run_seconds_total[5m])) / sum by (queue) (rate(scheduler_jobs_completed_total[5m]))
```

## Example alerts

```yaml
groups:
  - name: django-tasks-scheduler
    rules:
      - alert: SchedulerQueueUnreachable
        expr: scheduler_queue_up == 0
        for: 5m
      - alert: SchedulerQueueBackingUp
        expr: scheduler_oldest_queued_job_age_seconds > 600
        for: 5m
      - alert: SchedulerQueueWithoutWorkers
        expr: scheduler_queue_workers == 0
        for: 5m
      - alert: SchedulerNotRunning  # scheduled jobs are not being queued
        expr: scheduler_scheduler_running == 0
        for: 5m
      - alert: SchedulerJobsFailing  # more than 10% of the jobs
        expr: |
          sum by (queue) (rate(scheduler_jobs_completed_total{outcome="failed"}[15m]))
            / sum by (queue) (rate(scheduler_jobs_completed_total[15m])) > 0.1
        for: 5m
```

## Adding them to your own metrics page

If your project already has a metrics page, register the collector there instead:

```python
from prometheus_client import REGISTRY
from scheduler.helpers.metrics import SchedulerCollector

REGISTRY.register(SchedulerCollector())
```

The brokers are contacted only when the page is read. With `prometheus_client`'s multiprocess mode, register it in the registry
that your page creates for each request.
