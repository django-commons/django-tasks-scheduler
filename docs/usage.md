# Usage

## Enqueue jobs from code

```python
from scheduler import job


@job()
def long_running_func():
    pass


long_running_func.delay()  # Enqueue function in "default" queue
```

Specifying the queue where the job should be queued:

```python
@job("high")
def long_running_func():
    pass


long_running_func.delay()  # Enqueue function in "high" queue
```

You can pass in any arguments that RQ's job decorator accepts:

```python
from scheduler import job


@job("default", timeout=3600)
def long_running_func():
    pass


long_running_func.delay()  # Enqueue function with a timeout of 3600 seconds.
```

The job is enqueued through the connection configured for the queue. Pass `connection` to use another one:
`@job("default", connection=my_connection)`.

### Retrying failed jobs

```python
from scheduler import Retry, job


@job("default", retry=Retry(max=3, intervals=[10, 60, 300]))
def call_api(): ...
```

`max` is the number of attempts after the first. `intervals` is how many seconds to wait before each of them: one number for all,
or a list whose last value repeats if it is shorter than `max`. Without it, jobs are retried right away.
`queue.create_and_enqueue_job` accepts `retry` too, and scheduled tasks have [their own fields](#optional-fields) for it.

A job is retried if it raises an exception, times out, or if its process or worker dies. It is not retried if it was stopped,
canceled or deleted, or if its function had already returned.

- The failure callback runs once, after the last attempt. The job's page shows the error of each attempt (up to 10).
- To make a delayed retry, a worker with a scheduler must be running. It may be late by up to `SCHEDULER_INTERVAL` seconds. A worker
  with `--burst` can exit while retries are still waiting.
- Queues with `ASYNC=False` retry right away, whatever the intervals.
- Requeueing a job by hand gives it all its retries again.
- When upgrading, upgrade your workers first: older ones do not retry.

!!! warning
    A job may be retried after doing part of its work, so make sure it is safe to run it twice. In rare cases, such as a worker that
    loses its connection to the broker, two attempts can even overlap.

### Waiting for a job's result

```python
from scheduler import wait_for_result

job = long_running_func.delay()
value = wait_for_result(job, timeout=30)  # seconds, or None to wait for as long as it takes
```

It returns the job's return value, or raises one of these exceptions from `scheduler.helpers.results`, which share the base
class `JobResultError`:

| Exception             | When                                                                  |
|-----------------------|-----------------------------------------------------------------------|
| `JobFailedError`      | The job failed. `exc_string` has the traceback                        |
| `JobCanceledError`    | The job was canceled or stopped                                       |
| `JobWaitTimeoutError` | The job was not done in time. It is left running                      |
| `JobNotFoundError`    | The job or its result no longer exists                                |

A job with `result_ttl=0` raises a `ValueError`, since its result is not kept. If the job was enqueued with `connection`, pass
the same `connection` here.

!!! warning
    - Avoid waiting inside a job. If all workers are waiting, none is left to run the jobs they wait for.
    - Inside `transaction.atomic()`, the job can't see what you haven't committed yet.

### Reading a job's result without waiting

```python
from scheduler.helpers.queues import get_queue
from scheduler.redis_models import Result

result = Result.fetch_latest(get_queue("default").connection, job.name)  # None if there is no result (yet)
result.return_value
```

Return values are stored as JSON, so numbers, strings, booleans, lists and dictionaries keep their type (tuples become
lists). Anything else is stored as text.

### Default values

You can set in `settings.py` a default value for `DEFAULT_JOB_TTL` and `DEFAULT_JOB_TIMEOUT`.

```python
# settings.py
SCHEDULER_CONFIG = SchedulerConfiguration(
    DEFAULT_SUCCESS_TTL=10 * 60,  # Time To Live (TTL) in seconds to keep successful job results
    DEFAULT_FAILURE_TTL=365 * 24 * 60 * 60,  # Time To Live (TTL) in seconds to keep job failure information
    DEFAULT_JOB_TTL=10 * 60,  # Time To Live (TTL) in seconds to keep job information
    DEFAULT_JOB_TIMEOUT=5 * 60,  # timeout (seconds) for a job
)
```

## Managing tasks through the Django Admin

### Viewing list of scheduled tasks

![](media/admin-tasks-list.jpg)

### Viewing details of a scheduled task

It is possible to view list of executions of a task, as well as the details of a specific execution.
![](media/admin-task-details.jpg)

### Scheduling a task Through django-admin

* Sign in to the Django Admin site (e.g., http://localhost:8000/admin/) and locate the `Tasks Scheduler` section.
* Click on the **Add**  on `Tasks`
* Enter a unique name for the task in the **Name** field.
* Select the task type, and according to the type, the form will change for the scheduling details.
    * For `Repeatable task`
        * Enter an Interval, and choose the Interval unit. This will calculate the time before the function is called
          again.
        * In the Repeat field, enter the number of times the job is to be run. Leaving the field empty, means the job
          will be scheduled to run forever.
    * For `Cron task`
        * In the Repeat field, enter the number of times the job is to be run. Leaving the field empty, means the job
          will be scheduled to run forever.
        * In the cron string field, enter a cron string describing how often the job should run.
* In the **Callable** field, enter a Python dot notation path to the method that defines the job. For the example
  above, that would be `myapp.jobs.count`
* Choose your **Queue**.
  The queues listed are defined in your app `settings.py` under `SCHEDULER_QUEUES`.
* Enter the time the job is to be executed in the **Scheduled time** field, in Django's `TIME_ZONE`.
  Cron strings are read in UTC, or in `TIME_ZONE` when `USE_TZ=False`.

![](media/add-scheduled-task.jpg)

#### Optional fields:

* Select whether the job should take priority over existing queued jobs when it is queued (jobs waiting to be executed)
  by using **at front**.
* **Timeout** specifies the maximum time in seconds the job is allowed to run. A blank value uses
  `DEFAULT_JOB_TIMEOUT`, and `-1` means it can run forever.
* **Result TTL** (Time to live): The time to live value (in seconds) of the job result.
    - `-1`: Result never expires, you should delete jobs manually.
    - `0`: Result gets deleted immediately.
    - `n` (where `n > 0`) : Result expires after n seconds.
* **Max retries** and **Retry intervals**: how many times to run the task again if it fails, and the seconds to wait before each
  retry, such as `10,60,300`. The run only counts as failed, and the admins are only emailed, after the last attempt. The next run
  is scheduled then, so long retries can make a task skip runs. See [retrying failed jobs](#retrying-failed-jobs).

Once you are done, click **Save** and your job will be persisted to django database.

#### Editing a scheduled task

Changing a task's schedule, queue, timeout or result TTL replaces its pending job, and disabling the task removes it.
A job that is already queued or running is not affected.

#### Support for arguments for tasks

django-tasks-scheduler supports scheduling tasks calling methods with arguments, as well as arguments that should be
calculated in runtime.

![](media/add-args.jpg)

### Viewing queue statistics

![](media/admin-queues-list.jpg)

### Viewing queue specific registry jobs

![](media/admin-queue-registry.jpg)

### Viewing workers list

![](media/admin-workers-list.jpg)

### Viewing worker details

![](media/admin-worker-details.jpg)

## Enqueue jobs using the command line

It is possible to queue a job to be executed from the command line
using django management command:

```shell
python manage.py run_job -q {queue} -t {timeout} -r {result_ttl} {callable} {args}
```

## Running a worker to process queued jobs in the background

Create a worker to execute queued jobs on specific queues using:

```shell
usage: manage.py scheduler_worker [-h] [--pid PIDFILE] [--name NAME] [--worker-ttl WORKER_TTL] [--fork-job-execution FORK_JOB_EXECUTION] [--sentry-dsn SENTRY_DSN] [--sentry-debug] [--sentry-ca-certs SENTRY_CA_CERTS] [--burst]
                                  [--max-jobs MAX_JOBS] [--max-idle-time MAX_IDLE_TIME] [--without-scheduler] [--version] [-v {0,1,2,3}] [--settings SETTINGS] [--pythonpath PYTHONPATH] [--traceback] [--no-color] [--force-color]
                                  [--skip-checks]
                                  [queues ...]
```

More information about the different parameters can be found in the [commands documentation](commands.md).

### Running multiple workers as unix/linux services using systemd

You can have multiple workers running as system services.
To have multiple scheduler workers, edit the `/etc/systemd/system/scheduler_worker@.service`
file, make sure it ends with `@.service`, the following is example:

```ini
# /etc/systemd/system/scheduler_worker@.service
[Unit]
Description = scheduler_worker daemon
After = network.target

[Service]
WorkingDirectory = {{ path_to_your_project_folder } }
ExecStart = /home/ubuntu/.virtualenv/{ { your_virtualenv } }/bin/python \
            {{ path_to_your_project_folder } }/manage.py \
            scheduler_worker high default low
# Optional
# {{user to run scheduler_worker as}}
User = ubuntu
# {{group to run scheduler_worker as}}
Group = www-data
# Redirect logs to syslog
StandardOutput = syslog
StandardError = syslog
SyslogIdentifier = scheduler_worker
Environment = OBJC_DISABLE_INITIALIZE_FORK_SAFETY = YES
Environment = LC_ALL = en_US.UTF-8
Environment = LANG = en_US.UTF-8

[Install]
WantedBy = multi-user.target
```

After you are done editing the file, reload the settings and start the new workers:

```shell
sudo systemctl daemon-reload
sudo systemctl start scheduler_worker@{1..3}
```

You can target a specific worker using its number:

```shell
sudo systemctl stop scheduler_worker@2
```
