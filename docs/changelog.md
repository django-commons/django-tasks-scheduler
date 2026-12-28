# Changelog

## Unreleased

### ⚠️ Breaking Changes

**Cron tasks now run in Django's `TIME_ZONE`, not in UTC. This moves the run times of existing tasks when you upgrade**, unless your
`TIME_ZONE` is UTC or you set `USE_TZ=False`:

| Settings                             | What changes                                                        |
|--------------------------------------|---------------------------------------------------------------------|
| `USE_TZ=True`, `TIME_ZONE` is UTC    | Nothing                                                             |
| `USE_TZ=True`, any other `TIME_ZONE` | Cron strings are read in local time instead of UTC                  |
| `USE_TZ=False`                       | Nothing, except that daily tasks no longer run twice in the hour that is repeated when the clocks go back |

- To keep a task running at the same moment, rewrite its cron string in local time. For example, `0 14 * * *` becomes `0 9 * * *` in
  New York in winter. It will follow daylight saving from then on.
- If you haven't set `TIME_ZONE`, Django uses `America/Chicago`.
- Runs that are already pending keep their old time, and the local time applies from the next one. So a daily task may run twice on the
  first day, or leave a gap of more than 24 hours.
- Cron strings in files exported earlier are read in local time too when you import them.

See [time zones](usage.md#time-zones-and-clock-changes).

### 🚀 Features

- [Prometheus metrics](metrics.md) for queues, jobs and workers
- [Retries](usage.md#retrying-failed-jobs) for failed jobs and tasks
- [Run jobs in sequence](usage.md#running-jobs-in-sequence) with `chain` and `depends_on`. Upgrade every worker before using it:
  older ones leave the later jobs waiting
- [Enqueue many jobs](usage.md#enqueueing-many-jobs) in few round trips with `enqueue_many` and `delay_many`
- [Groups](usage.md#groups) track jobs enqueued together: progress, results, waiting and canceling
- `scheduler_worker --workers N` [runs several workers](usage.md#running-several-workers-with-one-command) and replaces those that crash
- `wait_for_result` waits for a job and returns its return value

### 🐛 Bug Fixes

- Fix naive scheduled times running an hour early in winter #441
- Editing or disabling a task now updates its pending job #442
- Jobs created at the same moment no longer replace each other #443
- Job return values keep their type, such as `True` and `"5"` #444
- Show the cancel button on a running job's page #445
- Show each queue's host, port and DB on the queues page #446
- `scheduler_stats` shows failed and scheduled jobs #447
- `@job` uses its `connection` argument #448
- Unix socket queues use `USERNAME`, `PASSWORD` and `CONNECTION_KWARGS` #449
- Call the failure callback when a job's process dies #450
- A finished job always has its result: both are saved together #451
- Stopping a job no longer signals processes outside the worker #453
- The scheduler keeps running after a broker or database error #454
- Workers take over scheduling from a crashed one in minutes, and stop faster #455
- Jobs are no longer lost when a worker is interrupted just after taking them #456

## v4.5.1 🌈

### 🐛 Bug Fixes

- Jobs with `timeout=-1` are no longer marked as failed while they are running
- A failure callback that raises for an abandoned job no longer stops the worker
- A failed run is recorded on its task even when emailing the admins fails
- Fix the suspend, resume and kill-worker commands. Kill-worker stops the worker once its current job finishes, and no
  longer signals other processes in the worker's process group
- "At front" is no longer ignored for scheduled tasks
- Fix queues configured with `SENTINELS` failing with the Valkey broker

## v4.5.0 🌈

### 🚀 Features

- Add support for Django 6.1
- Support sentry-sdk 3; the `sentry` extra now requires sentry-sdk 2.23 or later
- Jobs continue the Sentry trace they were enqueued in

### 🐛 Bug Fixes

- Fix every job failing when the worker runs with `--sentry-dsn`

### 🧰 Maintenance

- Add Python 3.15 to the test matrix

### ⚠️ Removed

- Drop support for Django 5.0 and 5.1, both end-of-life; Django 5.2 or later is required

## v4.4.0 🌈

### 🚀 Features

- `float` and `json` task argument types; argument values up to 2048 characters
- Batch export, import and job deletion

### Improvements

- Workers no longer check every queued job before each dequeue
- The scheduler loop checks only its own queues' tasks
- Admin pages and bulk task actions no longer query per row
- Task executions are read from a per-task index; those created before upgrading no longer show
- `KvLock` builds on redis-py's `Lock`; `expire()` and `release()` no longer take a connection
- The package type-checks against `django-stubs`; `@job` callbacks are typed as `Callback`

### 🐛 Bug Fixes

- Only a scheduler lock's holder can extend or release it (the fakeredis broker now needs `fakeredis[lua]`)
- Lock registry cleanup per queue, not per worker
- The scheduler loop skips tasks disabled or deleted mid-loop, and survives a broken task
- `Task.save(update_fields=...)` persists the new job; a failed save leaves no job behind
- Exporting or displaying a task no longer changes it or calls callable arguments
- `import` is all or nothing; `import --reset` unschedules the tasks it removes
- `delete_failed_executions --func` deletes only the matching jobs
- `scheduler_worker --fork-job-execution false` and `--worker-ttl` work
- `get_current_job()` is isolated per thread and async context
- `TimerDeathPenalty` no longer rewrites every `JobTimeoutException` message
- `delay()` honors an explicit `at_front=False` override
- A cron task without a cron string fails validation instead of raising
- The admin no longer errors on a deleted task, an unscheduled run-once task, or a job that ended without starting
- `JobModel.create()` without a status queues the job
- `Task.delete()` returns Django's deletion counts

## v4.3.0 🌈

### 🐛 Bug Fixes

- Drain queues FIFO instead of in lexicographic order by job name #397
- Dequeue `at_front` jobs first instead of last #398
- Reschedule a task whose job was evicted from the broker, instead of leaving it frozen forever #399
- Drain `QueuedJobRegistry.empty()` past 1001 jobs; it silently left the rest behind #400
- Fix Empty Queue failing with HTTP 400 on any queue above `DATA_UPLOAD_MAX_NUMBER_FIELDS` #401
- Sweep registries once per `clean_registries` call rather than once per abandoned job; `has_failure_callback` is now a
  property #402
- Fix a python 3.11 crash in the job-action confirmation view, where `action in QueueJobAction` raises `TypeError`
- Run an abandoned job's failure callback after one timeout instead of two
- Fix the `KeyError` that broke every admin view probing queues when a sentinel queue runs on the fakeredis broker
- Close the worker's Django DB connections before forking, so job execution processes no longer fail on their first
  query #393
- Kill a job execution process that hangs past its timeout #395
- Stop a manual **Enqueue now**, or a save from a stale `Task` instance, starting a duplicate recurring chain #412

### 🧰 Maintenance

- Stop `TestWorkerAdmin` leaking broker configuration into the rest of the suite, silently disabling `FAKEREDIS=True`
- Wait for the worker to pick a job up before sending the stop command, instead of sleeping a fixed 100ms #409
- Skip release-drafter on pull requests, where a fork's read-only token makes it fail

### ⚠️ Removed

- `JobNamesRegistry.get_last_timestamp()`, whose only caller was the queued-job scoring fixed in #397

## v4.2.1 🌈

### 🐛 Bug Fixes

- Apply `result_ttl` to the job results stream, so results no longer accumulate in the broker forever #387
- Fix documented default values for `DEFAULT_FAILURE_TTL` and `DEFAULT_JOB_TTL`, which did not match the code #389

## v4.2.0 🌈

### 🚀 Features

- Add `get_current_job()` helper to access the running job from within a task #326 #373
- Show the job callable return value in the admin execution lists #336
- Suggest `@job`-registered callables in the Task admin `callable` field (autocomplete) #252

### 🐛 Bug Fixes

- Fix workers failing to connect with `redis` (redis-py) >= 8.0.0 when configured with host/port #375

### 🧰 Maintenance

- Fix the `FAKEREDIS=True` test configuration so the suite can run without a real broker
- Bump CI broker images to redis 8.8.0 and valkey 9.1.0

## v4.1.0 🌈

Welcome @cclauss and @DhavalGojiya as new maintainers!

### 🚀 Features

- Make worker compatible with Windows #335
- Add support for Django 6.0 #331

### 🐛 Bug Fixes

- Ensured transactional safety when writing to redis #296
- Correct error masking in `get_scheduled_task` and worker TTL expiry #360
- Handle `None` scheduled_time in `TaskAdmin.next_run` #363 #365
- Fix module permission check for queues and workers admin #313
- Check for a valid Task before rendering its link #318
- Fix annotation handling for Python 3.14+ #305 #309

### 🧰 Maintenance

- Add ruff linting rules to CI #314 #312 #310 #317
- Add pre-commit hooks with codespell, pyproject-fmt, and pyproject validation #316 #322
- Add intro video to README #308
- Add Python 3.14 and free-threaded 3.14t to test matrix #302 #306
- Turn off fail-fast in CI #303
- Fix typos in docs #304
- Replace legacy `US/Eastern` timezone with `America/New_York` #368
- Improve CI pipeline speed and supply chain security #355
- Add CI check to validate `uv.lock` is up-to-date #300

## v4.0.8 🌈

### 🐛 Bug Fixes

- fix:registries do not keep connections

## v4.0.7 🌈

### 🐛 Bug Fixes

- Fix: Scheduled jobs fail to execute: {'scheduled_time': ['Scheduled time must be in the future']} #297
- Fix Error with deserialize JobModel due to multi-processing #291

### 🧰 Maintenance

- Improve GitHub workflow performance using ruff action @DhavalGojiya #294

## v4.0.6 🌈

### 🐛 Bug Fixes

- Issue on task admin showing list of jobs where jobs have been deleted from broker #285
- Task admin view shows next run currently #288

### 🧰 Maintenance

- Added typing to many files

## v4.0.5 🌈

### 🐛 Bug Fixes

- fix:repeatable task without start date #276
- fix:admin list of tasks showing local datetime #280
- fix:wait for job child process using os.waitpid #281

### 🧰 Maintenance

- refactor some tests

## v4.0.4 🌈

### 🐛 Bug Fixes

- Issue when `SCHEDULER_CONFIG` is a `dict` #273
- Do not warn about _non_serializable_fields #274

### 🧰 Maintenance

- Fix gha zizmor findings
- Update dependencies to latest versions

## v4.0.3 🌈

### 🐛 Bug Fixes

- Updated `scheduler_worker` management command argument to `--without-scheduler` since the worker has a scheduler by
  default.

## v4.0.2 🌈

### 🐛 Bug Fixes

- Add type hint for `JOB_METHODS_LIST`
- Fix issue creating new `ONCE` task without a scheduled time #270

### 🧰 Maintenance

- Update dependencies to latest versions
- Migrate to use `uv` instead of `poetry` for package management

## v4.0.0 🌈

See breaking changes in 4.0.0 beta versions.

### 🐛 Bug Fixes

- Fix issue with non-primitive parameters for @job #249

## v4.0.0b3 🌈

Refactor the code to make it more organized and easier to maintain. This includes:

- All types are under `types` instead of separated to `broker_types` and `settings_types`.
- Added `__all__` to `models`, and other packages.

## v4.0.0b2 🌈

### 🐛 Bug Fixes

- Fix bug when `SCHEDULER_CONFIG` is `SchedulerConfiguration`

## v4.0.0b1 🌈

### Breaking Changes

This version is a full revamp of the package. The main changes are related to removing the RQ dependency.
Worker/Queue/Job are all implemented in the package itself. This change allows for more flexibility and control over the
tasks.

Management commands:

- `rqstats` => `scheduler_stats`
- `rqworker` => `scheduler_worker`

Settings:

- `SCHEDULER_CONFIG` is now a `SchedulerConfiguration` object to help IDE guide settings.
- `SCHEDULER_QUEUES` is now a list of `QueueConfiguration` objects to help IDE guide settings.
- Configuring queue to use `SSL`/`SSL_CERT_REQS`/`SOCKET_TIMEOUT` is now done using `CONNECTION_KWARGS` in
  `QueueConfiguration`
  ```python
  SCHEDULER_QUEUES: Dict[str, QueueConfiguration] = {
      "default": QueueConfiguration(
          HOST="localhost",
          PORT=6379,
          USERNAME="some-user",
          PASSWORD="some-password",
          CONNECTION_KWARGS={  # Eventual additional Broker connection arguments
              "ssl_cert_reqs": "required",
              "ssl": True,
          },
      ),
      # ...
  }
   ```
- For how to configure in `settings.py`, please see the [settings documentation](./configuration.md).

## v3.0.2 🌈

### 🐛 Bug Fixes

- Fix issue updating wrong field #233

## v3.0.1 🌈

### 🐛 Bug Fixes

- Lookup error issue #228.

### 🧰 Maintenance

- Migrated to use ruff instead of flake8/black

## v3.0.0 🌈

### Breaking Changes

- Renamed `REDIS_CLIENT_KWARGS` configuration to `CLIENT_KWARGS`.

### 🚀 Features

- Created a new `Task` model representing all kind of scheduled tasks.
    - In future versions, `CronTask`, `ScheduledTask` and `RepeatableTask` will be removed.
    - `Task` model has a `task_type` field to differentiate between the types of tasks.
    - Old tasks in the database will be migrated to the new `Task` model automatically.

### 🧰 Maintenance

- Update dependencies to latest versions.

## v2.1.1 🌈

### 🐛 Bug Fixes

- Support for valkey sentinel configuration @amirreza8002 (#191)
- Fix issue with task being scheduled despite being already scheduled #202

## v2.1.0 🌈

### 🚀 Features

- Support for custom job-class for every worker, using `--job-class` option in `rqworker` command. @gabriels1234 (#160)
- Support for integrating with sentry, using `--sentry-dsn`, `--sentry-debug`, and `--sentry-ca-certs` options in
  `rqworker` command.
- Support for using ValKey as broker instead of redis.

### 🧰 Maintenance

- Refactor settings module.

## v2.0.0 🌈

### Breaking Changes

- Remove support for django 3.* and 4.*. Only support django 5.0 and above.

## v1.3.4 🌈

### 🧰 Maintenance

- Update dependencies to latest versions

## v1.3.3 🌈

### 🐛 Bug Fixes

- Fix issue of django generating a new migration when settings.SCHEDULER_QUEUES is changed #119

## v1.3.2 🌈

- Fix issue with job_details template on python3.12 @cyber237 #87

## v1.3.1 🌈

### 🐛 Bug Fixes

- Fix workers' page when there are no queues #83

### 🧰 Maintenance

- Removes psycopg2 dependency from pyproject.toml @mbi (#78)

## v1.3.0 🌈

### 🚀 Features

- Add to CronTask and RepeatableTask counters for successful/failed runs.

### 🧰 Maintenance

- Support for django 5.0
- Update homepage url @dirkmueller (#65)

## v1.2.4 🌈

### 🐛 Bug Fixes

- Fix for non-existent task @gabriels1234 (#62)

### 🧰 Maintenance

- Use rq `fetch_many`

## v1.2.3 🌈

### 🐛 Bug Fixes

- Fix When a job fails it becomes unscheduled #45

## v1.2.1 🌈

### 🐛 Bug Fixes

- Fix infinite loop on callback calling is_scheduled () #37.

## v1.2.0 🌈

### 🚀 Features

- Rename `*Job` models to `*Task` to differentiate.

## v1.1.0 🌈

### 🚀 Features

- Enable using stats view using api token
- Reverted, active jobs are not marked as scheduled as there is currently no new job instance for them.

### 🐛 Bug Fixes

- #32 Running jobs should be marked as scheduled jobs. @rstalbow (#33)

## v1.0.2 🌈

### 🧰 Maintenance

- Update dependencies

### 🐛 Bug Fixes

- Add missing migration and check for missing migrations

## v1.0.1 🌈

* Update dependencies
* Remove redundant log calls

## v1.0.0 🌈

* Migrated from django-rq-scheduler

<!--
### 🚀 Features

### 🐛 Bug Fixes

### 🧰 Maintenance
-->
