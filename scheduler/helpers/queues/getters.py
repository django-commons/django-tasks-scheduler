from typing import Any

from scheduler.redis_models.worker import WorkerModel
from scheduler.settings import SCHEDULER_CONFIG, get_queue_configuration, get_queue_names, logger
from scheduler.types import Broker, BrokerMetaData, ConnectionErrorTypes, ConnectionType, QueueConfiguration

from .queue_logic import Queue


def _fail_fast_kwargs(kwargs: dict[str, Any]) -> dict[str, Any]:
    """Returns a copy of `kwargs` with short-timeout, no-retry connection settings applied, unless the
    user already configured them explicitly (see `SchedulerConfiguration.FAIL_FAST_QUEUE_PROBING`)."""
    kwargs = dict(kwargs)
    kwargs.setdefault("socket_connect_timeout", SCHEDULER_CONFIG.QUEUE_PROBE_SOCKET_CONNECT_TIMEOUT)
    kwargs.setdefault("retry", None)
    return kwargs


def _get_connection(
    config: QueueConfiguration, use_strict_broker: bool = False, fail_fast: bool = False
) -> ConnectionType:
    """Returns a Broker connection to use based on parameters in SCHEDULER_QUEUES.

    `fail_fast` is used by admin views that probe every configured queue for read-only operations
    (e.g. locating a job across queues, queue/worker statistics), so that a single unreachable queue
    cannot stall the request for several seconds (redis-py >= 8 retries connection errors with backoff
    by default). See `SchedulerConfiguration.FAIL_FAST_QUEUE_PROBING` to opt out.
    """
    use_fakeredis = SCHEDULER_CONFIG.BROKER == Broker.FAKEREDIS
    if use_fakeredis:
        import fakeredis

        broker_cls = fakeredis.FakeRedis if not use_strict_broker else fakeredis.FakeStrictRedis
    else:
        broker_cls = BrokerMetaData[(SCHEDULER_CONFIG.BROKER, use_strict_broker)].connection_type

    apply_fail_fast = fail_fast and SCHEDULER_CONFIG.FAIL_FAST_QUEUE_PROBING
    connection_kwargs = config.CONNECTION_KWARGS or {}
    if apply_fail_fast:
        connection_kwargs = _fail_fast_kwargs(connection_kwargs)

    if config.URL:
        return broker_cls.from_url(config.URL, db=config.DB, **connection_kwargs)
    if config.UNIX_SOCKET_PATH:
        return broker_cls(
            unix_socket_path=config.UNIX_SOCKET_PATH,
            db=config.DB,
            username=config.USERNAME,
            password=config.PASSWORD,
            **connection_kwargs,
        )

    if config.SENTINELS and use_fakeredis:
        # fakeredis implements no Sentinel, and there is no `(Broker.FAKEREDIS, ...)` row in
        # `BrokerMetaData` to look one up in. A sentinel-configured queue also carries no HOST/PORT
        # to fall through with, so serve it from an in-memory server keyed by the master name --
        # two sentinel queues then stay as separate as they would be against a real broker.
        return broker_cls(host=config.MASTER_NAME or "fakeredis-sentinel", port=6379, db=config.DB or 0)

    if config.SENTINELS:
        full_connection_kwargs = {
            "db": config.DB,
            "password": config.PASSWORD,
            "username": config.USERNAME,
        }
        full_connection_kwargs.update(connection_kwargs)
        sentinel_kwargs = config.SENTINEL_KWARGS or {}
        if apply_fail_fast:
            sentinel_kwargs = _fail_fast_kwargs(sentinel_kwargs)
        SentinelClass = BrokerMetaData[(SCHEDULER_CONFIG.BROKER, use_strict_broker)].sentinel_type
        sentinel = SentinelClass(config.SENTINELS, sentinel_kwargs=sentinel_kwargs, **full_connection_kwargs)
        return sentinel.master_for(  # type: ignore[no-any-return, unused-ignore]  # needed with valkey
            config.MASTER_NAME,
            broker_cls,  # positional: the parameter is `redis_class` in redis-py and `valkey_class` in valkey-py
        )

    return broker_cls(
        host=config.HOST,
        port=config.PORT,
        db=config.DB,
        username=config.USERNAME,
        password=config.PASSWORD,
        **connection_kwargs,
    )


def get_queue_connection(queue_name: str, fail_fast: bool = False) -> ConnectionType:
    queue_settings = get_queue_configuration(queue_name)
    connection = _get_connection(queue_settings, fail_fast=fail_fast)
    return connection


def get_queue(name: str = "default", fail_fast: bool = False) -> Queue:
    """Returns an DjangoQueue using parameters defined in `SCHEDULER_QUEUES`"""
    queue_settings = get_queue_configuration(name)
    is_async = queue_settings.ASYNC
    connection = _get_connection(queue_settings, fail_fast=fail_fast)
    return Queue(name=name, connection=connection, is_async=is_async)


def get_broker_id(queue_name: str) -> str:
    """Returns a string that is the same for all queues on the same broker database. It may contain credentials."""
    config = get_queue_configuration(queue_name)
    return repr([getattr(config, field, None) for field in sorted(config.__CONNECTION_FIELDS__ | {"DB"})])


def _queue_names_by_broker() -> list[str]:
    """Returns the name of one queue on each distinct broker database the queues use."""
    seen: set[str] = set()
    queue_names = []
    for queue_name in get_queue_names():
        broker = get_broker_id(queue_name)
        if broker not in seen:
            seen.add(broker)
            queue_names.append(queue_name)
    return queue_names


def get_worker(name: str) -> WorkerModel | None:
    """Returns the live worker named `name`, looking it up directly on each broker instead of listing all workers."""
    for queue_name in _queue_names_by_broker():
        connection = _get_connection(get_queue_configuration(queue_name), fail_fast=True)
        try:
            worker = WorkerModel.get(name, connection=connection)
        except ConnectionErrorTypes as e:
            logger.error(f"Could not connect for queue {queue_name}: {e}")
            continue
        if worker is not None and worker.death is None:  # a stopped worker's record lingers briefly
            return worker
    return None


def get_all_workers() -> set[WorkerModel]:
    workers_set: set[WorkerModel] = set()
    # Workers are listed per broker, so queues sharing one would each list the same workers again.
    for queue_name in _queue_names_by_broker():
        connection = _get_connection(get_queue_configuration(queue_name), fail_fast=True)
        try:
            curr_workers: set[WorkerModel] = set(WorkerModel.all(connection=connection))
            workers_set.update(curr_workers)
        except ConnectionErrorTypes as e:
            logger.error(f"Could not connect for queue {queue_name}: {e}")
    return workers_set
