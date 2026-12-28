import time
from unittest import mock

from redis.retry import Retry

from scheduler.helpers.queues.getters import _fail_fast_kwargs, _get_connection, get_queue
from scheduler.settings import SCHEDULER_CONFIG
from scheduler.tests import conf
from scheduler.tests.testtools import SchedulerBaseCase
from scheduler.types import Broker, BrokerMetaData, QueueConfiguration


class TestFailFastKwargs(SchedulerBaseCase):
    def test_defaults_are_injected_when_absent(self):
        kwargs = _fail_fast_kwargs({})
        self.assertIsNone(kwargs["retry"])
        self.assertEqual(kwargs["socket_connect_timeout"], SCHEDULER_CONFIG.QUEUE_PROBE_SOCKET_CONNECT_TIMEOUT)

    def test_user_configured_values_are_respected(self):
        retry = Retry(None, 3)
        kwargs = _fail_fast_kwargs({"retry": retry, "socket_connect_timeout": 42})
        self.assertIs(kwargs["retry"], retry)
        self.assertEqual(kwargs["socket_connect_timeout"], 42)

    def test_does_not_mutate_input(self):
        original = {}
        _fail_fast_kwargs(original)
        self.assertEqual(original, {})


class TestBrokerUnderTest(SchedulerBaseCase):
    def test_suite_runs_against_the_requested_broker(self):
        """CI's Valkey and fakeredis jobs once ran against Redis, and passed."""
        connection = get_queue("default").connection

        client_module = type(connection).__module__.split(".")[0]
        self.assertEqual(conf.BROKER.value, client_module)
        if conf.BROKER != Broker.FAKEREDIS:
            self.assertEqual(conf.BROKER_PORT, connection.connection_pool.connection_kwargs["port"])
            self.assertEqual(conf.BROKER == Broker.VALKEY, "valkey_version" in connection.info("server"))


class TestGetConnectionFailFast(SchedulerBaseCase):
    """Covers https://github.com/django-commons/django-tasks-scheduler/issues/378:
    unreachable queues should fail fast when views probe every configured queue, and that
    should be controllable via SCHEDULER_CONFIG.FAIL_FAST_QUEUE_PROBING.
    """

    def setUp(self) -> None:
        super().setUp()
        self._orig_broker = SCHEDULER_CONFIG.BROKER
        self._orig_fail_fast = SCHEDULER_CONFIG.FAIL_FAST_QUEUE_PROBING
        # These tests exercise real redis-py connection construction/kwargs, regardless of
        # whether the suite is otherwise running against fakeredis.
        SCHEDULER_CONFIG.BROKER = Broker.REDIS

    def tearDown(self) -> None:
        SCHEDULER_CONFIG.BROKER = self._orig_broker
        SCHEDULER_CONFIG.FAIL_FAST_QUEUE_PROBING = self._orig_fail_fast
        super().tearDown()

    def test_fail_fast_true_applies_short_timeout_and_disables_retry(self):
        config = QueueConfiguration(HOST="localhost", PORT=1, DB=0)
        connection = _get_connection(config, fail_fast=True)
        kwargs = connection.connection_pool.connection_kwargs
        self.assertIsNone(kwargs["retry"])
        self.assertEqual(kwargs["socket_connect_timeout"], SCHEDULER_CONFIG.QUEUE_PROBE_SOCKET_CONNECT_TIMEOUT)

    def test_fail_fast_false_uses_default_connection_settings(self):
        config = QueueConfiguration(HOST="localhost", PORT=1, DB=0)
        connection = _get_connection(config, fail_fast=False)
        kwargs = connection.connection_pool.connection_kwargs
        self.assertIsNotNone(kwargs["retry"])

    def test_fail_fast_respects_user_configured_connection_kwargs(self):
        config = QueueConfiguration(HOST="localhost", PORT=1, DB=0, CONNECTION_KWARGS={"socket_connect_timeout": 7})
        connection = _get_connection(config, fail_fast=True)
        kwargs = connection.connection_pool.connection_kwargs
        self.assertEqual(kwargs["socket_connect_timeout"], 7)
        self.assertIsNone(kwargs["retry"])

    def test_fail_fast_probing_can_be_disabled_globally(self):
        SCHEDULER_CONFIG.FAIL_FAST_QUEUE_PROBING = False
        config = QueueConfiguration(HOST="localhost", PORT=1, DB=0)
        connection = _get_connection(config, fail_fast=True)
        kwargs = connection.connection_pool.connection_kwargs
        self.assertIsNotNone(kwargs["retry"])

    def test_unreachable_queue_with_fail_fast_does_not_retry_with_backoff(self):
        config = QueueConfiguration(HOST="localhost", PORT=1, DB=0)
        connection = _get_connection(config, fail_fast=True)
        start = time.time()
        with self.assertRaises(Exception):
            connection.ping()
        self.assertLess(time.time() - start, 1.0)


class TestGetConnectionUnixSocket(SchedulerBaseCase):
    def test_credentials_and_client_options_are_used(self):
        """#449"""
        config = QueueConfiguration(
            UNIX_SOCKET_PATH="/run/broker.sock",
            DB=2,
            USERNAME="user",
            PASSWORD="secret",
            CONNECTION_KWARGS={"socket_timeout": 3},
        )
        for broker in (Broker.REDIS, Broker.VALKEY):
            for fail_fast in (False, True):
                with (
                    self.subTest(broker=broker, fail_fast=fail_fast),
                    mock.patch.object(SCHEDULER_CONFIG, "BROKER", broker),
                ):
                    pool = _get_connection(config, fail_fast=fail_fast).connection_pool

                    expected = {"path": "/run/broker.sock", "db": 2, "username": "user", "password": "secret"}
                    self.assertLessEqual({**expected, "socket_timeout": 3}.items(), pool.connection_kwargs.items())
                    pool.make_connection()


class TestGetConnectionSentinel(SchedulerBaseCase):
    def test_sentinel_config__returns_a_client_of_the_configured_broker(self):
        config = QueueConfiguration(SENTINELS=[("localhost", 26736)], MASTER_NAME="mymaster", DB=0)
        for broker in (Broker.REDIS, Broker.VALKEY):
            with self.subTest(broker=broker), mock.patch.object(SCHEDULER_CONFIG, "BROKER", broker):
                connection = _get_connection(config)

                self.assertIs(BrokerMetaData[(broker, False)].connection_type, type(connection))
                connection.connection_pool.make_connection()  # raised TypeError with valkey


class TestGetConnectionFakeredisSentinel(SchedulerBaseCase):
    """A sentinel-configured queue must still resolve under `FAKEREDIS=True`.

    `_get_connection` special-cased fakeredis when picking the connection class but not in the
    sentinel branch, which looked up `BrokerMetaData[(Broker.FAKEREDIS, ...)].sentinel_type` --
    a key that does not exist, because fakeredis has no sentinel support. Any admin view that
    probes every configured queue raised `KeyError` as soon as one of them used sentinels.
    """

    def setUp(self) -> None:
        # Set the broker before `super().setUp()`, which reaches for the default queue's connection.
        self._orig_broker = SCHEDULER_CONFIG.BROKER
        SCHEDULER_CONFIG.BROKER = Broker.FAKEREDIS
        super().setUp()

    def tearDown(self) -> None:
        SCHEDULER_CONFIG.BROKER = self._orig_broker
        super().tearDown()

    def test_sentinel_config_under_fakeredis__returns_a_working_fake_connection(self):
        import fakeredis

        config = QueueConfiguration(
            SENTINELS=[("localhost", 26736), ("localhost", 26737)],
            MASTER_NAME="mymaster",
            DB=0,
        )

        connection = _get_connection(config)

        self.assertIsInstance(connection, fakeredis.FakeRedis)
        self.assertTrue(connection.ping())
