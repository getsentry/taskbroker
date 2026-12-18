from concurrent.futures import Future
from typing import Any
from unittest.mock import Mock

import msgpack
import pytest
import zstandard as zstd
from arroyo.backends.abstract import SimpleProducerFuture
from sentry_protos.taskbroker.v1.taskbroker_pb2 import (
    ON_ATTEMPTS_EXCEEDED_DEADLETTER,
    ON_ATTEMPTS_EXCEEDED_DISCARD,
)

from taskbroker_client.constants import CompressionType
from taskbroker_client.metrics import NoOpMetricsBackend
from taskbroker_client.registry import TaskNamespace, TaskRegistry
from taskbroker_client.retry import LastAction, Retry
from taskbroker_client.router import DefaultRouter
from taskbroker_client.task import Task

from .conftest import producer_factory


def test_namespace_register_task() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="tests.simple_task")
    def simple_task() -> None:
        raise NotImplementedError

    assert namespace.default_retry is None
    assert namespace.contains("tests.simple_task")
    assert not namespace.contains("nope")

    task = namespace.get("tests.simple_task")
    assert task
    assert task.name == "tests.simple_task"


def test_namespace_register_inherits_default_retry() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=Retry(times=5, on=(RuntimeError,)),
    )

    @namespace.register(name="test.no_retry_param")
    def no_retry_param() -> None:
        raise NotImplementedError

    retry = Retry(times=2, times_exceeded=LastAction.Deadletter)

    @namespace.register(name="test.with_retry_param", retry=retry)
    def with_retry_param() -> None:
        raise NotImplementedError

    with_retry = namespace.get("test.with_retry_param")
    assert with_retry.retry == retry

    @namespace.register(name="test.retry_none", retry=None)
    def retry_none_param() -> None:
        raise NotImplementedError

    with_retry = namespace.get("test.retry_none")
    assert with_retry.retry == namespace.default_retry


def test_register_inherits_default_expires_processing_deadline() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
        expires=10 * 60,
        processing_deadline_duration=5,
    )

    @namespace.register(name="test.no_expires")
    def no_expires() -> None:
        raise NotImplementedError

    @namespace.register(name="test.with_expires", expires=30 * 60, processing_deadline_duration=10)
    def with_expires() -> None:
        raise NotImplementedError

    no_expires_task = namespace.get("test.no_expires")
    activation = no_expires_task.create_activation([], {})
    assert activation.expires == 10 * 60
    assert activation.processing_deadline_duration == 5

    with_expires_task = namespace.get("test.with_expires")
    activation = with_expires_task.create_activation([], {})
    assert activation.expires == 30 * 60
    assert activation.processing_deadline_duration == 10


def test_namespace_get_unknown() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    with pytest.raises(KeyError) as err:
        namespace.get("nope")
    assert "No task registered" in str(err)


def test_namespace_send_task_no_retry() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="test.simpletask")
    def simple_task() -> None:
        raise NotImplementedError

    activation = simple_task.create_activation([], {})
    assert activation.retry_state.attempts == 0
    assert activation.retry_state.max_attempts == 1
    assert activation.retry_state.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DISCARD

    mock_producer = Mock()
    namespace._producers["taskworker"] = mock_producer

    ret_value: Future[Any] = Future()
    mock_producer.produce.return_value = ret_value

    assert namespace.send_task(activation) is ret_value
    assert mock_producer.produce.call_count == 1

    mock_call = mock_producer.produce.call_args
    assert mock_call[0][0].name == "taskworker"

    proto_message = mock_call[0][1].value
    assert proto_message == activation.SerializeToString()


def test_namespace_send_task_rejects_simple_producer_future() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="test.simpletask")
    def simple_task() -> None:
        raise NotImplementedError

    mock_producer = Mock()
    mock_producer.produce.return_value = SimpleProducerFuture()
    namespace._producers["taskworker"] = mock_producer

    with pytest.raises(TypeError):
        namespace.send_task(simple_task.create_activation([], {}))


def test_namespace_send_task_with_compression() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="test.compression_task", compression_type=CompressionType.ZSTD)
    def simple_task_with_compression(param: str) -> None:
        raise NotImplementedError

    activation = simple_task_with_compression.create_activation(
        args=["test_arg"], kwargs={"test_key": "test_value"}
    )

    assert activation.headers.get("compression-type") == CompressionType.ZSTD.value

    expected_params = {"args": ["test_arg"], "kwargs": {"test_key": "test_value"}}

    decompressed_data = zstd.decompress(activation.parameters_bytes)
    actual_params = msgpack.unpackb(decompressed_data, raw=False)

    assert actual_params == expected_params
    assert activation.parameters == ""


def test_namespace_send_task_compresses_plaintext_task() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="test.plaintext_task", compression_type=CompressionType.PLAINTEXT)
    def plaintext_task(param: str) -> None:
        raise NotImplementedError

    activation = plaintext_task.create_activation(
        args=["test_arg"], kwargs={"test_key": "test_value"}
    )

    assert activation.headers.get("compression-type") == CompressionType.ZSTD.value

    expected_params = {"args": ["test_arg"], "kwargs": {"test_key": "test_value"}}

    decompressed_data = zstd.decompress(activation.parameters_bytes)
    actual_params = msgpack.unpackb(decompressed_data, raw=False)

    assert actual_params == expected_params
    assert activation.parameters == ""


def test_namespace_send_task_with_retry() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(
        name="test.simpletask", retry=Retry(times=3, times_exceeded=LastAction.Deadletter)
    )
    def simple_task() -> None:
        raise NotImplementedError

    activation = simple_task.create_activation([], {})
    assert activation.retry_state.attempts == 0
    assert activation.retry_state.max_attempts == 3
    assert activation.retry_state.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DEADLETTER

    mock_producer = Mock()
    namespace._producers["taskworker"] = mock_producer

    namespace.send_task(activation)
    assert mock_producer.produce.call_count == 1

    mock_call = mock_producer.produce.call_args
    proto_message = mock_call[0][1].value
    assert proto_message == activation.SerializeToString()


def test_namespace_with_retry_send_task() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=Retry(times=3),
    )

    @namespace.register(name="test.simpletask")
    def simple_task() -> None:
        raise NotImplementedError

    activation = simple_task.create_activation([], {})
    assert activation.retry_state.attempts == 0
    assert activation.retry_state.max_attempts == 3
    assert activation.retry_state.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DISCARD

    mock_producer = Mock()
    namespace._producers["taskworker"] = mock_producer

    namespace.send_task(activation)
    assert mock_producer.produce.call_count == 1

    mock_call = mock_producer.produce.call_args
    assert mock_call[0][0].name == "taskworker"

    proto_message = mock_call[0][1].value
    assert proto_message == activation.SerializeToString()


def test_namespace_with_wait_for_delivery_send_task() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=Retry(times=3),
    )

    @namespace.register(name="test.simpletask", wait_for_delivery=True)
    def simple_task() -> None:
        raise NotImplementedError

    activation = simple_task.create_activation([], {})

    mock_producer = Mock()
    namespace._producers["taskworker"] = mock_producer

    ret_value: Future[None] = Future()
    ret_value.set_result(None)
    mock_producer.produce.return_value = ret_value
    namespace.send_task(activation, wait_for_delivery=True)
    assert mock_producer.produce.call_count == 1

    mock_call = mock_producer.produce.call_args
    assert mock_call[0][0].name == "taskworker"

    proto_message = mock_call[0][1].value
    assert proto_message == activation.SerializeToString()


def test_registry_get() -> None:
    registry = TaskRegistry(
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
    )
    ns = registry.create_namespace(name="tests")

    assert isinstance(ns, TaskNamespace)
    assert ns.name == "tests"
    assert ns.application == "acme"
    assert ns.router
    assert ns == registry.get("tests")

    with pytest.raises(KeyError):
        registry.get("derp")

    assert registry.contains("derp") is False
    assert registry.contains("tests")


def test_registry_get_task() -> None:
    registry = TaskRegistry(
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
    )
    ns = registry.create_namespace(name="tests")

    @ns.register(name="test.simpletask")
    def simple_task() -> None:
        raise NotImplementedError

    task = registry.get_task(ns.name, "test.simpletask")
    assert isinstance(task, Task)

    with pytest.raises(KeyError):
        registry.get_task("nope", "test.simpletask")

    with pytest.raises(KeyError):
        registry.get_task(ns.name, "nope")


def test_registry_create_namespace_simple() -> None:
    registry = TaskRegistry(
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
    )
    ns = registry.create_namespace(name="tests")
    assert ns.default_retry is None
    assert ns.default_expires is None
    assert ns.default_processing_deadline_duration == 10
    assert ns.application == "acme"
    assert ns.name == "tests"
    assert ns.topic == "taskworker"
    assert ns.app_feature == "tests"

    retry = Retry(times=3)
    ns = registry.create_namespace(
        "test-two",
        retry=retry,
        expires=60 * 10,
        processing_deadline_duration=60,
        app_feature="anvils",
    )
    assert ns.default_retry == retry
    assert ns.default_processing_deadline_duration == 60
    assert ns.default_expires == 60 * 10
    assert ns.name == "test-two"
    assert ns.application == "acme"
    assert ns.topic == "taskworker"
    assert ns.app_feature == "anvils"


def test_registry_create_namespace_duplicate() -> None:
    registry = TaskRegistry(
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
    )
    registry.create_namespace(name="tests")
    with pytest.raises(ValueError, match="tests already exists"):
        registry.create_namespace(name="tests")


def raw_namespace(retry: Retry | None = None, **kwargs: Any) -> TaskNamespace:
    return TaskNamespace(
        name="tests.raw",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=retry,
        is_raw_mode=True,
        **kwargs,
    )


def test_raw_mode_namespace_allows_plain_task() -> None:
    namespace = raw_namespace()

    @namespace.register(name="tests.raw.consume", retry=Retry(times=3, delay=5))
    def consume(message_bytes: bytes) -> None:
        raise NotImplementedError

    assert namespace.is_raw_mode
    assert namespace.contains("tests.raw.consume")


def test_raw_mode_namespace_rejects_second_task() -> None:
    namespace = raw_namespace()

    @namespace.register(name="tests.raw.consume")
    def consume(message_bytes: bytes) -> None:
        raise NotImplementedError

    with pytest.raises(ValueError, match="would never run"):

        @namespace.register(name="tests.raw.other")
        def other(message_bytes: bytes) -> None:
            raise NotImplementedError


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"expires": 60}, id="expires"),
        pytest.param({"processing_deadline_duration": 90}, id="processing_deadline_duration"),
        pytest.param({"compression_type": CompressionType.ZSTD}, id="compression_type"),
    ],
)
def test_raw_mode_namespace_rejects_topic_config_params(kwargs: dict[str, Any]) -> None:
    namespace = raw_namespace()

    with pytest.raises(ValueError, match="takes these from the topic's `raw:` block"):

        @namespace.register(name="tests.raw.consume", **kwargs)
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError


@pytest.mark.parametrize(
    "namespace_kwargs",
    [
        pytest.param({"expires": 60}, id="expires"),
        pytest.param({"processing_deadline_duration": 90}, id="processing_deadline_duration"),
    ],
)
def test_raw_mode_namespace_rejects_topic_config_defaults(namespace_kwargs: dict[str, Any]) -> None:
    namespace = raw_namespace(**namespace_kwargs)

    with pytest.raises(ValueError, match="takes these from the topic's `raw:` block"):

        @namespace.register(name="tests.raw.consume")
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError


def test_raw_mode_namespace_rejects_at_most_once() -> None:
    namespace = raw_namespace()

    with pytest.raises(ValueError, match="hardcodes at_most_once=false"):

        @namespace.register(name="tests.raw.consume", at_most_once=True)
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError


def test_raw_mode_namespace_rejects_deadletter() -> None:
    namespace = raw_namespace()

    with pytest.raises(ValueError, match="hardcodes Discard"):

        @namespace.register(
            name="tests.raw.consume",
            retry=Retry(times=3, times_exceeded=LastAction.Deadletter),
        )
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError


def test_raw_mode_namespace_rejects_deadletter_from_namespace_default() -> None:
    namespace = raw_namespace(retry=Retry(times=3, times_exceeded=LastAction.Deadletter))

    with pytest.raises(ValueError, match="hardcodes Discard"):

        @namespace.register(name="tests.raw.consume")
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError


def test_registry_create_namespace_is_raw_mode() -> None:
    registry = TaskRegistry(
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
    )
    assert not registry.create_namespace("tests").is_raw_mode
    assert registry.create_namespace("tests.raw", is_raw_mode=True).is_raw_mode


def test_register_heartbeat_sets_activation_field() -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    @namespace.register(name="tests.heartbeat", processing_deadline_duration=60, heartbeat=10)
    def heartbeat_task() -> None:
        raise NotImplementedError

    assert heartbeat_task.create_activation([], {}).heartbeat == 10


@pytest.mark.parametrize(
    "heartbeat,match",
    [
        pytest.param(9, "at least 10s", id="too_small"),
        pytest.param(60, "less than its processing_deadline_duration", id="not_below_deadline"),
    ],
)
def test_register_rejects_invalid_heartbeat(heartbeat: int, match: str) -> None:
    namespace = TaskNamespace(
        name="tests",
        application="acme",
        producer_factory=producer_factory,
        router=DefaultRouter(),
        metrics=NoOpMetricsBackend(),
        retry=None,
    )

    with pytest.raises(ValueError, match=match):

        @namespace.register(
            name="tests.heartbeat", processing_deadline_duration=60, heartbeat=heartbeat
        )
        def heartbeat_task() -> None:
            raise NotImplementedError


def test_raw_mode_namespace_rejects_heartbeat() -> None:
    namespace = raw_namespace()

    with pytest.raises(ValueError, match="sets heartbeat"):

        @namespace.register(name="tests.raw.consume", heartbeat=10)
        def consume(message_bytes: bytes) -> None:
            raise NotImplementedError
