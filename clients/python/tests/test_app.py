from typing import override

import msgpack
import pytest
from sentry_protos.taskbroker.v1.taskbroker_pb2 import TaskActivation

from taskbroker_client.app import TaskbrokerApp, import_app
from taskbroker_client.canary import CANARY_TASK_NAME
from taskbroker_client.constants import INTERNAL_NAMESPACE
from taskbroker_client.retry import Retry
from taskbroker_client.router import TaskRouter
from taskbroker_client.task import Task

from .conftest import StubAtMostOnce, producer_factory


class StubRouter(TaskRouter):
    @override
    def route_namespace(self, name: str) -> str:
        return "honk"


def test_taskregistry_router_object() -> None:
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory, router_class=StubRouter())
    ns = app.taskregistry.create_namespace("test")
    assert ns.topic == "honk"


def test_taskregistry_router_str() -> None:
    app = TaskbrokerApp(
        name="acme",
        producer_factory=producer_factory,
        router_class="taskbroker_client.router.DefaultRouter",
    )
    ns = app.taskregistry.create_namespace("test")
    assert ns.topic == "taskworker"


def test_import_app() -> None:
    app = import_app("examples.app:app")
    assert app.name == "example-app"


def test_import_app_rejects_non_app() -> None:
    with pytest.raises(TypeError):
        import_app("examples.app:producer_factory")


def test_taskregistry_router_str_rejects_non_router() -> None:
    with pytest.raises(TypeError):
        TaskbrokerApp(
            name="acme",
            producer_factory=producer_factory,
            router_class="taskbroker_client.metrics.NoOpMetricsBackend",
        )


def test_metrics_str_rejects_non_backend() -> None:
    with pytest.raises(TypeError):
        TaskbrokerApp(
            name="acme",
            producer_factory=producer_factory,
            metrics_class="taskbroker_client.router.DefaultRouter",
        )


def test_set_config() -> None:
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory)
    app.set_config({"rpc_secret": "testing", "ignored": "key"})
    assert app.config["rpc_secret"] == "testing"
    assert "ignored" not in app.config


def test_registers_internal_canary_task(capsys: pytest.CaptureFixture[str]) -> None:
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory)

    namespace = app.get_namespace(INTERNAL_NAMESPACE)
    task = app.get_task(INTERNAL_NAMESPACE, CANARY_TASK_NAME)

    assert namespace.name == INTERNAL_NAMESPACE
    assert isinstance(task, Task)
    assert task.name == CANARY_TASK_NAME
    task()

    assert capsys.readouterr().out == "Running canary task...\nDone running canary task!\n"


def test_should_attempt_at_most_once() -> None:
    activation = TaskActivation(
        id="111",
        taskname="examples.simple_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    )
    at_most = StubAtMostOnce()
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory)
    app.at_most_once_store(at_most)
    assert app.should_attempt_at_most_once(activation)
    assert not app.should_attempt_at_most_once(activation)


def test_create_namespace() -> None:
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory, router_class=StubRouter())
    ns = app.create_namespace("test")
    assert ns.name == "test"
    assert ns.topic == "honk"

    retry = Retry(times=3)
    ns = app.create_namespace(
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
    assert ns.topic == "honk"
    assert ns.app_feature == "anvils"

    fetched = app.get_namespace("test-two")
    assert fetched == ns

    with pytest.raises(KeyError):
        app.get_namespace("invalid")


def test_create_external_namespace() -> None:
    class ExternalRouter(TaskRouter):
        @override
        def route_namespace(self, name: str) -> str:
            if name == "other:test":
                return "other-test"
            if name == "ext:test":
                return "ext-test"
            if name == "test":
                return "tester"
            raise ValueError(f"unknown namespace {name}")

    app = TaskbrokerApp(
        name="acme", producer_factory=producer_factory, router_class=ExternalRouter()
    )

    ns = app.create_namespace("test")
    assert ns.application == "acme"
    assert ns.name == "test"
    assert ns.topic == "tester"

    ext = app.create_external_namespace(application="ext", name="test")
    assert ext.application == "ext"
    assert ext.name == "test"
    assert ext.topic == "ext-test"

    retry = Retry(times=3)
    other = app.create_external_namespace(
        application="other",
        name="test",
        retry=retry,
        expires=60 * 10,
        processing_deadline_duration=60,
    )
    assert other.default_retry == retry
    assert other.default_processing_deadline_duration == 60
    assert other.default_expires == 60 * 10
    assert other.name == "test"
    assert other.application == "other"
    assert other.topic == "other-test"

    # external namespaces are stored separately from in-app namespaces
    # and from each other.
    assert app.taskregistry.get_external("ext", "test") == ext
    assert app.taskregistry.get_external("other", "test") == other
    assert app.taskregistry.get("test") == ns


def test_get_task() -> None:
    app = TaskbrokerApp(name="acme", producer_factory=producer_factory, router_class=StubRouter())
    ns = app.create_namespace(name="tests")

    @ns.register(name="test.simpletask")
    def simple_task() -> None:
        raise NotImplementedError

    task = app.get_task(ns.name, "test.simpletask")
    assert isinstance(task, Task)

    with pytest.raises(KeyError):
        app.get_task("nope", "test.simpletask")

    with pytest.raises(KeyError):
        app.get_task(ns.name, "nope")
