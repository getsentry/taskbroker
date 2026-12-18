from __future__ import annotations

import datetime
import logging
from collections.abc import Callable
from concurrent import futures
from typing import Any, override

from arroyo.backends.abstract import SimpleProducerFuture
from arroyo.backends.kafka import KafkaPayload
from arroyo.types import BrokerValue, Topic
from sentry_protos.taskbroker.v1.taskbroker_pb2 import TaskActivation
from sentry_sdk.consts import OP, SPANDATA

from taskbroker_client.constants import (
    DEFAULT_PROCESSING_DEADLINE,
    INTERNAL_NAMESPACE,
    CompressionType,
)
from taskbroker_client.metrics import MetricsBackend
from taskbroker_client.retry import LastAction, Retry
from taskbroker_client.router import TaskRouter
from taskbroker_client.sdk import start_span
from taskbroker_client.task import ExternalTask, P, R, Task
from taskbroker_client.types import ContextHook, ProducerFactory, ProducerProtocol

logger = logging.getLogger(__name__)

ProducerFuture = futures.Future[BrokerValue[KafkaPayload]]


class TaskNamespace:
    """
    Task namespaces link topics, config and default retry mechanics together
    All tasks within a namespace are stored in the same topic and run by shared
    worker pool.
    """

    def __init__(
        self,
        name: str,
        application: str,
        producer_factory: ProducerFactory,
        router: TaskRouter,
        metrics: MetricsBackend,
        retry: Retry | None,
        expires: int | datetime.timedelta | None = None,
        processing_deadline_duration: int = DEFAULT_PROCESSING_DEADLINE,
        app_feature: str | None = None,
        context_hooks: list[ContextHook] | None = None,
        is_raw_mode: bool = False,
    ):
        self.name = name
        self.application = application
        self.router = router
        self.default_retry = retry
        self.default_expires = expires  # seconds
        self.default_processing_deadline_duration = processing_deadline_duration  # seconds
        self.is_raw_mode = is_raw_mode
        self.app_feature = app_feature or name
        self.context_hooks: list[ContextHook] = context_hooks or []
        self._registered_tasks: dict[str, Task[Any, Any]] = {}
        self._producers: dict[str, ProducerProtocol] = {}
        self._producer_factory = producer_factory
        self.metrics = metrics

    def get(self, name: str) -> Task[Any, Any]:
        """
        Get a registered task by name

        Raises KeyError when an unknown task is provided.
        """
        if name not in self._registered_tasks:
            raise KeyError(f"No task registered with the name {name}. Check your imports")
        return self._registered_tasks[name]

    def contains(self, name: str) -> bool:
        """
        Check if a task name has been registered
        """
        return name in self._registered_tasks

    @property
    def topic(self) -> str:
        """The topic that a namespace is routed to."""
        return self.router.route_namespace(self.name)

    def _validate_raw_mode(
        self,
        *,
        name: str,
        retry: Retry | None,
        expires: int | datetime.timedelta | None,
        processing_deadline_duration: int | datetime.timedelta | None,
        at_most_once: bool,
        compression_type: CompressionType,
        heartbeat: int | datetime.timedelta | None,
    ) -> None:
        """
        Reject task options that taskbroker ignores in raw mode.

        Nothing produces a raw-mode task: taskbroker consumes the topic and builds the
        activation itself. Options that a producer would normally embed in the
        activation therefore never reach the broker. Some of them it takes from the
        topic's `raw:` config instead, and the rest it hardcodes. Either way the
        decorator value is inert, so reject it here instead of dropping it silently at
        runtime.
        """
        if self._registered_tasks:
            registered = ", ".join(sorted(self._registered_tasks))
            raise ValueError(
                f"Raw-mode namespace {self.name!r} already has a registered task "
                f"({registered}). taskbroker only spawns the single taskname configured "
                f"for the raw topic, so {name!r} would never run. Give it its own namespace."
            )

        from_topic_config = []
        if expires is not None or self.default_expires is not None:
            from_topic_config.append("expires")
        if (
            processing_deadline_duration is not None
            or self.default_processing_deadline_duration != DEFAULT_PROCESSING_DEADLINE
        ):
            from_topic_config.append("processing_deadline_duration")
        if compression_type != CompressionType.PLAINTEXT:
            from_topic_config.append("compression_type")
        if from_topic_config:
            raise ValueError(
                f"Task {name!r} in raw-mode namespace {self.name!r} sets "
                f"{', '.join(from_topic_config)} (on the task or as a namespace default). "
                "In raw mode taskbroker takes these from the topic's `raw:` block in its "
                "own config, not from the decorator, so the value here has no effect and "
                "will silently drift from what is deployed."
            )

        if at_most_once:
            raise ValueError(
                f"Task {name!r} in raw-mode namespace {self.name!r} sets at_most_once. "
                "taskbroker hardcodes at_most_once=false for raw activations, so the task "
                "would still be retried past its processing deadline."
            )
        if heartbeat is not None:
            raise ValueError(
                f"Task {name!r} in raw-mode namespace {self.name!r} sets heartbeat. "
                "taskbroker never sets a heartbeat on raw activations, so it would be ignored."
            )
        if retry is not None and retry._times_exceeded == LastAction.Deadletter:
            raise ValueError(
                f"Task {name!r} in raw-mode namespace {self.name!r} sets "
                "retry times_exceeded=LastAction.Deadletter. taskbroker hardcodes Discard "
                "for raw activations, so exhausted tasks would be dropped, not deadlettered."
            )

    def register(
        self,
        *,
        name: str,
        retry: Retry | None = None,
        expires: int | datetime.timedelta | None = None,
        processing_deadline_duration: int | datetime.timedelta | None = None,
        at_most_once: bool = False,
        wait_for_delivery: bool = False,
        compression_type: CompressionType = CompressionType.PLAINTEXT,
        report_timeout_errors: bool = True,
        silenced_exceptions: tuple[type[BaseException], ...] | None = None,
        pass_headers: bool = False,
        heartbeat: int | datetime.timedelta | None = None,
    ) -> Callable[[Callable[P, R]], Task[P, R]]:
        """
        Register a task.

        Applied as a decorator to functions to enable them to be run
        asynchronously via taskworkers.

        Parameters
        ----------

        name: str
            The name of the task. This is serialized and must be stable across deploys.
        retry: Retry | None
            The retry policy for the task. If none and at_most_once is not enabled
            the Task namespace default retry policy will be used.
        expires: int | datetime.timedelta
            The number of seconds a task activation is valid for. After this
            duration the activation will be discarded and not executed.
        at_most_once : bool
            Enable at-most-once execution. Tasks with `at_most_once` cannot
            define retry policies, and use a worker side idempotency key to
            prevent processing deadline based retries.
        wait_for_delivery: bool
            If true, the task will wait for the delivery report to be received
            before returning.
        compression_type: CompressionType
            Ignored. Task parameters are always compressed with zstd.
        report_timeout_errors: bool
            Enable reporting of ProcessingDeadlineExceededError to Sentry.
        silenced_exceptions: tuple[type[BaseException], ...] | None
            A tuple of exception types that will not be reported by Sentry.
        pass_headers: bool
            If True, the task function will receive task activation headers
            as a keyword argument named `headers` (dict[str, str]).
        heartbeat: int | datetime.timedelta | None
            If set, the worker renews this task's heartbeat while it runs, and
            the broker retries it once a heartbeat is missed for this many seconds.
            Must be at least 10s and less than processing_deadline_duration.
        """

        def wrapped(func: Callable[P, R]) -> Task[P, R]:
            task_retry = retry
            if not at_most_once:
                task_retry = retry or self.default_retry
            if self.is_raw_mode:
                self._validate_raw_mode(
                    name=name,
                    retry=task_retry,
                    expires=expires,
                    processing_deadline_duration=processing_deadline_duration,
                    at_most_once=at_most_once,
                    compression_type=compression_type,
                    heartbeat=heartbeat,
                )
            task = Task(
                name=name,
                func=func,
                namespace=self,
                retry=task_retry,
                expires=expires or self.default_expires,
                processing_deadline_duration=(
                    processing_deadline_duration or self.default_processing_deadline_duration
                ),
                at_most_once=at_most_once,
                wait_for_delivery=wait_for_delivery,
                compression_type=compression_type,
                report_timeout_errors=report_timeout_errors,
                silenced_exceptions=silenced_exceptions,
                pass_headers=pass_headers,
                heartbeat=heartbeat,
            )
            # TODO(taskworker) tasks should be registered into the registry
            # so that we can ensure task names are globally unique
            self._registered_tasks[name] = task
            return task

        return wrapped

    def _handle_produce_future(self, future: ProducerFuture, tags: dict[str, str]) -> None:
        if future.cancelled():
            self.metrics.incr("taskworker.registry.send_task.cancelled", tags=tags)
        elif future.exception(1):
            # this does not block since this callback only gets run when the future is finished and exception is set
            self.metrics.incr("taskworker.registry.send_task.failed", tags=tags)
        else:
            self.metrics.incr("taskworker.registry.send_task.success", tags=tags)

    def send_task(
        self, activation: TaskActivation, wait_for_delivery: bool = False
    ) -> ProducerFuture:
        topic = self.topic

        with start_span(
            name=activation.taskname,
            op=OP.QUEUE_PUBLISH,
            origin="taskworker",
            attributes={
                SPANDATA.MESSAGING_DESTINATION_NAME: activation.namespace,
                SPANDATA.MESSAGING_MESSAGE_ID: activation.id,
                SPANDATA.MESSAGING_SYSTEM: "taskworker",
            },
        ):
            produce_future = self._producer(topic).produce(
                Topic(name=topic),
                KafkaPayload(key=None, value=activation.SerializeToString(), headers=[]),
            )

        self.metrics.incr(
            "taskworker.registry.send_task.scheduled",
            tags={
                "namespace": activation.namespace,
                "taskname": activation.taskname,
                "topic": topic,
            },
        )
        if isinstance(produce_future, SimpleProducerFuture):
            raise TypeError("Producer returned a SimpleProducerFuture, which has no done callbacks")
        produce_future.add_done_callback(
            lambda future: self._handle_produce_future(
                future=future,
                tags={
                    "namespace": activation.namespace,
                    "taskname": activation.taskname,
                    "topic": topic,
                },
            )
        )
        if wait_for_delivery:
            try:
                produce_future.result(timeout=10)
            except Exception:
                logger.exception("Failed to wait for delivery")

        return produce_future

    def _producer(self, topic: str) -> ProducerProtocol:
        if topic not in self._producers:
            self._producers[topic] = self._producer_factory(topic)
        return self._producers[topic]


class ExternalNamespace(TaskNamespace):
    """
    A task namespace for tasks defined in another (target) application.

    The `application` parameter is the name of the target application which should
    be different than the current host application.

    Tasks registered here are ExternalTask instances that can only be dispatched
    to Kafka, not called locally.
    """

    @property
    @override
    def topic(self) -> str:
        return self.router.route_namespace(f"{self.application}:{self.name}")

    @override
    def register(
        self,
        *,
        name: str,
        retry: Retry | None = None,
        expires: int | datetime.timedelta | None = None,
        processing_deadline_duration: int | datetime.timedelta | None = None,
        at_most_once: bool = False,
        wait_for_delivery: bool = False,
        compression_type: CompressionType = CompressionType.PLAINTEXT,
        report_timeout_errors: bool = True,
        silenced_exceptions: tuple[type[BaseException], ...] | None = None,
        pass_headers: bool = False,
        heartbeat: int | datetime.timedelta | None = None,
    ) -> Callable[[Callable[P, R]], ExternalTask[P, R]]:
        """
        Register an external task stub.

        The decorated function body is never called; only its signature matters
        for type checking. dispatch via delay() or apply_async().

        Parameters
        ----------

        name: str
            The name of the task. This is serialized and must be stable across deploys.
        retry: Retry | None
            The retry policy for the task. If none and at_most_once is not enabled
            the Task namespace default retry policy will be used.
        expires: int | datetime.timedelta
            The number of seconds a task activation is valid for. After this
            duration the activation will be discarded and not executed.
        at_most_once : bool
            Enable at-most-once execution. Tasks with `at_most_once` cannot
            define retry policies, and use a worker side idempotency key to
            prevent processing deadline based retries.
        wait_for_delivery: bool
            If true, the task will wait for the delivery report to be received
            before returning.
        compression_type: CompressionType
            Ignored. Task parameters are always compressed with zstd.
        report_timeout_errors: bool
            Enable reporting of ProcessingDeadlineExceededError to Sentry.
        silenced_exceptions: tuple[type[BaseException], ...] | None
            A tuple of exception types that will not be reported by Sentry.
        """

        def wrapped(func: Callable[P, R]) -> ExternalTask[P, R]:
            task_retry = retry
            if not at_most_once:
                task_retry = retry or self.default_retry
            task: ExternalTask[P, R] = ExternalTask(
                name=name,
                func=func,
                namespace=self,
                retry=task_retry,
                expires=expires or self.default_expires,
                processing_deadline_duration=(
                    processing_deadline_duration or self.default_processing_deadline_duration
                ),
                at_most_once=at_most_once,
                wait_for_delivery=wait_for_delivery,
                compression_type=compression_type,
                report_timeout_errors=report_timeout_errors,
                silenced_exceptions=silenced_exceptions,
                pass_headers=pass_headers,
                heartbeat=heartbeat,
            )
            self._registered_tasks[name] = task
            return task

        return wrapped


# TODO(mark) All of TaskRegistry could be folded into TaskworkerApp later.
class TaskRegistry:
    """
    Registry of all namespaces.

    The TaskRegistry is responsible for handling namespace -> topic resolution
    during startup.
    """

    def __init__(
        self,
        application: str,
        producer_factory: ProducerFactory,
        router: TaskRouter,
        metrics: MetricsBackend,
        context_hooks: list[ContextHook] | None = None,
    ) -> None:
        self._application = application
        self._namespaces: dict[str, TaskNamespace] = {}
        self._external_namespaces: dict[str, ExternalNamespace] = {}
        self._producer_factory = producer_factory
        self._router = router
        self._metrics = metrics
        self._context_hooks: list[ContextHook] = context_hooks or []

    def contains(self, name: str) -> bool:
        return name in self._namespaces

    def get(self, name: str) -> TaskNamespace:
        """Fetch a namespace by name."""
        if name not in self._namespaces:
            raise KeyError(f"No task namespace with the name {name}")
        return self._namespaces[name]

    def get_task(self, namespace: str, task: str) -> Task[Any, Any]:
        """Fetch a task by namespace and name."""
        return self.get(namespace).get(task)

    def create_namespace(
        self,
        name: str,
        *,
        retry: Retry | None = None,
        expires: int | datetime.timedelta | None = None,
        processing_deadline_duration: int = DEFAULT_PROCESSING_DEADLINE,
        app_feature: str | None = None,
        internal: bool = False,
        is_raw_mode: bool = False,
    ) -> TaskNamespace:
        """
        Create a task namespace.

        Namespaces are mapped onto topics through the configured router allowing
        infrastructure to be scaled based on a region's requirements.

        Namespaces can define default behavior for tasks defined within a namespace.

        Set `is_raw_mode` when the namespace backs a topic that taskbroker consumes in
        "raw mode", where taskbroker builds activations from raw Kafka messages itself
        rather than a producer sending them. A raw topic maps 1:1 onto a namespace and
        onto a single task, both pinned in taskbroker's own config. The flag makes that
        contract explicit and rejects task options taskbroker would ignore; see
        `TaskNamespace._validate_raw_mode`.
        """
        if name == INTERNAL_NAMESPACE and not internal:
            raise ValueError(f"{INTERNAL_NAMESPACE!r} is reserved for internal taskbroker tasks.")
        if name in self._namespaces:
            raise ValueError(f"Task namespace with name {name} already exists.")
        namespace = TaskNamespace(
            name=name,
            application=self._application,
            router=self._router,
            metrics=self._metrics,
            producer_factory=self._producer_factory,
            retry=retry,
            expires=expires,
            processing_deadline_duration=processing_deadline_duration,
            app_feature=app_feature,
            context_hooks=self._context_hooks,
            is_raw_mode=is_raw_mode,
        )
        self._namespaces[name] = namespace

        return namespace

    def create_external_namespace(
        self,
        name: str,
        application: str,
        *,
        retry: Retry | None = None,
        expires: int | datetime.timedelta | None = None,
        processing_deadline_duration: int = DEFAULT_PROCESSING_DEADLINE,
    ) -> ExternalNamespace:
        """
        Create a namespace for tasks belonging to an external (target) application.

        `application` is the target app name; tasks dispatched here will be routed
        to that application's topic.
        """
        key = f"{application}:{name}"
        if key in self._external_namespaces:
            raise ValueError(f"External task namespace with name {name} already exists.")
        namespace = ExternalNamespace(
            name=name,
            application=application,
            router=self._router,
            metrics=self._metrics,
            producer_factory=self._producer_factory,
            retry=retry,
            expires=expires,
            processing_deadline_duration=processing_deadline_duration,
            context_hooks=self._context_hooks,
        )
        self._external_namespaces[key] = namespace
        return namespace

    def get_external(self, application: str, name: str) -> ExternalNamespace:
        """Fetch an external namespace by name."""
        key = f"{application}:{name}"
        if key not in self._external_namespaces:
            raise KeyError(f"No external task namespace in {application} named {name}")
        return self._external_namespaces[key]
