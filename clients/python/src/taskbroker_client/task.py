from __future__ import annotations

import datetime
import inspect
import time
from collections.abc import Callable, Collection, Mapping, MutableMapping
from functools import update_wrapper
from math import ceil
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar, get_origin, override
from uuid import uuid4

import msgpack
import sentry_sdk
import zstandard as zstd
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.taskbroker.v1.taskbroker_pb2 import (
    ON_ATTEMPTS_EXCEEDED_DISCARD,
    RetryState,
    TaskActivation,
)

from taskbroker_client.constants import DEFAULT_PROCESSING_DEADLINE, MIN_HEARTBEAT, CompressionType
from taskbroker_client.retry import Retry

if TYPE_CHECKING:
    from taskbroker_client.registry import ProducerFuture, TaskNamespace


ALWAYS_EAGER = False
"""
Whether or not tasks should be invoked eagerly (synchronously)
This can be mutated by application test harnesses to run tasks without Kafka.
"""

P = ParamSpec("P")
R = TypeVar("R")


def _join_surrogates(value: object) -> object:
    """
    Rebuild strings that hold a UTF-16 surrogate pair as two separate code points
    (e.g. an emoji parsed with `ast.literal_eval`), which msgpack can't encode as
    UTF-8. Pairs are joined into one character and lone halves become U+FFFD.
    """
    if isinstance(value, str):
        return value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    if isinstance(value, dict):
        return {_join_surrogates(k): _join_surrogates(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_join_surrogates(v) for v in value]
    return value


def assert_typed_kwarg(
    func: Callable[..., Any],
    param_name: str,
    expected_types: tuple[type, ...],
    context: str,
) -> None:
    """
    Validate that a function has a keyword argument with a compatible type annotation.

    Raises TypeError if:
    - The parameter does not exist
    - The parameter is positional-only
    - The parameter has a type annotation that is not in expected_types
    """
    sig = inspect.signature(func, eval_str=True)
    if param_name not in sig.parameters:
        raise TypeError(f"{context}: function does not have a {param_name!r} parameter")

    param = sig.parameters[param_name]
    if param.kind == inspect.Parameter.POSITIONAL_ONLY:
        raise TypeError(
            f"{context}: {param_name!r} parameter is positional-only. "
            f"It must be a keyword argument."
        )

    if param.annotation is not inspect.Parameter.empty:
        origin = get_origin(param.annotation)
        if origin is None:
            origin = param.annotation
        if origin not in expected_types:
            raise TypeError(
                f"{context}: {param_name!r} parameter has type {param.annotation!r}. "
                f"Expected one of: {', '.join(t.__name__ for t in expected_types)}."
            )


class Task(Generic[P, R]):
    def __init__(
        self,
        name: str,
        func: Callable[P, R],
        namespace: TaskNamespace,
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
    ):
        self.name = name
        self._func = func
        self._namespace = namespace
        self._expires = expires
        self._processing_deadline_duration = (
            processing_deadline_duration or DEFAULT_PROCESSING_DEADLINE
        )
        if at_most_once and retry:
            raise AssertionError("""
                You cannot enable at_most_once and have retries defined.
                Having retries enabled means that a task supports being executed
                multiple times and thus cannot be idempotent.
                """)
        if isinstance(heartbeat, datetime.timedelta):
            heartbeat = int(heartbeat.total_seconds())
        if heartbeat is not None:
            deadline = self._processing_deadline_duration
            if isinstance(deadline, datetime.timedelta):
                deadline = int(deadline.total_seconds())
            if heartbeat < MIN_HEARTBEAT:
                raise ValueError(
                    f"Task {name!r} heartbeat must be at least {MIN_HEARTBEAT}s, got {heartbeat}s"
                )
            if heartbeat >= deadline:
                raise ValueError(
                    f"Task {name!r} heartbeat ({heartbeat}s) must be less than its "
                    f"processing_deadline_duration ({deadline}s)"
                )
        self.heartbeat = heartbeat
        self._retry = retry
        self.at_most_once = at_most_once
        self.wait_for_delivery = wait_for_delivery
        self.compression_type = compression_type
        self.report_timeout_errors = report_timeout_errors
        self.silenced_exceptions = silenced_exceptions or ()
        self.pass_headers = pass_headers

        if pass_headers:
            assert_typed_kwarg(
                func,
                "headers",
                (dict, Mapping, MutableMapping, Any),
                f"Task {name!r} with pass_headers=True",
            )

        update_wrapper(self, func)

    @property
    def fullname(self) -> str:
        return f"{self._namespace.name}:{self.name}"

    @property
    def namespace(self) -> TaskNamespace:
        return self._namespace

    @property
    def retry(self) -> Retry | None:
        return self._retry

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        """
        Call the task function immediately.
        """
        return self._func(*args, **kwargs)

    def delay(self, *args: P.args, **kwargs: P.kwargs) -> None:
        """
        Schedule a task to run later with a set of arguments.

        The provided parameters will be msgpack encoded and stored within
        a `TaskActivation` protobuf that is appended to kafka
        """
        self.apply_async(args=args, kwargs=kwargs)

    def _create_activation_for_async_dispatch(
        self,
        args: Collection[object] | None = None,
        kwargs: Mapping[str, object] | None = None,
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
    ) -> tuple[TaskActivation, Collection[object], Mapping[str, object]]:
        if args is None:
            args = []
        if kwargs is None:
            kwargs = {}

        self._signal_send(task=self, args=args, kwargs=kwargs)

        # Generate an activation even if we're in immediate mode to
        # catch serialization errors in tests.
        activation = self.create_activation(
            args=args, kwargs=kwargs, headers=headers, expires=expires, countdown=countdown
        )
        return activation, args, kwargs

    def apply_async(
        self,
        args: Collection[object] | None = None,
        kwargs: Mapping[str, object] | None = None,
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
        **options: object,
    ) -> None:
        """
        Schedule a task to run later with a set of arguments.

        The provided parameters will be msgpack encoded and stored within
        a `TaskActivation` protobuf that is appended to kafka.
        """
        activation, args, kwargs = self._create_activation_for_async_dispatch(
            args=args, kwargs=kwargs, headers=headers, expires=expires, countdown=countdown
        )
        if ALWAYS_EAGER:
            self._call_func(*args, **kwargs)
        else:
            self._namespace.send_task(
                activation,
                wait_for_delivery=self.wait_for_delivery,
            )

    def apply_async_with_future(
        self,
        args: Collection[object] | None = None,
        kwargs: Mapping[str, object] | None = None,
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
        **options: object,
    ) -> ProducerFuture | None:
        """
        Schedule a task and return the producer future.

        This does not wait for delivery. Callers that need delivery confirmation
        must wait on the returned future themselves. Callers that do not need the
        future should use apply_async(). Ignoring the returned future does not
        cancel or prevent the produce; the task activation has already been
        handed to the producer.
        """
        activation, args, kwargs = self._create_activation_for_async_dispatch(
            args=args, kwargs=kwargs, headers=headers, expires=expires, countdown=countdown
        )
        if ALWAYS_EAGER:
            self._call_func(*args, **kwargs)
            return None

        return self._namespace.send_task(
            activation,
            wait_for_delivery=self.wait_for_delivery,
        )

    def apply_async_testing(
        self,
        args: Collection[object] | None = None,
        kwargs: Mapping[str, object] | None = None,
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
        bytes: int | None = None,
        seconds: float | None = None,
        **options: object,
    ) -> None:
        """
        Task dispatch for testing tools like the 'taskbroker-send-tasks' command in Sentry.

        If `bytes` is provided, the activation is padded to be at least that size.
        If `seconds` is provided, it is added to the default processing deadline.

        Normal `delay` and `apply_async` calls do not use this path.
        """
        if args is None:
            args = []
        if kwargs is None:
            kwargs = {}

        self._signal_send(task=self, args=args, kwargs=kwargs)

        activation = self.create_testing_activation(
            args=args,
            kwargs=kwargs,
            headers=headers,
            expires=expires,
            countdown=countdown,
            bytes=bytes,
            seconds=seconds,
        )
        if ALWAYS_EAGER:
            self._call_func(*args, **kwargs)
        else:
            self._namespace.send_task(
                activation,
                wait_for_delivery=self.wait_for_delivery,
            )

    def _call_func(self, *args: object, **kwargs: object) -> None:
        # Overridden in ExternalTask
        # Dispatch passes decoded or caller-supplied values, not `P`, so call through `...`.
        func: Callable[..., R] = self._func
        if self.pass_headers:
            if "headers" in kwargs:
                raise TypeError(
                    f"Task '{self.name}' has pass_headers=True, but 'headers' was passed in kwargs. "
                    "The 'headers' parameter is injected by the worker and cannot be passed by the caller."
                )
            func(*args, headers={}, **kwargs)
        else:
            func(*args, **kwargs)

    def _signal_send(
        self, task: Task[P, R], args: Collection[object], kwargs: Mapping[str, object]
    ) -> None:
        """
        This method is a stub that test harnesses can monkey patch to capture tasks that
        are being produced.
        """
        pass

    def _producer_metric_tags(self) -> dict[str, str]:
        return {
            "namespace": self._namespace.name,
            "taskname": self.name,
            "topic": self._namespace.topic,
        }

    def create_activation(
        self,
        args: Collection[object],
        kwargs: Mapping[str, object],
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
    ) -> TaskActivation:
        received_at = Timestamp()
        received_at.FromDatetime(datetime.datetime.now(tz=datetime.UTC))

        processing_deadline = self._processing_deadline_duration
        if isinstance(processing_deadline, datetime.timedelta):
            processing_deadline = int(processing_deadline.total_seconds())

        if expires is None:
            expires = self._expires
        if isinstance(expires, datetime.timedelta):
            expires = int(expires.total_seconds())

        if isinstance(countdown, datetime.timedelta):
            countdown = int(countdown.total_seconds())

        if not headers:
            headers = {}

        if headers.get("sentry-propagate-traces", True):
            headers = {
                "sentry-trace": sentry_sdk.get_traceparent() or "",
                "baggage": sentry_sdk.get_baggage() or "",
                **headers,
            }

        for hook in self._namespace.context_hooks:
            hook.on_dispatch(headers)

        # Monitor config is patched in by the sentry_sdk
        # however, taskworkers do not support the nested object,
        # nor do they use it when creating checkins.
        if "sentry-monitor-config" in headers:
            del headers["sentry-monitor-config"]

        for key, value in headers.items():
            if value is None or isinstance(value, (str, bytes, int, bool, float)):
                headers[key] = str(value)
            else:
                raise ValueError(
                    "Only scalar header values are supported. "
                    f"The `{key}` header value is of type {type(value)}"
                )

        data = {"args": args, "kwargs": kwargs}
        try:
            msgpack_bytes = msgpack.packb(data, use_bin_type=True)
        except UnicodeEncodeError:
            msgpack_bytes = msgpack.packb(_join_surrogates(data), use_bin_type=True)
            self.namespace.metrics.incr(
                "taskworker.producer.surrogates_repaired",
                tags=self._producer_metric_tags(),
            )

        # Parameters are always zstd-compressed, whatever their size or the task's
        # `compression_type`, to keep activations small in the broker's store.
        headers["compression-type"] = CompressionType.ZSTD.value
        start_time = time.perf_counter()
        parameters_bytes_val = zstd.compress(msgpack_bytes)
        elapsed = time.perf_counter() - start_time

        metric_tags = self._producer_metric_tags()
        self.namespace.metrics.distribution(
            "taskworker.producer.compressed_parameters_size",
            len(parameters_bytes_val),
            tags=metric_tags,
        )
        self.namespace.metrics.distribution(
            "taskworker.producer.compression_time",
            elapsed,
            tags=metric_tags,
        )

        return TaskActivation(
            id=uuid4().hex,
            application=self._namespace.application,
            namespace=self._namespace.name,
            taskname=self.name,
            headers=headers,
            parameters_bytes=parameters_bytes_val,
            retry_state=self._create_retry_state(),
            received_at=received_at,
            processing_deadline_duration=processing_deadline,
            expires=expires,
            delay=countdown,
            heartbeat=self.heartbeat,
        )

    def create_testing_activation(
        self,
        args: Collection[object],
        kwargs: Mapping[str, object],
        headers: MutableMapping[str, Any] | None = None,
        expires: int | datetime.timedelta | None = None,
        countdown: int | datetime.timedelta | None = None,
        bytes: int | None = None,
        seconds: float | None = None,
    ) -> TaskActivation:
        """
        Build a `TaskActivation` with optional size padding for testing purposes.

        If `bytes` is provided, the activation is padded to be at least that size.
        If `seconds` is provided, it is added to the default processing deadline.
        """
        activation = self.create_activation(
            args=args, kwargs=kwargs, headers=headers, expires=expires, countdown=countdown
        )

        if seconds:
            if seconds < 0:
                raise ValueError(
                    f"Test activation seconds is {seconds}, which is NOT greater than zero"
                )

            activation.processing_deadline_duration = DEFAULT_PROCESSING_DEADLINE + ceil(seconds)

        if bytes:
            if bytes < 0:
                raise ValueError(
                    f"Test activation bytes is {bytes}, which is NOT greater than zero"
                )

            padding_key = "taskbroker-testing-activation-padding"

            while activation.ByteSize() < bytes:
                missing_bytes = bytes - activation.ByteSize()

                activation.headers[padding_key] = (
                    activation.headers.get(padding_key, "") + "x" * missing_bytes
                )

        return activation

    def _create_retry_state(self) -> RetryState:
        retry = self.retry or self._namespace.default_retry or None
        if not retry or self.at_most_once:
            # If the task and namespace have no retry policy,
            # or can only be attempted once make a single
            # attempt and then discard the task.
            return RetryState(
                attempts=0,
                max_attempts=1,
                on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
                at_most_once=self.at_most_once,
            )
        return retry.initial_state()

    def should_retry(self, state: RetryState, exc: Exception) -> bool:
        # No retry policy means no retries.
        retry = self.retry
        if not retry:
            return False
        return retry.should_retry(state, exc)


class ExternalTask(Task[P, R]):
    """
    A task stub for tasks defined in another application.

    ExternalTask instances can be dispatched to Kafka via delay() or apply_async(),
    but cannot be called directly. They route to the target application's topic.
    """

    @override
    def _call_func(self, *args: object, **kwargs: object) -> None:
        """
        This method is called by delay() and apply_async()
        """
        raise ValueError(
            "External tasks cannot be called within an ALWAYS_EAGER block. "
            "Use a mock object to ensure that tasks have delay() or apply_async() called instead."
        )

    @override
    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        raise ValueError(
            f"External tasks cannot be called locally. "
            f"Use delay() or apply_async() to dispatch '{self.name}' to the target application."
        )
