import contextlib
import ctypes
import gc
import os
import queue
import random
import signal
import threading
import time
from collections.abc import Iterator, MutableMapping
from concurrent.futures import Future
from datetime import datetime, timezone
from multiprocessing import Event, get_context
from multiprocessing.synchronize import Event as MultiprocessingEvent
from pathlib import Path
from typing import Any, Callable
from unittest import TestCase, mock
from uuid import uuid4

import grpc
import msgpack
import prometheus_client
import pytest
import sentry_sdk
import zstandard as zstd
from arroyo.backends.kafka import KafkaPayload
from arroyo.backends.kafka.producer import FutureTrackingProducer
from arroyo.backends.kafka.producer import _pending_futures as _arroyo_pending_futures
from arroyo.types import BrokerValue, Partition, Topic
from redis import StrictRedis

# from sentry.utils.redis import redis_clusters
from sentry_protos.taskbroker.v1.taskbroker_pb2 import (
    ON_ATTEMPTS_EXCEEDED_DISCARD,
    TASK_ACTIVATION_STATUS_COMPLETE,
    TASK_ACTIVATION_STATUS_FAILURE,
    TASK_ACTIVATION_STATUS_RETRY,
    FetchNextTask,
    PushTaskRequest,
    PushTaskResponse,
    RetryState,
    TaskActivation,
    TaskActivationStatus,
)
from sentry_sdk.crons import MonitorStatus
from sentry_sdk.integrations.logging import LoggingIntegration
from sentry_sdk.transport import Transport

from taskbroker_client.canary import CANARY_TASK_NAME
from taskbroker_client.constants import INTERNAL_NAMESPACE, CompressionType
from taskbroker_client.retry import NoRetriesRemainingError, retry_task
from taskbroker_client.state import clear_current_task, current_task, set_current_task
from taskbroker_client.types import InflightTaskActivation, ProcessingResult
from taskbroker_client.worker.childtiming import (
    KIND_BUSY,
    KIND_NONE,
    KIND_WAIT,
    SLOT_BUSY_TOTAL,
    SLOT_SEGMENT_KIND,
    SLOT_SEGMENT_START,
    SLOT_VERSION,
    SLOT_WAIT_TOTAL,
    SLOT_WIDTH,
    ChildTimeAccounting,
    ChildTimeWriter,
    new_slot,
)
from taskbroker_client.worker.worker import (
    PushTaskWorker,
    RequeueException,
    ShutdownSignal,
    TaskWorker,
    TaskWorkerProcessingPool,
    TrackedChild,
    WorkerServicer,
)
from taskbroker_client.worker.workerchild import ChildMessage
from taskbroker_client.worker.workerchild import child_process as _child_process

SIMPLE_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="111",
        taskname="examples.simple_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

CANARY_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="canary",
        taskname=CANARY_TASK_NAME,
        namespace=INTERNAL_NAMESPACE,
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

RETRY_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="222",
        taskname="examples.retry_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

FAIL_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="333",
        taskname="examples.fail_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

UNDEFINED_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="444",
        taskname="total.rubbish",
        namespace="lolnope",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

AT_MOST_ONCE_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="555",
        taskname="examples.at_most_once",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    ),
)

RETRY_STATE_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="654",
        taskname="examples.retry_state",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
        retry_state=RetryState(
            # no more attempts left
            attempts=1,
            max_attempts=2,
            on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
        ),
    ),
)

SCHEDULED_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="111",
        taskname="examples.simple_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
        headers={
            "sentry-monitor-slug": "simple-task",
            "sentry-monitor-check-in-id": "abc123",
        },
    ),
)

COMPRESSED_TASK = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="compressed_task_123",
        taskname="examples.simple_task",
        namespace="examples",
        parameters_bytes=zstd.compress(
            msgpack.packb(
                {
                    "args": ["test_arg1", "test_arg2"],
                    "kwargs": {"test_key": "test_value", "number": 42},
                },
                use_bin_type=True,
            )
        ),
        headers={
            "compression-type": CompressionType.ZSTD.value,
        },
        processing_deadline_duration=2,
    ),
)

# Task with Retry logic, expected exceptions to silence reporting
RETRY_TASK_WITH_SILENCED_TIMEOUT = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="654",
        taskname="examples.will_timeout_without_reporting",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=1,
        retry_state=RetryState(
            # no more attempts left
            attempts=1,
            max_attempts=2,
            on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
        ),
    ),
)

# Task with Retry logic, expected exceptions to silence reporting
RETRY_TASK_WITH_SILENCED_UNHANDLED_EXCEPTION = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="654",
        taskname="examples.will_fail_with_silenced_exception",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
        retry_state=RetryState(
            # One retry left
            attempts=0,
            max_attempts=2,
            on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
        ),
    ),
)

# Task set to retry on deadline exceeded exceptions
RETRY_TASK_WITH_SILENCED_IGNORED_EXCEPTION = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="654",
        taskname="examples.will_fail_with_silenced_ignored_exception",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
        retry_state=RetryState(
            # One retry left
            attempts=0,
            max_attempts=2,
            on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
        ),
    ),
)

# Task set to retry on deadline exceeded exceptions
RETRY_TASK_ON_DEADLINE_EXCEEDED = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="654",
        taskname="examples.will_retry_on_deadline_exceeded",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=1,
        retry_state=RetryState(
            # One retry left
            attempts=0,
            max_attempts=2,
            on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
        ),
    ),
)

TASK_WITH_HEADERS = InflightTaskActivation(
    host="localhost:50051",
    receive_timestamp=0,
    activation=TaskActivation(
        id="headers_task_123",
        taskname="examples.task_with_headers",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": ["test_value"], "kwargs": {}}, use_bin_type=True),
        headers={
            "x-custom-header": "custom_value",
            "sentry-trace": "trace-id",
        },
        processing_deadline_duration=2,
    ),
)


def _make_processing_result(task_id: str) -> ProcessingResult:
    return ProcessingResult(
        task_id=task_id,
        status=TASK_ACTIVATION_STATUS_COMPLETE,
        host="localhost:50051",
        receive_timestamp=0,
    )


def child_process(
    app_module: str,
    child_tasks: queue.Queue[InflightTaskActivation],
    processed_tasks: queue.Queue[ProcessingResult],
    shutdown_event: MultiprocessingEvent,
    max_task_count: int | None,
    processing_pool_name: str,
    process_type: str,
    skip_awaiting_futures: bool,
    future_checking_frequency: float,
) -> None:
    ctx = get_context("fork")
    messages = ctx.Queue()
    parent_release = ctx.Event()
    parent_release.set()

    _child_process(
        uuid4(),
        app_module,
        child_tasks,
        processed_tasks,
        shutdown_event,
        max_task_count,
        processing_pool_name,
        process_type,
        skip_awaiting_futures,
        future_checking_frequency,
        messages,
        parent_release,
        ctx.RawArray("d", SLOT_WIDTH),
    )


class _SendResultCapture:
    def __init__(self) -> None:
        self.send_calls: list[tuple[list[ProcessingResult], bool]] = []
        self._lock = threading.Lock()

    def __call__(self, results: list[ProcessingResult], is_draining: bool) -> None:
        with self._lock:
            self.send_calls.append((list(results), is_draining))
        return None

    def wait_for_calls(self, expected: int, timeout: float = 5) -> None:
        start = time.time()
        while len(self.send_calls) < expected and time.time() - start < timeout:
            time.sleep(0.01)
        if len(self.send_calls) < expected:
            raise AssertionError(f"Expected {expected} send calls, got {len(self.send_calls)}")


def _make_result_thread_pool(
    capture: _SendResultCapture,
    *,
    concurrency: int = 3,
    result_queue_maxsize: int = 3,
    update_in_batches: bool = False,
    received_task: bool = True,
    drain_file_path: str | None = None,
) -> TaskWorkerProcessingPool:
    pool = TaskWorkerProcessingPool(
        app_module="examples.app:app",
        send_result_fn=capture,
        mp_context=get_context("fork"),
        max_child_task_count=100,
        concurrency=concurrency,
        result_queue_maxsize=result_queue_maxsize,
        processing_pool_name="test",
        update_in_batches=update_in_batches,
        process_type="fork",
        drain_file_path=drain_file_path,
    )
    pool._received_task = received_task
    return pool


class _FakeProcess:
    _next_pid = 1

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.name = kwargs["name"]
        self.target = kwargs["target"]
        self.args = kwargs["args"]
        self.pid = _FakeProcess._next_pid
        _FakeProcess._next_pid += 1
        self.exitcode: int | None = None
        self.started = False
        self.alive = False
        self.terminated = False
        self.killed = False
        self.join_calls: list[float | None] = []

    def start(self) -> None:
        self.started = True
        self.alive = True

    def is_alive(self) -> bool:
        return self.alive

    def join(self, timeout: float | None = None) -> None:
        self.join_calls.append(timeout)

    def terminate(self) -> None:
        self.terminated = True
        self.alive = False
        self.exitcode = -signal.SIGTERM

    def kill(self) -> None:
        self.killed = True
        self.alive = False
        self.exitcode = -signal.SIGKILL


class _FakeContext:
    def __init__(self) -> None:
        self.processes: list[_FakeProcess] = []
        self.queues: list[queue.Queue[Any]] = []

    def Queue(self, maxsize: int = 0) -> queue.Queue[Any]:
        created: queue.Queue[Any] = queue.Queue(maxsize=maxsize)
        self.queues.append(created)
        return created

    def Event(self) -> threading.Event:
        return threading.Event()

    def Process(self, *args: Any, **kwargs: Any) -> _FakeProcess:
        process = _FakeProcess(*args, **kwargs)
        self.processes.append(process)
        return process

    def RawArray(self, typecode: str, size: int) -> Any:
        return get_context("fork").RawArray(typecode, size)


def _make_fake_context_pool(
    fake_context: _FakeContext,
    *,
    concurrency: int = 1,
    min_concurrency: int = 0,
    wait_for_child_exit: bool = False,
) -> TaskWorkerProcessingPool:
    return TaskWorkerProcessingPool(
        app_module="examples.app:app",
        send_result_fn=lambda x, y: None,
        mp_context=fake_context,  # type: ignore[arg-type]
        max_child_task_count=1,
        concurrency=concurrency,
        min_concurrency=min_concurrency,
        wait_for_child_exit=wait_for_child_exit,
        processing_pool_name="test",
        process_type="fork",
    )


def test_shutdown_signal_wait_times_out() -> None:
    shutdown_signal = ShutdownSignal()

    start = time.monotonic()
    assert shutdown_signal.wait(0.2) is False
    assert time.monotonic() - start >= 0.2


def test_shutdown_signal_wait_returns_immediately_when_requested() -> None:
    shutdown_signal = ShutdownSignal()
    shutdown_signal.request()

    start = time.monotonic()
    assert shutdown_signal.wait(30) is True
    assert time.monotonic() - start < 1


def test_shutdown_signal_request_does_not_touch_the_event() -> None:
    """
    `request()` must not take a lock, so it must not touch the event.

    This is the entire reason the class exists: it is the only method a signal
    handler may call, and `Event.set()` takes a non-reentrant lock that can
    deadlock against whatever the handler interrupted. A refactor that "helpfully"
    sets the event here would be silently unsafe, and the wakeup timings asserted
    below are too loose to notice.
    """
    shutdown_signal = ShutdownSignal()
    shutdown_signal.request()

    assert shutdown_signal.is_set() is True
    assert shutdown_signal._event.is_set() is False

    # ...whereas set() is allowed to, and does.
    shutdown_signal.set()
    assert shutdown_signal._event.is_set() is True


def test_shutdown_signal_wait_wakes_on_request_from_another_thread() -> None:
    shutdown_signal = ShutdownSignal()
    threading.Timer(0.1, shutdown_signal.request).start()

    start = time.monotonic()
    assert shutdown_signal.wait(30) is True
    # request() cannot wake the event, so this is the poll interval, not instant.
    assert time.monotonic() - start < 5


def test_shutdown_signal_wait_wakes_on_set_from_another_thread() -> None:
    shutdown_signal = ShutdownSignal()
    threading.Timer(0.1, shutdown_signal.set).start()

    start = time.monotonic()
    assert shutdown_signal.wait(30) is True
    assert time.monotonic() - start < 1


def test_shutdown_signal_request_from_signal_handler_during_wait() -> None:
    """
    A handler that fires while wait() is sleeping must not hang. Event.set()
    can deadlock here because wait() may already hold the event's lock.
    """
    shutdown_signal = ShutdownSignal()
    previous = signal.signal(signal.SIGALRM, lambda *args: shutdown_signal.request())
    try:
        signal.setitimer(signal.ITIMER_REAL, 0.1)
        start = time.monotonic()
        assert shutdown_signal.wait(30) is True
        assert time.monotonic() - start < 5
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def _capture_signal_handlers(
    handlers: dict[int, Callable[..., None]],
) -> Callable[[int, Callable[..., None]], None]:
    """
    Stand-in for signal.signal that records handlers instead of installing them,
    so tests can deliver a signal without touching the pytest process.
    """

    def install_handler(signum: int, handler: Callable[..., None]) -> None:
        handlers[signum] = handler

    return install_handler


def _wait_for(condition: Callable[[], bool], timeout: float = 5) -> None:
    start = time.time()
    while time.time() - start < timeout:
        if condition():
            return
        time.sleep(0.01)
    raise AssertionError("Timed out waiting for condition")


class TestTaskWorker(TestCase):
    def test_fetch_task(self) -> None:
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )
        with mock.patch.object(taskworker.client, "get_task") as mock_get:
            mock_get.return_value = SIMPLE_TASK

            task = taskworker.fetch_task()
            mock_get.assert_called_once()

        assert task
        assert task.activation.id == SIMPLE_TASK.activation.id

    def test_fetch_task_skips_request_during_shutdown(self) -> None:
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )
        taskworker._shutdown_signal.request()

        with mock.patch.object(taskworker.client, "get_task") as mock_get:
            task = taskworker.fetch_task()

        assert task is None
        mock_get.assert_not_called()

    def test_fetch_task_drops_task_claimed_during_shutdown(self) -> None:
        """
        get_task() blocks with no deadline, so SIGTERM can land mid-RPC.

        Handing the activation to a child anyway claims work we will not run,
        which then has to expire on the broker before anyone else picks it up.
        """
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )

        def get_task(namespace: str | None = None) -> InflightTaskActivation:
            # Shutdown requested while the RPC was in flight.
            taskworker._shutdown_signal.request()
            return SIMPLE_TASK

        with mock.patch.object(taskworker.client, "get_task", side_effect=get_task) as mock_get:
            task = taskworker.fetch_task()

        mock_get.assert_called_once()
        assert task is None

    def test_send_update_task_does_not_fetch_next_during_shutdown(self) -> None:
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )
        taskworker._shutdown_signal.request()
        result = _make_processing_result("completed")

        with mock.patch.object(taskworker.client, "update_task", return_value=None) as mock_update:
            taskworker._send_update_task(result, FetchNextTask(namespace="examples"))

        mock_update.assert_called_once_with(result, None)

    def test_start_exits_cleanly_on_sigterm(self) -> None:
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )
        handlers: dict[int, Callable[..., None]] = {}

        def deliver_sigterm() -> None:
            handlers[signal.SIGTERM](signal.SIGTERM, None)

        with (
            mock.patch(
                "taskbroker_client.worker.worker.signal.signal",
                side_effect=_capture_signal_handlers(handlers),
            ),
            mock.patch.object(taskworker.worker_pool, "start_metrics_thread"),
            mock.patch.object(taskworker.worker_pool, "start_result_thread"),
            mock.patch.object(taskworker.worker_pool, "start_spawn_children_thread"),
            mock.patch.object(taskworker.worker_pool, "shutdown") as pool_shutdown,
            mock.patch.object(taskworker, "run_once", side_effect=deliver_sigterm) as run_once,
        ):
            exitcode = taskworker.start()

        # The handler returns instead of raising, so the loop finishes the
        # iteration it was in and then exits.
        assert exitcode == 0
        assert run_once.call_count == 1
        assert taskworker._shutdown_signal.is_set()
        pool_shutdown.assert_called_once_with()

    def test_fetch_no_task(self) -> None:
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=100,
            process_type="fork",
        )
        with mock.patch.object(taskworker.client, "get_task") as mock_get:
            mock_get.return_value = None
            task = taskworker.fetch_task()

            mock_get.assert_called_once()
        assert task is None

    def test_run_once_no_next_task(self) -> None:
        max_runtime = 5
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=1,
            process_type="fork",
        )
        with mock.patch.object(taskworker, "client") as mock_client:
            mock_client.get_task.return_value = SIMPLE_TASK
            # No next_task returned
            mock_client.update_task.return_value = None

            taskworker.worker_pool.start_result_thread()
            taskworker.worker_pool.start_spawn_children_thread()
            start = time.time()
            while True:
                taskworker.run_once()
                if mock_client.update_task.called:
                    break
                if time.time() - start > max_runtime:
                    taskworker.shutdown()
                    raise AssertionError("Timeout waiting for update_task to be called")

            taskworker.shutdown()
            assert mock_client.get_task.called
            assert mock_client.update_task.call_count >= 1
            first_update = mock_client.update_task.call_args_list[0]
            assert first_update.args[0].host == "localhost:50051"
            assert first_update.args[0].task_id == SIMPLE_TASK.activation.id
            assert first_update.args[0].status == TASK_ACTIVATION_STATUS_COMPLETE

    def test_run_once_with_next_task(self) -> None:
        # Cover the scenario where update_task returns the next task which should
        # be processed.
        max_runtime = 5
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=1,
            process_type="fork",
        )
        with mock.patch.object(taskworker, "client") as mock_client:

            def update_task_response(*args: Any, **kwargs: Any) -> InflightTaskActivation | None:
                if mock_client.update_task.call_count >= 1:
                    return None
                return SIMPLE_TASK

            mock_client.update_task.side_effect = update_task_response
            mock_client.get_task.return_value = SIMPLE_TASK
            taskworker.worker_pool.start_result_thread()
            taskworker.worker_pool.start_spawn_children_thread()

            # Run until two tasks have been processed
            start = time.time()
            while True:
                taskworker.run_once()
                if mock_client.update_task.call_count >= 2:
                    break
                if time.time() - start > max_runtime:
                    taskworker.shutdown()
                    raise AssertionError("Timeout waiting for get_task to be called")

            taskworker.shutdown()
            assert mock_client.get_task.called
            assert mock_client.update_task.call_count >= 2
            for update_call in mock_client.update_task.call_args_list[:2]:
                assert update_call.args[0].host == "localhost:50051"
                assert update_call.args[0].task_id == SIMPLE_TASK.activation.id
                assert update_call.args[0].status == TASK_ACTIVATION_STATUS_COMPLETE

    def test_run_once_with_update_failure(self) -> None:
        # Cover the scenario where update_task fails a few times in a row
        # We should retain the result until RPC succeeds.
        max_runtime = 5
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=1,
            process_type="fork",
        )
        with mock.patch.object(taskworker, "client") as mock_client:

            def update_task_response(*args: Any, **kwargs: Any) -> None:
                if mock_client.update_task.call_count <= 2:
                    # Use setattr() because internally grpc uses _InactiveRpcError
                    # but it isn't exported.
                    err = grpc.RpcError("update task failed")
                    setattr(err, "code", lambda: grpc.StatusCode.UNAVAILABLE)
                    raise err
                return None

            def get_task_response(*args: Any, **kwargs: Any) -> InflightTaskActivation | None:
                # Only one task that fails to update
                if mock_client.get_task.call_count == 1:
                    return SIMPLE_TASK
                return None

            mock_client.update_task.side_effect = update_task_response
            mock_client.get_task.side_effect = get_task_response
            taskworker.worker_pool.start_result_thread()
            taskworker.worker_pool.start_spawn_children_thread()

            # Run until the update has 'completed'
            start = time.time()
            while True:
                taskworker.run_once()
                if mock_client.update_task.call_count >= 3:
                    break
                if time.time() - start > max_runtime:
                    taskworker.shutdown()
                    raise AssertionError("Timeout waiting for get_task to be called")

            taskworker.shutdown()
            assert mock_client.get_task.called
            assert mock_client.update_task.call_count == 3

    def test_push_task_queue(self) -> None:
        taskworker = TaskWorkerProcessingPool(
            app_module="examples.app:app",
            send_result_fn=lambda x, y: None,
            mp_context=get_context("fork"),
            max_child_task_count=100,
            concurrency=1,
            child_tasks_queue_maxsize=2,
            result_queue_maxsize=2,
            processing_pool_name="test",
            process_type="fork",
        )

        # We can enqueue the first task
        result = taskworker.push_task(SIMPLE_TASK, timeout=None)
        self.assertTrue(result)

        # We can enqueue the second task
        result = taskworker.push_task(SIMPLE_TASK, timeout=1)
        self.assertTrue(result)

        # We cannot enqueue the third task because the queue is full
        result = taskworker.push_task(SIMPLE_TASK, timeout=1)
        self.assertFalse(result)

    def test_result_thread_sends_full_batch(self) -> None:
        capture = _SendResultCapture()
        concurrency = 3
        pool = _make_result_thread_pool(capture, concurrency=concurrency, update_in_batches=True)
        try:
            pool.start_result_thread()

            for i in range(concurrency):
                pool.put_result(_make_processing_result(str(i)))

            capture.wait_for_calls(1)
            batch, is_draining = capture.send_calls[0]
            self.assertEqual(len(batch), concurrency)
            self.assertEqual({result.task_id for result in batch}, {"0", "1", "2"})
            self.assertFalse(is_draining)
        finally:
            pool.shutdown()

    def test_result_thread_flushes_partial_batch_on_queue_empty(self) -> None:
        capture = _SendResultCapture()
        pool = _make_result_thread_pool(capture, update_in_batches=True)
        try:
            pool.start_result_thread()

            pool.put_result(_make_processing_result("partial-1"))
            pool.put_result(_make_processing_result("partial-2"))

            capture.wait_for_calls(1, timeout=3)
            batch, is_draining = capture.send_calls[0]
            self.assertEqual(len(batch), 2)
            self.assertEqual({result.task_id for result in batch}, {"partial-1", "partial-2"})
            self.assertFalse(is_draining)
        finally:
            pool.shutdown()

    def test_result_thread_sends_results_individually_without_batching(self) -> None:
        capture = _SendResultCapture()
        pool = _make_result_thread_pool(capture)
        try:
            pool.start_result_thread()

            pool.put_result(_make_processing_result("single"))

            capture.wait_for_calls(1)
            batch, is_draining = capture.send_calls[0]
            self.assertEqual(len(batch), 1)
            self.assertEqual(batch[0].task_id, "single")
            self.assertFalse(is_draining)
        finally:
            pool.shutdown()

    def test_run_once_current_task_state(self) -> None:
        # Run a task that uses retry_task() helper
        # to raise and catch a NoRetriesRemainingError
        max_runtime = 5
        taskworker = TaskWorker(
            app_module="examples.app:app",
            broker_hosts=["127.0.0.1:50051"],
            max_child_task_count=1,
            process_type="fork",
        )
        with mock.patch.object(taskworker, "client") as mock_client:

            def update_task_response(*args: Any, **kwargs: Any) -> None:
                return None

            def get_task_response(*args: Any, **kwargs: Any) -> InflightTaskActivation | None:
                # Exactly one task. `run_once` is called in a loop below, so a
                # standing return_value hands out a second task whenever the
                # result thread is slow, and update_task.call_count reaches 2.
                if mock_client.get_task.call_count == 1:
                    return RETRY_STATE_TASK
                return None

            mock_client.update_task.side_effect = update_task_response
            mock_client.get_task.side_effect = get_task_response
            taskworker.worker_pool.start_result_thread()
            taskworker.worker_pool.start_spawn_children_thread()

            # Run until two tasks have been processed
            start = time.time()
            while True:
                taskworker.run_once()
                time.sleep(0.1)
                if mock_client.update_task.call_count >= 1:
                    break
                if time.time() - start > max_runtime:
                    taskworker.shutdown()
                    raise AssertionError("Timeout waiting for update_task to be called")

            taskworker.shutdown()
            assert mock_client.get_task.called
            assert mock_client.update_task.call_count == 1
            # status is complete, as retry_state task handles the NoRetriesRemainingError
            assert mock_client.update_task.call_args.args[0].host == "localhost:50051"
            assert (
                mock_client.update_task.call_args.args[0].task_id == RETRY_STATE_TASK.activation.id
            )
            assert (
                mock_client.update_task.call_args.args[0].status == TASK_ACTIVATION_STATUS_COMPLETE
            )

            # TODO read host from env vars
            redis = StrictRedis(host="localhost", port=6379, decode_responses=True)
            assert current_task() is None, "should clear current task on completion"
            assert redis.get("no-retries-remaining"), "key should exist if except block was hit"
            redis.delete("no-retries-remaining")

    def test_constructor_push_mode(self) -> None:
        taskworker = PushTaskWorker(
            app_module="examples.app:app",
            broker_service="127.0.0.1:50051",
            max_child_task_count=100,
            process_type="fork",
            grpc_port=50099,
        )

        self.assertTrue(taskworker.client is not None)
        self.assertEqual(taskworker._grpc_port, 50099)


def test_pull_worker_health_check_touches_while_full(tmp_path: Path) -> None:
    health_check_path = tmp_path / "health"
    taskworker = TaskWorker(
        app_module="examples.app:app",
        broker_hosts=["127.0.0.1:50051"],
        max_child_task_count=100,
        process_type="fork",
        health_check_file_path=str(health_check_path),
        health_check_sec_per_touch=1,
    )

    with (
        mock.patch.object(taskworker.worker_pool, "is_worker_full", return_value=True),
        mock.patch.object(taskworker.client, "get_task") as mock_get_task,
        mock.patch("taskbroker_client.worker.worker.time.sleep"),
        mock.patch("taskbroker_client.worker.client.time") as mock_time,
    ):
        mock_time.time.return_value = 1
        taskworker.run_once()
        assert health_check_path.exists()

        health_check_path.unlink()
        mock_time.time.return_value = 3
        taskworker.run_once()

    assert health_check_path.exists()
    mock_get_task.assert_not_called()


def test_push_worker_health_check_touches_while_idle(tmp_path: Path) -> None:
    taskworker = PushTaskWorker(
        app_module="examples.app:app",
        broker_service="127.0.0.1:50051",
        max_child_task_count=100,
        process_type="fork",
        health_check_file_path=str(tmp_path / "health"),
        health_check_sec_per_touch=0.01,
    )

    with mock.patch.object(taskworker.client, "emit_health_check") as mock_emit:
        taskworker._start_health_check_thread()
        try:
            start = time.time()
            while mock_emit.call_count < 2 and time.time() - start < 1:
                time.sleep(0.01)
        finally:
            taskworker._stop_health_check_thread()

    assert mock_emit.call_count >= 2
    assert taskworker._health_check_thread is None


def _make_push_worker(**kwargs: Any) -> PushTaskWorker:
    kwargs.setdefault("drain_file_path", None)
    return PushTaskWorker(
        app_module="examples.app:app",
        broker_service="127.0.0.1:50051",
        max_child_task_count=100,
        process_type="fork",
        **kwargs,
    )


def test_await_children_warm_returns_when_ready() -> None:
    taskworker = _make_push_worker(concurrency=4, warmup_timeout=5)

    with (
        mock.patch.object(taskworker, "_metrics") as mock_metrics,
        mock.patch.object(
            TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock
        ) as ready_count,
    ):
        ready_count.return_value = 4
        start = time.time()
        taskworker._await_children_warm()
        elapsed = time.time() - start

    assert elapsed < 1
    # Records warmup duration, but no timeout.
    timeout_calls = [
        c
        for c in mock_metrics.incr.call_args_list
        if c.args[0] == "taskworker.worker.warmup_timeout"
    ]
    assert timeout_calls == []
    mock_metrics.distribution.assert_any_call(
        "taskworker.worker.warmup_duration", mock.ANY, tags=mock.ANY
    )


def test_await_children_warm_times_out() -> None:
    taskworker = _make_push_worker(concurrency=4, warmup_timeout=0.1)

    with mock.patch.object(taskworker, "_metrics") as mock_metrics:
        start = time.time()
        taskworker._await_children_warm()
        elapsed = time.time() - start

    assert elapsed >= 0.1
    mock_metrics.incr.assert_any_call(
        "taskworker.worker.warmup_timeout", tags={"processing_pool": "unknown"}
    )


def test_await_children_warm_unblocks_when_children_warm() -> None:
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    ready_child_count = 0

    def warm_up() -> None:
        nonlocal ready_child_count
        time.sleep(0.2)
        ready_child_count = 2

    warmer = threading.Thread(target=warm_up)
    warmer.start()
    try:
        with (
            mock.patch.object(taskworker, "_metrics") as mock_metrics,
            mock.patch.object(
                TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock
            ) as ready_count,
        ):
            ready_count.side_effect = lambda: ready_child_count
            start = time.time()
            taskworker._await_children_warm()
            elapsed = time.time() - start
    finally:
        warmer.join()

    assert 0.2 <= elapsed < 5
    timeout_calls = [
        c
        for c in mock_metrics.incr.call_args_list
        if c.args[0] == "taskworker.worker.warmup_timeout"
    ]
    assert timeout_calls == []


@contextlib.contextmanager
def _push_worker_grpc_mocks(
    taskworker: PushTaskWorker,
    fake_server: mock.MagicMock,
    fake_health: mock.MagicMock,
    handlers: dict[int, Callable[..., None]] | None = None,
) -> Iterator[mock.MagicMock]:
    """
    Patch out everything PushTaskWorker.start() touches apart from its own
    shutdown handling. Yields the mocked pool shutdown.
    """
    with contextlib.ExitStack() as stack:
        if handlers is not None:
            stack.enter_context(
                mock.patch(
                    "taskbroker_client.worker.worker.signal.signal",
                    side_effect=_capture_signal_handlers(handlers),
                )
            )
        for name in (
            "start_metrics_thread",
            "start_result_thread",
            "start_spawn_children_thread",
        ):
            stack.enter_context(mock.patch.object(taskworker.worker_pool, name))
        pool_shutdown = stack.enter_context(mock.patch.object(taskworker.worker_pool, "shutdown"))
        stack.enter_context(mock.patch.object(taskworker, "_start_health_check_thread"))
        stack.enter_context(mock.patch.object(taskworker, "_stop_health_check_thread"))
        stack.enter_context(
            mock.patch("taskbroker_client.worker.worker.grpc.server", return_value=fake_server)
        )
        stack.enter_context(
            mock.patch(
                "taskbroker_client.worker.worker.health.HealthServicer", return_value=fake_health
            )
        )
        stack.enter_context(
            mock.patch(
                "taskbroker_client.worker.worker.health_pb2_grpc.add_HealthServicer_to_server"
            )
        )
        stack.enter_context(
            mock.patch(
                "taskbroker_client.worker.worker.taskbroker_pb2_grpc"
                ".add_WorkerServiceServicer_to_server"
            )
        )
        yield pool_shutdown


def test_push_start_exits_cleanly_on_sigterm() -> None:
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    handlers: dict[int, Callable[..., None]] = {}

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()

    # Deliver the signal from inside the poll, which is where a real SIGTERM
    # would land once the server is up and serving. True keeps the server
    # "healthy", so only the flipped bool can end the loop.
    #
    # Deliberately not on the first poll: a loop that exits after one iteration
    # no matter what its condition says would pass either way, which is exactly
    # how the inverted-boolean bug got through review. Surviving to poll 3 means
    # the exit condition is actually being exercised.
    calls = 0

    def wait_for_termination(timeout: float | None = None) -> bool:
        nonlocal calls
        calls += 1
        if calls == 3:
            handlers[signal.SIGTERM](signal.SIGTERM, None)
        return True

    fake_server.wait_for_termination.side_effect = wait_for_termination

    with (
        _push_worker_grpc_mocks(taskworker, fake_server, fake_health, handlers) as pool_shutdown,
        mock.patch.object(
            TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock, return_value=2
        ),
    ):
        exitcode = taskworker.start()

    assert exitcode == 0
    assert taskworker._shutdown_signal.is_set()
    # The handler only flipped a bool, so we polled our way out rather than
    # relying on the server being stopped from inside the handler. Three polls
    # means we kept serving until the signal, then left promptly.
    assert calls == 3
    fake_server.stop.assert_called_once_with(grace=5)
    pool_shutdown.assert_called_once_with()


def test_push_start_serves_health_on_separate_server() -> None:
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5, health_port=50098)
    handlers: dict[int, Callable[..., None]] = {}

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()
    fake_health_server = mock.MagicMock()

    def wait_for_termination(timeout: float | None = None) -> bool:
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return True

    fake_server.wait_for_termination.side_effect = wait_for_termination

    with (
        _push_worker_grpc_mocks(taskworker, fake_server, fake_health, handlers),
        mock.patch(
            "taskbroker_client.worker.worker.grpc.server",
            side_effect=[fake_server, fake_health_server],
        ),
        mock.patch(
            "taskbroker_client.worker.worker.health_pb2_grpc.add_HealthServicer_to_server"
        ) as add_health,
        mock.patch.object(
            TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock, return_value=2
        ),
    ):
        exitcode = taskworker.start()

    assert exitcode == 0

    # Health stays on the push server too, so probes on the old port keep working during rollout.
    assert add_health.call_args_list == [
        mock.call(fake_health, fake_server),
        mock.call(fake_health, fake_health_server),
    ]
    fake_health_server.add_insecure_port.assert_called_once_with("[::]:50098")
    fake_health_server.start.assert_called_once_with()
    fake_server.stop.assert_called_once_with(grace=5)
    fake_health_server.stop.assert_called_once_with(grace=None)


def test_push_start_keeps_serving_while_server_is_healthy() -> None:
    """
    A healthy server must not end the serve loop.

    `grpc.Server.wait_for_termination(timeout=...)` returns True when the
    timeout elapsed, i.e. while the server is still up, and False once it has
    terminated -- the inverse of `Event.wait()`. A previous version of this
    patch treated that True as "terminated" and so exited one poll interval
    after startup, taking down every worker. Guard against reintroducing it by
    making the mock behave the way grpc really does.
    """
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    handlers: dict[int, Callable[..., None]] = {}

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()

    polls = 0

    def wait_for_termination(timeout: float | None = None) -> bool:
        nonlocal polls
        polls += 1
        # Survive several polls, then SIGTERM so the test terminates.
        if polls >= 5:
            handlers[signal.SIGTERM](signal.SIGTERM, None)
        # Healthy server: the timeout is always what elapses.
        return True

    fake_server.wait_for_termination.side_effect = wait_for_termination

    with (
        _push_worker_grpc_mocks(taskworker, fake_server, fake_health, handlers) as pool_shutdown,
        mock.patch.object(
            TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock, return_value=2
        ),
    ):
        exitcode = taskworker.start()

    assert exitcode == 0
    # We kept looping instead of bailing out on the first poll.
    assert polls == 5
    fake_server.stop.assert_called_once_with(grace=5)
    pool_shutdown.assert_called_once_with()


def test_push_start_exits_when_server_terminates_unexpectedly() -> None:
    """
    A server that goes away on its own must end the serve loop.

    Otherwise the parent keeps its children alive and keeps touching the health
    check file while no longer accepting tasks.
    """
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    handlers: dict[int, Callable[..., None]] = {}

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()

    # False means the server terminated, without anyone asking it to. Bail out
    # after a few polls so a loop that ignores this fails the assertion below
    # instead of hanging until CI times out.
    polls = 0

    def wait_for_termination(timeout: float | None = None) -> bool:
        nonlocal polls
        polls += 1
        if polls > 3:
            raise AssertionError("serve loop ignored a terminated server")
        return False

    fake_server.wait_for_termination.side_effect = wait_for_termination

    with (
        _push_worker_grpc_mocks(taskworker, fake_server, fake_health, handlers) as pool_shutdown,
        mock.patch.object(
            TaskWorkerProcessingPool, "ready_count", new_callable=mock.PropertyMock, return_value=2
        ),
    ):
        exitcode = taskworker.start()

    assert exitcode == 0
    # Noticed on the first poll, rather than spinning forever.
    assert polls == 1
    pool_shutdown.assert_called_once_with()


def test_push_start_does_not_start_server_when_shutdown_requested_first() -> None:
    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    taskworker._shutdown_signal.request()

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()

    with _push_worker_grpc_mocks(taskworker, fake_server, fake_health) as pool_shutdown:
        exitcode = taskworker.start()

    assert exitcode == 0
    fake_server.start.assert_not_called()
    # Stopping a server that was never started is not something grpc promises
    # to handle.
    fake_server.stop.assert_not_called()
    fake_server.wait_for_termination.assert_not_called()
    pool_shutdown.assert_called_once_with()


def test_push_start_does_not_serve_when_shutdown_during_warmup() -> None:
    from grpc_health.v1 import health_pb2

    taskworker = _make_push_worker(concurrency=2, warmup_timeout=5)
    handlers: dict[int, Callable[..., None]] = {}

    fake_health = mock.MagicMock()
    fake_server = mock.MagicMock()

    # Children never warm; SIGTERM arrives while we are waiting on them.
    def ready_count() -> int:
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return 0

    with (
        _push_worker_grpc_mocks(taskworker, fake_server, fake_health, handlers) as pool_shutdown,
        mock.patch.object(
            TaskWorkerProcessingPool,
            "ready_count",
            new_callable=mock.PropertyMock,
            side_effect=ready_count,
        ),
    ):
        exitcode = taskworker.start()

    assert exitcode == 0
    # Health must never have been flipped to SERVING.
    serving_calls = [
        c
        for c in fake_health.set.call_args_list
        if c.args[1] == health_pb2.HealthCheckResponse.SERVING
    ]
    assert serving_calls == []
    fake_server.start.assert_called_once()
    fake_server.stop.assert_called_once_with(grace=5)
    fake_server.wait_for_termination.assert_not_called()
    pool_shutdown.assert_called_once_with()


_TEST_CONTEXT = get_context("fork")


def _make_tracked_child(
    state: str,
    *,
    busy_since: float | None = None,
    busy_accumulated: float = 0.0,
    wait_since: float | None = None,
    wait_accumulated: float = 0.0,
    measured_from: float = 10.0,
    process: Any = None,
    release: Any = None,
) -> TrackedChild:
    """Seed a child's slot so its next sample reports the given time.

    `*_accumulated` is time the child has already closed; `*_since` leaves a
    segment open at that monotonic time, which the parent folds forward at
    sample time exactly as it would for a task still running.
    """
    shm = new_slot(_TEST_CONTEXT)
    timing = ChildTimeAccounting(shm=shm)
    # Baseline against the zeroed slot, so the seeding below lands in sample 1.
    # Defaults to the start of the [10.0, 11.0] interval the occupancy tests
    # use, so a child is measurable throughout unless told otherwise.
    timing.mark_running(measured_from)

    if busy_since is not None:
        kind, start = KIND_BUSY, busy_since
    elif wait_since is not None:
        kind, start = KIND_WAIT, wait_since
    else:
        kind, start = KIND_NONE, 0.0

    shm[SLOT_VERSION] = 2.0
    shm[SLOT_BUSY_TOTAL] = busy_accumulated
    shm[SLOT_WAIT_TOTAL] = wait_accumulated
    shm[SLOT_SEGMENT_START] = start
    shm[SLOT_SEGMENT_KIND] = kind

    return TrackedChild(
        process=mock.Mock() if process is None else process,
        state=state,  # type: ignore[arg-type]
        release=mock.Mock() if release is None else release,
        timing=timing,
    )


def _bw(result: Any) -> tuple[float, float]:
    """The (busy, wait) pair from a SampleResult, dropping the diagnostics."""
    return (result.busy, result.wait)


def _distribution_calls(metrics: mock.Mock, name: str) -> list[Any]:
    return [c for c in metrics.distribution.call_args_list if c.args[0] == name]


def _incr_calls(metrics: mock.Mock, name: str) -> list[Any]:
    return [c for c in metrics.incr.call_args_list if c.args[0] == name]


def _gauge_calls(metrics: mock.Mock, name: str) -> list[Any]:
    return [c for c in metrics.gauge.call_args_list if c.args[0] == name]


def test_emit_periodic_metrics_skips_occupancy_during_warmup() -> None:
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    # A freshly started pod has only pending children; none are consuming yet.
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("pending")
        pool._children[uuid4()] = _make_tracked_child("pending")

    pool._emit_periodic_metrics()

    # Occupancy must not be emitted while warming up, otherwise fresh pods
    # publish misleading zeros that drag down the fleet-wide average.
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy") == []
    # Other gauges still fire so warmup stays observable.
    assert _gauge_calls(pool._metrics, "taskworker.worker.children")
    # Concurrency is static and emitted even before any child is warm.
    concurrency_calls = _gauge_calls(pool._metrics, "taskworker.worker.concurrency")
    assert len(concurrency_calls) == 1
    assert concurrency_calls[0].args[1] == pytest.approx(4.0)


def test_emit_periodic_metrics_time_weights_busy_over_the_interval() -> None:
    # Worked example: interval [10.0, 11.0], 3 running children.
    #   A: 0.19s banked, idle at flush
    #   B: 0.30s banked + open segment since 10.70 -> +0.30 across the boundary
    #   C: 0.45s banked, idle at flush
    # busy_time = 0.19 + 0.60 + 0.45 = 1.24 -> occupancy = 1.24 / (1.0 * 3)
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=8)
    pool._metrics = mock.Mock()

    child_b = uuid4()
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=0.19)
        pool._children[child_b] = _make_tracked_child(
            "running", busy_accumulated=0.30, busy_since=10.70
        )
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=0.45)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    occupancy_calls = _gauge_calls(pool._metrics, "taskworker.worker.occupancy")
    assert len(occupancy_calls) == 1
    assert occupancy_calls[0].args[1] == pytest.approx(1.24 / 3)

    # B's segment is still open, so the next interval resumes, not re-reports.
    assert _bw(pool._children[child_b].timing.sample(12.0)) == pytest.approx((1.0, 0.0))
    for child in pool._children.values():
        if child.state == "running":
            assert child.timing.sample(12.0).busy == pytest.approx(0.0)


def test_emit_periodic_metrics_divides_by_running_children() -> None:
    # Two children busy for the whole 1s interval, one idle, one still warming.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=8)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=1.0)
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=1.0)
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=0.0)
        # Excluded from both numerator and denominator.
        pool._children[uuid4()] = _make_tracked_child("pending")

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    occupancy_calls = _gauge_calls(pool._metrics, "taskworker.worker.occupancy")
    assert len(occupancy_calls) == 1
    # 2 busy-child-seconds over 3 running slots for a 1s interval.
    assert occupancy_calls[0].args[1] == pytest.approx(2 / 3)


def test_emit_periodic_metrics_clamps_occupancy_and_flags_the_overflow() -> None:
    # 1.5s of busy in a 1s interval is a fault; the clamp must not hide it.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=1.5)
        pool._children[uuid4()] = _make_tracked_child("running", busy_accumulated=1.5)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    occupancy_calls = _gauge_calls(pool._metrics, "taskworker.worker.occupancy")
    assert len(occupancy_calls) == 1
    assert occupancy_calls[0].args[1] == pytest.approx(1.0)
    assert len(_incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_overflow")) == 1


def test_emit_periodic_metrics_flags_an_overflow_split_across_busy_and_wait() -> None:
    # 2.4 accounted seconds inside a 2.0 second window. Neither counter alone
    # clears the ceiling, so testing them one at a time misses it entirely.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        for _ in range(2):
            pool._children[uuid4()] = _make_tracked_child(
                "running", busy_accumulated=0.6, wait_accumulated=0.6
            )

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    assert len(_incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_overflow")) == 1
    # A per-counter test read this pool as healthy at 0.6 occupancy.
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        0.6
    )


def test_emit_periodic_metrics_does_not_flag_a_legitimately_full_pool() -> None:
    # The guard must not fire on a pool that is simply saturated, or it is noise.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        1.0
    )
    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_overflow") == []


def test_emit_periodic_metrics_bills_a_mid_interval_child_only_for_its_own_window() -> None:
    # Interval [10.0, 11.0]. One child measurable throughout, one baselined at
    # 10.5 and busy from then. Both were busy every second they were counted, so
    # occupancy is 1.0. A headcount ceiling would have read 1.5/2.0 = 0.75 and
    # invented half a second of idle that never existed.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = _make_tracked_child(
            "running", busy_since=10.5, measured_from=10.5
        )

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    # 1.5 busy-seconds over the 1.5 child-seconds that were available.
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        1.0
    )
    # Nothing was double-counted or dropped, so neither guard fires.
    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_overflow") == []
    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_deficit") == []


def test_emit_periodic_metrics_flags_a_deficit_when_a_child_loses_time() -> None:
    # The mirror of accounting_overflow. A deficit means a measurable child
    # reported less than its own window, so time was dropped rather than the
    # pool merely being idle.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    # A child whose slot stopped accruing, as it does between closing its last
    # segment and the parent seeing `exiting`. Neither counter moves, but the
    # window the pool measured it over still does.
    stalled = _make_tracked_child("running")

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = stalled

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    assert len(_incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_deficit")) == 1
    # 1.0 busy-second reported against the 2.0 both children were eligible for.
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        0.5
    )


def test_emit_periodic_metrics_ignores_a_running_child_that_is_not_accounted() -> None:
    # A child whose accounting is switched off supplies no window, so it lands in
    # neither the numerator nor the ceiling. A headcount denominator would have
    # counted it whole and halved occupancy.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    stalled = _make_tracked_child("running", busy_since=10.0)
    stalled.timing.mark_stopped()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = stalled

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    # The one child that could be measured was busy throughout.
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        1.0
    )
    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_deficit") == []


def test_emit_periodic_metrics_does_not_flag_a_deficit_when_time_is_all_there() -> None:
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = _make_tracked_child("running", wait_since=10.0)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_deficit") == []
    assert _incr_calls(pool._metrics, "taskworker.worker.occupancy.accounting_overflow") == []


def test_sample_holds_the_baseline_when_a_total_lands_below_it() -> None:
    # The baseline is a high-water mark. A total that comes in under it reports
    # nothing, and the baseline stays put so the next clean read is measured
    # from it rather than from the low value.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(0.0)
    assert reader.sample(1.0).busy == pytest.approx(1.0)

    # Rewind the slot underneath the reader, as a stale read would.
    reader.shm[SLOT_BUSY_TOTAL] = 0.5
    reader.shm[SLOT_SEGMENT_KIND] = KIND_NONE
    assert reader.sample(2.0).busy == 0.0

    # 1.0 was already reported at t=1, so only the second 1.0 is billed here.
    reader.shm[SLOT_BUSY_TOTAL] = 2.0
    assert reader.sample(3.0).busy == pytest.approx(1.0)


def test_sample_keeps_counting_wait_when_the_fold_overshoots_a_close() -> None:
    # The parent folds an open segment to its own `now`, so its baseline can sit
    # above the timestamp the child publishes microseconds later. Only busy is
    # pinned by that; the child must keep reporting wait rather than dropping
    # out of occupancy until its next task.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(0.0)

    # Folded to 1.0, so the baseline is 1.0.
    assert reader.sample(1.0).busy == pytest.approx(1.0)
    # The child read its clock at 0.999 and only publishes now, under that.
    writer.mark_idle(0.999)

    first = reader.sample(2.0)
    assert first.busy == 0.0
    assert first.wait == pytest.approx(1.001)
    assert first.eligible == pytest.approx(1.0)

    second = reader.sample(3.0)
    assert second.busy == 0.0
    assert second.wait == pytest.approx(1.0)
    assert second.eligible == pytest.approx(1.0)


def test_emit_periodic_metrics_counters_exclude_non_running_children() -> None:
    # The counters must sum over the same population occupancy divides by.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = _make_tracked_child("exiting", busy_accumulated=1.0)
        pool._children[uuid4()] = _make_tracked_child("pending")

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    busy = _distribution_calls(pool._metrics, "taskworker.worker.child_busy_seconds")
    assert busy[0].args[1] == pytest.approx(1.0)
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy")[0].args[1] == pytest.approx(
        1.0
    )


def test_spawn_children_binds_each_child_to_its_own_timing_slot() -> None:
    # If spawn and flush disagree on the slot, the pool measures nothing.
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=2)

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 2)
        messages = fake_context.queues[-1]

        slots = []
        for process in fake_context.processes:
            child_id = process.args[0]
            shm = process.args[-1]
            slots.append(shm)

            messages.put(ChildMessage(child_id, "running"))
            # _wait_for blocks, so the closure resolves inside the iteration.
            _wait_for(lambda: pool._children[child_id].state == "running")
            assert pool._children[child_id].timing.shm is shm

        # Two children, two slots, and not the same one twice.
        assert len(slots) == 2
        assert slots[0] is not slots[1]
    finally:
        pool.shutdown()


def test_spawn_children_give_each_generation_a_clean_slot() -> None:
    # Every generation gets its own slot, and a replacement never picks up the
    # totals of the child it replaced.
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=2)

    pool.start_spawn_children_thread()
    try:
        seen = 0
        for _ in range(4):
            _wait_for(lambda: len(fake_context.processes) == seen + 2)
            generation = fake_context.processes[seen:]
            seen += 2

            for process in generation:
                shm = process.args[-1]
                assert list(shm) == [0.0] * SLOT_WIDTH

                # Dirty it, then kill the child. Reaping is the only thing
                # that hands the memory back; nothing releases it by name.
                ChildTimeWriter(shm).mark_busy(1.0)
                process.alive = False
    finally:
        pool.shutdown()


def test_new_slot_never_inherits_a_recycled_block() -> None:
    # Dropping a slot returns its block to multiprocessing's heap, which hands
    # the same bytes back to the next child. Dirty each one and free it, so the
    # blocks recirculate: every slot still has to come back clean.
    ctx = get_context("fork")
    reused = 0
    seen: set[int] = set()

    for _ in range(20):
        shm = new_slot(ctx)
        assert list(shm) == [0.0] * SLOT_WIDTH

        address = ctypes.addressof(shm)
        reused += address in seen
        seen.add(address)

        ChildTimeWriter(shm).mark_busy(1.0)
        del shm
        gc.collect()

    # Otherwise the loop only ever saw fresh memory and proved nothing.
    assert reused > 0


def _writer_and_reader() -> tuple[ChildTimeWriter, ChildTimeAccounting]:
    shm = new_slot(get_context("fork"))
    return ChildTimeWriter(shm), ChildTimeAccounting(shm=shm)


def test_child_timing_round_trips_through_shared_memory() -> None:
    # The child records the transition itself; nothing crosses a queue.
    writer, reader = _writer_and_reader()

    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(1.0)

    assert _bw(reader.sample(2.0)) == pytest.approx((1.0, 1.0))


def test_child_timing_credits_a_long_task_to_every_interval_it_spans() -> None:
    # Without this a 60s task reports zero for 60 flushes, then 60s at once.
    writer, reader = _writer_and_reader()

    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(0.0)

    assert _bw(reader.sample(1.0)) == pytest.approx((1.0, 0.0))
    assert _bw(reader.sample(2.0)) == pytest.approx((1.0, 0.0))

    writer.mark_idle(2.5)
    assert _bw(reader.sample(3.0)) == pytest.approx((0.5, 0.5))


def test_child_timing_busy_and_wait_partition_every_interval() -> None:
    # The invariant `occupancy.accounting_overflow` guards in production.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)

    rng = random.Random(20260902)
    now = 0.0
    busy = False
    total_busy = total_wait = 0.0

    for i in range(500):
        now += rng.uniform(0.001, 0.05)
        busy = not busy
        (writer.mark_busy if busy else writer.mark_idle)(now)

        if i % 7 == 0:
            b, w = _bw(reader.sample(now))
            total_busy += b
            total_wait += w

    b, w = _bw(reader.sample(now))
    total_busy += b
    total_wait += w

    assert total_busy + total_wait == pytest.approx(now)


def test_child_timing_defers_rather_than_drops_a_torn_read() -> None:
    # Leaving the baseline alone delays attribution instead of losing it.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(0.0)

    assert _bw(reader.sample(1.0)) == pytest.approx((1.0, 0.0))

    reader.shm[SLOT_VERSION] += 1.0
    assert _bw(reader.sample(2.0)) == pytest.approx((0.0, 0.0))

    reader.shm[SLOT_VERSION] += 1.0
    assert _bw(reader.sample(3.0)) == pytest.approx((2.0, 0.0))


def test_child_timing_carries_eligibility_across_a_deferred_sample() -> None:
    # The recovering sample reports two intervals of busy, so it must report two
    # intervals of eligible with it. Otherwise 2.0 busy lands against a 1.0
    # ceiling and the pool trips accounting_overflow every time a read retries.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)
    writer.mark_busy(0.0)

    assert reader.sample(1.0).eligible == pytest.approx(1.0)

    # A failed read reports nothing at all, not zero busy against a full window.
    reader.shm[SLOT_VERSION] += 1.0
    deferred = reader.sample(2.0)
    assert (deferred.busy, deferred.wait, deferred.eligible) == (0.0, 0.0, 0.0)

    reader.shm[SLOT_VERSION] += 1.0
    recovered = reader.sample(3.0)
    assert recovered.busy == pytest.approx(2.0)
    assert recovered.eligible == pytest.approx(2.0)
    assert recovered.busy <= recovered.eligible


def test_child_timing_stops_accruing_once_the_child_is_released() -> None:
    # Otherwise the segment folds forward forever and a recycling pool looks starved.
    writer, reader = _writer_and_reader()
    writer.mark_running(0.0)
    reader.mark_running(0.0)

    assert reader.sample(0.5).wait == pytest.approx(0.5)

    reader.mark_stopped()
    assert _bw(reader.sample(20.0)) == pytest.approx((0.0, 0.0))


def test_child_timing_excludes_time_banked_before_the_parent_saw_running() -> None:
    # Numerator and denominator must start together, at the `running` message.
    writer, reader = _writer_and_reader()

    writer.mark_running(0.0)
    reader.mark_running(5.0)  # parent drained the message 5s later

    assert _bw(reader.sample(6.0)) == pytest.approx((0.0, 1.0))


def test_emit_periodic_metrics_emits_busy_and_wait_seconds() -> None:
    # Interval [10.0, 11.0]: one child busy throughout, one waiting 0.25s.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)
        pool._children[uuid4()] = _make_tracked_child(
            "running", busy_accumulated=0.75, wait_since=10.75
        )

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    busy = _distribution_calls(pool._metrics, "taskworker.worker.child_busy_seconds")
    wait = _distribution_calls(pool._metrics, "taskworker.worker.child_wait_seconds")
    assert len(busy) == 1 and len(wait) == 1
    assert busy[0].args[1] == pytest.approx(1.75)
    assert wait[0].args[1] == pytest.approx(0.25)

    # The scaler divides the pair, needing neither interval nor child count.
    assert busy[0].args[1] / (busy[0].args[1] + wait[0].args[1]) == pytest.approx(0.875)
    occupancy_calls = _gauge_calls(pool._metrics, "taskworker.worker.occupancy")
    assert occupancy_calls[0].args[1] == pytest.approx(1.75 / 2)


def test_emit_periodic_metrics_emits_counters_during_warmup() -> None:
    # Unlike occupancy: zero separates "idle" from "not reporting".
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=4)
    pool._metrics = mock.Mock()

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("pending")

    pool._emit_periodic_metrics()

    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy") == []
    assert len(_distribution_calls(pool._metrics, "taskworker.worker.child_busy_seconds")) == 1
    assert len(_distribution_calls(pool._metrics, "taskworker.worker.child_wait_seconds")) == 1


def test_spawn_children_reads_transitions_the_child_wrote() -> None:
    # End to end through the real handoff, with no message crossing the queue.
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=1)

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 1)
        messages = fake_context.queues[-1]
        process = fake_context.processes[0]
        child_id = process.args[0]
        writer = ChildTimeWriter(process.args[-1])

        writer.mark_running(0.0)
        messages.put(ChildMessage(child_id, "running"))
        _wait_for(lambda: pool.ready_count == 1)

        child = pool._children[child_id]
        # Rebaseline onto the child's clock; normally done when draining `running`.
        child.timing.mark_running(0.0)

        # 2s waiting, 1s of work, then waiting again.
        writer.mark_busy(2.0)
        writer.mark_idle(3.0)

        assert _bw(child.timing.sample(4.0)) == pytest.approx((1.0, 3.0))
    finally:
        pool.shutdown()


def test_spawn_children_counts_pending_children_toward_concurrency() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=2)

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 2)
        time.sleep(0.25)

        assert len(fake_context.processes) == 2
        assert pool.ready_count == 0
    finally:
        pool.shutdown()


def test_spawn_children_releases_draining_child_above_min_concurrency() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=2, min_concurrency=1)

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 2)
        messages = fake_context.queues[-1]
        first_process = fake_context.processes[0]
        first_child_id = first_process.args[0]
        first_release = first_process.args[-2]

        messages.put(ChildMessage(first_child_id, "running"))
        second_process = fake_context.processes[1]
        second_child_id = second_process.args[0]
        messages.put(ChildMessage(second_child_id, "running"))
        _wait_for(lambda: pool.ready_count == 2)

        messages.put(ChildMessage(first_child_id, "exiting"))
        _wait_for(first_release.is_set)

        _wait_for(lambda: len(fake_context.processes) == 3)
    finally:
        pool.shutdown()


@pytest.mark.parametrize("wait_for_child_exit", [False, True])
def test_spawn_children_defers_draining_child_at_min_concurrency(wait_for_child_exit: bool) -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(
        fake_context, concurrency=2, min_concurrency=1, wait_for_child_exit=wait_for_child_exit
    )

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 2)
        messages = fake_context.queues[-1]
        first_process = fake_context.processes[0]
        first_child_id = first_process.args[0]
        first_release = first_process.args[-2]

        second_process = fake_context.processes[1]
        second_child_id = second_process.args[0]

        messages.put(ChildMessage(first_child_id, "running"))
        _wait_for(lambda: pool.ready_count == 1)

        messages.put(ChildMessage(first_child_id, "exiting"))
        time.sleep(0.25)
        assert not first_release.is_set()
        assert pool._children[first_child_id].exit_granted_at is None

        messages.put(ChildMessage(second_child_id, "running"))
        _wait_for(first_release.is_set)
        assert pool._children[first_child_id].exit_granted_at is not None
    finally:
        pool.shutdown()


@pytest.mark.parametrize("wait_for_child_exit", [False, True])
def test_spawn_children_replaces_pending_child_that_dies_before_ready(
    wait_for_child_exit: bool,
) -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(
        fake_context, concurrency=1, wait_for_child_exit=wait_for_child_exit
    )

    pool.start_spawn_children_thread()
    try:
        _wait_for(lambda: len(fake_context.processes) == 1)
        first_process = fake_context.processes[0]
        first_process.alive = False
        first_process.exitcode = 1

        _wait_for(lambda: len(fake_context.processes) == 2)

        assert first_process.join_calls
        assert fake_context.processes[1].started
    finally:
        pool.shutdown()


@pytest.mark.parametrize("wait_for_child_exit", [False, True])
def test_spawn_children_replacement_timing(wait_for_child_exit: bool) -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(
        fake_context, concurrency=1, wait_for_child_exit=wait_for_child_exit
    )
    messages = pool._mp_context.Queue()

    try:
        pool._manage_children_once(messages)
        assert len(fake_context.processes) == 1
        process = fake_context.processes[0]
        child_id = process.args[0]
        child = pool._children[child_id]

        messages.put(ChildMessage(child_id, "running"))
        pool._manage_children_once(messages)
        assert pool.ready_count == 1

        messages.put(ChildMessage(child_id, "exiting"))
        before_release = time.monotonic()
        pool._manage_children_once(messages)
        assert child.release.is_set()
        assert child.exit_granted_at is not None
        assert before_release <= child.exit_granted_at <= time.monotonic()
        assert process.is_alive()

        # By default the replacement overlaps with the retiring child.
        expected_count = 1 if wait_for_child_exit else 2
        assert len(fake_context.processes) == expected_count
        assert all(p.is_alive() for p in fake_context.processes)

        pool._manage_children_once(messages)
        assert len(fake_context.processes) == expected_count

        process.exitcode = 0
        process.alive = False
        pool._manage_children_once(messages)
        assert process.join_calls == [0]
        assert child_id not in pool._children
        assert len(fake_context.processes) == 2
        assert fake_context.processes[1].is_alive()
    finally:
        pool.shutdown()


@pytest.mark.parametrize(
    "exit_granted_times,expected",
    [([], 0), ([None], 0), ([150, None, 0, 100], 200)],
)
def test_oldest_exiting_child_age(exit_granted_times: list[float | None], expected: float) -> None:
    pool = _make_fake_context_pool(_FakeContext())
    pool._metrics = mock.Mock()
    for granted_at in exit_granted_times:
        child = _make_tracked_child("pending" if granted_at is None else "exiting")
        child.exit_granted_at = granted_at
        pool._children[uuid4()] = child

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=200):
        pool._emit_periodic_metrics()

    calls = _gauge_calls(pool._metrics, "taskworker.worker.oldest_exiting_child_age")
    assert len(calls) == 1
    assert calls[0].args[1] == expected


def test_shutdown_terminates_all_tracked_children() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context, concurrency=2)

    pool.start_spawn_children_thread()
    _wait_for(lambda: len(fake_context.processes) == 2)

    pool.shutdown()

    assert all(process.terminated for process in fake_context.processes)
    assert all(process.join_calls for process in fake_context.processes)


class TestWorkerServicer(TestCase):
    def test_push_task_success(self) -> None:
        taskworker = PushTaskWorker(
            app_module="examples.app:app",
            broker_service="127.0.0.1:50051",
            max_child_task_count=100,
            process_type="fork",
        )
        with mock.patch.object(
            taskworker.worker_pool, "push_task", return_value=True
        ) as mock_push_task:
            request = PushTaskRequest(
                task=SIMPLE_TASK.activation,
                callback_url="broker-host:50051",
            )
            mock_context = mock.MagicMock()
            servicer = WorkerServicer(taskworker.worker_pool)

            response = servicer.PushTask(request, mock_context)

        self.assertIsInstance(response, PushTaskResponse)
        mock_context.abort.assert_not_called()
        mock_push_task.assert_called_once_with(mock.ANY, timeout=5)
        (inflight,) = mock_push_task.call_args[0]
        self.assertEqual(inflight.activation.id, SIMPLE_TASK.activation.id)
        self.assertEqual(inflight.host, "broker-host:50051")

    def test_push_task_worker_busy(self) -> None:
        taskworker = PushTaskWorker(
            app_module="examples.app:app",
            broker_service="127.0.0.1:50051",
            max_child_task_count=100,
            process_type="fork",
            child_tasks_queue_maxsize=1,
        )
        with mock.patch.object(taskworker.worker_pool, "push_task", return_value=False):
            request = PushTaskRequest(
                task=SIMPLE_TASK.activation,
                callback_url="broker-host:50051",
            )
            mock_context = mock.MagicMock()
            servicer = WorkerServicer(taskworker.worker_pool)

            servicer.PushTask(request, mock_context)

            mock_context.abort.assert_called_once_with(
                grpc.StatusCode.RESOURCE_EXHAUSTED, "worker busy"
            )


@mock.patch("taskbroker_client.worker.workerchild.capture_checkin")
def test_child_process_complete(mock_capture_checkin: mock.MagicMock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(SIMPLE_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == SIMPLE_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE
    assert mock_capture_checkin.call_count == 0


def test_child_process_canary_task(capsys: pytest.CaptureFixture[str]) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(CANARY_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    result = processed.get()
    assert result.task_id == CANARY_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE
    assert capsys.readouterr().out == "Running canary task...\nDone running canary task!\n"


def test_child_process_emits_running_message() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()
    ctx = get_context("fork")
    child_id = uuid4()
    messages = ctx.Queue()
    timing_shm = ctx.RawArray("d", SLOT_WIDTH)
    parent_release = ctx.Event()
    parent_release.set()

    todo.put(SIMPLE_TASK)
    _child_process(
        child_id,
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
        messages=messages,
        parent_release=parent_release,
        timing_shm=timing_shm,
    )

    # The child signals readiness once warmup is done, before consuming
    message = messages.get(timeout=1)
    assert message == ChildMessage(child_id, "running")


@mock.patch("taskbroker_client.worker.workerchild.capture_checkin")
def test_child_process_emits_exiting_once_and_continues_until_release(
    mock_capture_checkin: mock.MagicMock,
) -> None:
    shutdown = Event()
    ctx = get_context("fork")
    child_id = uuid4()
    todo = ctx.Queue()
    processed = ctx.Queue()
    messages = ctx.Queue()
    timing_shm = ctx.RawArray("d", SLOT_WIDTH)
    parent_release = ctx.Event()

    todo.put(SIMPLE_TASK)
    process = ctx.Process(
        target=_child_process,
        args=(
            child_id,
            "examples.app:app",
            todo,
            processed,
            shutdown,
            1,
            "test",
            "fork",
            False,
            0.1,
            messages,
            parent_release,
            timing_shm,
        ),
    )
    process.start()
    try:
        # Lifecycle only now: two per child rather than two per task.
        assert messages.get(timeout=5) == ChildMessage(child_id, "running")
        assert messages.get(timeout=5) == ChildMessage(child_id, "exiting")
        assert processed.get(timeout=5).task_id == SIMPLE_TASK.activation.id

        todo.put(SIMPLE_TASK)
        assert processed.get(timeout=5).task_id == SIMPLE_TASK.activation.id

        time.sleep(0.2)
        assert process.is_alive()
        assert messages.empty()

        parent_release.set()
        process.join(timeout=5)
        assert not process.is_alive()
    finally:
        if process.is_alive():
            process.terminate()
            process.join(timeout=5)

    assert mock_capture_checkin.call_count == 0


def test_child_process_records_busy_and_idle_in_its_slot() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()
    ctx = get_context("fork")
    child_id = uuid4()
    messages = ctx.Queue()
    timing_shm = ctx.RawArray("d", SLOT_WIDTH)
    parent_release = ctx.Event()
    parent_release.set()

    todo.put(SIMPLE_TASK)
    _child_process(
        child_id,
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
        messages=messages,
        parent_release=parent_release,
        timing_shm=timing_shm,
    )

    assert messages.get(timeout=1) == ChildMessage(child_id, "running")
    assert processed.get(timeout=1).task_id == SIMPLE_TASK.activation.id

    # One task completed, so a busy segment closed and the wait clock reopened.
    assert timing_shm[SLOT_BUSY_TOTAL] > 0.0
    assert timing_shm[SLOT_SEGMENT_KIND] == KIND_WAIT
    assert timing_shm[SLOT_VERSION] % 2 == 0
    assert timing_shm[SLOT_SEGMENT_START] > 0.0


def _run_one_task_capturing_metrics(received_at_offset: float) -> mock.Mock:
    """Run a single task through a child, with `received_at` set relative to now.

    Returns the mocked metrics backend so callers can assert on what was emitted.
    """
    from examples.app import app as example_app

    activation = TaskActivation(
        id="queue-wait",
        taskname="examples.simple_task",
        namespace="examples",
        parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
        processing_deadline_duration=2,
    )
    activation.received_at.FromDatetime(
        datetime.fromtimestamp(time.time() + received_at_offset, tz=timezone.utc)
    )

    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    todo.put(
        InflightTaskActivation(host="localhost:50051", receive_timestamp=0, activation=activation)
    )

    # MagicMock: the child uses metrics.timer() as a context manager.
    metrics = mock.MagicMock()
    with mock.patch.object(example_app, "metrics", metrics):
        child_process(
            "examples.app:app",
            todo,
            processed,
            Event(),
            1,
            "test",
            "fork",
            False,
            0.1,
        )

    assert processed.get(timeout=1).task_id == "queue-wait"
    return metrics


def test_child_process_emits_queue_wait_excluding_execution_time() -> None:
    # Latency minus the task's own cost, so one threshold covers every pool.
    metrics = _run_one_task_capturing_metrics(received_at_offset=-2.0)

    wait = _distribution_calls(metrics, "taskworker.worker.queue_wait")
    latency = _distribution_calls(metrics, "taskworker.worker.execution_latency")
    duration = _distribution_calls(metrics, "taskworker.worker.execution_duration")
    assert len(wait) == 1 and len(latency) == 1 and len(duration) == 1

    # The activation was stamped 2s ago and picked up immediately.
    assert wait[0].args[1] == pytest.approx(2.0, abs=0.5)
    # And it partitions the end-to-end latency with the execution itself.
    assert wait[0].args[1] + duration[0].args[1] == pytest.approx(latency[0].args[1], abs=0.01)

    assert wait[0].kwargs["tags"]["processing_pool"] == "test"
    assert wait[0].kwargs["tags"]["taskname"] == "examples.simple_task"


def test_child_process_queue_wait_clamps_negative_clock_skew() -> None:
    # An NTP-skewed pod would otherwise emit a negative sample.
    metrics = _run_one_task_capturing_metrics(received_at_offset=+5.0)

    wait = _distribution_calls(metrics, "taskworker.worker.queue_wait")
    assert len(wait) == 1
    assert wait[0].args[1] == 0.0


def test_child_process_remove_start_time_kwargs() -> None:
    activation = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="6789",
            taskname="examples.will_retry",
            namespace="examples",
            parameters_bytes=msgpack.packb(
                {"args": ["stuff"], "kwargs": {"__start_time": 123}}, use_bin_type=True
            ),
            processing_deadline_duration=100000,
        ),
    )
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(activation)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == activation.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_retry_task() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(RETRY_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == RETRY_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_RETRY


@mock.patch("taskbroker_client.worker.workerchild.logger")
@mock.patch("taskbroker_client.worker.workerchild.sentry_sdk.capture_exception")
def test_child_process_retry_task_max_attempts(
    mock_capture: mock.Mock, mock_logger: mock.Mock
) -> None:
    # Create an activation that is on its final attempt and
    # will raise an error again.
    activation = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="6789",
            taskname="examples.will_retry",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": ["raise"], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=100000,
            retry_state=RetryState(
                attempts=2,
                max_attempts=3,
            ),
        ),
    )
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(activation)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == activation.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE

    assert mock_capture.call_count == 1
    capture_call = mock_capture.call_args[0]
    # Error type and chained error should be captured.
    assert isinstance(capture_call[0], NoRetriesRemainingError)
    assert isinstance(capture_call[0].__cause__, RuntimeError)

    # Retry-exhausted emits a structured worker log, but not via
    # logger.exception; the explicit NoRetriesRemainingError capture above
    # remains the only Sentry error event from this branch.
    mock_logger.exception.assert_not_called()
    mock_logger.warning.assert_called_once()
    args, kwargs = mock_logger.warning.call_args
    assert args[0] == "taskworker.task.retry_exhausted"
    extra = kwargs["extra"]
    assert extra["exception_type"] == "RuntimeError"
    assert extra["taskname"] == "examples.will_retry"
    assert extra["retry_attempts"] == 2
    assert extra["retry_max_attempts"] == 3


def test_child_process_retry_chain_last_run_has_no_retries_remaining() -> None:
    # Run examples.will_retry (Retry(times=3)) until it stops retrying, applying
    # the broker's retry step between runs: store the max_attempts the worker
    # sent and advance attempts.
    retry_state = RetryState(attempts=0, max_attempts=3)
    retries_remaining: list[bool] = []
    statuses: list[TaskActivationStatus.ValueType] = []
    for _ in range(5):
        activation = TaskActivation(
            id=f"chain-{retry_state.attempts}",
            taskname="examples.will_retry",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": ["raise"], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=100000,
            retry_state=retry_state,
        )
        set_current_task(activation)
        state = current_task()
        assert state is not None
        retries_remaining.append(state.retries_remaining)
        if not state.retries_remaining:
            with pytest.raises(NoRetriesRemainingError):
                retry_task()
        clear_current_task()

        todo: queue.Queue[InflightTaskActivation] = queue.Queue()
        processed: queue.Queue[ProcessingResult] = queue.Queue()
        todo.put(
            InflightTaskActivation(
                host="localhost:50051", receive_timestamp=0, activation=activation
            )
        )
        child_process(
            "examples.app:app",
            todo,
            processed,
            Event(),
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )
        result = processed.get()
        statuses.append(result.status)
        if result.status != TASK_ACTIVATION_STATUS_RETRY:
            break
        assert result.max_attempts is not None
        retry_state = RetryState(
            attempts=retry_state.attempts + 1, max_attempts=result.max_attempts
        )

    assert statuses == [
        TASK_ACTIVATION_STATUS_RETRY,
        TASK_ACTIVATION_STATUS_RETRY,
        TASK_ACTIVATION_STATUS_FAILURE,
    ]
    assert retries_remaining == [True, True, False]


def test_child_process_failure_task() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(FAIL_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == FAIL_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE


def test_child_process_shutdown() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()
    shutdown.set()

    todo.put(SIMPLE_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    # When shutdown has been set, the child should not process more tasks.
    assert todo.qsize() == 1
    assert processed.qsize() == 0


def test_child_process_unknown_task() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(UNDEFINED_TASK)
    todo.put(SIMPLE_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    result = processed.get()
    assert result.task_id == UNDEFINED_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE

    result = processed.get()
    assert result.task_id == SIMPLE_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_at_most_once() -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(AT_MOST_ONCE_TASK)
    todo.put(AT_MOST_ONCE_TASK)
    todo.put(SIMPLE_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=2,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get(block=False)
    assert result.task_id == AT_MOST_ONCE_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE

    result = processed.get(block=False)
    assert result.task_id == SIMPLE_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


@mock.patch("taskbroker_client.worker.workerchild.capture_checkin")
def test_child_process_record_checkin(mock_capture_checkin: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(SCHEDULED_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == SIMPLE_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE

    assert mock_capture_checkin.call_count == 1
    mock_capture_checkin.assert_called_with(
        monitor_slug="simple-task",
        check_in_id="abc123",
        duration=mock.ANY,
        status=MonitorStatus.OK,
    )


def test_child_process_pass_headers() -> None:
    """Task with pass_headers=True receives headers from the activation."""
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(TASK_WITH_HEADERS)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == TASK_WITH_HEADERS.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE

    redis = StrictRedis(host="localhost", port=6379, decode_responses=True)
    assert redis.get("task-headers-value") == "test_value"
    assert redis.get("task-headers-custom") == "custom_value"
    redis.delete("task-headers-value", "task-headers-count", "task-headers-custom")


@mock.patch("taskbroker_client.worker.workerchild.logger")
def test_child_process_terminate_task(mock_logger: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    sleepy = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="111",
            taskname="examples.timed",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": [3], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=1,
        ),
    )

    todo.put(sleepy)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get(block=False)
    assert result.task_id == sleepy.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE
    assert mock_logger.exception.call_count == 1
    args, kwargs = mock_logger.exception.call_args
    assert args[0] == "taskworker.task.failed"
    extra = kwargs["extra"]
    assert extra["exception_type"] == "ProcessingDeadlineExceeded"
    assert extra["taskname"] == "examples.timed"
    assert extra["namespace"] == "examples"
    assert extra["task_id"] == "111"
    assert extra["processing_pool"] == "test"
    assert "execution deadline" in extra["exception_message"]


@pytest.mark.usefixtures("restore_signal_handlers")
@pytest.mark.parametrize(
    ("taskname", "args", "deadline", "retry_state"),
    [
        pytest.param("examples.timed", [3], 1, RetryState(), id="timeout"),
        pytest.param("examples.fail_task", [], 2, RetryState(), id="exception"),
        pytest.param(
            "examples.will_retry",
            ["raise"],
            2,
            RetryState(attempts=2, max_attempts=3),
            id="retry-exhausted",
        ),
    ],
)
def test_child_process_error_event_uses_task_transaction(
    taskname: str,
    args: list[Any],
    deadline: int,
    retry_state: RetryState,
) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    todo.put(
        InflightTaskActivation(
            host="localhost:50051",
            receive_timestamp=0,
            activation=TaskActivation(
                id="failing-task",
                namespace="examples",
                taskname=taskname,
                parameters_bytes=msgpack.packb({"args": args, "kwargs": {}}, use_bin_type=True),
                processing_deadline_duration=deadline,
                retry_state=retry_state,
            ),
        )
    )

    # Inspect the fully processed error event, then drop it instead of sending it.
    capture_event = mock.Mock(return_value=None)
    with (
        sentry_sdk.Client(
            dsn="https://public@example.com/1",
            default_integrations=False,
            integrations=[LoggingIntegration()],
            transport=mock.Mock(spec=Transport),
            before_send=capture_event,
            traces_sample_rate=0,
            trace_lifecycle="stream",
        ) as client,
        sentry_sdk.isolation_scope() as scope,
    ):
        scope.set_client(client)
        # Reproduce a transaction name left over from worker startup.
        sentry_sdk.get_current_scope().set_transaction_name("StartupService.load_packages")
        child_process(
            "examples.app:app",
            todo,
            processed,
            Event(),
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

    assert processed.get_nowait().status == TASK_ACTIVATION_STATUS_FAILURE
    capture_event.assert_called_once()
    event = capture_event.call_args.args[0]
    assert event["transaction"] == taskname


TAGGED_TASK_TRACE_ID = "a" * 32


def _tagged_task(
    tag: str,
    action: str,
    deadline: int = 2,
    retry_state: RetryState | None = None,
) -> InflightTaskActivation:
    return InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="tagged",
            namespace="examples",
            taskname="examples.tagged",
            parameters_bytes=msgpack.packb(
                {"args": [tag, action], "kwargs": {}}, use_bin_type=True
            ),
            processing_deadline_duration=deadline,
            retry_state=retry_state or RetryState(),
            headers={"sentry-trace": f"{TAGGED_TASK_TRACE_ID}-{'b' * 16}"},
        ),
    )


def _run_child_capturing_events(
    *tasks: InflightTaskActivation,
) -> tuple[list[ProcessingResult], list[dict[str, Any]]]:
    """Run `tasks` in one worker child. Return their results and the Sentry error events."""
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    for task in tasks:
        todo.put(task)

    # Inspect each fully processed error event, then drop it instead of sending it.
    capture_event = mock.Mock(return_value=None)
    with (
        sentry_sdk.Client(
            dsn="https://public@example.com/1",
            default_integrations=False,
            integrations=[LoggingIntegration()],
            transport=mock.Mock(spec=Transport),
            before_send=capture_event,
            traces_sample_rate=0,
            trace_lifecycle="stream",
        ) as client,
        sentry_sdk.isolation_scope() as scope,
    ):
        scope.set_client(client)
        child_process(
            "examples.app:app",
            todo,
            processed,
            Event(),
            max_task_count=len(tasks),
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

    results = [processed.get_nowait() for _ in tasks]
    events = [call.args[0] for call in capture_event.call_args_list]
    return results, events


@pytest.mark.usefixtures("restore_signal_handlers")
@pytest.mark.parametrize(
    ("action", "deadline", "retry_state"),
    [
        pytest.param("fail", 2, RetryState(), id="exception"),
        pytest.param("raise", 2, RetryState(attempts=2, max_attempts=3), id="retry-exhausted"),
        pytest.param("sleep", 1, RetryState(), id="timeout"),
    ],
)
def test_child_process_error_event_has_task_scope_data(
    action: str, deadline: int, retry_state: RetryState
) -> None:
    results, events = _run_child_capturing_events(
        _tagged_task("from-task", action, deadline, retry_state)
    )

    assert [result.status for result in results] == [TASK_ACTIVATION_STATUS_FAILURE]
    [event] = events
    assert event["tags"]["example.task_tag"] == "from-task"
    assert event["contexts"]["example"] == {"tag": "from-task"}
    assert event["contexts"]["trace"]["trace_id"] == TAGGED_TASK_TRACE_ID


@pytest.mark.usefixtures("restore_signal_handlers")
@pytest.mark.parametrize(
    ("first_action", "first_status", "event_count"),
    [
        pytest.param("pass", TASK_ACTIVATION_STATUS_COMPLETE, 1, id="after-success"),
        pytest.param("fail", TASK_ACTIVATION_STATUS_FAILURE, 2, id="after-failure"),
    ],
)
def test_child_process_task_scope_data_does_not_reach_next_task(
    first_action: str, first_status: int, event_count: int
) -> None:
    results, events = _run_child_capturing_events(
        _tagged_task("from-first-task", first_action), FAIL_TASK
    )

    assert [result.status for result in results] == [first_status, TASK_ACTIVATION_STATUS_FAILURE]
    # A successful task makes no event. The last event is from FAIL_TASK, which sets no scope data.
    assert len(events) == event_count
    assert "example.task_tag" not in events[-1].get("tags", {})
    assert "example" not in events[-1]["contexts"]
    assert events[-1]["contexts"]["trace"]["trace_id"] != TAGGED_TASK_TRACE_ID


@mock.patch("taskbroker_client.worker.workerchild.capture_checkin")
def test_child_process_decompression(mock_capture_checkin: mock.MagicMock) -> None:

    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(COMPRESSED_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == COMPRESSED_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE
    assert mock_capture_checkin.call_count == 0


def test_child_process_context_hooks() -> None:
    """Context hooks' on_execute is called with activation headers during task execution."""
    executed_headers: list[dict[str, str]] = []

    class RecordingHook:
        def on_dispatch(self, headers: MutableMapping[str, Any]) -> None:
            pass

        def on_execute(self, headers: dict[str, str]) -> contextlib.AbstractContextManager[None]:
            executed_headers.append(dict(headers))
            return contextlib.nullcontext()

    from examples.app import app

    hook = RecordingHook()
    app.context_hooks.append(hook)

    try:
        activation_with_headers = InflightTaskActivation(
            host="localhost:50051",
            receive_timestamp=0,
            activation=TaskActivation(
                id="hook-test",
                taskname="examples.simple_task",
                namespace="examples",
                parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
                headers={"x-viewer-org": "42", "x-viewer-user": "7"},
                processing_deadline_duration=5,
            ),
        )

        todo: queue.Queue[InflightTaskActivation] = queue.Queue()
        processed: queue.Queue[ProcessingResult] = queue.Queue()
        shutdown = Event()

        todo.put(activation_with_headers)
        child_process(
            "examples.app:app",
            todo,
            processed,
            shutdown,
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

        result = processed.get()
        assert result.status == TASK_ACTIVATION_STATUS_COMPLETE
        assert len(executed_headers) == 1
        assert executed_headers[0]["x-viewer-org"] == "42"
        assert executed_headers[0]["x-viewer-user"] == "7"
    finally:
        app.context_hooks.remove(hook)


@mock.patch("taskbroker_client.worker.workerchild.logger")
def test_child_process_silenced_timeout(mock_logger: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(RETRY_TASK_WITH_SILENCED_TIMEOUT)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == RETRY_TASK_WITH_SILENCED_TIMEOUT.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE
    failed_calls = [
        c
        for c in mock_logger.exception.call_args_list
        if c.args and c.args[0] == "taskworker.task.failed"
    ]
    assert failed_calls == []


@mock.patch("taskbroker_client.worker.workerchild.sentry_sdk.capture_exception")
def test_child_process_silenced_exception_with_retries(mock_capture: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(RETRY_TASK_WITH_SILENCED_UNHANDLED_EXCEPTION)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == RETRY_TASK_WITH_SILENCED_UNHANDLED_EXCEPTION.activation.id

    # No reporting, but the task still raised an unhandled exception
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE
    assert mock_capture.call_count == 0


@mock.patch("taskbroker_client.worker.workerchild.sentry_sdk.capture_exception")
def test_child_process_expected_ignored_exception_max_attempts(mock_capture: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    # Task has more retries left, but is set to ignore the raised error type
    todo.put(RETRY_TASK_WITH_SILENCED_IGNORED_EXCEPTION)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    # No reporting, but exception type is retriable
    assert todo.empty()
    result = processed.get()
    assert result.task_id == RETRY_TASK_WITH_SILENCED_IGNORED_EXCEPTION.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_RETRY
    assert mock_capture.call_count == 0


@mock.patch("taskbroker_client.worker.workerchild.logger")
@mock.patch("taskbroker_client.worker.workerchild.sentry_sdk.capture_exception")
def test_child_process_silenced_exception_max_attempts(
    mock_capture: mock.Mock, mock_logger: mock.Mock
) -> None:
    """Silenced exceptions do not raise on retry exhaustion."""
    activation = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="silenced-max-attempts",
            taskname="examples.will_fail_with_silenced_ignored_exception",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=2,
            retry_state=RetryState(
                # No retries left
                attempts=1,
                max_attempts=2,
                on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
            ),
        ),
    )
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(activation)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == activation.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE

    # Silenced error: no Sentry event even though retries are exhausted.
    assert mock_capture.call_count == 0

    # The structured retry-exhausted log still fires (without logger.exception).
    mock_logger.exception.assert_not_called()
    mock_logger.warning.assert_called_once()
    args, kwargs = mock_logger.warning.call_args
    assert args[0] == "taskworker.task.retry_exhausted"
    assert kwargs["extra"]["exception_type"] == "RuntimeError"


@mock.patch("taskbroker_client.worker.workerchild.logger")
def test_child_process_retry_on_deadline_exceeded(mock_logger: mock.Mock) -> None:
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    # Task will timeout, but should retry, because ProcessingDeadlineExceeded is
    # in the Retry.on list
    todo.put(RETRY_TASK_ON_DEADLINE_EXCEEDED)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    assert todo.empty()
    result = processed.get()
    assert result.task_id == RETRY_TASK_ON_DEADLINE_EXCEEDED.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_RETRY
    # The timeout was reported (report_timeout_errors=True) even though
    # the task will retry. taskworker.task.failed fires once per attempt.
    assert mock_logger.exception.call_count == 1
    args, kwargs = mock_logger.exception.call_args
    assert args[0] == "taskworker.task.failed"
    assert kwargs["extra"]["exception_type"] == "ProcessingDeadlineExceeded"


@mock.patch("taskbroker_client.worker.workerchild.logger")
def test_child_process_general_exception_logs_task_failed(mock_logger: mock.Mock) -> None:
    """A non-retriable Exception emits taskworker.task.failed with all fields."""
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    # examples.fail_task has no retry policy → raises ValueError once,
    # task fails terminally on first attempt.
    todo.put(FAIL_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    result = processed.get()
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE
    assert mock_logger.exception.call_count == 1
    args, kwargs = mock_logger.exception.call_args
    assert args[0] == "taskworker.task.failed"
    extra = kwargs["extra"]
    assert extra["task_id"] == "333"
    assert extra["taskname"] == "examples.fail_task"
    assert extra["namespace"] == "examples"
    assert extra["processing_pool"] == "test"
    assert extra["exception_type"] == "ValueError"
    assert "exception_message" in extra


@mock.patch("taskbroker_client.worker.workerchild.logger")
def test_child_process_silenced_exception_does_not_log_task_failed(
    mock_logger: mock.Mock,
) -> None:
    """When err is in silenced_exceptions, taskworker.task.failed is NOT logged.
    Preserves the silencing semantics added in #608."""
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(RETRY_TASK_WITH_SILENCED_UNHANDLED_EXCEPTION)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    result = processed.get()
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE
    # Other log calls (e.g., taskworker.task.retry) may have fired, but
    # taskworker.task.failed must not have.
    failed_calls = [
        c
        for c in mock_logger.exception.call_args_list
        if c.args and c.args[0] == "taskworker.task.failed"
    ]
    assert failed_calls == []


# Tests for producer future tracking, storage, and drain-on-shutdown behavior
# in child_process. These tests patch FutureTrackingProducer.collect_futures so we can inject
# controllable futures without needing a real Kafka broker.


@pytest.fixture
def clear_pending_futures() -> Iterator[None]:
    _arroyo_pending_futures.clear()
    yield
    _arroyo_pending_futures.clear()


@pytest.fixture
def restore_signal_handlers() -> Iterator[None]:
    """`child_process` installs SIGTERM/SIGINT handlers in the current process."""
    prev_sigterm = signal.getsignal(signal.SIGTERM)
    prev_sigint = signal.getsignal(signal.SIGINT)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)


def _make_broker_value() -> BrokerValue[KafkaPayload]:
    return BrokerValue(
        KafkaPayload(None, b"", []),
        Partition(Topic("test"), 0),
        0,
        datetime(2024, 1, 1),
    )


def _producing_task(task_id: str = "task-with-futures") -> InflightTaskActivation:
    return InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id=task_id,
            taskname="examples.simple_task",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": [], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=2,
        ),
    )


def test_child_process_tracks_producer_futures(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    task = _producing_task()
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    done_future: Future[BrokerValue[KafkaPayload]] = Future()
    done_future.set_result(_make_broker_value())

    todo.put(task)
    with mock.patch.object(
        FutureTrackingProducer, "collect_futures", return_value={"test.producer": {done_future}}
    ) as collect_mock:
        child_process(
            "examples.app:app",
            todo,
            processed,
            shutdown,
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

    # collect_futures is called once per executed task
    assert collect_mock.call_count == 1

    result = processed.get(timeout=5)
    assert result.task_id == task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_ignores_empty_producer_future_sets(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    task = _producing_task()
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(task)
    with (
        mock.patch.object(
            FutureTrackingProducer, "collect_futures", return_value={"test.producer": set()}
        ),
        mock.patch(
            "taskbroker_client.worker.workerchild.ActivationWithPendingFutures"
        ) as pending_task,
    ):
        child_process(
            "examples.app:app",
            todo,
            processed,
            shutdown,
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

    pending_task.assert_not_called()
    result = processed.get(timeout=5)
    assert result.task_id == task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_holds_result_until_futures_done(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    task = _producing_task()
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    pending_future: Future[BrokerValue[KafkaPayload]] = Future()
    todo.put(task)

    # `child_process` calls `signal.signal`, which must run on the main thread.
    # Use a helper thread to observe the queue while the future is still
    # pending, then resolve the future so the drain can complete.
    observed_empty_while_pending = threading.Event()

    def observe_and_resolve() -> None:
        # Wait for child_process to process the task and enter the drain loop.
        time.sleep(0.5)
        if processed.qsize() == 0:
            observed_empty_while_pending.set()
        pending_future.set_result(_make_broker_value())

    observer = threading.Thread(target=observe_and_resolve, name="future-observer")
    observer.start()
    try:
        with mock.patch.object(
            FutureTrackingProducer,
            "collect_futures",
            return_value={"test.producer": {pending_future}},
        ):
            child_process(
                "examples.app:app",
                todo,
                processed,
                shutdown,
                max_task_count=1,
                processing_pool_name="test",
                process_type="fork",
                skip_awaiting_futures=False,
                future_checking_frequency=0.1,
            )
    finally:
        observer.join(timeout=5)
        shutdown.set()

    assert (
        observed_empty_while_pending.is_set()
    ), "result was pushed before the producer future was resolved"
    result = processed.get(timeout=5)
    assert result.task_id == task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_skip_awaiting_futures_places_result_immediately(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    task = _producing_task()
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    pending_future: Future[BrokerValue[KafkaPayload]] = Future()
    todo.put(task)

    # With skip_awaiting_futures=True the ProcessingResult is placed as soon as
    # the task function finishes executing, without waiting for the producer
    # future to resolve. Observe the queue while the future is still pending to
    # prove the result is available immediately, then resolve the future so the
    # drain loop can complete.
    observed_result_while_pending = threading.Event()

    def observe_and_resolve() -> None:
        start = time.time()
        while time.time() - start < 2:
            if processed.qsize() > 0:
                observed_result_while_pending.set()
                break
            time.sleep(0.01)
        pending_future.set_result(_make_broker_value())

    observer = threading.Thread(target=observe_and_resolve, name="future-observer")
    observer.start()
    try:
        with mock.patch.object(
            FutureTrackingProducer,
            "collect_futures",
            return_value={"test.producer": {pending_future}},
        ):
            child_process(
                "examples.app:app",
                todo,
                processed,
                shutdown,
                max_task_count=1,
                processing_pool_name="test",
                process_type="fork",
                skip_awaiting_futures=True,
                future_checking_frequency=0.1,
            )
    finally:
        observer.join(timeout=5)
        shutdown.set()

    assert (
        observed_result_while_pending.is_set()
    ), "result was not placed immediately after the task function executed"
    result = processed.get(timeout=5)
    assert result.task_id == task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE
    # Awaiting the futures afterwards must not enqueue a second ProcessingResult
    # (the immediate placement is the only result).
    assert processed.empty()


def test_child_process_drains_pending_futures_on_sigterm(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    task = _producing_task()
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    pending_future: Future[BrokerValue[KafkaPayload]] = Future()
    todo.put(task)

    def deliver_sigterm() -> None:
        # Wait for child_process to install its SIGTERM handler and start the
        # worker loop, otherwise the default handler would terminate the test
        # process.
        time.sleep(0.5)
        pending_future.set_result(_make_broker_value())
        os.kill(os.getpid(), signal.SIGTERM)

    sigterm_thread = threading.Thread(target=deliver_sigterm, name="sigterm-sender")
    sigterm_thread.start()
    try:
        with mock.patch.object(
            FutureTrackingProducer,
            "collect_futures",
            return_value={"test.producer": {pending_future}},
        ):
            child_process(
                "examples.app:app",
                todo,
                processed,
                shutdown,
                max_task_count=None,
                processing_pool_name="test",
                process_type="fork",
                skip_awaiting_futures=False,
                future_checking_frequency=0.1,
            )
    finally:
        sigterm_thread.join(timeout=5)
        shutdown.set()

    result = processed.get(timeout=5)
    assert result.task_id == task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE


def test_child_process_retries_on_failed_future(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    retriable_task = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="failed-future-retry",
            taskname="examples.will_retry",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": ["noop"], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=2,
            retry_state=RetryState(
                attempts=0,
                max_attempts=3,
                on_attempts_exceeded=ON_ATTEMPTS_EXCEEDED_DISCARD,
            ),
        ),
    )
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    failed_future: Future[BrokerValue[KafkaPayload]] = Future()
    failed_future.set_exception(RuntimeError("kafka produce failed"))

    todo.put(retriable_task)
    with mock.patch.object(
        FutureTrackingProducer, "collect_futures", return_value={"test.producer": {failed_future}}
    ):
        child_process(
            "examples.app:app",
            todo,
            processed,
            shutdown,
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=0.1,
        )

    result = processed.get(timeout=5)
    assert result.task_id == retriable_task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_RETRY


def test_child_process_clears_pending_futures_when_task_fails(
    clear_pending_futures: None,
    restore_signal_handlers: None,
) -> None:
    leftover_future: Future[BrokerValue[KafkaPayload]] = Future()
    leftover_future.set_result(_make_broker_value())
    _arroyo_pending_futures["test.producer"].append(leftover_future)
    assert len(_arroyo_pending_futures) == 1

    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()

    todo.put(FAIL_TASK)
    child_process(
        "examples.app:app",
        todo,
        processed,
        shutdown,
        max_task_count=1,
        processing_pool_name="test",
        process_type="fork",
        skip_awaiting_futures=False,
        future_checking_frequency=0.1,
    )

    result = processed.get(timeout=5)
    assert result.task_id == FAIL_TASK.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_FAILURE

    # The orphaned future is dropped (the activation will be retried at the
    # broker level if applicable) but the global registry is cleared so it
    # cannot bleed into the next task this child processes.
    assert len(_arroyo_pending_futures) == 0


def test_child_process_uses_configured_future_checking_frequency(
    clear_pending_futures: None, restore_signal_handlers: None
) -> None:
    """The idle future-checking loop polls on the configured interval."""
    # A task that runs long enough for the idle future-checking loop to poll a
    # few times before max_task_count triggers shutdown.
    slow_task = InflightTaskActivation(
        host="localhost:50051",
        receive_timestamp=0,
        activation=TaskActivation(
            id="freq-task",
            taskname="examples.timed",
            namespace="examples",
            parameters_bytes=msgpack.packb({"args": [0.5], "kwargs": {}}, use_bin_type=True),
            processing_deadline_duration=5,
        ),
    )
    todo: queue.Queue[InflightTaskActivation] = queue.Queue()
    processed: queue.Queue[ProcessingResult] = queue.Queue()
    shutdown = Event()
    todo.put(slow_task)

    configured_frequency = 0.05
    idle_sleeps: list[float] = []
    real_sleep = time.sleep

    def recording_sleep(seconds: float) -> None:
        idle_sleeps.append(seconds)
        real_sleep(seconds)

    # time.sleep is only used by the idle branch of check_task_future_completion
    # inside workerchild, so every recorded call comes from that loop. The task's
    # own sleep uses a separate `from time import sleep` import in examples.tasks.
    with mock.patch("taskbroker_client.worker.workerchild.time.sleep", side_effect=recording_sleep):
        child_process(
            "examples.app:app",
            todo,
            processed,
            shutdown,
            max_task_count=1,
            processing_pool_name="test",
            process_type="fork",
            skip_awaiting_futures=False,
            future_checking_frequency=configured_frequency,
        )

    result = processed.get(timeout=5)
    assert result.task_id == slow_task.activation.id
    assert result.status == TASK_ACTIVATION_STATUS_COMPLETE

    # The idle future-checking loop ran and polled using the configured
    # frequency for every iteration.
    assert idle_sleeps, "future-checking thread never slept while idle"
    assert all(seconds == configured_frequency for seconds in idle_sleeps)


def _stage_names(metrics: mock.Mock) -> list[str]:
    return [
        c.kwargs["tags"]["stage"]
        for c in _distribution_calls(metrics, "taskworker.worker.shutdown.stage_duration")
    ]


class _SlowExitProcess(_FakeProcess):
    """A child that keeps running its task for a few polls after SIGTERM."""

    def __init__(self, *args: Any, polls_left: int, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.polls_left = polls_left
        self.on_exit: Callable[[], None] = lambda: None

    def terminate(self) -> None:
        self.terminated = True

    def is_alive(self) -> bool:
        if self.alive and self.polls_left == 0:
            self.on_exit()
            self.alive = False
        self.polls_left -= 1
        return self.alive


def test_shutdown_counts_child_tasks_it_discards() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    # Tasks the broker already handed us that no child ever picked up.
    pool._child_tasks.put(SIMPLE_TASK)
    pool._child_tasks.put(RETRY_TASK)

    pool.shutdown()

    calls = _incr_calls(pool._metrics, "taskworker.worker.shutdown.child_tasks_discarded")
    assert len(calls) == 1
    assert calls[0].kwargs["value"] == 2
    assert calls[0].kwargs["tags"] == {"processing_pool": "test"}
    # The queue is emptied as a side effect of counting it.
    assert pool._child_tasks.empty()


def test_shutdown_reports_zero_when_no_child_tasks_are_lost() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    pool.shutdown()

    # An explicit zero, so dashboards can tell "nothing lost" from "no data".
    calls = _incr_calls(pool._metrics, "taskworker.worker.shutdown.child_tasks_discarded")
    assert len(calls) == 1
    assert calls[0].kwargs["value"] == 0


def test_shutdown_waits_for_running_children_and_sends_their_results() -> None:
    capture = _SendResultCapture()
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._send_result_fn = capture
    pool._metrics = mock.Mock()

    slow = _SlowExitProcess(name="slow", target=lambda: None, args=(), polls_left=2)
    slow.start()
    late = ProcessingResult(
        task_id="late",
        status=TASK_ACTIVATION_STATUS_COMPLETE,
        host="localhost:50051",
        receive_timestamp=0,
    )
    slow.on_exit = lambda: pool._processed_tasks.put(late)

    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child(
            "running", process=slow, release=threading.Event()
        )

    with mock.patch("taskbroker_client.worker.worker.SHUTDOWN_POLL_INTERVAL_SEC", 0):
        pool.shutdown()

    assert slow.terminated is True
    assert slow.killed is False
    assert slow.join_calls == [None]
    assert [r.task_id for results, _ in capture.send_calls for r in results] == ["late"]
    assert all(is_draining for _, is_draining in capture.send_calls)


def test_shutdown_counts_results_it_drains() -> None:
    capture = _SendResultCapture()
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._send_result_fn = capture
    pool._metrics = mock.Mock()

    for task_id in ("one", "two", "three"):
        pool._processed_tasks.put(
            ProcessingResult(
                task_id=task_id,
                status=TASK_ACTIVATION_STATUS_COMPLETE,
                host="localhost:50051",
                receive_timestamp=0,
            )
        )

    pool.shutdown()

    calls = _incr_calls(pool._metrics, "taskworker.worker.shutdown.results_drained")
    assert len(calls) == 1
    assert calls[0].kwargs["value"] == 3
    # Every drained result is sent with is_draining=True so no new work is fetched.
    assert len(capture.send_calls) == 3
    assert all(is_draining for _, is_draining in capture.send_calls)


def test_send_results_counts_results_dropped_while_draining() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    def explode(results: list[ProcessingResult], is_draining: bool) -> None:
        raise RequeueException("broker is down")

    pool._send_result_fn = explode

    result = ProcessingResult(
        task_id="lost",
        status=TASK_ACTIVATION_STATUS_COMPLETE,
        host="localhost:50051",
        receive_timestamp=0,
    )
    pool.send_results([result], is_draining=True)

    calls = _incr_calls(pool._metrics, "taskworker.worker.shutdown.results_dropped")
    assert len(calls) == 1
    assert calls[0].kwargs["value"] == 1
    # Draining must not requeue, or shutdown would spin on the same failing batch.
    assert pool._processed_tasks.empty()


def test_send_results_requeues_rather_than_counting_a_drop_when_not_draining() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    def explode(results: list[ProcessingResult], is_draining: bool) -> None:
        raise RequeueException("broker is down")

    pool._send_result_fn = explode

    result = ProcessingResult(
        task_id="retried",
        status=TASK_ACTIVATION_STATUS_COMPLETE,
        host="localhost:50051",
        receive_timestamp=0,
    )
    pool.send_results([result], is_draining=False)

    assert _incr_calls(pool._metrics, "taskworker.worker.shutdown.results_dropped") == []
    assert pool._processed_tasks.get_nowait().task_id == "retried"


def test_shutdown_records_a_duration_for_every_stage() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    pool.shutdown()

    # Stages are emitted in order as each completes, so a pod that is killed part
    # way through still reports how far it got.
    assert _stage_names(pool._metrics) == [
        "spawn_children",
        "drain_child_tasks",
        "result_thread",
        "children",
        "drain_results",
    ]
    assert len(_distribution_calls(pool._metrics, "taskworker.worker.shutdown.duration")) == 1


def test_shutdown_reports_whether_the_result_thread_joined() -> None:
    fake_context = _FakeContext()
    pool = _make_fake_context_pool(fake_context)
    pool._metrics = mock.Mock()

    stuck = threading.Event()
    pool._result_thread = threading.Thread(target=stuck.wait, daemon=True)
    pool._result_thread.start()

    try:
        with mock.patch.object(pool._result_thread, "join"):
            pool.shutdown()

        calls = _incr_calls(pool._metrics, "taskworker.worker.shutdown.result_thread")
        assert len(calls) == 1
        assert calls[0].kwargs["tags"]["outcome"] == "timeout"
    finally:
        stuck.set()


def _prom_with_registry() -> tuple[Any, prometheus_client.CollectorRegistry]:
    """WorkerPrometheusMetrics' series on a private registry, without its HTTP server."""
    registry = prometheus_client.CollectorRegistry()
    prom = mock.Mock()
    prom.occupancy = prometheus_client.Gauge(
        "taskworker_worker_occupancy", "", ["processing_pool"], registry=registry
    )
    prom.child_busy_seconds = prometheus_client.Counter(
        "taskworker_worker_child_busy_seconds", "", ["processing_pool"], registry=registry
    )
    prom.child_wait_seconds = prometheus_client.Counter(
        "taskworker_worker_child_wait_seconds", "", ["processing_pool"], registry=registry
    )
    return prom, registry


def _prom_occupancy(registry: prometheus_client.CollectorRegistry) -> float | None:
    return registry.get_sample_value("taskworker_worker_occupancy", {"processing_pool": "test"})


def test_occupancy_withheld_until_first_task() -> None:
    # A warm pod brokers are not yet routing to: running children, no task yet.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=2, received_task=False)
    pool._metrics = mock.Mock()
    pool._prom, registry = _prom_with_registry()
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", wait_since=10.0)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()

    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy") == []
    # Absent, not zero, so the scaler averages only pods doing real work.
    assert _prom_occupancy(registry) is None
    # The counters still report the idle time.
    assert _distribution_calls(pool._metrics, "taskworker.worker.child_wait_seconds")


def test_push_task_opens_the_occupancy_gate() -> None:
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=2, received_task=False)
    assert pool.push_task(SIMPLE_TASK, timeout=1)
    assert pool._should_publish_occupancy()


def test_stop_occupancy_reporting_removes_the_series() -> None:
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=2)
    pool._metrics = mock.Mock()
    pool._prom, registry = _prom_with_registry()
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()
    assert _prom_occupancy(registry) == pytest.approx(1.0)

    pool.stop_occupancy_reporting()
    # Only the metrics thread writes the gauge; it removes the series on its next flush.
    assert _prom_occupancy(registry) == pytest.approx(1.0)

    # Children already gone, as during shutdown, so the occupancy block is skipped.
    with pool._children_lock:
        pool._children.clear()
    pool._emit_periodic_metrics()
    # Gone rather than frozen at its last value, so the scraper marks it stale.
    assert _prom_occupancy(registry) is None

    pool._metrics.reset_mock()
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=11.0)
    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=12.0):
        pool._emit_periodic_metrics()
    # Later flushes must not re-create the series.
    assert _prom_occupancy(registry) is None
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy") == []


def test_occupancy_removal_error_does_not_abort_the_flush() -> None:
    # prometheus_client < 0.22 raises KeyError when removing a missing series.
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=2)
    pool._metrics = mock.Mock()
    pool._prom = mock.Mock()
    pool._prom.occupancy.remove.side_effect = KeyError(("test",))
    pool.stop_occupancy_reporting()

    pool._emit_periodic_metrics()

    pool._prom.occupancy.remove.assert_called_once_with("test")
    # The rest of the flush still ran.
    assert _gauge_calls(pool._metrics, "taskworker.worker.concurrency")
    assert _distribution_calls(pool._metrics, "taskworker.worker.child_busy_seconds")


def test_pool_shutdown_stops_occupancy() -> None:
    # The single SIGTERM hook: push and pull workers both end in pool.shutdown().
    pool = _make_result_thread_pool(_SendResultCapture(), concurrency=2)
    pool.shutdown()
    assert pool._occupancy_stopped


def test_drain_file_stops_occupancy(tmp_path: Path) -> None:
    drain_file = tmp_path / "draining"
    pool = _make_result_thread_pool(
        _SendResultCapture(), concurrency=2, drain_file_path=str(drain_file)
    )
    pool._metrics = mock.Mock()
    pool._prom, registry = _prom_with_registry()
    with pool._children_lock:
        pool._children[uuid4()] = _make_tracked_child("running", busy_since=10.0)

    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=11.0):
        pool._emit_periodic_metrics()
    assert _prom_occupancy(registry) == pytest.approx(1.0)

    # preStop creates the file; SIGTERM is still preStop-sleep seconds away.
    drain_file.touch()
    pool._metrics.reset_mock()
    with mock.patch("taskbroker_client.worker.worker.time.monotonic", return_value=12.0):
        pool._emit_periodic_metrics()

    assert _prom_occupancy(registry) is None
    assert _gauge_calls(pool._metrics, "taskworker.worker.occupancy") == []


def test_stale_drain_file_cleared_on_startup(tmp_path: Path) -> None:
    # preStop ran before a liveness restart and the file survived on /tmp.
    drain_file = tmp_path / "draining"
    drain_file.touch()

    pool = _make_result_thread_pool(
        _SendResultCapture(), concurrency=2, drain_file_path=str(drain_file)
    )

    assert not drain_file.exists()
    assert pool._should_publish_occupancy()
