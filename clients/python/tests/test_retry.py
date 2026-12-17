from __future__ import annotations

from sentry_protos.taskbroker.v1.taskbroker_pb2 import (
    ON_ATTEMPTS_EXCEEDED_DEADLETTER,
    ON_ATTEMPTS_EXCEEDED_DISCARD,
)

from taskbroker_client.retry import LastAction, Retry, RetryTaskError
from taskbroker_client.worker.workerchild import ProcessingDeadlineExceeded


class RuntimeChildError(RuntimeError):
    """Dummy exception for instanceof tests"""


def test_initial_state__defaults() -> None:
    retry = Retry(on=(), times=2)
    proto = retry.initial_state()

    assert proto.attempts == 0
    assert proto.max_attempts == 2
    assert proto.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DISCARD


def test_initial_state__discard() -> None:
    retry = Retry(on=(), times=1, times_exceeded=LastAction.Discard)
    proto = retry.initial_state()

    assert proto.attempts == 0
    assert proto.max_attempts == 1
    assert proto.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DISCARD


def test_initial_state__deadletter() -> None:
    retry = Retry(on=(), times=5, times_exceeded=LastAction.Deadletter)
    proto = retry.initial_state()

    assert proto.attempts == 0
    assert proto.max_attempts == 5
    assert proto.on_attempts_exceeded == ON_ATTEMPTS_EXCEEDED_DEADLETTER


def test_initial_state__delay_on_retry() -> None:
    retry = Retry(on=(), times=5, delay=1)
    proto = retry.initial_state()

    assert proto.attempts == 0
    assert proto.delay_on_retry == 1


def test_should_retry_no_matching_error() -> None:
    retry = Retry(on=(), times=5)
    state = retry.initial_state()

    err = Exception("something bad")
    assert not retry.should_retry(state, err)

    state.attempts = 5
    assert not retry.should_retry(state, err)


def test_should_retry_retryerror() -> None:
    retry = Retry(on=(), times=5)
    state = retry.initial_state()

    err = RetryTaskError("something bad")
    assert retry.should_retry(state, err)

    state.attempts = 4
    assert not retry.should_retry(state, err)


def test_should_retry_processing_deadline_exceeded() -> None:
    retry = Retry(times=3, on=(ProcessingDeadlineExceeded,))
    state = retry.initial_state()

    deadline_exceeded = ProcessingDeadlineExceeded("processing deadline exceeded")
    assert retry.should_retry(state, deadline_exceeded)

    state.attempts = 1
    assert retry.should_retry(state, deadline_exceeded)

    state.attempts = 2
    assert not retry.should_retry(state, deadline_exceeded)

    state.attempts = 3
    assert not retry.should_retry(state, deadline_exceeded)


def test_should_retry_error_allow_list() -> None:
    retry = Retry(times=3, on=(RuntimeError, KeyError))
    state = retry.initial_state()

    err = RuntimeError("should retry")
    assert retry.should_retry(state, err)

    key_err = KeyError("should retry")
    assert retry.should_retry(state, key_err)

    err_child = RuntimeChildError("subclasses are retried")
    assert retry.should_retry(state, err_child)

    value_err = ValueError("no retry")
    assert not retry.should_retry(state, value_err)


def test_max_attempts_reached() -> None:
    retry = Retry(on=(), times=5)
    state = retry.initial_state()

    assert not retry.max_attempts_reached(state)

    state.attempts = 4
    assert retry.max_attempts_reached(state)


def test_should_retry_allow_list_ignore_parent() -> None:
    retry = Retry(times=3, on=(Exception,), ignore=(RuntimeError,))
    state = retry.initial_state()

    runtime_err = RuntimeError("no retry for ignored")
    assert not retry.should_retry(state, runtime_err)

    runtime_child = RuntimeChildError("no retry for subclasses of ignored")
    assert not retry.should_retry(state, runtime_child)

    val_err = ValueError("other exceptions are retried")
    assert retry.should_retry(state, val_err)
