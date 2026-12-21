"""
Example taskbroker application with tasks

Used in tests for the worker.
"""

import logging
import random
from time import sleep
from typing import Any

from arroyo.backends.kafka import FutureTrackingProducer, KafkaPayload, KafkaProducer
from arroyo.types import Topic
from redis import StrictRedis

from examples.app import app
from taskbroker_client.retry import LastAction, NoRetriesRemainingError, Retry, RetryTaskError
from taskbroker_client.retry import retry_task as retry_task_helper
from taskbroker_client.worker.workerchild import ProcessingDeadlineExceeded

logger = logging.getLogger(__name__)


# Create a namespace and register tasks
exampletasks = app.create_namespace("examples")


@exampletasks.register(name="examples.simple_task")
def simple_task(*args: list[Any], **kwargs: dict[str, Any]) -> None:
    sleep(0.1)
    logger.debug("simple_task complete")


@exampletasks.register(name="examples.retry_task", retry=Retry(times=2))
def retry_task() -> None:
    raise RetryTaskError


@exampletasks.register(name="examples.fail_task")
def fail_task() -> None:
    raise ValueError("nope")


@exampletasks.register(name="examples.at_most_once", at_most_once=True)
def at_most_once_task() -> None:
    pass


@exampletasks.register(
    name="examples.retry_state", retry=Retry(times=2, times_exceeded=LastAction.Deadletter)
)
def retry_state() -> None:
    try:
        retry_task_helper()
    except NoRetriesRemainingError:
        # TODO read host from env vars
        redis = StrictRedis(host="localhost", port=6379, decode_responses=True)
        redis.set("no-retries-remaining", 1)


@exampletasks.register(
    name="examples.will_retry",
    retry=Retry(times=3, on=(RuntimeError,), times_exceeded=LastAction.Discard),
)
def will_retry(failure: str) -> None:
    if failure == "retry":
        logger.debug("going to retry with explicit retry error")
        raise RetryTaskError
    if failure == "raise":
        logger.debug("raising runtimeerror")
        raise RuntimeError("oh no")
    logger.debug("got %s", failure)


@exampletasks.register(name="examples.retry_not_on", retry=Retry(times=2))
def retry_not_on() -> None:
    raise ValueError("not in on")


@exampletasks.register(name="examples.retry_ignored", retry=Retry(times=2, ignore=(ValueError,)))
def retry_ignored() -> None:
    raise ValueError("ignored")


@exampletasks.register(name="examples.timed")
def timed_task(sleep_seconds: float | str, *args: list[Any], **kwargs: dict[str, Any]) -> None:
    sleep(float(sleep_seconds))
    logger.debug("timed_task complete")


@exampletasks.register(
    name="examples.will_timeout_without_reporting",
    processing_deadline_duration=1,
    report_timeout_errors=False,
)
def will_timeout_without_reporting() -> None:
    timed_task(sleep_seconds=2)


@exampletasks.register(
    name="examples.will_fail_with_silenced_exception",
    retry=Retry(times=2, times_exceeded=LastAction.Discard),
    silenced_exceptions=(RuntimeError,),
)
def will_fail_with_silenced_exception() -> None:
    raise RuntimeError("oh no")


@exampletasks.register(
    name="examples.will_fail_with_silenced_ignored_exception",
    retry=Retry(times=2, on=(RuntimeError,), times_exceeded=LastAction.Discard),
    silenced_exceptions=(RuntimeError,),
)
def will_fail_with_silenced_ignored_exception() -> None:
    raise RuntimeError("oh no")


@exampletasks.register(
    name="examples.will_retry_on_deadline_exceeded",
    processing_deadline_duration=1,
    retry=Retry(times=2, on=(ProcessingDeadlineExceeded,), times_exceeded=LastAction.Discard),
)
def will_retry_on_deadline_exceeded() -> None:
    timed_task(sleep_seconds=2)


@exampletasks.register(name="examples.task_with_headers", pass_headers=True)
def task_with_headers(value: str, headers: dict[str, str]) -> None:
    redis = StrictRedis(host="localhost", port=6379, decode_responses=True)
    redis.set("task-headers-value", value)
    redis.set("task-headers-count", str(len(headers)))
    if "x-custom-header" in headers:
        redis.set("task-headers-custom", headers["x-custom-header"])


@exampletasks.register(name="examples.task_that_produces")
def task_that_produces(
    payload: bytes,
    destination_topic: str = "test-topic",
    bootstrap_servers: str = "localhost:9092",
    production_count: int = 1,
    random_count: bool = False,
) -> None:
    def producer_factory() -> KafkaProducer:
        return KafkaProducer({"bootstrap.servers": bootstrap_servers})

    # arroyo's CloseableProducerProtocol names the first produce() parameter `dest`,
    # and KafkaProducer.produce names it `destination`.
    producer = FutureTrackingProducer(
        "test.producer",
        producer_factory,  # ty: ignore[invalid-argument-type]
    )
    production_count = random.randint(1, 50) if random_count else production_count
    for i in range(production_count):
        logger.debug(f"Producing message {i} onto topic {destination_topic}...")
        producer.produce(
            dest=Topic(destination_topic),
            payload=KafkaPayload(key=None, value=payload, headers=[]),
        )
