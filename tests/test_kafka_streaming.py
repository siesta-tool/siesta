"""
Integration tests for Kafka streaming, in which events published to a topic are
written to the index tables by a streaming query.

Requires MinIO at localhost:9000 and Kafka at localhost:9092. The environment
variable KAFKA_BOOTSTRAP_SERVERS selects a different broker. The tests are skipped
when Kafka is not reachable.
"""
import json
import os
import socket
import time
import uuid

import pytest

from siesta.core.storageFactory import get_storage_manager
from siesta.model.StorageModel import MetaData
from siesta.modules.indexing.main import IndexConfig, Indexing
from siesta.modules.querying.processors.detection_query import process_detection_query
from siesta.modules.querying.processors.stats_query import process_stats_query

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
NAMESPACE = "siesta-test"


def _kafka_reachable():
    """Return whether a TCP connection to the first configured Kafka broker succeeds."""
    host, port = KAFKA_SERVERS.split(",")[0].rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=2):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(not _kafka_reachable(), reason=f"Kafka is not running at {KAFKA_SERVERS}")


def _produce(topic, trace_id):
    """Publish a trace of the activities A, B and C to the given topic."""
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": KAFKA_SERVERS})
    for activity, minute in (("A", 0), ("B", 5), ("C", 10)):
        event = {"caseID": trace_id, "activity": activity, "Timestamp": f"2025-01-01T09:{minute:02d}:00"}
        producer.produce(topic, json.dumps(event), key=trace_id)
    assert producer.flush(20) == 0, "events were not delivered to Kafka"


def _wait_for_traces(log_name, expected, timeout=120):
    """Poll the detection query for A C until the expected traces are found.

    Args:
        log_name: The log to query.
        expected: The set of trace identifiers to wait for.
        timeout: The maximum waiting time in seconds.

    Returns:
        The last detection response, whether or not it matched before the timeout.
    """
    deadline = time.time() + timeout
    while True:
        metadata = get_storage_manager().read_metadata_table(
            MetaData(storage_namespace=NAMESPACE, log_name=log_name)
        )
        response = process_detection_query({"query": {"pattern": "A C"}}, metadata)
        if {d["trace_id"] for d in response["detected"]} == expected or time.time() > deadline:
            return response
        time.sleep(5)


def _wait_for_completions(log_name, expected, timeout=60):
    """Poll the A->C statistics until they report the expected number of completions.

    The statistics are written after the pairs that the detection query reads, so a
    successful detection does not guarantee that they are already up to date.

    Returns:
        The last observed number of completions, or None if none was reported.
    """
    metadata = MetaData(storage_namespace=NAMESPACE, log_name=log_name)
    deadline = time.time() + timeout
    while True:
        response = process_stats_query({"query": {"pattern": "A C"}}, metadata)
        completions = next((p["total_completions"] for p in response["pairs"]
                            if (p["source"], p["target"]) == ("A", "C")), None)
        if completions == expected or time.time() > deadline:
            return completions
        time.sleep(3)


@pytest.fixture
def start_stream(siesta_app):
    """Return a function that starts streaming a new log from a topic, as POST /indexing/run does.

    All active streaming queries are stopped on teardown.
    """
    from siesta.core.sparkManager import get_spark_session

    siesta_app.config["kafka_bootstrap_servers"] = KAFKA_SERVERS

    def start(log_name, topic):
        return Indexing().api_run(IndexConfig(
            log_name=log_name, storage_namespace=NAMESPACE, clear_existing=True,
            enable_streaming=True, kafka_topic=topic,
        ))

    yield start
    for query in get_spark_session().streams.active:
        query.stop()


def test_events_before_and_after_start_are_indexed(start_stream):
    """Events published both before and after the streaming query starts are indexed."""
    run = uuid.uuid4().hex[:8]
    log_name, topic = f"test_stream_{run}", f"test-stream-{run}"

    _produce(topic, "before")
    assert start_stream(log_name, topic)["code"] == 200
    assert _wait_for_traces(log_name, {"before"})["total"] == 1
    assert _wait_for_completions(log_name, 1) == 1

    _produce(topic, "after")
    response = _wait_for_traces(log_name, {"before", "after"})
    assert response["total"] == 2
    assert response["support"] == pytest.approx(1.0)
    assert _wait_for_completions(log_name, 2) == 2


def test_missing_topic_and_parallel_logs(start_stream):
    """A missing topic is created, two logs are streamed concurrently, and starting an
    already running log is rejected."""
    run = uuid.uuid4().hex[:8]
    logs = {f"test_stream_{n}_{run}": f"test-stream-{n}-{run}" for n in (1, 2)}

    for log_name, topic in logs.items():
        assert start_stream(log_name, topic)["code"] == 200
    assert start_stream(*next(iter(logs.items())))["code"] == 400

    for log_name, topic in logs.items():
        _produce(topic, log_name)
    for log_name in logs:
        assert _wait_for_traces(log_name, {log_name})["total"] == 1


def test_unreachable_broker_is_reported(siesta_app, start_stream):
    """An unreachable broker yields a 503 response that names the broker address."""
    siesta_app.config["kafka_bootstrap_servers"] = "localhost:1"
    response = start_stream("test_stream_unreachable", "any")
    assert response["code"] == 503
    assert "localhost:1" in response["message"]
