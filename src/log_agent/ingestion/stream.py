"""Simulated stream through Redpanda (Kafka API).

The producer replays a log file line by line in file order (HDFS_v1 is written in time
order). The consumer reads messages in batches and sends them through the same
pipeline as the batch loader.

Delivery is at least once: offsets are committed only after the database commit, so
a crash can make the consumer read a few messages again. That is harmless because rows
are keyed by (source, line_no) and inserted with ON CONFLICT DO NOTHING.
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from log_agent.ingestion.batch import load_parser, read_numbered_lines
from log_agent.ingestion.pipeline import BatchResult, process_batch


def encode(source: str, line_no: int, line: str) -> tuple[bytes, bytes]:
    key = f"{source}:{line_no}".encode()
    value = json.dumps({"source": source, "line_no": line_no, "line": line}).encode()
    return key, value


def decode(value: bytes) -> tuple[str, int, str]:
    msg = json.loads(value)
    return str(msg["source"]), int(msg["line_no"]), str(msg["line"])


def ensure_topic(brokers: str, topic: str) -> None:
    """Create the topic with one partition if it does not exist.

    One partition keeps every line in order. Order matters because Drain3 learns
    templates in sequence and the checkpoint assumes line numbers only go up.
    """
    admin = AdminClient({"bootstrap.servers": brokers})
    if topic in admin.list_topics(timeout=10).topics:
        return
    futures = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    try:
        futures[topic].result(timeout=30)
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def produce_file(
    brokers: str,
    topic: str,
    path: Path,
    source: str,
    start_after: int = 0,
    max_lines: int | None = None,
    rate: float = 0.0,
    log=print,
) -> int:
    """Send lines to the topic. rate is lines per second (0 means as fast as possible)."""
    ensure_topic(brokers, topic)
    producer = Producer(
        {
            "bootstrap.servers": brokers,
            # Idempotent producer: retries never write the same message twice to the log.
            "enable.idempotence": True,
            "linger.ms": 20,
        }
    )
    sent = 0
    started = time.perf_counter()
    for line_no, line in read_numbered_lines(path, start_after):
        if max_lines is not None and line_no > max_lines:
            break
        key, value = encode(source, line_no, line)
        while True:
            try:
                producer.produce(topic, key=key, value=value)
                break
            except BufferError:
                producer.poll(0.5)  # local queue full: wait for deliveries, then retry
        sent += 1
        if rate > 0:
            delay = sent / rate - (time.perf_counter() - started)
            if delay > 0:
                time.sleep(delay)
        if sent % 100_000 == 0:
            producer.poll(0)
            log(f"produced {sent:,} lines")
    remaining = producer.flush(60)
    if remaining:
        raise RuntimeError(f"{remaining} messages were not delivered")
    log(f"produced {sent:,} lines to {topic}")
    return sent


def _group_by_source(messages: Iterable) -> dict[str, list[tuple[int, str]]]:
    groups: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for m in messages:
        source, line_no, line = decode(m.value())
        groups[source].append((line_no, line))
    return groups


def consume(
    conn: psycopg.Connection,
    schema: str,
    brokers: str,
    topic: str,
    group_id: str = "log-agent-ingest",
    batch_size: int = 5_000,
    idle_seconds: float = 0.0,
    log=print,
) -> BatchResult:
    """Consume until no message arrives for idle_seconds (0 means run until Ctrl+C)."""
    ensure_topic(brokers, topic)
    parser = load_parser(conn, schema)
    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    total = BatchResult()
    last_message = time.monotonic()
    try:
        while True:
            msgs = consumer.consume(num_messages=batch_size, timeout=1.0)
            good = []
            for m in msgs:
                if m.error():
                    if m.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise KafkaException(m.error())
                good.append(m)
            if not good:
                if idle_seconds and time.monotonic() - last_message >= idle_seconds:
                    break
                continue
            last_message = time.monotonic()
            for source, lines in _group_by_source(good).items():
                r = process_batch(conn, parser, schema, source, sorted(lines))
                total.lines_seen += r.lines_seen
                total.lines_skipped += r.lines_skipped
                total.rows_inserted += r.rows_inserted
                total.block_links_inserted += r.block_links_inserted
            consumer.commit(asynchronous=False)  # only after the database commit
            log(
                f"consumed {total.lines_seen:,} messages, {total.rows_inserted:,} rows inserted, "
                f"{total.lines_skipped:,} already stored"
            )
    except KeyboardInterrupt:
        log("stopping consumer")
    finally:
        consumer.close()
    return total
