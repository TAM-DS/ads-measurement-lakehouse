"""Where beacons come from: a partitioned, offset-addressed log.

`MemoryLog` and `KafkaLog` share one interface, so the stream processor and its
tests run the same code offline and against a real Kafka broker.

Offsets are never committed back to Kafka. The processor stores them in an
Iceberg table, in the same commit sequence as the data, and seeks to them on
start. That is what makes a restart exactly-once in effect: the data and the
position it came from can't disagree.

Messages are keyed by ad_request_id, so every beacon of one ad lands on one
partition, in the order the device sent it.
"""

from __future__ import annotations

import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Protocol

from adlake.contracts import SUBJECT, TOPIC, encode, schema_json
from adlake.registry import Registry


@dataclass(frozen=True)
class Record:
    partition: int
    offset: int
    key: bytes
    value: bytes


class Log(Protocol):
    partitions: int

    def seek(self, positions: dict[int, int]) -> None: ...
    def poll(self, max_records: int) -> list[Record]: ...
    def caught_up(self, partition: int) -> bool: ...


def partition_for(key: bytes, partitions: int) -> int:
    return zlib.crc32(key) % partitions


class MemoryLog:
    """An in-memory stand-in for a Kafka topic. Each partition is an append-only list."""

    def __init__(self, partitions: int = 3) -> None:
        self.partitions = partitions
        self.data: list[list[tuple[bytes, bytes]]] = [[] for _ in range(partitions)]
        self.positions = dict.fromkeys(range(partitions), 0)

    def append(self, key: bytes, value: bytes) -> None:
        self.data[partition_for(key, self.partitions)].append((key, value))

    def seek(self, positions: dict[int, int]) -> None:
        self.positions = {p: positions.get(p, 0) for p in range(self.partitions)}

    def caught_up(self, partition: int) -> bool:
        return self.positions[partition] >= len(self.data[partition])

    def poll(self, max_records: int) -> list[Record]:
        """Round-robin across partitions, like a consumer fetching from several brokers."""
        out: list[Record] = []
        while len(out) < max_records:
            progressed = False
            for p in range(self.partitions):
                pos = self.positions[p]
                if pos < len(self.data[p]) and len(out) < max_records:
                    key, value = self.data[p][pos]
                    out.append(Record(p, pos, key, value))
                    self.positions[p] = pos + 1
                    progressed = True
            if not progressed:
                break
        return out


class KafkaLog:
    """A Kafka topic read with manual partition assignment and no offset commits."""

    def __init__(self, bootstrap: str, topic: str = TOPIC, group: str = "adlake") -> None:
        from confluent_kafka import Consumer, TopicPartition

        self._tp = TopicPartition
        self.topic = topic
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        meta = self.consumer.list_topics(topic, timeout=10)
        self.partitions = len(meta.topics[topic].partitions)
        self.next = dict.fromkeys(range(self.partitions), 0)

    def seek(self, positions: dict[int, int]) -> None:
        self.next = {p: positions.get(p, 0) for p in range(self.partitions)}
        self.consumer.assign(
            [self._tp(self.topic, p, self.next[p]) for p in range(self.partitions)]
        )

    def caught_up(self, partition: int) -> bool:
        _low, high = self.consumer.get_watermark_offsets(
            self._tp(self.topic, partition), timeout=5, cached=False
        )
        return self.next[partition] >= high

    def poll(self, max_records: int) -> list[Record]:
        out: list[Record] = []
        for msg in self.consumer.consume(num_messages=max_records, timeout=2.0):
            if msg.error():
                raise RuntimeError(str(msg.error()))
            out.append(Record(msg.partition(), msg.offset(), msg.key(), msg.value()))
            self.next[msg.partition()] = msg.offset() + 1
        return out

    def close(self) -> None:
        self.consumer.close()


def publish(
    beacons: Iterable[dict],
    registry: Registry,
    sink: MemoryLog | None = None,
    bootstrap: str | None = None,
    topic: str = TOPIC,
) -> int:
    """Register the contract, then publish beacons in the order the server received them.
    Every message is encoded against the registered schema, so a beacon that breaks the
    contract fails here, at the producer, not downstream."""
    subject = SUBJECT if topic == TOPIC else f"{topic}-value"
    registry.set_compatibility(subject, "BACKWARD")
    schema_id = registry.register(subject, schema_json())
    producer = None
    if bootstrap:
        from confluent_kafka import Producer

        producer = Producer(
            {"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 20}
        )
    sent = 0
    for beacon in beacons:
        key = beacon["ad_request_id"].encode()
        value = encode(beacon, schema_id)
        if producer is not None:
            producer.produce(topic, key=key, value=value)
            if sent % 5000 == 0:
                producer.poll(0)
        else:
            assert sink is not None
            sink.append(key, value)
        sent += 1
    if producer is not None:
        remaining = producer.flush(60)
        if remaining:
            raise RuntimeError(f"{remaining} messages were not delivered")
    return sent
