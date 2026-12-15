import json

from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition

from config import BOOTSTRAP


def make_producer():
    return Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 20})


def make_consumer(group, offset="latest", auto_commit=True):
    return Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": offset,
        "enable.auto.commit": auto_commit,
    })


def _partitions(consumer, topic):
    md = consumer.list_topics(topic, timeout=10)
    t = md.topics.get(topic)
    if t is None or t.error is not None:
        raise RuntimeError(f"Topic '{topic}' not found. Is Kafka up (docker compose up -d)?")
    return list(t.partitions.keys())


def assign_from_end(consumer, topic):
    """Read only messages published from now on (no old runs, no race with group joins)."""
    tps = []
    for p in _partitions(consumer, topic):
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    consumer.assign(tps)


def assign_from_start(consumer, topic):
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in _partitions(consumer, topic)])


def to_json(obj):
    # default=... converts numpy ints/floats; NaN/inf are written as NaN/Infinity (Spark accepts them)
    return json.dumps(obj, default=lambda o: o.item())


def read_json(msg):
    if msg is None:
        return None
    if msg.error():
        print("Kafka error:", msg.error())
        return None
    return json.loads(msg.value())
