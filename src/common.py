from confluent_kafka import TopicPartition,KafkaException
import os
import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092,localhost:29092,localhost:39092")

FOUND = "tg.found"
SEEDS = "tg.seeds"
REGISTRY = "tg.registry"
EDGES = "tg.edges"
DLQ = "tg.dlq"
RAW = "tg.raw"

MAX_DEPTH = 1
BATCH_SIZE = 100
WORKER_BATCH = 5
MIN_MENTIONS = 1
TRIES = 3
TIMEOUT = 1.0

def commit_positions(msgs):
    pos = {}
    for m in msgs:
        if m.error():
            continue
        key = (m.topic(), m.partition())
        pos[key] = max(pos.get(key, -1), m.offset() + 1)
    return [TopicPartition(t, p, o) for (t, p), o in pos.items()]


def rewind(consumer, msgs):
    first = {}
    for m in msgs:
        if m.error():
            continue
        key = (m.topic(), m.partition())
        first[key] = min(first.get(key, m.offset()), m.offset())
    for (t, p), o in first.items():
        consumer.seek(TopicPartition(t, p, o))


def commit_with_retry(producer, tries=TRIES):
    for _ in range(tries):
        try:
            producer.commit_transaction()
            return
        except KafkaException as e:
            if e.args[0].retriable():
                continue
            raise
    raise RuntimeError("commit: вичерпано спроби")


def dlq_payload(msg, error):
    return {
        "error": str(error),
        "source": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
        "raw": msg.value().decode("utf-8", errors="replace") if msg.value() else None,
    }

async def normalize_channel_id(client, channel_identifier) -> int:
    if isinstance(channel_identifier, int):
        return channel_identifier

    if isinstance(channel_identifier, str):
        clean_id = channel_identifier.strip()
        if clean_id.lstrip("-").isdigit():
            return int(clean_id)
        if "t.me/" in clean_id:
            clean_id = clean_id.split("t.me/")[-1].split("/")[0]
        usernames_to_try = [clean_id]
        if not clean_id.startswith("@"):
            usernames_to_try.insert(0, f"@{clean_id}")

        last_err = None
        for uname in usernames_to_try:
            try:
                entity = await client.get_entity(uname)
                return int(entity.id)
            except Exception as e:
                last_err = e

        raise ValueError(
            f"Failed to fetch an integer ID for '{channel_identifier}': {last_err}"
        ) from last_err

    raise ValueError(f"Invalid channel identifier type: {type(channel_identifier)}")