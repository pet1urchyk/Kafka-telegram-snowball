import json
import logging
import os
import socket
import uuid

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
    OFFSET_BEGINNING,
)

from common import (
    BOOTSTRAP,
    DEDUP_STATE,
    DLQ,
    FOUND,
    MAX_DEPTH,
    REGISTRY,
    SEEDS,
    commit_positions,
    commit_with_retry,
    dlq_payload,
    ensure_topic,
    rewind,
)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

DEDUP_BATCH = 100
worker_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


def read_existing_keys(topic):
    """Read the latest retained value for every key in a topic."""
    restore_consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"tg-dedup-restore-{uuid.uuid4().hex[:8]}",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    try:
        metadata = restore_consumer.list_topics(topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            return set()

        partitions = list(topic_metadata.partitions)
        if not partitions:
            return set()
        restore_consumer.assign([
            TopicPartition(topic, partition, OFFSET_BEGINNING)
            for partition in partitions
        ])

        keys = set()
        done = set()
        while len(done) < len(partitions):
            message = restore_consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    done.add(message.partition())
                    continue
                raise KafkaException(message.error())

            raw_key = message.key()
            if raw_key is None:
                continue
            key = int(raw_key.decode("utf-8"))
            if message.value() is None:
                keys.discard(key)
            else:
                keys.add(key)
        return keys
    finally:
        restore_consumer.close()


def restore_seen():
    # Registry and existing seeds bootstrap dedup when deploying over old data.
    # The compacted state topic then preserves discoveries made after migration.
    seen = set()
    for topic in (REGISTRY, SEEDS, DEDUP_STATE):
        seen.update(read_existing_keys(topic))
    logger.info("Restored %d known channel IDs for deduplication", len(seen))
    return seen


def main():
    ensure_topic(FOUND, num_partitions=1)
    ensure_topic(
        DEDUP_STATE,
        num_partitions=1,
        config={"cleanup.policy": "compact"},
    )
    seen = restore_seen()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tg.discovery.dedup",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "transactional.id": f"tg.dedup-{worker_id}",
        "enable.idempotence": True,
    })
    producer.init_transactions()
    consumer.subscribe([FOUND])

    try:
        while True:
            messages = consumer.consume(num_messages=DEDUP_BATCH, timeout=1.0)
            if not messages:
                continue

            positions = commit_positions(messages)
            if not positions:
                continue

            out_seeds = []
            out_registry = []
            out_state = []
            out_dlq = []
            batch_seen = set()

            for message in messages:
                if message.error():
                    if message.error().fatal():
                        raise KafkaException(message.error())
                    continue

                try:
                    event = json.loads(message.value().decode("utf-8"))
                    channel_id = int(event["channel_id"])
                    depth = int(event["depth"])
                    if depth < 0 or depth > MAX_DEPTH:
                        raise ValueError(
                            f"depth {depth} is outside the allowed range 0..{MAX_DEPTH}"
                        )
                    if "run_id" not in event:
                        raise ValueError("found event is missing run_id")

                    if channel_id in seen or channel_id in batch_seen:
                        continue

                    batch_seen.add(channel_id)
                    seed = dict(event)
                    seed["channel_id"] = channel_id
                    seed["depth"] = depth
                    out_seeds.append((channel_id, seed))
                    out_registry.append((channel_id, {
                        "status": "queued",
                        "depth": depth,
                        "run_id": event["run_id"],
                        "username": event.get("username"),
                    }))
                    out_state.append((channel_id, {"seen": True}))
                except Exception as error:
                    logger.error("Invalid found event: %s", error)
                    out_dlq.append((message.key(), json.dumps(dlq_payload(message, error))))

            try:
                producer.begin_transaction()

                for channel_id, seed in out_seeds:
                    producer.produce(
                        SEEDS,
                        key=str(channel_id),
                        value=json.dumps(seed, ensure_ascii=False),
                    )
                for channel_id, state in out_registry:
                    producer.produce(
                        REGISTRY,
                        key=str(channel_id),
                        value=json.dumps(state, ensure_ascii=False),
                    )
                for channel_id, state in out_state:
                    producer.produce(
                        DEDUP_STATE,
                        key=str(channel_id),
                        value=json.dumps(state),
                    )
                for key, value in out_dlq:
                    producer.produce(DLQ, key=key, value=value)

                producer.poll(0)
                producer.send_offsets_to_transaction(
                    positions, consumer.consumer_group_metadata(), 10.0
                )
                commit_with_retry(producer)
                seen.update(batch_seen)
                logger.info(
                    "Committed dedup batch: seeds=%d, duplicates=%d, dlq=%d",
                    len(out_seeds),
                    sum(
                        1 for message in messages
                        if not message.error()
                    ) - len(out_seeds) - len(out_dlq),
                    len(out_dlq),
                )
            except Exception as error:
                logger.error("Dedup transaction failed: %s", error)
                try:
                    producer.abort_transaction()
                except Exception:
                    pass
                rewind(consumer, messages)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()