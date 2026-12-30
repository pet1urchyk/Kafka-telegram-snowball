from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition, OFFSET_BEGINNING, KafkaError
import asyncio
import json
import logging
import os
import socket
import sys
import uuid
import ray
from common import (
    BOOTSTRAP,
    FOUND,
    DLQ,
    RAW,
    WORKER_BATCH,
    EDGES,
    MAX_DEPTH,
    REGISTRY,
    MIN_MENTIONS,
    commit_positions,
    commit_with_retry,
    dlq_payload,
    rewind,
    ensure_topic,
    RAY_ADDRESS,
    RAY_ENABLED,
    RAY_TASK_TIMEOUT,
)
from ray_core import process_batch, _process_batch

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

default_id = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"
worker_id = sys.argv[1] if len(sys.argv) > 1 else os.getenv("WORKER_ID", default_id)

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "tg.processor.workers",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "isolation.level": "read_committed",
})

p = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "transactional.id": f"tg.processor-{worker_id}",
    "enable.idempotence": True,
})

def delivery_callback(err, msg):
    if err is not None:
        logger.error(f"Помилка доставки повідомлення: {err}")

def restore_seen():
    restore_c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tg-router-restore",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    md = restore_c.list_topics(REGISTRY, timeout=10)
    partitions = list(md.topics[REGISTRY].partitions)
    restore_c.assign([TopicPartition(REGISTRY, p, OFFSET_BEGINNING) for p in partitions])
    seen = {}
    done = set()
    while len(done) < len(partitions):
        msg = restore_c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                done.add(msg.partition())
                continue
            raise KafkaException(msg.error())
        raw_key = msg.key().decode()
        key = int(raw_key)
        value = msg.value()
        if value is None:
            seen.pop(key, None)
        else:
            seen[key] = json.loads(value)["depth"]
    restore_c.close()
    return seen

async def main_async():
    ensure_topic(FOUND, num_partitions=1)
    p.init_transactions()
    seen = restore_seen()
    if RAY_ENABLED:
        ray.init(
            address=RAY_ADDRESS,
            ignore_reinit_error=True,
            runtime_env={"working_dir": "/app/src"},
        )
        logger.info("Connected to Ray at %s", RAY_ADDRESS)
    else:
        logger.warning("Ray disabled; using the local batch processor")
    c.subscribe([RAW])
    try:
        while True:
            msgs = c.consume(num_messages=WORKER_BATCH, timeout=1.0)
            if not msgs:
                await asyncio.sleep(0.1)
                continue

            positions = commit_positions(msgs)
            if not positions:
                continue

            out_dlq = []
            raw_items = []

            for msg in msgs:
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    continue
                try:
                    raw_items.append(json.loads(msg.value().decode("utf-8")))
                except Exception as perm_e:
                    logger.error(f"Perm error, sending to dlq: {perm_e}")
                    out_dlq.append((msg.key(), json.dumps(dlq_payload(msg, perm_e))))

            try:
                seen_items = list(seen.items())
                if RAY_ENABLED:
                    result_ref = process_batch.remote(
                        raw_items,
                        seen_items,
                        MAX_DEPTH,
                        MIN_MENTIONS,
                    )
                    ready, pending = ray.wait(
                        [result_ref],
                        num_returns=1,
                        timeout=RAY_TASK_TIMEOUT,
                        fetch_local=True,
                    )
                    if not ready:
                        raise TimeoutError(
                            f"Ray batch task did not finish within {RAY_TASK_TIMEOUT}s"
                        )
                    ray_result = ray.get(ready[0])
                else:
                    ray_result = _process_batch(
                        raw_items,
                        seen_items,
                        MAX_DEPTH,
                        MIN_MENTIONS,
                    )
                out_found, out_registry, out_edges, batch_new = ray_result
            except Exception as ray_error:
                logger.warning(
                    "Ray batch processing failed: %s. Doing rewind.",
                    ray_error,
                )
                await asyncio.sleep(2)
                rewind(c, msgs)
                continue

            try:
                p.begin_transaction()

                for k, val in out_dlq:
                    p.produce(DLQ, key=k, value=val)

                for candidate in out_found:
                    p.produce(
                        FOUND,
                        key=str(candidate["channel_id"]),
                        value=json.dumps(candidate, ensure_ascii=False),
                    )

                for channel_id, state in out_registry:
                    p.produce(
                        REGISTRY,
                        key=str(channel_id),
                        value=json.dumps(state, ensure_ascii=False),
                    )

                for edge in out_edges:
                    p.produce(
                        EDGES,
                        key=str(edge["from_id"]),
                        value=json.dumps(edge, ensure_ascii=False),
                    )

                p.poll(0)
                p.send_offsets_to_transaction(
                    positions, c.consumer_group_metadata(), 10.0
                )
                commit_with_retry(p)
                for channel_id, state in out_registry:
                    seen[int(channel_id)] = int(state["depth"])
                seen.update({int(channel_id): int(depth) for channel_id, depth in batch_new.items()})
                logger.info(f"Batch succesfully commited.")
            except Exception as e:
                logger.error(f"Transactionsal error: {e}")
                try:
                    p.abort_transaction()
                except Exception:
                    pass
                rewind(c, msgs)

    finally:
        c.close()
        if RAY_ENABLED:
            ray.shutdown()

def main():
    asyncio.run(main_async())


if __name__ == "__main__":
    main()