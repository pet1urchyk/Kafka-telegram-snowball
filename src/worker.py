from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition, OFFSET_BEGINNING, KafkaError
import asyncio
import json
import logging
import os
import socket
import sys
import uuid
from common import (
    BOOTSTRAP,
    DLQ,
    RAW,
    SEEDS, 
    WORKER_BATCH,
    EDGES,
    MAX_DEPTH,
    REGISTRY,
    MIN_MENTIONS,
    commit_positions,
    commit_with_retry,
    dlq_payload,
    rewind,
)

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

def make_edge(run_id, from_id, to_id, kind, evidence):
    return {"run_id": run_id, "from_id": from_id, "to_id": to_id,
            "type": kind, "evidence": evidence}

def rec_info(rec):
    rid = rec.get("entity_id", rec.get("id"))
    if rid is None:
        return None, None, None
    access_hash = rec.get("access_hash")
    return int(rid), rec.get("username"), int(access_hash) if access_hash is not None else None

def parse(raw, seen, batch_new):
    parent_id = int(raw["channel"]["id"])
    parent_depth = int(raw["depth"])
    parent_name = raw["channel"]["username"]
    child_depth = parent_depth + 1
    run_id = raw["run_id"]

    edges, candidates = [], []       
    forward_counts = {}
    link_counts = {}
    for rec in raw.get("recommendations", []):
        rid, runame, access_hash = rec_info(rec)
        if rid is None:
            continue
        candidates.append((rid, runame, "recommendation", access_hash))
        edges.append(make_edge(run_id, parent_id, rid, "recommendation", "telegram_recommendation"))

    for m in raw.get("messages", []):
            fwd = m.get("forward_from")
            if fwd and fwd.get("id") is not None:
                fid = int(fwd["id"])
                username = fwd.get("username")
                access_hash = fwd.get("access_hash")

                if fid not in forward_counts:
                    forward_counts[fid] = {
                        "username": username,
                        "access_hash": access_hash,
                        "count": 0,
                    }
                forward_counts[fid]["count"] += 1
                edges.append(
                    make_edge(
                        run_id,
                        fid,
                        parent_id,
                        "forward",
                        f"msg_{m['message_id']}",
                    )
                )
            outbound_links = m.get("outbound_links")
            if outbound_links is None:
                outbound_links = [
                    {"id": link_id, "username": username}
                    for link_id, username in zip(m.get("text", []), m.get("name", []))
                ]
            for link in outbound_links:
                link_id = link["id"]
                username = link.get("username")
                edges.append(
                    make_edge(
                        run_id,
                        parent_id,
                        link_id,
                        "outbound_link",
                        f"text_link_msg_{m['message_id']}",
                    )
                )
                if link_id not in link_counts:
                    link_counts[link_id] = {
                        "id": link_id,
                        "count": 0,
                        "name": username,
                    }
                link_counts[link_id]["count"] += 1
    for fid, info in forward_counts.items():
        if info["count"] >= MIN_MENTIONS:
            candidates.append(
                (fid, info["username"], "forward", info["access_hash"])
            )
    for uname, info in link_counts.items():
        if info["count"] >= MIN_MENTIONS:
            candidates.append(
                (info["id"], info["name"], "outbound_link", None)
            )
    seeds, registry = [], []
    local_new = {}
    if parent_id not in seen and parent_id not in batch_new:
        local_new[parent_id] = parent_depth       

    for child_id, username, via, access_hash in candidates:
        if child_id in seen or child_id in batch_new or child_id in local_new:
            continue                               
        if child_depth > MAX_DEPTH:
            continue                           
        local_new[child_id] = child_depth
        seeds.append({"run_id": run_id, "channel_id": child_id, "username": username,
                  "access_hash": access_hash, "depth": child_depth,
                  "discovered_from": parent_id, "found_via": via})
        registry.append((child_id, {"status": "queued", "depth": child_depth, "run_id": run_id, "username": username}))

    registry.append((parent_id, {"status": "crawled", "depth": parent_depth, "run_id": run_id, "username": parent_name}))
    return seeds, registry, edges, local_new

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
    c.subscribe([RAW])
    p.init_transactions()
    seen = restore_seen() 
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
            out_seed = []
            out_registry = []
            out_edges = []
            temp_error_occurred = False
            batch_new = set() 

            for msg in msgs:
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    continue
                try:
                    raw = json.loads(msg.value().decode("utf-8"))

                    seeds, registry, edges, local_new = parse(
                        raw,
                        seen,
                        batch_new,
                    )
                    out_seed.extend(seeds)
                    out_registry.extend(registry)
                    out_edges.extend(edges)
                    batch_new.update(local_new)

                except (ConnectionError, TimeoutError) as temp_e:
                    logger.warning(f"Temp error: {temp_e}. Doing rewind.")
                    temp_error_occurred = True
                    await asyncio.sleep(2)
                    break
                except Exception as perm_e:
                    logger.error(f"Perm error, sending to dlq: {perm_e}")
                    out_dlq.append((msg.key(), json.dumps(dlq_payload(msg, perm_e))))

            if temp_error_occurred:
                rewind(c, msgs)
                continue

            try:
                p.begin_transaction()

                for k, val in out_dlq:
                    p.produce(DLQ, key=k, value=val)

                for seed in out_seed:
                    p.produce(
                        SEEDS,
                        key=str(seed["channel_id"]),
                        value=json.dumps(seed, ensure_ascii=False),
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


def main():
    asyncio.run(main_async())


if __name__ == "__main__":
    main()