from confluent_kafka import Consumer, KafkaException,Producer,TopicPartition,KafkaError,OFFSET_BEGINNING
import json
import logging
import random
import time
import sys
from db_sqlwork import init_db, save_registry_batch, save_edges_batch,get_all_registry,get_all_edges
from common import BOOTSTRAP, REGISTRY, EDGES, TRIES,LIMIT,BATCH_SIZE,TIMEOUT

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)
mode = sys.argv[1] if len(sys.argv) > 1 else "sync"

def save_with_retry(func, *args, **kwargs):
    wait_time = 1.5 + random.uniform(-0.1, 0.1)
    for attempt in range(TRIES):
        try:
            func(*args, **kwargs)
            return
        except Exception as e:
            if attempt == TRIES - 1:
                logger.error(f"failde to commit after {TRIES} tries because of: {e}")
                raise
            time.sleep(max(0.1, wait_time))
            wait_time = (wait_time * 2) + random.uniform(-0.5, 0.5)

def main():
    init_db()
    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "sqlite-sync-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    }
    
    c = Consumer(consumer_conf)
    c.subscribe([REGISTRY, EDGES])
    
    logger.info("starting sync")

    registry_buffer = []
    edges_buffer = []
    messages_buffer = []
    last_flush_time = time.time()   

    try:
        while True:
            timeout = max(0.1, TIMEOUT - (time.time() - last_flush_time))
            msgs = c.consume(num_messages=BATCH_SIZE,timeout=1.0)
            time_now = time.time()
            if msgs:
                for msg in msgs:
                    if msg is None:
                        continue
                    if msg.error():
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                    topic = msg.topic()
                    value_raw = msg.value()
                    if value_raw is None:
                        messages_buffer.append(msg)
                        continue
                    data = json.loads(value_raw.decode("utf-8"))
                    topic = msg.topic()

                    if topic == REGISTRY:
                        channel_id = int(msg.key().decode("utf-8"))
                        registry_buffer.append((
                            channel_id,
                            data["status"],
                            int(data["depth"]),
                            data["run_id"],
                            data.get("username")
                        ))
                    elif topic == EDGES:
                        edges_buffer.append((
                        data["run_id"],
                        int(data["from_id"]),
                        int(data["to_id"]),
                        data["type"],
                        data["evidence"]
                    ))
                    messages_buffer.append(msg)

            should_flush = (
                len(registry_buffer) >= BATCH_SIZE or
                len(edges_buffer) >= BATCH_SIZE or
                (messages_buffer and (time_now - last_flush_time) >= TIMEOUT)
            )

            if should_flush and messages_buffer:
                try:
                    if registry_buffer:
                        save_with_retry(save_registry_batch, registry_buffer)
                    if edges_buffer:
                        save_with_retry(save_edges_batch, edges_buffer)
                    
                    c.commit(messages_buffer[-1], asynchronous=False)
                    
                    logger.info(f"Flushed batch: {len(registry_buffer)} registry states, {len(edges_buffer)} edges.")
                    
                    registry_buffer.clear()
                    edges_buffer.clear()
                    messages_buffer.clear()
                    last_flush_time = time.time()

                except Exception as e:
                    logger.error(f"Batch sync error: {e}. Retrying on next cycle...")
    except KeyboardInterrupt:
        logger.info("Stopping")
    finally:
        c.close()

def restore_registry(topic=REGISTRY):
    init_db()
    existing_keys = set()
    temp_c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tg-registry-check",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    md = temp_c.list_topics(topic, timeout=10)
    partitions = list(md.topics[topic].partitions)
    temp_c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
    
    done = set()
    while len(done) < len(partitions):
        msg = temp_c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                done.add(msg.partition())
                continue
            raise KafkaException(msg.error())
        if msg.key():
            existing_keys.add(int(msg.key().decode()))
    temp_c.close()

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
    }
    p = Producer(producer_conf)
    rows = get_all_registry(limit=LIMIT)
    
    added_count = 0
    for row in rows:
        ch_id = int(row["channel_id"])
        if ch_id not in existing_keys:
            p.produce(
                topic, 
                key=str(ch_id), 
                value=json.dumps(row, ensure_ascii=False)
            )
            added_count += 1
            
    p.flush()
    logger.info(f"Restored {added_count} new records to registry (skipped {len(rows) - added_count} existing).")

def restore_edges(topic=EDGES):
    init_db()

    existing_edges = set()
    temp_c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tg-edges-check",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })
    
    try:
        md = temp_c.list_topics(topic, timeout=10)
        if topic in md.topics:
            partitions = list(md.topics[topic].partitions)
            temp_c.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in partitions])
            
            done = set()
            while len(done) < len(partitions):
                msg = temp_c.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        done.add(msg.partition())
                        continue
                    raise KafkaException(msg.error())
                
                value = msg.value()
                if value is not None:
                    try:
                        edge_data = json.loads(value.decode("utf-8"))
                        # Створюємо унікальний кортеж-ключ для ребра
                        edge_key = (
                            edge_data.get("run_id"),
                            int(edge_data.get("from_id")),
                            int(edge_data.get("to_id")),
                            edge_data.get("type")
                        )
                        existing_edges.add(edge_key)
                    except Exception:
                        pass
    finally:
        temp_c.close()

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
    }
    p = Producer(producer_conf)
    rows = get_all_edges(limit=LIMIT)
    
    added_count = 0
    for row in rows:
        run_id = row["run_id"]
        from_id = int(row["from_id"])
        to_id = int(row["to_id"])
        edge_type = row["type"]
        
        edge_identifier = (run_id, from_id, to_id, edge_type)
        
        if edge_identifier not in existing_edges:
            p.produce(
                topic, 
                key=str(from_id),  
                value=json.dumps(row, ensure_ascii=False)
            )
            added_count += 1
            
    p.flush()
    logger.info(f"Restored {added_count} new edges to topic (skipped {len(rows) - added_count} existing).")

if __name__ == "__main__":
    if mode == "sync":
        main()
    if mode == "registry":
        restore_registry()
    if mode == "edges":
        restore_edges()