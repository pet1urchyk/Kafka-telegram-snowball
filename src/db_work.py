from confluent_kafka import Consumer, KafkaException
import json
import logging
import random
import time
from db_sqlwork import init_db, save_registry_state, save_edge
from common import BOOTSTRAP, REGISTRY, EDGES, TRIES

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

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
        "enable.auto.commit": True,
        "isolation.level": "read_committed",
    }
    
    c = Consumer(consumer_conf)
    c.subscribe([REGISTRY, EDGES])
    
    logger.info("starting sync")

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue

            topic = msg.topic()
            value_raw = msg.value()
            if value_raw is None:
                continue
                
            data = json.loads(value_raw.decode("utf-8"))
            
            try:
                if topic == REGISTRY:
                    channel_id = int(msg.key().decode("utf-8"))
                    save_with_retry(
                        save_registry_state,
                        channel_id=channel_id,
                        status=data["status"],
                        depth=int(data["depth"]),
                        run_id=data["run_id"],
                        username=data.get("username")
                    )
                elif topic == EDGES:
                    save_with_retry(
                        save_edge,
                        run_id=data["run_id"],
                        from_id=int(data["from_id"]),
                        to_id=int(data["to_id"]),
                        kind=data["type"],
                        evidence=data["evidence"]
                    )
            except Exception as e:
                logger.error(f"Consuming error from {topic} because of: {e}")

    except KeyboardInterrupt:
        logger.info("Stopping")
    finally:
        c.close()

if __name__ == "__main__":
    main()