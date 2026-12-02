import asyncio
import json
import logging
import os
import socket
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer
from telethon.errors import FloodWaitError
from telethon.tl.types import Channel

from common import (
    BOOTSTRAP,
    DLQ,
    RAW,
    SEEDS,
    WORKER_BATCH,
    commit_positions,
    commit_with_retry,
    dlq_payload,
    rewind,
    normalize_channel_id
)
from config import Config
from recommendations import get_channel_recommendations
from utils import attempt_connection_to_telegram, ensure_telegram_credentials
import re
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

worker_id = sys.argv[1] if len(sys.argv) > 1 else os.getenv("WORKER_ID", socket.gethostname())

c = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "tg.raw.workers",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "isolation.level": "read_committed",
    "max.poll.interval.ms": 600000,
})

p = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "transactional.id": f"tg.raw-{worker_id}",
    "enable.idempotence": True,
})

def extract_usernames(text):
    if not text:
        return []
    matches = re.findall(r"(?:https?://)?t\.me/([a-zA-Z0-9_]{5,})", text)
    ignored = {"joinchat", "addstickers", "share", "proxy", "socks", "iv"}
    return [m.lower() for m in matches if m.lower() not in ignored]

def delivery(err, msg):
    if err is not None:
        logger.error(f"FAIL: {err}")

async def fetch_raw_channel(client, event: dict) -> dict | None:
    channel_identifier = event["channel_id"]
    entity = await client.get_entity(channel_identifier)

    if not (isinstance(entity, Channel) and getattr(entity, "broadcast", False)):
        return None

    raw_recommendations = []
    if Config.DEFAULT_INCLUDE_RECOMMENDATIONS:
        try:
            rec_entities = []
            await get_channel_recommendations(
                client,
                entity,
                max_depth=Config.DEFAULT_RECOMMENDATIONS_DEPTH,
                edge_list_writer=None,
                link_records=[],
                run_name=event["run_id"],
                entity_records=rec_entities,
                request_timeout=15.0,
            )
            raw_recommendations = rec_entities
        except Exception as e:
            logger.warning(f"Recs failed for {entity.id}: {type(e).__name__}: {e}")

    raw_messages = []
    limit = Config.DEFAULT_MAX_POSTS or 50
    async for msg in client.iter_messages(entity, limit=limit):
        fwd_info = None
        if msg.forward and msg.forward.chat:
            fwd_chat = msg.forward.chat
            fwd_id = getattr(fwd_chat, "id", None)
            if fwd_id:
                fwd_info = {
                    "id": await normalize_channel_id(client, fwd_id),
                    "title": getattr(fwd_chat, "title", None),
                    "username": getattr(fwd_chat, "username", None),
                }
        msg_text = msg.message or ""
        outbound_usernames = extract_usernames(msg_text) if msg_text else []
        normalized_outbound = []
        for uname in outbound_usernames:
            try:
                norm_id = await normalize_channel_id(client, uname)
                normalized_outbound.append(norm_id)
            except Exception:
                pass
        raw_messages.append({
            "message_id": msg.id,
            "date": msg.date.isoformat() if msg.date else None,
            "text": normalized_outbound,
            "name":outbound_usernames,
            "forward_from": fwd_info,
        })
    return {
        "run_id": event["run_id"],
        "depth": event["depth"],
        "discovered_from": event.get("discovered_from"),
        "found_via": event.get("found_via"),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "channel": {
            "id": int(entity.id),
            "title": getattr(entity, "title", None),
            "username": getattr(entity, "username", None),
        },
        "recommendations": raw_recommendations,
        "messages": raw_messages,
    }


async def main_async():
    api_id, api_hash = ensure_telegram_credentials()
    client = await attempt_connection_to_telegram(api_id, api_hash)

    c.subscribe([SEEDS])
    p.init_transactions()

    try:
        while True:
            msgs = c.consume(num_messages=WORKER_BATCH, timeout=1.0)
            if not msgs:
                await asyncio.sleep(0.1)
                continue

            positions = commit_positions(msgs)
            if not positions:
                continue

            out_raw, out_dlq = [], []
            temp_error_occurred = False

            for msg in msgs:
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    continue

                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    raw_payload = await fetch_raw_channel(client, event)

                    if raw_payload:
                        key = str(raw_payload["channel"]["id"])
                        out_raw.append((key, json.dumps(raw_payload, ensure_ascii=False)))

                except (FloodWaitError, ConnectionError, TimeoutError) as temp_e:
                    wait_sec = min(getattr(temp_e, "seconds", 10), 300)
                    logger.warning(
                        f"Тимчасова помилка [{type(temp_e).__name__}]: {temp_e}. "
                        f"Чекаємо {wait_sec}s та робимо rewind."
                    )
                    temp_error_occurred = True
                    await asyncio.sleep(wait_sec)
                    break
                except Exception as perm_e:
                    logger.error(f"Постійна помилка [{type(perm_e).__name__}]: {perm_e}")
                    out_dlq.append((msg.key(), json.dumps(dlq_payload(msg, perm_e))))

            if temp_error_occurred:
                rewind(c, msgs)
                continue

            try:
                p.begin_transaction()
                for k, val in out_raw:
                    p.produce(RAW, key=k, value=val, callback=delivery)
                for k, val in out_dlq:
                    p.produce(DLQ, key=k, value=val, callback=delivery)

                p.poll(0)
                p.send_offsets_to_transaction(positions, c.consumer_group_metadata(), 10.0)
                commit_with_retry(p)
                logger.info(f"Оброблено батч: raw={len(out_raw)}, dlq={len(out_dlq)}")
            except Exception as e:
                logger.error(f"Помилка транзакції: {e}")
                try:
                    p.abort_transaction()
                except Exception:
                    pass
                rewind(c, msgs)

    finally:
        await client.disconnect()
        c.close()


def main():
    asyncio.run(main_async())


if __name__ == "__main__":
    main()