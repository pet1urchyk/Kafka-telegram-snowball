from common import BOOTSTRAP, FOUND, ensure_topic, normalize_channel_id
import json
from confluent_kafka import Producer
from utils import attempt_connection_to_telegram, ensure_telegram_credentials
import asyncio
import sys
from telethon.errors import FloodWaitError

def delivery(err,msg):
    if err is not None:
        print(f"Error.{err}")
    else:
        print(f"message delivered succesfully, {msg.value()}")

async def main(channel_id:str,run_id:int,callback_func):
    ensure_topic(FOUND, num_partitions=1)
    producer_conf = {
        'bootstrap.servers': BOOTSTRAP,
        'acks': 'all',
        'enable.idempotence': True          
    }
    p = Producer(producer_conf)
    api_id, api_hash = ensure_telegram_credentials()
    client = await attempt_connection_to_telegram(api_id, api_hash)
    try:
        idd = await normalize_channel_id(client, channel_id)
    except FloodWaitError as exc:
        hours, remainder = divmod(int(exc.seconds), 3600)
        minutes, seconds = divmod(remainder, 60)
        raise RuntimeError(
            f"Telegram FloodWait while resolving {channel_id!r}: "
            f"wait {hours}h {minutes}m {seconds}s ({exc.seconds} seconds)."
        ) from exc
    username = channel_id.strip()
    if "t.me/" in username:
        username = username.split("t.me/")[-1].split("/")[0].split("?")[0]
    if username.lstrip("@").lstrip("-").isdigit():
        username = None
    elif username and not username.startswith("@"):
        username = f"@{username}"

    access_hash = None
    if username:
        seed_entity = await client.get_entity(username)
        if int(seed_entity.id) != idd:
            raise ValueError(
                f"Username {username!r} resolved to {seed_entity.id}, expected {idd}"
            )
        access_hash = getattr(seed_entity, "access_hash", None)
    event = {
        "run_id": run_id,
        "channel_id": idd, 
        "username": username,
        "access_hash": access_hash,
        "depth": 0,
        "discovered_from": None,
        "found_via": "seed",
        "title": "Seed Channel",
    }
    p.produce(
        topic=FOUND,
        key=str(idd),
        value=json.dumps(event),
        callback=callback_func
    )
    p.flush()
    print(f"Seed channel {channel_id} submitted to {FOUND} for run '{run_id}'.")

def mainn(channel_id: str, run_id: int, delivery):
    if len(sys.argv) != 3:
        raise SystemExit("Usage: python src/seed_loader.py <channel_id> <run_id>")
    try:
        asyncio.run(main(channel_id, run_id, delivery))
    except RuntimeError as exc:
        print(str(exc))
        raise SystemExit(1)
    
if __name__ == "__main__":
    mainn(sys.argv[1], sys.argv[2], delivery)
