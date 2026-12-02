from common import BOOTSTRAP, SEEDS,normalize_channel_id
import json
import sys
from confluent_kafka import Producer
from utils import attempt_connection_to_telegram, ensure_telegram_credentials
import asyncio
def delivery(err,msg):
    if err is not None:
        print(f"Error.{err}")
    else:
        print(f"message delivered succesfully, {msg.value()}")

async def main():
    if len(sys.argv) < 3:
        print("Usage: python seed_loader.py <channel_id_or_username> <run_id>")
        sys.exit(1)

    channel_input = sys.argv[1]
    run_id = sys.argv[2]
    producer_conf = {
        'bootstrap.servers': BOOTSTRAP,
        'acks': 'all',
        'enable.idempotence': True          
    }
    p = Producer(producer_conf)
    api_id, api_hash = ensure_telegram_credentials()
    client = await attempt_connection_to_telegram(api_id, api_hash)
    idd = await normalize_channel_id(client, channel_input)
    event = {
        "run_id": run_id,
        "channel_id": idd, 
        "depth": 0,
        "discovered_from": None,
        "found_via": "seed",
        "title": "Seed Channel",
    }
    p.produce(
        topic=SEEDS,
        key=str(idd),
        value=json.dumps(event),
        callback=delivery
    )
    p.flush()
    print(f"Seed channel {channel_input} injected into {SEEDS} for run '{run_id}'.")


def mainn():
    asyncio.run(main())

if __name__ == "__main__":
    mainn()
