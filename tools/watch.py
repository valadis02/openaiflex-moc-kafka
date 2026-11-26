"""Print messages on one or more topics (like kafka-console-consumer, but JSON-aware).

docker compose run --rm tools python tools/watch.py Forecast.Flex.Envelope
"""
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import make_bus  # noqa: E402


async def main():
    topics = sys.argv[1:] or ["Measurement.Cleaned"]
    bus = make_bus("cli-watch")
    await bus.start()
    print("watching", topics, flush=True)
    try:
        async for topic, msg in bus.subscribe(topics, group=bus.client_id):
            print(topic, json.dumps(msg)[:300], flush=True)
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
