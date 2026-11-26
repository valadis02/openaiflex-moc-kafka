"""LANE 2 - NILM endpoint (stub).

The real NILM model is lab background IP and is NOT published: it runs in our backend
and only its endpoint specification is declared to the consortium. In the OET it would
read the main meter of a household and publish estimated device series back to
Measurement.Raw with source="nilm", so the flexibility service can treat them like
submeters.

The stub only answers requests, so the flexibility service can show the fallback path.
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import Bus, make_bus  # noqa: E402
from common.schemas import NILM_REQUEST  # noqa: E402


async def run(bus: Bus, ready: asyncio.Event | None = None):
    stream = bus.subscribe([NILM_REQUEST], group="nilm")
    if ready:
        ready.set()
    async for _, msg in stream:
        await bus.reply(msg, {"mrid": msg.get("mrid"), "status": "unavailable",
                              "reason": "NILM stub: real model is a private endpoint, not part of the mock"})


async def main():
    bus = make_bus("nilm")
    await bus.start()
    try:
        await run(bus)
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
