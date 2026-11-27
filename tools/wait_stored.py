"""Wait until the measurement service has stored at least N samples (after a replay).

Kafka delivers Measurement.Raw and Measurement.Query independently, so a history query
sent right after a big replay can be answered before the backlog is stored.
docker compose -f compose.openaiflex.yaml run --rm tools python tools/wait_stored.py 34560
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import make_bus  # noqa: E402
from common.schemas import MEAS_QUERY  # noqa: E402


async def main():
    target = int(sys.argv[1])
    bus = make_bus("cli-wait")
    await bus.start()
    try:
        for _ in range(120):
            stored = (await bus.request(MEAS_QUERY, {"stats": True}, timeout=30))["stored"]
            print(f"[wait] stored {stored}/{target}", flush=True)
            if stored >= target:
                return
            await asyncio.sleep(5)
        raise SystemExit("measurement service did not catch up in 10 minutes")
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
