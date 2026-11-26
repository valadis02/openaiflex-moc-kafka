"""LANE 1 - data producer (stand-in for a partner app / FlexHome / DSO meter feed).

Reads a long-format CSV (mrid,device,source,ts,value_kw) and publishes every sample to
Measurement.Raw. On the real OET this is the only thing a partner app has to do (or
use an EDC/OneNet endpoint instead of a Kafka producer).

Env: CSV (default data/synthetic.csv), SPEEDUP (0 = as fast as possible; N = N simulated
seconds per real second), LIMIT_DAYS (optional).
"""
import asyncio
import csv
import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import Bus, make_bus  # noqa: E402
from common.schemas import MEAS_RAW, measurement  # noqa: E402


async def run(bus: Bus, csv_path: str, speedup: float = 0.0) -> int:
    n, prev_ts = 0, None
    with open(csv_path, newline="") as f:
        for row in csv.DictReader(f):
            if speedup > 0 and prev_ts and row["ts"] != prev_ts:
                dt = (datetime.fromisoformat(row["ts"].replace("Z", "+00:00"))
                      - datetime.fromisoformat(prev_ts.replace("Z", "+00:00"))).total_seconds()
                await asyncio.sleep(dt / speedup)
            prev_ts = row["ts"]
            await bus.publish(MEAS_RAW, measurement(row["mrid"], row["ts"], float(row["value_kw"]),
                                                    row["device"], row["source"]), key=row["mrid"])
            n += 1
            if n % 2000 == 0:
                print(f"[producer] {n} samples sent (at {row['ts']})", flush=True)
                await asyncio.sleep(0)
    print(f"[producer] done, {n} samples", flush=True)
    return n


async def main():
    bus = make_bus("partner-producer")
    await bus.start()
    try:
        await run(bus, os.environ.get("CSV", "data/synthetic.csv"),
                  float(os.environ.get("SPEEDUP", "0")))
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
