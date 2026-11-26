"""LANE 2 - household flexibility service (service consumer).

Request (on Flex.Household.Request, OET-style request/reply):
    {"mrid": "_cn-house-001", "day": "2026-02-01", "reply_topic": ..., "correlation_id": ...}
It then
  1. asks the measurement service for HISTORY_DAYS of hourly history (all devices),
  2. if the house has no shiftable submeters, asks the NILM endpoint,
  3. computes a day-ahead hourly envelope (baseline, down, up),
  4. publishes it on Forecast.Flex.Envelope and replies to the caller.

The envelope method here is a PLACEHOLDER so the plumbing can be tested. It will be
replaced by the household method of task 2 (submetering-based flexibility).
"""
import asyncio
import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import Bus, make_bus  # noqa: E402
from common.schemas import (FLEX_ENVELOPE, FLEX_REQUEST, MAIN, MEAS_QUERY,  # noqa: E402
                            NILM_REQUEST, SHIFTABLE, envelope)

HISTORY_DAYS = int(os.environ.get("HISTORY_DAYS", "14"))
METHOD = "placeholder-v0 (hourly mean profile; replace with task-2 method)"
TOPOLOGY = Path(__file__).resolve().parents[1] / "topology" / "households.json"


def load_topology(path=TOPOLOGY) -> dict:
    return {h["mrid"]: h for h in json.loads(Path(path).read_text())["households"]}


def compute_envelope(samples: list[dict], rated_kw: dict, day: str) -> tuple[list[dict], list[str]]:
    """PLACEHOLDER. samples: hourly cleaned rows {device, ts, value}.
    down = expected shiftable load at hour h (could be curtailed/shifted away)
    up   = spare shiftable capacity at h, only at hours where the device was ever on."""
    by_dev_hour = defaultdict(lambda: defaultdict(list))
    for s in samples:
        by_dev_hour[s["device"]][int(s["ts"][11:13])].append(s["value"])
    devices = sorted(d for d in by_dev_hour if d in SHIFTABLE)
    rows = []
    for h in range(24):
        main = by_dev_hour[MAIN][h]
        baseline = sum(main) / len(main) if main else 0.0
        down = up = 0.0
        for d in devices:
            vals = by_dev_hour[d][h]
            if not vals:
                continue
            expected = sum(vals) / len(vals)
            p_on = sum(v > 0.05 for v in vals) / len(vals)
            rated = rated_kw.get(d, max(vals))
            down += expected
            if p_on > 0:
                up += max(0.0, rated * p_on - expected)
        rows.append({"ts": f"{day}T{h:02d}:00:00Z", "baseline_kw": round(baseline, 3),
                     "down_kw": round(down, 3), "up_kw": round(up, 3)})
    return rows, devices


async def handle(bus: Bus, topo: dict, req: dict):
    mrid, day = req["mrid"], req["day"]
    house = topo.get(mrid)
    if house is None:
        await bus.reply(req, {"mrid": mrid, "status": "error", "reason": "unknown mRID"})
        return
    start = (datetime.fromisoformat(day) - timedelta(days=HISTORY_DAYS)).strftime("%Y-%m-%dT00:00:00Z")
    hist = await bus.request(MEAS_QUERY, {"mrid": mrid, "start": start,
                                          "end": f"{day}T00:00:00Z", "resolution": "PT1H"})
    samples = hist["samples"]
    note = ""
    if not any(s["device"] in SHIFTABLE for s in samples):
        nilm = await bus.request(NILM_REQUEST, {"mrid": mrid, "start": start, "end": f"{day}T00:00:00Z"})
        note = f"no shiftable submeters; NILM: {nilm.get('status')} - {nilm.get('reason', '')}"
        # When NILM is available it publishes estimated device series (source=nilm)
        # to Measurement.Raw and the query above simply returns them next time.
    rows, devices = compute_envelope(samples, house.get("rated_kw", {}), day)
    env = envelope(mrid, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   rows, METHOD, devices, note)
    await bus.publish(FLEX_ENVELOPE, env, key=mrid)
    await bus.reply(req, {"status": "ok", **env})
    print(f"[flex] {mrid} {day}: devices={devices} "
          f"down_max={max(r['down_kw'] for r in rows):.2f} up_max={max(r['up_kw'] for r in rows):.2f}", flush=True)


async def run(bus: Bus, ready: asyncio.Event | None = None):
    topo = load_topology()
    stream = bus.subscribe([FLEX_REQUEST], group="flex-household")
    if ready:
        ready.set()
    tasks = set()
    async for _, req in stream:
        t = asyncio.create_task(handle(bus, topo, req))
        tasks.add(t)
        t.add_done_callback(tasks.discard)


async def main():
    bus = make_bus("flex-household")
    await bus.start()
    try:
        await run(bus)
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
