"""LANE 2 - household flexibility service (service consumer).

Request (on Flex.Household.Request, OET-style request/reply):
    {"mrid": "_cn-house-001", "day": "2026-03-01", "reply_topic": ..., "correlation_id": ...}
It then
  1. asks the measurement service for HISTORY_DAYS of hourly history (all devices),
  2. if the house has no shiftable submeters, asks the NILM endpoint,
  3. computes the day-ahead envelope with the household method (hhflex v0.2,
     github.com/valadis02/household-flexibility): per device forecast, down, up, energy,
  4. publishes it on Forecast.Flex.Envelope and replies to the caller.
"""
import asyncio
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import Bus, make_bus  # noqa: E402
from common.schemas import (FLEX_ENVELOPE, FLEX_REQUEST, MEAS_QUERY,  # noqa: E402
                            NILM_REQUEST, SHIFTABLE, envelope)
from hhflex.method import DeviceSpec, house_envelope  # noqa: E402

# The method needs 28 days for the device shape + 14 back-test days before that.
HISTORY_DAYS = int(os.environ.get("HISTORY_DAYS", "45"))
METHOD = "hhflex v0.2 (per-device forecaster picked by back-test; down = expected load, up = spare capacity in window)"
TOPOLOGY = Path(__file__).resolve().parents[1] / "topology" / "households.json"
KIND = {"ev": "ev", "heat_pump": "thermal", "ac": "thermal"}   # anything else shiftable: cycle


def load_topology(path=TOPOLOGY) -> dict:
    return {h["mrid"]: h for h in json.loads(Path(path).read_text())["households"]}


def to_frame(samples: list[dict]) -> pd.DataFrame:
    """Hourly history from the measurement service -> one column per device."""
    if not samples:
        return pd.DataFrame()
    df = pd.DataFrame(samples)
    df["ts"] = pd.to_datetime(df["ts"], utc=True).dt.tz_convert(None)
    wide = df.pivot_table(index="ts", columns="device", values="value", aggfunc="mean")
    return wide.reindex(pd.date_range(wide.index.min().normalize(), wide.index.max(), freq="h"))


async def handle(bus: Bus, topo: dict, req: dict):
    mrid, day = req["mrid"], req["day"]
    if mrid not in topo:
        await bus.reply(req, {"mrid": mrid, "status": "error", "reason": "unknown mRID"})
        return
    start = (datetime.fromisoformat(day) - timedelta(days=HISTORY_DAYS)).strftime("%Y-%m-%dT00:00:00Z")
    hist = await bus.request(MEAS_QUERY, {"mrid": mrid, "start": start,
                                          "end": f"{day}T00:00:00Z", "resolution": "PT1H"})
    frame = to_frame(hist["samples"])
    devices = [DeviceSpec(c, c, KIND.get(c, "cycle")) for c in frame.columns if c in SHIFTABLE]
    note = ""
    if not devices:
        nilm = await bus.request(NILM_REQUEST, {"mrid": mrid, "start": start, "end": f"{day}T00:00:00Z"})
        note = f"no shiftable submeters; NILM: {nilm.get('status')} - {nilm.get('reason', '')}"
        # When NILM is available it publishes estimated device series (source=nilm)
        # to Measurement.Raw and the query above simply returns them next time.

    per_device = house = None
    params = {}
    if devices:
        per_device, house, params = house_envelope(frame, devices, pd.Timestamp(day))
    if house is None:
        house = pd.DataFrame({"ts": pd.date_range(day, periods=24, freq="h"),
                              "down_kw": 0.0, "up_kw": 0.0, "forecast_kw": 0.0})
        note = note or "not enough history for the method"
    main = frame["main"] if "main" in frame else None
    rows = []
    for _, r in house.iterrows():
        same_hour = main[main.index.hour == r.ts.hour].tail(7).mean() if main is not None else 0.0
        rows.append({"ts": r.ts.strftime("%Y-%m-%dT%H:%M:%SZ"), "baseline_kw": round(float(same_hour), 3),
                     "down_kw": round(float(r.down_kw), 3), "up_kw": round(float(r.up_kw), 3)})
    env = envelope(mrid, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   rows, METHOD, sorted(params), note)
    env["per_device"] = {name: {"energy_kwh": p["energy_kwh"], "p_run_kw": p["p_run_kw"],
                                "window_hours": p["window_hours"], "forecaster": p["forecaster"]}
                         for name, p in params.items()}
    await bus.publish(FLEX_ENVELOPE, env, key=mrid)
    await bus.reply(req, {"status": "ok", **env})
    print(f"[flex] {mrid} {day}: devices={sorted(params)} "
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
