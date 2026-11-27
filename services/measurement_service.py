"""Mock of the OET measurement data service (core layer).

Real OET: Kafka -> TimescaleDB, persists Raw and Cleaned (slide 13).
Mock:     Measurement.Raw -> clean -> Measurement.Cleaned, stored in SQLite.
Also answers history queries on Measurement.Query (request/reply), and {"stats": true}
with the number of samples stored so far. How history is
queried on the real OET is not in the slides - one of the questions for Fraunhofer.

Cleaning (deliberately simple): drop non-numeric / NaN, drop |P| > MAX_KW,
negative consumption on submeters -> 0.
"""
import asyncio
import math
import os
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import Bus, make_bus  # noqa: E402
from common.schemas import MEAS_CLEANED, MEAS_QUERY, MEAS_RAW  # noqa: E402

MAX_KW = 50.0


class Store:
    def __init__(self, path: str):
        self.db = sqlite3.connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS samples(
            mrid TEXT, device TEXT, source TEXT, ts TEXT, value REAL, stage TEXT,
            PRIMARY KEY (mrid, device, ts, stage))""")

    def put(self, m: dict, stage: str):
        self.db.execute("INSERT OR REPLACE INTO samples VALUES (?,?,?,?,?,?)",
                        (m["mrid"], m["device"], m["source"], m["ts"], m["value"], stage))

    def commit(self):
        self.db.commit()

    def query(self, mrid, start, end, hourly=True):
        """Cleaned samples of all devices of `mrid` in [start, end)."""
        if hourly:
            sql = """SELECT device, source, substr(ts,1,13)||':00:00Z' AS h, AVG(value)
                     FROM samples WHERE stage='cleaned' AND mrid=? AND ts>=? AND ts<?
                     GROUP BY device, source, h ORDER BY h"""
        else:
            sql = """SELECT device, source, ts, value FROM samples
                     WHERE stage='cleaned' AND mrid=? AND ts>=? AND ts<? ORDER BY ts"""
        return [{"device": d, "source": s, "ts": t, "value": round(v, 4)}
                for d, s, t, v in self.db.execute(sql, (mrid, start, end))]


def clean(m: dict) -> dict | None:
    try:
        v = float(m["value"])
    except (TypeError, ValueError, KeyError):
        return None
    if math.isnan(v) or abs(v) > MAX_KW:
        return None
    if m.get("source") == "submeter" and v < 0:
        v = 0.0
    return {**m, "value": v}


async def run(bus: Bus, db_path: str = ":memory:", ready: asyncio.Event | None = None):
    store = Store(db_path)
    n = 0
    stream = bus.subscribe([MEAS_RAW, MEAS_QUERY], group="oet-measurement-service")
    if ready:
        ready.set()
    async for topic, msg in stream:
        if topic == MEAS_RAW:
            store.put(msg, "raw")
            c = clean(msg)
            if c:
                store.put(c, "cleaned")
                await bus.publish(MEAS_CLEANED, c, key=c["mrid"])
            n += 1
            if n % 500 == 0:
                store.commit()
        elif topic == MEAS_QUERY:
            store.commit()
            if msg.get("stats"):   # how many raw samples are stored (used to wait for a replay)
                await bus.reply(msg, {"stored": n})
                continue
            rows = store.query(msg["mrid"], msg["start"], msg["end"], msg.get("resolution", "PT1H") == "PT1H")
            await bus.reply(msg, {"mrid": msg["mrid"], "samples": rows})


async def main():
    bus = make_bus("oet-measurement-service")
    await bus.start()
    try:
        await run(bus, os.environ.get("DB_PATH", "/data/measurements.sqlite"))
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
