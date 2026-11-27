"""End-to-end run of the whole mock on the in-memory bus (no Kafka needed).

python tests/test_e2e_memory.py
Checks: producer -> Raw -> measurement service -> Cleaned + history; flex request/reply
for all 3 houses; envelope published on Forecast.Flex.Envelope; house 3 goes the NILM path.
"""
import asyncio
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from common.bus import MemoryBus  # noqa: E402
from common.schemas import FLEX_ENVELOPE, FLEX_REQUEST, MEAS_CLEANED  # noqa: E402
from services import flex_service, measurement_service, nilm_stub, partner_producer  # noqa: E402

DAY = "2026-03-01"


async def main():
    csv = ROOT / "data" / "synthetic.csv"
    if not csv.exists():
        subprocess.run([sys.executable, str(ROOT / "data" / "make_synthetic.py")], check=True)

    broker = MemoryBus("broker")
    ready = [asyncio.Event() for _ in range(3)]
    services = [asyncio.create_task(measurement_service.run(broker.child("meas"), ready=ready[0])),
                asyncio.create_task(nilm_stub.run(broker.child("nilm"), ready=ready[1])),
                asyncio.create_task(flex_service.run(broker.child("flex"), ready=ready[2]))]
    for e in ready:
        await e.wait()

    watcher = broker.child("watch")
    envelopes = watcher.subscribe([FLEX_ENVELOPE], group="watch")
    cleaned = watcher.subscribe([MEAS_CLEANED], group="watch-cleaned")
    n = await partner_producer.run(broker.child("producer"), str(csv))
    first_clean = await asyncio.wait_for(cleaned.__anext__(), 5)
    assert first_clean[1]["unit"] == "kW"
    await asyncio.sleep(0.5)  # let the measurement service drain the queue

    client = broker.child("client")
    results = {}
    for mrid in flex_service.load_topology():
        r = await client.request(FLEX_REQUEST, {"mrid": mrid, "day": DAY}, timeout=10)
        results[mrid] = r
        _, pub = await asyncio.wait_for(envelopes.__anext__(), 5)
        assert pub["mrid"] == mrid and len(pub["rows"]) == 24

    h1, h2, h3 = (results[m] for m in ["_cn-house-001", "_cn-house-002", "_cn-house-003"])
    assert h1["devices"] == ["ev", "heat_pump"] and max(r["up_kw"] for r in h1["rows"]) > 1
    assert set(h1["per_device"]) == {"ev", "heat_pump"} and h1["per_device"]["ev"]["energy_kwh"] > 0
    assert h2["devices"] == ["heat_pump"]
    assert h3["devices"] == [] and "NILM" in h3["note"] and max(r["down_kw"] for r in h3["rows"]) == 0
    bad = await client.request(FLEX_REQUEST, {"mrid": "_nope", "day": DAY}, timeout=5)
    assert bad["status"] == "error"

    for t in services:
        t.cancel()
    print(f"OK: {n} samples through Raw->Cleaned, 3 envelopes published, NILM fallback and unknown mRID handled")
    for mrid, r in results.items():
        peak = max(r["rows"], key=lambda x: x["down_kw"])
        print(f"  {mrid}: devices={r['devices']} per_device={r.get('per_device')}\n     peak down {peak['down_kw']:.2f} kW at {peak['ts'][11:16]}, "
              f"max up {max(x['up_kw'] for x in r['rows']):.2f} kW")


if __name__ == "__main__":
    asyncio.run(main())
