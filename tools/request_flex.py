"""Ask the flexibility service for day-ahead envelopes and print them.

docker compose run --rm tools python tools/request_flex.py 2026-03-01
docker compose run --rm tools python tools/request_flex.py 2026-03-01 _cn-house-001
"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.bus import make_bus  # noqa: E402
from common.schemas import FLEX_REQUEST  # noqa: E402
from services.flex_service import load_topology  # noqa: E402


async def main():
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-03-01"
    mrids = sys.argv[2:] or list(load_topology())
    bus = make_bus("cli-request")
    await bus.start()
    try:
        for mrid in mrids:
            r = await bus.request(FLEX_REQUEST, {"mrid": mrid, "day": day}, timeout=60)
            print(f"\n== {mrid}  {day}  status={r['status']}  devices={r.get('devices')}")
            if r.get("note"):
                print("   note:", r["note"])
            for dev, p in (r.get("per_device") or {}).items():
                print(f"   {dev}: {p['energy_kwh']} kWh/day expected, rated {p['p_run_kw']} kW, "
                      f"forecaster {p['forecaster']}, window {p['window_hours'][0]}-{p['window_hours'][-1]}h")
            print("   hour  baseline   down     up")
            for row in r.get("rows", []):
                print(f"   {row['ts'][11:16]}  {row['baseline_kw']:7.2f}  {row['down_kw']:6.2f}  {row['up_kw']:6.2f}")
    finally:
        await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
