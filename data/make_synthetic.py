"""Synthetic 15-min data for the 3 mock households (no licence issues, safe to commit).

Output: data/synthetic.csv with columns mrid,device,source,ts,value_kw
  House 1: main meter + EV + heat pump submeters
  House 2: main meter + heat pump submeter
  House 3: main meter only  -> the case where NILM would be needed

Usage: python data/make_synthetic.py [--days 28] [--start 2026-01-05]
To use real data instead (REFIT, Pecan Street), write the same long format;
keep licensed data out of git.
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

p = argparse.ArgumentParser()
p.add_argument("--days", type=int, default=60)
p.add_argument("--start", default="2026-01-05")
p.add_argument("--seed", type=int, default=7)
a = p.parse_args()

rng = np.random.default_rng(a.seed)
idx = pd.date_range(a.start, periods=a.days * 96, freq="15min", tz="UTC")
hour = idx.hour + idx.minute / 60
temp = 8 + 4 * np.cos((hour - 15) / 24 * 2 * np.pi) + rng.normal(0, 1.5, len(idx))


def base_load():
    morning = 0.6 * np.exp(-((hour - 7.5) ** 2) / 2)
    evening = 1.1 * np.exp(-((hour - 19.5) ** 2) / 4)
    return 0.25 + morning + evening + rng.gamma(2, 0.05, len(idx))


def heat_pump(rated):
    demand = np.clip((16 - temp) / 12, 0, 1) * rated
    cycling = rng.random(len(idx)) < 0.8
    return np.round(demand * cycling, 3)


def ev(rated):
    out = np.zeros(len(idx))
    for d in range(a.days):
        if rng.random() < 0.6:  # charges on ~60% of evenings
            start = d * 96 + int(rng.integers(72, 82))  # 18:00-20:30
            dur = int(rng.integers(8, 20))              # 2-5 h
            out[start:start + dur] = rated
    return out


rows = []


def add(mrid, device, source, values):
    rows.append(pd.DataFrame({"mrid": mrid, "device": device, "source": source,
                              "ts": idx.strftime("%Y-%m-%dT%H:%M:%SZ"),
                              "value_kw": np.round(values, 3)}))


h1_ev, h1_hp = ev(7.2), heat_pump(3.0)
add("_cn-house-001", "main", "meter", base_load() + h1_ev + h1_hp)
add("_cn-house-001", "ev", "submeter", h1_ev)
add("_cn-house-001", "heat_pump", "submeter", h1_hp)

h2_hp = heat_pump(2.5)
add("_cn-house-002", "main", "meter", base_load() + h2_hp)
add("_cn-house-002", "heat_pump", "submeter", h2_hp)

add("_cn-house-003", "main", "meter", base_load() + heat_pump(2.0))

df = pd.concat(rows).sort_values(["ts", "mrid", "device"])
out = Path(__file__).with_name("synthetic.csv")
df.to_csv(out, index=False)
print(f"wrote {out} ({len(df)} rows, {a.days} days)")
