"""Household flexibility envelope from submetered devices (v0.2).

For each flexible device the method looks only at that device's own hourly history
(and outdoor temperature, when available) and builds a day-ahead hourly envelope:

  forecast(h) = expected device load at hour h, from the forecaster that did best on
                this device's own recent days (see FORECASTERS)
  down(h)     = forecast(h): the load expected at h, which can be cut or moved away
  up(h)       = extra load the device can take at h:
                p_day * p_run - forecast(h), only inside the device's operating window
  energy_kwh  = expected daily energy of the device (the up/down envelope must respect it:
                moving load into one hour takes it out of another)

Everything is estimated from the data of each device, nothing is hand-set per device:
  on_threshold  Otsu split of the device's hourly values (log scale): "on" vs standby
  p_run         90th percentile of the hourly load when on (≈ the power of one full hour run)
  p_day, window share of the last 28 days with use; hours of day with use on any of them
  forecaster    picked per device by back-testing every candidate on the device's own
                last 14 days (hourly MAE), using only data before each back-test day

v0.2 vs v0.1: v0.1 only had "mean of the last k days". On Pecan Street AC that lost to
"same as yesterday" on daily energy (E03), because AC follows the weather. v0.2 lets thermal
devices pick between the means, yesterday and a temperature regression; EVs and cycle
appliances keep the means (see CANDIDATES). p_day and the window now use a fixed 28 days.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd

BACKTEST_DAYS = 14
MAX_LOOKBACK_DAYS = 90
SHAPE_DAYS = 28          # days used for p_day and the operating window
REG_DAYS = 28            # training days of the temperature regression
BALANCE_GRID = np.arange(10.0, 27.0, 2.0)   # candidate balance temperatures (°C)


@dataclass
class DeviceSpec:
    name: str             # e.g. "washing_machine"
    column: str           # column in the hourly frame
    kind: str = "cycle"   # cycle | ev | thermal


def otsu_threshold(values: np.ndarray) -> float:
    """Data-driven on/standby split of positive hourly loads (Otsu on log10)."""
    v = np.log10(values[values > 1e-4])
    if len(v) < 10 or v.max() - v.min() < 1e-6:
        return 0.0
    hist, edges = np.histogram(v, bins=64)
    mids = (edges[:-1] + edges[1:]) / 2
    w0 = np.cumsum(hist)
    w1 = w0[-1] - w0
    m0 = np.cumsum(hist * mids) / np.maximum(w0, 1)
    m1 = (np.sum(hist * mids) - np.cumsum(hist * mids)) / np.maximum(w1, 1)
    between = w0 * w1 * (m0 - m1) ** 2
    return float(10 ** mids[int(np.argmax(between[:-1]))])


def daily_matrix(series: pd.Series, before: pd.Timestamp, days: int, with_dates=False):
    """Last `days` COMPLETE days (24 hourly values) before `before`, as (n, 24)."""
    s = series[(series.index < before) & (series.index >= before - pd.Timedelta(days=MAX_LOOKBACK_DAYS))]
    s = s.dropna()
    counts = s.groupby(s.index.normalize()).size()
    complete = counts[counts == 24].index[-days:]
    m = s[s.index.normalize().isin(complete)].values.reshape(len(complete), 24) if len(complete) else np.empty((0, 24))
    return (m, complete) if with_dates else m


# --- candidate forecasters: f(series, day, temp) -> 24 values or None ----------------

def _mean_k(k):
    def f(series, day, temp):
        m = daily_matrix(series, day, k)
        return m.mean(axis=0) if m.shape[0] >= max(3, k // 2) else None
    return f


def _yesterday(series, day, temp):
    y = series.reindex(pd.date_range(day - pd.Timedelta(days=1), periods=24, freq="h")).values
    return None if np.isnan(y).any() else y


def _temperature_regression(series, day, temp):
    """load = a_hour + c * max(T - Tb, 0) + w * max(Tb - T, 0), Tb picked from a grid.
    Uses the forecast day's temperature (a weather forecast in operation)."""
    if temp is None:
        return None
    t_next = temp.reindex(pd.date_range(day, periods=24, freq="h")).values
    m, dates = daily_matrix(series, day, REG_DAYS, with_dates=True)
    if np.isnan(t_next).any() or m.shape[0] < 14:
        return None
    hours = pd.DatetimeIndex([d + pd.Timedelta(hours=h) for d in dates for h in range(24)])
    t = temp.reindex(hours).values
    y = m.reshape(-1)
    ok = ~np.isnan(t)
    if ok.sum() < 24 * 10:
        return None
    hour_dummies = np.tile(np.eye(24), (len(dates), 1))
    best = None
    for tb in BALANCE_GRID:
        X = np.column_stack([hour_dummies, np.maximum(t - tb, 0), np.maximum(tb - t, 0)])[ok]
        coef, *_ = np.linalg.lstsq(X, y[ok], rcond=None)
        sse = float(np.sum((X @ coef - y[ok]) ** 2))
        if best is None or sse < best[0]:
            best = (sse, tb, coef)
    _, tb, coef = best
    Xn = np.column_stack([np.eye(24), np.maximum(t_next - tb, 0), np.maximum(tb - t_next, 0)])
    return np.maximum(Xn @ coef, 0.0)


FORECASTERS = {"mean_7d": _mean_k(7), "mean_14d": _mean_k(14), "mean_28d": _mean_k(28),
               "yesterday": _yesterday, "temperature": _temperature_regression}
# Which candidates each device kind may pick from. Weather-driven loads (thermal) get all;
# EVs and cycle appliances only the means: on them "yesterday" won the back-test by chance
# and lost out of sample (REFIT House 2, E02 rerun with v0.2), and they do not follow temperature.
CANDIDATES = {"thermal": list(FORECASTERS), "ev": ["mean_7d", "mean_14d", "mean_28d"],
              "cycle": ["mean_7d", "mean_14d", "mean_28d"]}


@dataclass
class DeviceModel:
    spec: DeviceSpec
    forecaster: str = "mean_14d"
    on_threshold: float = 0.0
    p_run: float = 0.0
    params: dict = field(default_factory=dict)

    def fit(self, series: pd.Series, day: pd.Timestamp, temp: pd.Series | None = None) -> "DeviceModel":
        """Estimate everything from the device's history strictly before `day`."""
        hist = series[(series.index < day) & (series.index >= day - pd.Timedelta(days=MAX_LOOKBACK_DAYS))].dropna()
        self.on_threshold = otsu_threshold(hist.values)
        on = hist[hist > self.on_threshold]
        self.p_run = float(on.quantile(0.9)) if len(on) else 0.0
        self.forecaster = self._pick_forecaster(series, day, temp)
        return self

    def _pick_forecaster(self, series, day, temp) -> str:
        """Back-test every candidate on the device's own last BACKTEST_DAYS days."""
        names = CANDIDATES.get(self.spec.kind, list(FORECASTERS))
        errors = {name: [] for name in names}
        for back in range(1, BACKTEST_DAYS + 1):
            d = day - pd.Timedelta(days=back)
            actual = series.reindex(pd.date_range(d, periods=24, freq="h")).values
            if np.isnan(actual).any():
                continue
            for name in names:
                pred = FORECASTERS[name](series, d, temp)
                if pred is not None:
                    errors[name].append(np.abs(pred - actual).mean())
        n_max = max(len(e) for e in errors.values())
        scored = {n: np.mean(e) for n, e in errors.items() if n_max and len(e) == n_max}
        return min(scored, key=scored.get) if scored else "mean_14d"

    def envelope(self, series: pd.Series, day: pd.Timestamp, temp: pd.Series | None = None):
        forecast = FORECASTERS[self.forecaster](series, day, temp)
        if forecast is None:
            forecast = _mean_k(14)(series, day, temp)
        shape = daily_matrix(series, day, SHAPE_DAYS)
        if forecast is None or shape.shape[0] < 3:
            return None
        on = shape > self.on_threshold
        p_day = float(on.any(axis=1).mean())
        window = on.any(axis=0)
        up = np.where(window, np.maximum(0.0, p_day * self.p_run - forecast), 0.0)
        self.params = {"forecaster": self.forecaster, "on_threshold_kw": round(self.on_threshold, 4),
                       "p_run_kw": round(self.p_run, 3), "p_day": round(p_day, 2),
                       "window_hours": [int(h) for h in np.flatnonzero(window)],
                       "energy_kwh": round(float(forecast.sum()), 3)}
        return pd.DataFrame({"ts": pd.date_range(day, periods=24, freq="h"),
                             "device": self.spec.name, "forecast_kw": forecast,
                             "down_kw": forecast, "up_kw": up})


def house_envelope(frame: pd.DataFrame, devices: list[DeviceSpec], day: pd.Timestamp):
    """Day-ahead envelope of one house. frame: hourly, DatetimeIndex, one column per device,
    optional 'temp' column (°C). Returns (per-device rows, house totals per hour, params)."""
    temp = frame["temp"] if "temp" in frame else None
    rows, params = [], {}
    for spec in devices:
        model = DeviceModel(spec).fit(frame[spec.column], day, temp)
        env = model.envelope(frame[spec.column], day, temp)
        if env is not None:
            rows.append(env)
            params[spec.name] = model.params
    if not rows:
        return None, None, params
    per_device = pd.concat(rows, ignore_index=True)
    house = per_device.groupby("ts")[["forecast_kw", "down_kw", "up_kw"]].sum().reset_index()
    return per_device, house, params
