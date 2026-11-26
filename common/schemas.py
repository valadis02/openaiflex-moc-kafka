"""Topic names and message shapes.

Topic names marked [OET] appear in the Fraunhofer slides. The others are our proposal
and must be agreed with Fraunhofer; the real Measurement.* / Forecast.* schemas are not
public yet, so the field names below are guesses kept in one place to change easily.
"""
from __future__ import annotations

# --- topics -------------------------------------------------------------------
MEAS_RAW = "Measurement.Raw"            # [OET] Lane 1 producers write here
MEAS_CLEANED = "Measurement.Cleaned"    # [OET] written by the measurement service
MEAS_QUERY = "Measurement.Query"        # ours: history request/reply (real OET mechanism unknown)
FLEX_REQUEST = "Flex.Household.Request" # ours: on-demand envelope request/reply
FLEX_ENVELOPE = "Forecast.Flex.Envelope"  # ours, under the [OET] Forecast.* family
NILM_REQUEST = "NILM.Request"           # ours: private NILM endpoint (background IP)

ALL_TOPICS = [MEAS_RAW, MEAS_CLEANED, MEAS_QUERY, FLEX_REQUEST, FLEX_ENVELOPE, NILM_REQUEST]

# --- devices ------------------------------------------------------------------
# Behind-the-meter devices have no CGMES mRID. Proposal: keep the household mRID
# (ConnectivityNode / EnergyConsumer) and add a `device` field. Open question for FIT.
MAIN = "main"
SHIFTABLE = {"ev", "heat_pump"}   # devices whose load can be moved down/up

SOURCES = {"meter", "submeter", "nilm"}  # nilm = estimated, never mixed up with metered


def measurement(mrid: str, ts: str, value_kw: float, device: str = MAIN,
                source: str = "meter") -> dict:
    """One sample. ts = ISO-8601 UTC, start of interval."""
    return {"mrid": mrid, "device": device, "source": source,
            "quantity": "P", "unit": "kW", "ts": ts, "value": value_kw}


def envelope(mrid: str, issued_at: str, rows: list[dict], method: str,
             devices: list[str], note: str = "") -> dict:
    """rows: [{ts, baseline_kw, down_kw, up_kw}] hourly, day-ahead."""
    return {"mrid": mrid, "issued_at": issued_at, "kind": "flex_envelope",
            "unit": "kW", "resolution": "PT1H", "method": method,
            "devices": devices, "rows": rows, "note": note}
