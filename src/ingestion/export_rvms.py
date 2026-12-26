"""
Exports RVMS recharge events from Neon to daily files.

The brief describes a CDC feed. This sends whole days instead, and sends a day
again when any top-up in it changed after its last delivery, however old it is.
RVMS stamps updated_at itself (see generate_all.py), and marks a reversed top-up
as DELETE. voucher_pin_hash is left out, because nothing uses it. A row physically removed from RVMS would not be noticed.

  python src/ingestion/export_rvms.py                     yesterday, plus every older day that changed
  python src/ingestion/export_rvms.py --date 2026-02-10   one day
"""
import json

from landing import Extract, days_changed_since_delivery, run
from neon import fetch, fetch_day

SQL = """
    SELECT event_id, op_type, msisdn_hash, event_type,
           redemption_cell_id, amount_ngn, bundle_type, event_date,
           event_ts, state_code
    FROM ncon_rvms.recharge_events
    WHERE event_ts >= %s AND event_ts < %s
    ORDER BY event_ts, event_id
"""


def extract_day(day):
    lines = []
    for row in fetch_day(SQL, day):
        row["event_date"] = str(row["event_date"])
        row["event_ts"] = row["event_ts"].isoformat()
        if row["amount_ngn"] is not None:
            row["amount_ngn"] = float(row["amount_ngn"])
        lines.append(json.dumps(row, default=str))
    return [[Extract("rvms", "rvms", f"rvms_events_{day:%Y%m%d}", "json", lines)]]


def changed_days():
    rows = fetch("SELECT event_ts::date AS day, max(updated_at) AS changed FROM ncon_rvms.recharge_events GROUP BY 1")
    return days_changed_since_delivery("rvms", {row["day"]: row["changed"] for row in rows})


if __name__ == "__main__":
    run(extract_day, "Export RVMS recharge events", changed_days=changed_days)
