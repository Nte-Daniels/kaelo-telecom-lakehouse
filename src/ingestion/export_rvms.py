"""
Exports RVMS recharge events from Neon to daily files.

The brief describes a CDC feed. RVMS has no updated_at column, so this sends
whole days instead and resends a day if any record in it changed during the
3-day recheck. Older changes are not noticed (C11).

  python src/ingestion/export_rvms.py                     yesterday, plus changes in the 3 days before
  python src/ingestion/export_rvms.py --date 2026-02-10   one day
"""
import json

from landing import Extract, run
from neon import fetch_day

SQL = """
    SELECT event_id, op_type, msisdn_hash, event_type, voucher_pin_hash,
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


if __name__ == "__main__":
    run(extract_day, "Export RVMS recharge events")
