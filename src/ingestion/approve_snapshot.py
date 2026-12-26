"""
Approves a CRM snapshot that Silver held back because it shrank by more than 10%.
Use only after confirming with the CRM team that the drop is real.

  python src/ingestion/approve_snapshot.py --file crm_dealers_20260301__20260302T010500Z.json \\
      --by "Name" --reason "200 dealers closed after the Kano review"

Takes effect on the next Bronze and Silver run. It cannot approve a file whose
record count is wrong: that needs a new export.
"""
import argparse
import json
import os
import tempfile
from datetime import datetime, timezone

from landing import LANDING_ROOT, databricks

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Approve a CRM snapshot that shrank")
    parser.add_argument("--file", required=True)
    parser.add_argument("--by", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args()
    if not args.file.startswith("crm_"):
        parser.error("only CRM snapshots are held for shrinking")

    now = datetime.now(timezone.utc).replace(microsecond=0)
    entry = {"record_type": "APPROVAL", "file_name": args.file, "approved_by": args.by,
             "approval_reason": args.reason, "exported_at": now.isoformat()}
    folder = f"{LANDING_ROOT}/manifests/approvals"
    databricks("fs", "mkdir", folder)
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "approval.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")
        databricks("fs", "cp", path, f"{folder}/approval__{now:%Y%m%dT%H%M%SZ}.json")
    print(f"Approved {args.file}")
