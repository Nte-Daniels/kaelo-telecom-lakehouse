"""
Gives a new environment the CRM snapshots another one already landed.

  python src/ingestion/copy_crm_history.py --from kaelo_dev --to kaelo_prod

Salesforce only returns its current state, so past days can't be exported again:
the landed snapshots are the only record of when a dealer or plan changed. The
other sources keep their history, so they go through the normal exports instead.

Copies only snapshots that Silver accepted, each with its manifest, and never
replaces a file. The target's own audit judges them again.
"""
import argparse
import json
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor

from landing import databricks

SOURCES = ("crm_dealers", "crm_subscribers", "crm_activations")


def accepted_snapshots(catalog):
    warehouse = json.loads(databricks("warehouses", "list", "-o", "json"))[0]["id"]
    reply = json.loads(databricks("api", "post", "/api/2.0/sql/statements", "--json", json.dumps({
        "warehouse_id": warehouse, "wait_timeout": "50s", "on_wait_timeout": "CANCEL",
        "statement": f"SELECT source, file_name FROM {catalog}.silver.landing_audit "
                     "WHERE source LIKE 'crm%' AND status = 'ACCEPTED' ORDER BY 2"})))
    if reply["status"]["state"] != "SUCCEEDED":
        raise SystemExit(f"Could not read the audit of {catalog}: {reply['status']}")
    return reply["result"].get("data_array", [])


def copy_file(source, target):
    with tempfile.TemporaryDirectory() as tmp:
        local = os.path.join(tmp, "file")
        databricks("fs", "cp", source, local)
        databricks("fs", "cp", local, target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Copy accepted CRM snapshots to a new environment")
    parser.add_argument("--from", dest="old", required=True)
    parser.add_argument("--to", dest="new", required=True)
    args = parser.parse_args()
    old, new = (f"dbfs:/Volumes/{catalog}/bronze/raw_landing" for catalog in (args.old, args.new))

    for source in SOURCES:
        for folder in (f"crm/{source.removeprefix('crm_')}", f"manifests/{source}"):
            databricks("fs", "mkdir", f"{new}/{folder}")

    snapshots = accepted_snapshots(args.old)
    data = [f"crm/{source.removeprefix('crm_')}/{name}" for source, name in snapshots]
    manifests = [f"manifests/{source}/{name}" for source, name in snapshots]  # one snapshot per manifest, same name
    with ThreadPoolExecutor(4) as pool:
        for files in (data, manifests):  # manifests last, as in every delivery
            list(pool.map(lambda f: copy_file(f"{old}/{f}", f"{new}/{f}"), files))
    print(f"Copied {len(snapshots)} snapshots from {args.old} to {args.new}")
