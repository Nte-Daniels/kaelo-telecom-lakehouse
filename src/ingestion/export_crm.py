"""
Exports CRM data (subscribers, dealers, SIM activations) from Salesforce
to JSON files, uploaded to the Bronze Volume landing zone. Matches the
brief's stated CRM pattern: full daily extract.

Each object writes into its own subfolder (crm/dealers/, crm/subscribers/,
crm/activations/) rather than a shared flat crm/ folder — this gives each
object its own clean Auto Loader ingestion boundary in the Bronze DLT
pipeline, instead of three streams all scanning one shared directory
with filename-based filtering.
"""
import os
import subprocess
import json
import argparse
from datetime import date, datetime
from dotenv import load_dotenv
from simple_salesforce import Salesforce

load_dotenv()

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data_generation"))
from generate_all import get_salesforce_jwt_token

VOLUME_CRM_ROOT = "dbfs:/Volumes/kaelo_dev/bronze/raw_landing/crm"
LOCAL_TMP_DIR = "src/data_generation/output/crm_tmp"

# label -> (Salesforce object name, Volume subfolder name)
OBJECTS = {
    "dealers": ("NC_Dealer__c", "dealers"),
    "subscribers": ("NC_Subscriber__c", "subscribers"),
    "activations": ("NC_SIM_Activation__c", "activations"),
}

# Explicit field lists — Salesforce's FIELDS(ALL) shorthand requires a
# LIMIT <= 200, which doesn't work for a full extract at real record
# counts. Listing fields explicitly also means schema drift on the
# Salesforce side has to be handled deliberately, not silently absorbed.
FIELD_MAPS = {
    "NC_Dealer__c": [
        "Id", "Name", "Dealer_Name__c", "Dealer_Type__c", "LGA_Code__c",
        "State_Code__c", "Commission_Tier__c", "Commission_Rate__c",
        "Status__c", "Activation_Date__c",
    ],
    "NC_Subscriber__c": [
        "Id", "Name", "MSISDN__c", "Subscriber_Segment__c", "Tariff_Plan_ID__c",
        "Home_LGA_Code__c", "Home_State_Code__c", "Activation_Date__c",
        "Status__c", "Dealer_ID__c",
    ],
    "NC_SIM_Activation__c": [
        "Id", "Name", "Subscriber_ID__c", "Dealer_ID__c", "LGA_Code__c",
        "State_Code__c", "SIM_Type__c", "Activation_Commission_NGN__c",
        "Activation_Timestamp__c",
    ],
}


def export_object(sf, object_label: str, object_name: str, subfolder: str, target_date: date) -> bool:
    fields = ", ".join(FIELD_MAPS[object_name])
    result = sf.query(f"SELECT {fields} FROM {object_name}")
    all_records = list(result["records"])
    while not result.get("done", True):
        result = sf.query_more(result["nextRecordsUrl"], True)
        all_records.extend(result["records"])

    if not all_records:
        print(f"No {object_label} found — skipping")
        return False

    for r in all_records:
        r.pop("attributes", None)

    os.makedirs(LOCAL_TMP_DIR, exist_ok=True)
    filename = f"crm_{object_label}_{target_date.strftime('%Y%m%d')}.json"
    local_path = os.path.join(LOCAL_TMP_DIR, filename)

    with open(local_path, "w") as f:
        for r in all_records:
            f.write(json.dumps(r, default=str) + "\n")

    remote_path = f"{VOLUME_CRM_ROOT}/{subfolder}/{filename}"
    upload = subprocess.run(
        ["databricks", "fs", "cp", local_path, remote_path],
        capture_output=True, text=True,
    )
    os.remove(local_path)

    if upload.returncode != 0:
        print(f"FAILED to export {filename}: {upload.stderr.strip()}")
        return False

    print(f"Exported {filename} ({len(all_records)} records) -> {subfolder}/")
    return True


def export_crm_for_date(target_date: date) -> int:
    access_token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=access_token)

    success_count = 0
    for label, (obj_name, subfolder) in OBJECTS.items():
        if export_object(sf, label, obj_name, subfolder, target_date):
            success_count += 1
    return success_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, default=None,
                         help="Target date (YYYY-MM-DD). Defaults to today.")
    args = parser.parse_args()

    target_date = (
        datetime.strptime(args.date, "%Y-%m-%d").date()
        if args.date else date.today()
    )
    result = export_crm_for_date(target_date)
    print(f"CRM export complete: {result}/3 objects exported")