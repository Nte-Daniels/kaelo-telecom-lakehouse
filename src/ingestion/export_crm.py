"""
Exports dealers, subscribers, SIM activations and port events from Salesforce as full daily
snapshots, as the brief describes. Each object has its own folder, so each
Bronze table reads only its own files.

  python src/ingestion/export_crm.py                     snapshot dated yesterday (the state at close of day)
  python src/ingestion/export_crm.py --date 2026-02-10   the same current data with another snapshot date

Salesforce only returns its current state, so there is no recheck of earlier days.
Phone numbers are replaced by keyed hashes here, so raw numbers never reach Databricks.
"""
import json
import os
import sys

from dotenv import load_dotenv
from simple_salesforce import Salesforce

from landing import ExportError, Extract, run
from privacy import hash_msisdn

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "data_generation"))
from generate_all import get_salesforce_jwt_token

load_dotenv()

# label (also the folder) -> Salesforce object
OBJECTS = {
    "dealers": "NC_Dealer__c",
    "subscribers": "NC_Subscriber__c",
    "activations": "NC_SIM_Activation__c",
    "port_events": "NC_Port_Event__c",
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
    "NC_Port_Event__c": [
        "Id", "Name", "Subscriber_ID__c", "Direction__c", "Other_Network__c", "Status__c",
        "Requested_Date__c", "Completed_Date__c",
    ],
}


def fetch_object(sf, object_name):
    result = sf.query_all(f"SELECT {', '.join(FIELD_MAPS[object_name])} FROM {object_name} ORDER BY Name")
    records = result["records"]
    # A partial list would look like dealers and subscribers leaving.
    if len(records) != result["totalSize"]:
        raise ExportError(f"{object_name}: received {len(records)} of {result['totalSize']} records")
    return [{k: v for k, v in r.items() if k != "attributes"} for r in records]


def without_raw_numbers(subscribers):
    """Replaces MSISDN__c by msisdn_hash. A missing or impossible number gives no hash and is reported."""
    sent, unusable = [], []
    for record in subscribers:
        record = dict(record)
        number = record.pop("MSISDN__c")
        try:
            record["msisdn_hash"] = hash_msisdn(number) if number else None
        except ValueError:
            record["msisdn_hash"] = None
        if record["msisdn_hash"] is None:
            unusable.append(record["Name"])
        sent.append(record)
    if unusable:
        print(f"WARNING {len(unusable)} subscribers without a usable phone number: {', '.join(unusable[:20])}")
    return sent


def extract_day(day):
    token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=token)
    # All are read before any is sent, so one failure sends none of them.
    records = {label: fetch_object(sf, object_name) for label, object_name in OBJECTS.items()}
    records["subscribers"] = without_raw_numbers(records["subscribers"])
    return [[Extract(f"crm_{label}", f"crm/{label}", f"crm_{label}_{day:%Y%m%d}", "json",
                     [json.dumps(r, default=str) for r in rows])]
            for label, rows in records.items()]


if __name__ == "__main__":
    run(extract_day, "Export CRM snapshots", lookback=0)
