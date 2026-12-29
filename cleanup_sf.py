# cleanup_sf.py
"""
Deletes every CRM record in Salesforce, before a full regenerate. Asks for confirmation.

Production reads the same CRM. An empty one fails the nightly export, and later changes
(dealer terms, plans, numbers that left) can't be brought back by the generator alone.
"""
import sys

from dotenv import load_dotenv
from simple_salesforce import Salesforce

load_dotenv()
from src.data_generation.generate_all import get_salesforce_jwt_token  # noqa: E402

OBJECTS = ["NC_Port_Event__c", "NC_SIM_Activation__c", "NC_Subscriber__c", "NC_Dealer__c"]


def main():
    access_token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=access_token)
    ids = {name: [{"Id": r["Id"]} for r in sf.query_all(f"SELECT Id FROM {name}")["records"]] for name in OBJECTS}
    for name, records in ids.items():
        print(f"{name}: {len(records)} records")
    if input("Delete all of them? Production reads this CRM. Type 'delete' to continue: ") != "delete":
        sys.exit("Nothing deleted")

    failed = 0
    for name, records in ids.items():
        if records:
            deleted = sum(bool(r.get("success")) for r in getattr(sf.bulk, name).delete(records))
            failed += len(records) - deleted
            print(f"{name}: deleted {deleted}/{len(records)}")
    if failed:
        sys.exit(f"{failed} records were not deleted")


if __name__ == "__main__":
    main()
