"""
Changes four dealers in Salesforce, so the next CRM snapshot gives the dealer
history something to record (B12). Everything else in the org stays as it is.

  python src/data_generation/apply_dealer_changes.py          make the changes
  python src/data_generation/apply_dealer_changes.py --undo   put the generated values back

Then export the snapshot for the day after the data ends:
  python src/ingestion/export_crm.py --date 2026-02-11
"""
import argparse
import sys

from simple_salesforce import Salesforce

from generate_all import get_salesforce_jwt_token

# dealer: {field: (generated value, new value)}
CHANGES = {
    "DLR0113": {"Status__c": ("ACTIVE", "SUSPENDED")},                                               # flagged in Q3
    "DLR0010": {"Commission_Tier__c": ("GOLD", "STANDARD"), "Commission_Rate__c": (0.03, 0.02)},      # flagged in Q3
    "DLR0032": {"Commission_Tier__c": ("SILVER", "GOLD"), "Commission_Rate__c": (0.025, 0.03)},
    "DLR0064": {"LGA_Code__c": ("Surulere", "Ikeja")},
}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Change four dealers in Salesforce")
    parser.add_argument("--undo", action="store_true")
    args = parser.parse_args()

    token, instance_url = get_salesforce_jwt_token()
    sf = Salesforce(instance_url=instance_url, session_id=token)
    for name, changes in CHANGES.items():
        query = f"SELECT Id, {', '.join(changes)} FROM NC_Dealer__c WHERE Name = '{name}'"
        found = sf.query(query)["records"]
        if len(found) != 1:
            sys.exit(f"{name}: expected 1 record, found {len(found)}")
        for field, values in changes.items():
            if found[0][field] not in values:
                sys.exit(f"{name}: {field} is {found[0][field]}, not one of {values}. Stopped.")
        new = {field: values[0 if args.undo else 1] for field, values in changes.items()}
        sf.NC_Dealer__c.update(found[0]["Id"], new)
        after = sf.query(query)["records"][0]
        if any(after[field] != value for field, value in new.items()):
            sys.exit(f"{name}: the change did not take effect")
        print(f"{name}: {', '.join(f'{k} = {v}' for k, v in new.items())}")
