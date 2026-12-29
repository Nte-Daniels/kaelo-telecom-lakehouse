"""
Loads only the CRM data into Salesforce, without the network, recharge and billing data.

  python src/regenerate_crm_only.py               show what would be added and what differs, change nothing
  python src/regenerate_crm_only.py --load        add the missing records
  python src/regenerate_crm_only.py --overwrite   also reset records that differ. This undoes later changes such as
                                                  dealer terms and plans, and the next nightly run would record that as history
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "data_generation"))
from generate_all import build_crm, push_to_salesforce

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load the CRM data into Salesforce")
    parser.add_argument("--load", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    if args.overwrite and input("Reset every CRM record that differs? Production reads this CRM. Type 'overwrite' to continue: ") != "overwrite":
        sys.exit("Nothing changed")
    push_to_salesforce(build_crm(), overwrite=args.overwrite, dry_run=not (args.load or args.overwrite))
