"""
Adds the port requests to a CRM that was loaded before they existed (E4). A full regenerate includes them.

  python src/setup_salesforce.py                                    first, once: creates NC_Port_Event__c
  python src/data_generation/add_port_events.py                     show the three test cases, load nothing
  python src/data_generation/add_port_events.py --load              add the requests to Salesforce
  python src/data_generation/add_port_events.py --load --statuses   and mark the two test customers who left as PORTED_OUT

Loading twice changes nothing. --statuses waits for the release: production reads the same CRM.
"""
import argparse
import sys

from simple_salesforce import Salesforce

import generate_all as g


def load(sf, events):
    have = {r["Name"] for r in sf.query_all("SELECT Name FROM NC_Port_Event__c")["records"]}
    new = [e for e in events if e["Name"] not in have]
    results = sf.bulk.NC_Port_Event__c.insert(new) if new else []
    failed = [r for r in results if not r.get("success")]
    print(f"{len(new) - len(failed)} port events added, {len(have)} were there")
    if failed:
        sys.exit(f"{len(failed)} failed. First error: {failed[0].get('errors')}")


def close_accounts(sf, names):
    for name in names:
        record = sf.query(f"SELECT Id, Status__c FROM NC_Subscriber__c WHERE Name = '{name}'")["records"][0]
        sf.NC_Subscriber__c.update(record["Id"], {"Status__c": "PORTED_OUT"})
        print(f"{name}: {record['Status__c']} -> PORTED_OUT")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Add port-in and port-out requests to Salesforce")
    parser.add_argument("--load", action="store_true")
    parser.add_argument("--statuses", action="store_true")
    args = parser.parse_args()
    if args.statuses and not args.load:
        parser.error("--statuses needs --load")

    crm = g.build_crm()
    ported = crm["ground_truth"]["ported"]
    sales = {a["Subscriber_ID__c"]: a for a in crm["activations"]}
    for case, name in ported.items():
        sale, request = sales[name], [e for e in crm["port_events"] if e["Subscriber_ID__c"] == name][-1]
        print(f"{case:<9} {name}  sold by {sale['Dealer_ID__c']} on {sale['Activation_Timestamp__c'][:10]}, commission "
              f"₦{sale['Activation_Commission_NGN__c']}, port-out {request['Status__c']} {request['Completed_Date__c'] or ''}")
    print("Only 'left' stops counting as dormant.")
    if not args.load:
        sys.exit("Nothing loaded. Use --load to add them.")
    token, instance_url = g.get_salesforce_jwt_token()
    salesforce = Salesforce(instance_url=instance_url, session_id=token)
    load(salesforce, crm["port_events"])
    if args.statuses:
        close_accounts(salesforce, [ported["left"], ported["too_late"]])
