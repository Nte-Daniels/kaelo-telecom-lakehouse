# cleanup_sf.py
from dotenv import load_dotenv
load_dotenv()
from src.data_generation.generate_all import get_salesforce_jwt_token
from simple_salesforce import Salesforce

access_token, instance_url = get_salesforce_jwt_token()
sf = Salesforce(instance_url=instance_url, session_id=access_token)

for obj_name in ["NC_Port_Event__c", "NC_SIM_Activation__c", "NC_Subscriber__c", "NC_Dealer__c"]:
    records = sf.query_all(f"SELECT Id FROM {obj_name}")["records"]
    ids = [{"Id": r["Id"]} for r in records]
    if ids:
        result = getattr(sf.bulk, obj_name).delete(ids)
        deleted = len([r for r in result if r.get("success")])
        print(f"{obj_name}: deleted {deleted}/{len(ids)}")
    else:
        print(f"{obj_name}: nothing to delete")