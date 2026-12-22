# test_sf_push.py
from dotenv import load_dotenv
load_dotenv()

from src.data_generation.generate_all import build_crm, push_to_salesforce

crm = build_crm()

push_to_salesforce(crm["subscribers"][:20], crm["dealers"][:20], crm["activations"][:20])
print("DONE")