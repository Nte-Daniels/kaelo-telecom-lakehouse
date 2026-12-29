# test_sf_push.py
"""Checks the Salesforce login and compares the CRM with the generator. Changes nothing."""
from dotenv import load_dotenv

load_dotenv()
from src.data_generation.generate_all import build_crm, push_to_salesforce  # noqa: E402

if __name__ == "__main__":
    push_to_salesforce(build_crm(), dry_run=True)
    print("DONE, nothing written")
