"""
Regenerates and re-pushes only the CRM data (subscribers, dealers,
activations) to Salesforce — skips network events, recharge events, and
billing generation entirely, since those are unaffected by the
LGA_Code__c truncation fix and take significantly longer to generate.

Run this after:
  1. Widening LGA_Code__c / Home_LGA_Code__c fields in Salesforce
  2. Removing the lga[:10] truncation in generate_all.py
  3. Cleaning existing CRM data via cleanup_sf.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "data_generation"))
from generate_all import generate_subscribers, generate_dealers, generate_activations, push_to_salesforce

if __name__ == "__main__":
    subscribers = generate_subscribers()
    dealers = generate_dealers()
    activations = generate_activations(subscribers, dealers)

    push_to_salesforce(subscribers, dealers, activations)

    print("CRM-only regeneration and push complete.")