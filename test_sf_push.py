# test_sf_push.py
from dotenv import load_dotenv
load_dotenv()

from src.data_generation.generate_all import generate_subscribers, generate_dealers, generate_activations, push_to_salesforce

subscribers = generate_subscribers()[:20]
dealers = generate_dealers()[:20]
activations = generate_activations(subscribers, dealers)[:20]

push_to_salesforce(subscribers, dealers, activations)
print("DONE")