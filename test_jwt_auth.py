# test_jwt_auth.py
from dotenv import load_dotenv
load_dotenv()

from src.data_generation.generate_all import get_salesforce_jwt_token

access_token, instance_url = get_salesforce_jwt_token()
print("SUCCESS")
print("Instance URL:", instance_url)
print("Token (first 20 chars):", access_token[:20], "...")