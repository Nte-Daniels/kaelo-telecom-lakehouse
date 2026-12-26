"""
Turns phone numbers into keyed hashes before they leave the source systems.

A plain hash hides nothing: there are only about 100 million possible Nigerian
mobile numbers, so anyone can hash them all and look one up. With HMAC, guessing
needs the secret key too, and the key never goes to Databricks.

Every source must use this function, or the same person gets two different hashes.
The result is still personal data under the NDPR: whoever has the key can link it.

  python src/ingestion/privacy.py --create-key     once per environment; saves a new key in .env

Keep a copy of the key in a password manager. Without it, new data can't be matched
to old data. Changing it means reloading every source.
"""
import argparse
import hashlib
import hmac
import os
import re
import secrets
import sys

from dotenv import dotenv_values, load_dotenv

load_dotenv()

KEY_NAME = "MSISDN_HASH_KEY"
ENV_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".env")


def international(msisdn):
    """0803 123 4567, +234 803 123 4567 and 2348031234567 all become 2348031234567."""
    digits = re.sub(r"[\s()+.-]", "", str(msisdn))
    if re.fullmatch(r"0\d{10}", digits):
        digits = "234" + digits[1:]
    if not re.fullmatch(r"[1-9]\d{7,14}", digits):
        raise ValueError("not a phone number")  # never say which: errors end up in logs
    return digits


def hash_msisdn(msisdn):
    key = os.getenv(KEY_NAME, "")
    if not re.fullmatch(r"[0-9a-f]{64}", key):
        raise RuntimeError(f"{KEY_NAME} is missing or invalid in .env. See src/ingestion/privacy.py")
    return hmac.new(bytes.fromhex(key), international(msisdn).encode(), hashlib.sha256).hexdigest()


def create_key(env_file=ENV_FILE):
    """Never replaces a key: every hash made with the old one would stop matching."""
    if dotenv_values(env_file).get(KEY_NAME):
        sys.exit(f"{KEY_NAME} already exists. Nothing changed.")
    with open(env_file, "a+", encoding="utf-8") as f:
        f.seek(0)
        text = f.read()
        f.write(("\n" if text and not text.endswith("\n") else "") + f"\n{KEY_NAME}={secrets.token_hex(32)}\n")
    print(f"{KEY_NAME} saved in .env. Copy it to your password manager.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create the secret key for phone number hashes")
    parser.add_argument("--create-key", action="store_true", required=True)
    parser.parse_args()
    create_key()
