"""
Gives GitHub Actions what the nightly run needs. Run it yourself, once, and again when the token expires.

  gh auth login                               once, to sign in to GitHub
  python scripts/set_github_secrets.py        shows what it will do, and asks before doing it
  python scripts/set_github_secrets.py --nightly    only the key of the nightly identity; leaves everything else alone

Reads .env and the Salesforce key file, creates two Databricks keys that last 90 days, and hands each value to
GitHub's encrypted secrets: a token with your own rights, for the deploy button, and a key for the limited identity
kaelo-nightly (scripts/create_roles.py), for the nightly run. Shows names only, never values, and writes nothing to disk.
"""
import configparser
import json
import os
import subprocess
import sys

from dotenv import dotenv_values

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
FROM_ENV = ["NEON_HOST", "NEON_DATABASE", "NEON_USER", "NEON_PASSWORD", "SF_CONSUMER_KEY", "SF_USERNAME", "MSISDN_HASH_KEY"]
DEFAULTS = {"NEON_PORT": "5432", "SF_LOGIN_URL": "https://login.salesforce.com"}
TOKEN_NAME = "kaelo github actions"
TOKEN_DAYS = 90
NIGHTLY = "kaelo-nightly"


def run(*command, value=None):
    done = subprocess.run(command, input=value, capture_output=True, text=True, encoding="utf-8", cwd=ROOT)
    if done.returncode:
        sys.exit(f"{' '.join(command[:3])} failed: {done.stderr.strip()}")
    return done.stdout


def agreed():
    return input("Type yes to go ahead: ").strip().lower() == "yes"


def set_nightly_key():
    found = [i for i in json.loads(run("databricks", "service-principals", "list", "-o", "json")) if i["displayName"] == NIGHTLY]
    if len(found) != 1:
        sys.exit(f"Expected one identity called {NIGHTLY}, found {len(found)}. Run scripts/create_roles.py first")
    proxy, identity = "service-principal-secrets-proxy", found[0]["id"]
    old = json.loads(run("databricks", proxy, "list", identity, "-o", "json")) or []
    key = json.loads(run("databricks", proxy, "create", identity, "--lifetime", f"{TOKEN_DAYS * 86400}s", "-o", "json"))
    run("gh", "secret", "set", "DATABRICKS_NIGHTLY_ID", value=found[0]["applicationId"])
    run("gh", "secret", "set", "DATABRICKS_NIGHTLY_KEY", value=key["secret"])
    print("  DATABRICKS_NIGHTLY_ID set\n  DATABRICKS_NIGHTLY_KEY set")
    for previous in old:  # only after the new one is in place
        run("databricks", proxy, "delete", identity, previous["id"])


def main():
    if "--nightly" in sys.argv:
        repo = json.loads(run("gh", "repo", "view", "--json", "nameWithOwner,visibility"))
        print(f"Repository: {repo['nameWithOwner']} ({repo['visibility'].lower()})")
        print(f"Creates a key for {NIGHTLY} that expires in {TOKEN_DAYS} days, replaces its last one, and stores it in GitHub.")
        if not agreed():
            sys.exit("Nothing changed.")
        set_nightly_key()
        print("Done.")
        return
    env = dotenv_values(os.path.join(ROOT, ".env"))
    missing = [name for name in [*FROM_ENV, "SF_PRIVATE_KEY_PATH"] if not env.get(name)]
    if missing:
        sys.exit(f"Missing in .env: {', '.join(missing)}")
    values = {name: env[name] for name in FROM_ENV} | {name: env.get(name) or default for name, default in DEFAULTS.items()}
    with open(os.path.join(ROOT, env["SF_PRIVATE_KEY_PATH"]), encoding="utf-8") as f:
        values["SF_PRIVATE_KEY"] = f.read().strip()
    config = configparser.ConfigParser()
    config.read(os.path.expanduser("~/.databrickscfg"))
    values["DATABRICKS_HOST"] = config["DEFAULT"]["host"]

    repo = json.loads(run("gh", "repo", "view", "--json", "nameWithOwner,visibility"))
    print(f"Repository: {repo['nameWithOwner']} ({repo['visibility'].lower()})")
    print(f"Secrets to set: {', '.join([*values, 'DATABRICKS_TOKEN', 'DATABRICKS_NIGHTLY_ID', 'DATABRICKS_NIGHTLY_KEY'])}")
    print(f"Also creates a Databricks token, '{TOKEN_NAME}', and a key for {NIGHTLY}. Both expire in {TOKEN_DAYS} days and replace the last ones.")
    if not agreed():
        sys.exit("Nothing changed.")

    for name, value in values.items():
        run("gh", "secret", "set", name, value=value)
        print(f"  {name} set")
    old = [t["token_id"] for t in json.loads(run("databricks", "tokens", "list", "-o", "json")) if t.get("comment") == TOKEN_NAME]
    token = json.loads(run("databricks", "tokens", "create", "--comment", TOKEN_NAME,
                           "--lifetime-seconds", str(TOKEN_DAYS * 86400), "-o", "json"))
    run("gh", "secret", "set", "DATABRICKS_TOKEN", value=token["token_value"])
    print("  DATABRICKS_TOKEN set")
    for token_id in old:  # only after the new one is in place
        run("databricks", "tokens", "delete", token_id)
    set_nightly_key()
    print(f"Done. Put a reminder in your calendar for {TOKEN_DAYS - 7} days from now to run this again.")


if __name__ == "__main__":
    main()
