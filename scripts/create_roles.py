"""
Creates the four reading roles as groups, with one test identity in each, and GitHub's nightly identity in a group of its own.
Run once per workspace; running it again is safe.

  python scripts/create_roles.py

A test identity has no password or key, so nobody can sign in with it. The only way to use one is a job that runs
as it, and only the administrator who runs this script gets that right. src/governance/check_roles.py uses them
to prove what each role can and can't see. Creating them gives no access to any table: access.py does that.
kaelo-nightly has no key either until scripts/set_github_secrets.py makes one and hands it to GitHub.
"""
import json
import os
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path[:0] = [os.path.join(ROOT, "src", "silver"), os.path.join(ROOT, "src", "governance")]
from access import NIGHTLY, ROLES, sql  # noqa: E402
from check_silver import cli  # noqa: E402

RULES = "/api/2.0/preview/accounts/access-control/rule-sets"
MAY_RUN_AS = "roles/servicePrincipal.user"


def identity_in(role):
    return "kaelo-nightly" if role == NIGHTLY else role.replace("kaelo_", "kaelo-test-")


def main():
    groups = {g["displayName"]: g for g in cli("groups", "list", "--attributes", "displayName,members", "-o", "json")}
    identities = {i["displayName"]: i for i in cli("service-principals", "list", "-o", "json")}
    warehouse = cli("warehouses", "list", "-o", "json")[0]["id"]
    account = sql(warehouse, "SELECT account_id FROM system.billing.usage LIMIT 1")[0][0]
    for role in (*ROLES, NIGHTLY):
        name, made = identity_in(role), []
        if role not in groups:
            groups[role] = cli("groups", "create", "--display-name", role, "-o", "json")
            made.append("group")
        if name not in identities:
            identities[name] = cli("service-principals", "create", "--display-name", name, "--active", "-o", "json")
            made.append(f"identity {name}")
        identity = identities[name]
        if identity["id"] not in [m["value"] for m in groups[role].get("members", [])]:
            cli("api", "patch", f"/api/2.0/preview/scim/v2/Groups/{groups[role]['id']}", "--json", json.dumps({
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                "Operations": [{"op": "add", "value": {"members": [{"value": identity["id"]}]}}]}))
            made.append("membership")
        # Its creator manages an identity, but may not run jobs as it until that is granted too.
        rules_name = f"accounts/{account}/servicePrincipals/{identity['applicationId']}/ruleSets/default"
        rules = cli("api", "get", f"{RULES}?name={rules_name}&etag=")
        if MAY_RUN_AS not in [r["role"] for r in rules["grant_rules"]]:
            managers = next(r["principals"] for r in rules["grant_rules"] if r["role"] == "roles/servicePrincipal.manager")
            cli("api", "put", RULES, "--json", json.dumps({"name": rules_name, "rule_set": {
                "name": rules_name, "etag": rules["etag"],
                "grant_rules": rules["grant_rules"] + [{"role": MAY_RUN_AS, "principals": managers}]}}))
            made.append("right to run as it")
        print(f"{role}: {'created ' + ', '.join(made) if made else 'already complete'}")


if __name__ == "__main__":
    main()
