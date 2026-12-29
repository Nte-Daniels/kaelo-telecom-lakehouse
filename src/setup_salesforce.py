"""
Creates the CRM objects and fields in a new Salesforce org.

Salesforce may delete a free developer org after 45 days without a login, so
the setup lives in code instead of being clicked together in Setup.

  python src/setup_salesforce.py --check   offline: compare with the generator and export
  python src/setup_salesforce.py           create everything in the org named in .env

Safe to run again: existing objects are updated and no records are touched.
Needs the login app and the SF_* values in .env first (test with test_jwt_auth.py).
"""
import argparse
import io
import os
import sys
import time
import zipfile
from xml.sax.saxutils import escape

from dotenv import load_dotenv
from simple_salesforce import Salesforce

load_dotenv()

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "data_generation"))
sys.path.insert(0, os.path.join(HERE, "ingestion"))
from generate_all import build_crm, get_salesforce_jwt_token

API_VERSION = "59.0"
PERMISSION_SET = "Kaelo_CRM_Access"


def text(length):
    return {"type": "Text", "length": length}


def number(precision, scale):
    return {"type": "Number", "precision": precision, "scale": scale}


# No field is Unique. The generator injects duplicate MSISDNs on purpose, and
# there are only five tariff plans. Dealer_ID__c and Subscriber_ID__c are plain
# text, not lookups, because they hold the parent's Name (DLR####, SUB######).
OBJECTS = {
    "NC_Dealer__c": {
        "label": "NC Dealer", "plural": "NC Dealers", "name_label": "Dealer ID",
        "fields": {
            "Dealer_Name__c": text(255),
            "Dealer_Type__c": text(20),
            "LGA_Code__c": text(50),
            "State_Code__c": text(5),
            "Commission_Tier__c": text(20),
            "Commission_Rate__c": number(5, 4),
            "Status__c": text(20),
            "Activation_Date__c": {"type": "Date"},
        },
    },
    "NC_Subscriber__c": {
        "label": "NC Subscriber", "plural": "NC Subscribers", "name_label": "Subscriber ID",
        "fields": {
            "MSISDN__c": text(20),
            "Subscriber_Segment__c": text(20),
            "Tariff_Plan_ID__c": text(20),
            "Home_LGA_Code__c": text(50),
            "Home_State_Code__c": text(5),
            "Activation_Date__c": {"type": "Date"},
            "Status__c": text(20),
            "Dealer_ID__c": text(20),
        },
    },
    "NC_SIM_Activation__c": {
        "label": "NC SIM Activation", "plural": "NC SIM Activations", "name_label": "Activation ID",
        "fields": {
            "Subscriber_ID__c": text(20),
            "Dealer_ID__c": text(20),
            "LGA_Code__c": text(50),
            "State_Code__c": text(5),
            "SIM_Type__c": text(20),
            "Activation_Commission_NGN__c": number(12, 2),
            "Activation_Timestamp__c": {"type": "DateTime"},
        },
    },
    "NC_Port_Event__c": {
        "label": "NC Port Event", "plural": "NC Port Events", "name_label": "Port Event ID",
        "fields": {
            "Subscriber_ID__c": text(20),
            "Direction__c": text(5),
            "Other_Network__c": text(20),
            "Status__c": text(20),
            "Requested_Date__c": {"type": "Date"},
            "Completed_Date__c": {"type": "Date"},
        },
    },
}


# ── Metadata package ──────────────────────────────────────────────────────────
def to_xml(tag, value):
    if isinstance(value, dict):
        value = "".join(to_xml(k, v) for k, v in value.items())
    elif isinstance(value, bool):
        value = str(value).lower()
    else:
        value = escape(str(value))
    return f"<{tag}>{value}</{tag}>"


def document(root, parts):
    body = "".join(to_xml(tag, value) for tag, value in parts)
    return (f'<?xml version="1.0" encoding="UTF-8"?>\n'
            f'<{root} xmlns="http://soap.sforce.com/2006/04/metadata">{body}</{root}>')


def object_xml(spec):
    parts = [("deploymentStatus", "Deployed")]
    for name, definition in spec["fields"].items():
        label = name.removesuffix("__c").replace("_", " ")
        parts.append(("fields", {"fullName": name, "label": label, "required": False, **definition}))
    parts += [
        ("label", spec["label"]),
        ("nameField", {"label": spec["name_label"], "type": "Text"}),
        ("pluralLabel", spec["plural"]),
        ("sharingModel", "ReadWrite"),
    ]
    return document("CustomObject", parts)


def permission_set_xml():
    """Fields created through the API are hidden from everyone, admins included,
    until something grants access. Without this, every insert would fail."""
    parts = [("fieldPermissions", {"editable": True, "field": f"{obj}.{field}", "readable": True})
             for obj, spec in OBJECTS.items() for field in spec["fields"]]
    parts.append(("label", "Kaelo CRM Access"))
    parts += [("objectPermissions", {
        "allowCreate": True, "allowDelete": True, "allowEdit": True, "allowRead": True,
        "modifyAllRecords": True, "object": obj, "viewAllRecords": True,
    }) for obj in OBJECTS]
    return document("PermissionSet", parts)


def package_files():
    types = [("types", {"members": obj, "name": "CustomObject"}) for obj in OBJECTS]
    types.append(("types", {"members": PERMISSION_SET, "name": "PermissionSet"}))
    files = {"package.xml": document("Package", types + [("version", API_VERSION)])}
    for obj, spec in OBJECTS.items():
        files[f"objects/{obj}.object"] = object_xml(spec)
    files[f"permissionsets/{PERMISSION_SET}.permissionset"] = permission_set_xml()
    return files


def package_zip():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for path, content in package_files().items():
            archive.writestr(path, content)
    buffer.seek(0)
    return buffer


# ── Offline check ─────────────────────────────────────────────────────────────
def check():
    """The generator, this setup and the export must agree on every field."""
    from export_crm import FIELD_MAPS

    crm = build_crm()
    records = {"NC_Dealer__c": crm["dealers"], "NC_Subscriber__c": crm["subscribers"],
               "NC_SIM_Activation__c": crm["activations"], "NC_Port_Event__c": crm["port_events"]}
    problems = []
    for obj, spec in OBJECTS.items():
        fields = spec["fields"]
        generated = {name for record in records[obj] for name in record} - {"Name"}
        exported = set(FIELD_MAPS[obj]) - {"Id", "Name"}
        for source, names in (("generator", generated), ("export", exported)):
            if names != set(fields):
                problems.append(f"{obj}: differs from the {source}: {sorted(names ^ set(fields))}")
        for name in generated & set(fields):
            values = [r[name] for r in records[obj] if r.get(name) is not None]
            definition = fields[name]
            if definition["type"] == "Text":
                longest = max(len(str(v)) for v in values)
                if longest > definition["length"]:
                    problems.append(f"{obj}.{name}: value of {longest} characters, limit {definition['length']}")
            elif definition["type"] == "Number":
                scale = definition["scale"]
                limit = 10 ** (definition["precision"] - scale)
                if any(abs(v) >= limit or round(v, scale) != v for v in values):
                    problems.append(f"{obj}.{name}: a value does not fit the number format")
        print(f"{obj}: {len(fields)} fields, {len(records[obj])} records compared")
    for problem in problems:
        print("FAIL", problem)
    print("FAILED" if problems else "PASS: generator, setup and export agree")
    return not problems


# ── Create in the org ─────────────────────────────────────────────────────────
def deploy(sf):
    # The library writes these values into XML as they are, so pass XML booleans.
    job = sf.deploy(package_zip(), sandbox=True, testLevel="NoTestRun", checkOnly="false",
                    ignoreWarnings="false", allowMissingFiles="false", autoUpdatePackage="false",
                    performRetrieve="false", purgeOnDelete="false", rollbackOnError="true", tests="")
    if not job["asyncId"]:
        raise SystemExit("Salesforce did not accept the package")
    deadline = time.time() + 300
    while time.time() < deadline:
        status = sf.checkDeployStatus(job["asyncId"])
        if status["state"] in ("Succeeded", "SucceededPartial", "Failed", "Canceled"):
            break
        time.sleep(3)
    else:
        raise SystemExit("Still running after 5 minutes. See Setup > Deployment Status")
    for error in status["deployment_detail"]["errors"]:
        print("FAIL", error["file"], error["message"])
    if status["state"] != "Succeeded":
        raise SystemExit(f"Deployment {status['state']}: nothing was changed")
    print("Objects, fields and permission set created")


def grant_access(sf):
    username = os.environ["SF_USERNAME"].replace("\\", "\\\\").replace("'", "\\'")
    user = sf.query(f"SELECT Id FROM User WHERE Username = '{username}'")["records"][0]["Id"]
    permission = sf.query(
        f"SELECT Id FROM PermissionSet WHERE Name = '{PERMISSION_SET}'")["records"][0]["Id"]
    assigned = sf.query("SELECT Id FROM PermissionSetAssignment "
                        f"WHERE AssigneeId = '{user}' AND PermissionSetId = '{permission}'")
    if not assigned["totalSize"]:
        sf.PermissionSetAssignment.create({"AssigneeId": user, "PermissionSetId": permission})
    print("Access granted to the API user")


def verify(sf):
    """Ask the org what it now has, instead of trusting the deployment message."""
    ok = True
    for obj, spec in OBJECTS.items():
        found = {f["name"]: f for f in getattr(sf, obj).describe()["fields"]}
        missing = [f for f in spec["fields"] if f not in found]
        read_only = [f for f in spec["fields"] if f in found and not found[f]["createable"]]
        unique = [f for f in spec["fields"] if f in found and found[f]["unique"]]
        if missing or read_only or unique:
            ok = False
            print(f"FAIL {obj}: missing {missing}, not writable {read_only}, unique {unique}")
        else:
            print(f"PASS {obj}: {len(spec['fields'])} fields visible, writable and not unique")
    return ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create the CRM objects in a Salesforce org")
    parser.add_argument("--check", action="store_true", help="compare offline, change nothing")
    args = parser.parse_args()

    if not check():
        sys.exit(1)
    if args.check:
        sys.exit(0)
    token, instance_url = get_salesforce_jwt_token()
    print("Org:", instance_url)
    sf = Salesforce(instance_url=instance_url, session_id=token, version=API_VERSION)
    deploy(sf)
    grant_access(sf)
    sys.exit(0 if verify(sf) else 1)
