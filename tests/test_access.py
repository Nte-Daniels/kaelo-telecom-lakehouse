"""Access rules: which statements are needed for tables in a given state. Offline."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "governance"))
import access  # noqa: E402
import check_roles  # noqa: E402

G = "kaelo_dev.governance"
AUDITOR, FRAUD_LEAD = "auditor-id", "fraud@example.com"


def matching():
    """Tables that already follow every rule."""
    found = {
        "tables": {"silver.subscribers": "MATERIALIZED_VIEW", "silver.dealers_scd2": "STREAMING_TABLE",
                   "gold.dormant_sims": "MATERIALIZED_VIEW", "gold.leakage_daily": "MATERIALIZED_VIEW"},
        "columns": {("silver.subscribers", "msisdn_hash"), ("silver.subscribers", "segment"), ("silver.dealers_scd2", "dealer_name"),
                    ("gold.dormant_sims", "subscriber_id"), ("gold.leakage_daily", "question")},
        "functions": {name: body for name, (_, _, body) in access.FUNCTIONS.items()},
        "masks": {("silver.subscribers", "msisdn_hash"): "mask_number", ("silver.dealers_scd2", "dealer_name"): "mask_dealer_name",
                  ("gold.dormant_sims", "subscriber_id"): "mask_subscriber"},
        "filters": {"gold.leakage_daily": ("see_question", "question")},
        "members": {role: [] for role in (*access.ROLES, access.NIGHTLY)} | {access.AUDIT: [AUDITOR], access.FRAUD: [FRAUD_LEAD]},
        "tags": {("silver.subscribers", "msisdn_hash"): {"personal_data": "pseudonym"},
                 ("silver.dealers_scd2", "dealer_name"): {"personal_data": "business"},
                 ("gold.dormant_sims", "subscriber_id"): {"personal_data": "pseudonym"}},
    }
    found["tags"] |= {(t, None): {"question": access.TABLES[t][0], "owner": access.TABLES[t][1]} for t in found["tables"]}
    found["grants"] = {("CATALOG", "", "BROWSE", "account users")}
    for who, tables in {AUDITOR: list(found["tables"]), FRAUD_LEAD: ["gold.leakage_daily"]}.items():
        found["grants"].add(("CATALOG", "", "USE CATALOG", who))
        for table in tables:
            found["grants"] |= {("SCHEMA", table.split(".")[0], "USE SCHEMA", who), ("TABLE", table, "SELECT", who)}
    return found


class AccessTest(unittest.TestCase):
    def needed(self, found):
        self.assertEqual(access.mistakes(found), [])
        return [s for stage in access.changes("kaelo_dev", found) for group in stage for s in group]

    def test_nothing_to_do_when_everything_matches(self):
        self.assertEqual(self.needed(matching()), [])

    def test_a_number_in_another_table_is_masked_without_being_listed(self):
        found = matching()
        found["columns"].add(("gold.dormant_sims", "msisdn_hash"))
        self.assertEqual(self.needed(found), [
            f"ALTER MATERIALIZED VIEW kaelo_dev.gold.dormant_sims ALTER COLUMN msisdn_hash SET MASK {G}.mask_number",
            "ALTER MATERIALIZED VIEW kaelo_dev.gold.dormant_sims ALTER COLUMN msisdn_hash SET TAGS ('personal_data' = 'pseudonym')"])

    def test_bronze_is_masked_before_audit_may_open_it(self):
        found = matching()
        found["tables"]["bronze.crm_subscribers_raw"] = "STREAMING_TABLE"
        found["columns"] |= {("bronze.crm_subscribers_raw", c) for c in ("msisdn_hash", "_rescued_data", "Name")}
        needed = self.needed(found)
        masks = [i for i, s in enumerate(needed) if "SET MASK" in s]
        self.assertEqual(len(masks), 2)
        self.assertLess(max(masks), needed.index(f"GRANT SELECT ON TABLE kaelo_dev.bronze.crm_subscribers_raw TO `{AUDITOR}`"))
        self.assertFalse(any(FRAUD_LEAD in s for s in needed))

    def test_a_raw_phone_number_coming_back_in_bronze_stops_everything(self):
        found = matching()
        found["tables"]["bronze.crm_subscribers_raw"] = "STREAMING_TABLE"
        found["columns"].add(("bronze.crm_subscribers_raw", "MSISDN__c"))
        self.assertIn("MSISDN__c looks personal", " ".join(access.mistakes(found)))

    def test_a_removed_mask_and_filter_are_put_back(self):
        found = matching()
        del found["masks"]["silver.dealers_scd2", "dealer_name"]
        found["filters"] = {}
        self.assertEqual(self.needed(found), [
            f"ALTER STREAMING TABLE kaelo_dev.silver.dealers_scd2 ALTER COLUMN dealer_name SET MASK {G}.mask_dealer_name",
            f"ALTER MATERIALIZED VIEW kaelo_dev.gold.leakage_daily SET ROW FILTER {G}.see_question ON (question)"])

    def test_a_mask_and_a_tag_that_are_not_in_the_file_are_removed(self):
        found = matching()
        found["masks"]["silver.subscribers", "segment"] = "mask_number"
        found["tags"]["silver.subscribers", "segment"] = {"note": "x"}
        self.assertEqual(self.needed(found), ["ALTER MATERIALIZED VIEW kaelo_dev.silver.subscribers ALTER COLUMN segment DROP MASK",
                                              "ALTER MATERIALIZED VIEW kaelo_dev.silver.subscribers ALTER COLUMN segment UNSET TAGS ('note')"])

    def test_a_weakened_function_is_replaced(self):
        found = matching()
        found["functions"]["mask_number"] = "value"
        needed = self.needed(found)
        self.assertEqual(len(needed), 1)
        self.assertTrue(needed[0].startswith(f"CREATE OR REPLACE FUNCTION {G}.mask_number(value STRING)"))

    def test_permissions_that_are_not_in_the_file_are_taken_away(self):
        found = matching()
        found["grants"] |= {("SCHEMA", "silver", "SELECT", FRAUD_LEAD), ("VOLUME", "bronze.raw_landing", "READ VOLUME", "stranger")}
        self.assertEqual(self.needed(found), [f"REVOKE SELECT ON SCHEMA kaelo_dev.silver FROM `{FRAUD_LEAD}`",
                                              "REVOKE READ VOLUME ON VOLUME kaelo_dev.bronze.raw_landing FROM `stranger`"])

    def test_leaving_a_role_takes_everything_away_and_joining_gives_only_that_roles_tables(self):
        found = matching()
        found["members"][access.FRAUD] = ["newcomer"]
        needed = self.needed(found)
        self.assertEqual({s for s in needed if s.startswith("REVOKE")}, {
            f"REVOKE {p} FROM `{FRAUD_LEAD}`" for p in ("USE CATALOG ON CATALOG kaelo_dev", "USE SCHEMA ON SCHEMA kaelo_dev.gold", "SELECT ON TABLE kaelo_dev.gold.leakage_daily")})
        self.assertEqual({s for s in needed if s.startswith("GRANT")}, {
            f"GRANT {p} TO `newcomer`" for p in ("USE CATALOG ON CATALOG kaelo_dev", "USE SCHEMA ON SCHEMA kaelo_dev.gold", "SELECT ON TABLE kaelo_dev.gold.leakage_daily")})

    def test_the_nightly_identity_gets_its_rights_in_production_only(self):
        found = matching()
        found["members"][access.NIGHTLY] = ["nightly-id"]
        self.assertEqual(self.needed(found), [])
        tables = {"gold.leakage_daily", "silver.landing_audit"}
        found["tables"]["silver.landing_audit"] = "MATERIALIZED_VIEW"
        grants = {g[:3] for g in access.wanted_grants("kaelo_prod", found) if g[3] == "nightly-id"}
        self.assertEqual({name for kind, name, _ in grants if kind == "TABLE"}, tables)
        self.assertEqual({(name, p) for kind, name, p in grants if kind == "VOLUME"}, {
            (f"bronze.{v}", f"{a} VOLUME") for v in ("raw_landing", "brms_dropoff") for a in ("READ", "WRITE")})

    def test_protection_comes_before_permission(self):
        found = matching()
        found["masks"], found["grants"] = {}, set()
        needed = self.needed(found)
        self.assertLess(max(i for i, s in enumerate(needed) if "SET MASK" in s), min(i for i, s in enumerate(needed) if s.startswith("GRANT")))

    def test_what_nobody_has_thought_about_is_reported(self):
        found = matching()
        found["columns"].remove(("gold.dormant_sims", "subscriber_id"))
        found["tables"]["gold.new_table"] = "MATERIALIZED_VIEW"
        found["columns"].add(("gold.leakage_daily", "customer_name"))
        problems = " ".join(access.mistakes(found))
        for expected in ("gold.dormant_sims.subscriber_id has a rule", "gold.new_table isn't listed", "gold.leakage_daily.customer_name looks personal"):
            self.assertIn(expected, problems)

    def test_no_email_address_reaches_the_log(self):
        self.assertEqual(access.readable(f"GRANT SELECT ON TABLE a.b.c TO `{FRAUD_LEAD}`"), "GRANT SELECT ON TABLE a.b.c TO `<person>`")


class RoleCheckTest(unittest.TestCase):
    def test_only_a_refusal_counts_as_refused(self):
        self.assertTrue(check_roles.refused("[INSUFFICIENT_PERMISSIONS] Principal does not have SELECT on Table"))
        self.assertFalse(check_roles.refused("[TABLE_OR_VIEW_NOT_FOUND] The table cannot be found"))
        self.assertFalse(check_roles.refused([["1"]]))
        self.assertTrue(check_roles.refused("[COLUMN_MASKS_FEATURE_NOT_SUPPORTED.TIME_TRAVEL] Column mask policies are not supported"))


if __name__ == "__main__":
    unittest.main()
