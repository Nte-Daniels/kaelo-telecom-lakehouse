"""Access rules: which statements are needed for tables in a given state. Offline."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "governance"))
import access  # noqa: E402

G = "kaelo_dev.governance"


def matching():
    """Tables that already follow every rule."""
    return {
        "tables": {"silver.subscribers": "MATERIALIZED_VIEW", "silver.dealers_scd2": "STREAMING_TABLE",
                   "gold.dormant_sims": "MATERIALIZED_VIEW", "gold.leakage_daily": "MATERIALIZED_VIEW"},
        "columns": {("silver.subscribers", "msisdn_hash"), ("silver.subscribers", "segment"), ("silver.dealers_scd2", "dealer_name"),
                    ("gold.dormant_sims", "subscriber_id"), ("gold.leakage_daily", "question")},
        "functions": {name: body for name, (_, _, body) in access.FUNCTIONS.items()},
        "masks": {("silver.subscribers", "msisdn_hash"): "mask_number", ("silver.dealers_scd2", "dealer_name"): "mask_dealer_name",
                  ("gold.dormant_sims", "subscriber_id"): "mask_subscriber"},
        "filters": {"gold.leakage_daily": ("see_question", "question")},
    }


class AccessTest(unittest.TestCase):
    def needed(self, found):
        functions, tables = access.changes("kaelo_dev", found)
        return functions + [s for todo in tables for s in todo]

    def test_nothing_to_do_when_everything_matches(self):
        self.assertEqual(self.needed(matching()), [])

    def test_a_new_table_with_a_number_is_masked_without_being_listed(self):
        found = matching()
        found["tables"]["gold.new_table"] = "MATERIALIZED_VIEW"
        found["columns"].add(("gold.new_table", "msisdn_hash"))
        self.assertEqual(self.needed(found), [
            f"ALTER MATERIALIZED VIEW kaelo_dev.gold.new_table ALTER COLUMN msisdn_hash SET MASK {G}.mask_number"])

    def test_a_removed_mask_and_filter_are_put_back(self):
        found = matching()
        del found["masks"]["silver.dealers_scd2", "dealer_name"]
        found["filters"] = {}
        self.assertEqual(self.needed(found), [
            f"ALTER STREAMING TABLE kaelo_dev.silver.dealers_scd2 ALTER COLUMN dealer_name SET MASK {G}.mask_dealer_name",
            f"ALTER MATERIALIZED VIEW kaelo_dev.gold.leakage_daily SET ROW FILTER {G}.see_question ON (question)"])

    def test_a_mask_that_is_not_in_the_file_is_removed(self):
        found = matching()
        found["masks"]["silver.subscribers", "segment"] = "mask_number"
        self.assertEqual(self.needed(found), ["ALTER MATERIALIZED VIEW kaelo_dev.silver.subscribers ALTER COLUMN segment DROP MASK"])

    def test_a_weakened_function_is_replaced(self):
        found = matching()
        found["functions"]["mask_number"] = "value"
        needed = self.needed(found)
        self.assertEqual(len(needed), 1)
        self.assertTrue(needed[0].startswith(f"CREATE OR REPLACE FUNCTION {G}.mask_number(value STRING)"))

    def test_a_rule_for_a_missing_column_stops_everything(self):
        found = matching()
        found["columns"].remove(("gold.dormant_sims", "subscriber_id"))
        with self.assertRaisesRegex(SystemExit, "gold.dormant_sims.subscriber_id"):
            self.needed(found)


if __name__ == "__main__":
    unittest.main()
