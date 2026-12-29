"""Loading the CRM twice must not copy records or undo later changes. Offline, against a stand-in for Salesforce."""
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path[:0] = [ROOT, os.path.join(ROOT, "src", "data_generation")]
import cleanup_sf  # noqa: E402
import generate_all as g  # noqa: E402

RECORDS = [{"Name": f"DLR{n:04d}", "Rate__c": 5, "Start__c": "2026-01-02T10:00:00"} for n in range(1, 4)]


def stored(name, rate):
    return {"Id": f"id-{name}", "Name": name, "Rate__c": rate, "Start__c": "2026-01-02T10:00:00.000+0000"}


class FakeSalesforce:
    def __init__(self, *records, accepts=True):
        self.records, self.accepts, self.inserted, self.updated = list(records), accepts, [], []
        self.bulk = mock.Mock()
        self.bulk.NC_Dealer__c.insert = lambda batch: self.write(self.inserted, batch)
        self.bulk.NC_Dealer__c.update = lambda batch: self.write(self.updated, batch)

    def query_all(self, _):
        return {"records": self.records}

    def write(self, target, batch):
        target += [r["Name"] for r in batch]
        return [{"success": self.accepts, "errors": ["made up"]} for _ in batch]


class SalesforceLoadTest(unittest.TestCase):
    def load(self, sf, **options):
        with self.assertLogs(g.log):
            return g.load_object(sf, "NC_Dealer__c", RECORDS, **options)

    def test_adds_only_what_is_missing_and_keeps_later_changes(self):
        sf = FakeSalesforce(stored("DLR0001", 5.0), stored("DLR0002", 7.5))
        self.assertEqual(self.load(sf), 0)
        self.assertEqual((sf.inserted, sf.updated), (["DLR0003"], []))

    def test_overwrite_touches_only_records_that_differ(self):
        sf = FakeSalesforce(stored("DLR0001", 5.0), stored("DLR0002", 7.5), stored("DLR0003", 5.0))
        self.load(sf, overwrite=True)
        self.assertEqual((sf.inserted, sf.updated), ([], ["DLR0002"]))

    def test_dry_run_writes_nothing(self):
        sf = FakeSalesforce(stored("DLR0002", 7.5))
        self.load(sf, overwrite=True, dry_run=True)
        self.assertEqual((sf.inserted, sf.updated), ([], []))

    def test_refused_records_fail_the_load(self):
        self.assertEqual(self.load(FakeSalesforce(accepts=False)), 3)
        crm = dict.fromkeys(("dealers", "subscribers", "activations", "port_events"), RECORDS)
        with mock.patch.object(g, "Salesforce"), mock.patch.object(g, "get_salesforce_jwt_token", return_value=("", "")), \
             mock.patch.object(g, "load_object", return_value=1), self.assertRaises(RuntimeError):
            g.push_to_salesforce(crm)

    def test_cleanup_deletes_nothing_without_the_word(self):
        sf = mock.Mock()
        sf.query_all.return_value = {"records": [{"Id": "1"}]}
        with mock.patch.object(cleanup_sf, "Salesforce", return_value=sf), mock.patch("builtins.print"), \
             mock.patch.object(cleanup_sf, "get_salesforce_jwt_token", return_value=("", "")), \
             mock.patch("builtins.input", return_value="yes"), self.assertRaises(SystemExit):
            cleanup_sf.main()
        for name in cleanup_sf.OBJECTS:
            getattr(sf.bulk, name).delete.assert_not_called()


if __name__ == "__main__":
    unittest.main()
