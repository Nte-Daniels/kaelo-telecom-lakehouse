"""Offline tests for phone number hashing. They use their own key, not the one in .env."""
import hashlib
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "ingestion"))
import privacy
from privacy import KEY_NAME, create_key, hash_msisdn

NUMBER = "08030000001"


class PrivacyTest(unittest.TestCase):
    def setUp(self):
        self.use_key("ab" * 32)

    def use_key(self, key):
        patch = mock.patch.dict(os.environ, {KEY_NAME: key})
        patch.start()
        self.addCleanup(patch.stop)

    def test_every_way_to_write_a_number_gives_one_hash(self):
        same = [NUMBER, "+2348030000001", "2348030000001", "0803 000 0001", "+234 (803) 000-0001"]
        self.assertEqual(len({hash_msisdn(n) for n in same}), 1)
        self.assertNotEqual(hash_msisdn(NUMBER), hash_msisdn("08030000002"))

    def test_hash_depends_on_the_key_and_is_not_a_plain_hash(self):
        first = hash_msisdn(NUMBER)
        for guess in (NUMBER, "2348030000001", "+2348030000001"):
            self.assertNotEqual(first, hashlib.sha256(guess.encode()).hexdigest())
        self.use_key("cd" * 32)
        self.assertNotEqual(first, hash_msisdn(NUMBER))

    def test_missing_or_weak_key_stops_everything(self):
        for key in ("", "secret", "ab" * 8):
            self.use_key(key)
            with self.assertRaises(RuntimeError):
                hash_msisdn(NUMBER)

    def test_bad_number_is_refused_without_repeating_it(self):
        for bad in ("", "0803", "nan", "None", "0803000000A"):
            with self.assertRaises(ValueError) as error:
                hash_msisdn(bad)
            self.assertEqual(str(error.exception), "not a phone number")

    def test_key_is_created_once_and_never_shown(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, ".env")
            with open(path, "w") as f:
                f.write("OTHER=1")  # no line break at the end
            with mock.patch("builtins.print") as shown:
                create_key(path)
            values = privacy.dotenv_values(path)
            self.assertEqual((values["OTHER"], len(values[KEY_NAME])), ("1", 64))
            self.assertNotIn(values[KEY_NAME], str(shown.call_args_list))
            with self.assertRaises(SystemExit):
                create_key(path)
            self.assertEqual(privacy.dotenv_values(path), values)

    def test_crm_export_sends_no_raw_number(self):
        from export_crm import without_raw_numbers
        records = [{"Name": "SUB1", "MSISDN__c": NUMBER}, {"Name": "SUB2", "MSISDN__c": None}, {"Name": "SUB3", "MSISDN__c": "bad"}]
        with mock.patch("builtins.print") as shown:
            sent = without_raw_numbers(records)
        self.assertEqual([r["msisdn_hash"] for r in sent], [hash_msisdn(NUMBER), None, None])
        self.assertNotIn("MSISDN__c", json.dumps(sent))
        self.assertIn("SUB2, SUB3", str(shown.call_args_list))  # named by ID, so someone can fix them


if __name__ == "__main__":
    unittest.main()
