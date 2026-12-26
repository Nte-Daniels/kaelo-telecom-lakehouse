"""
Offline tests for the export safeguards. The Databricks CLI is replaced by a
fake, so nothing leaves this machine.

  python -m unittest discover -s tests -p "test_landing.py"
"""
import json
import os
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src", "ingestion"))
import landing
from landing import Extract, ExportError

DAY = date(2026, 2, 10)


class FakeVolume:
    """Remembers uploaded files in order, and can refuse some of them."""

    def __init__(self):
        self.files, self.refuse = {}, None

    def __call__(self, command, action, *args):
        if action == "cp":
            source, target = args
            if self.refuse and self.refuse in target:
                raise ExportError("simulated network error")
            assert target not in self.files, "an existing file must never be overwritten"
            with open(source, encoding="utf-8") as f:
                self.files[target] = f.read()
        elif action == "ls":
            return "\n".join(p.rsplit("/", 1)[1] for p in self.files if p.rsplit("/", 1)[0] == args[0])
        elif action == "cat":
            return self.files[args[0]]
        return ""

    def named(self, text):
        return [p for p in self.files if text in p]


def hours(counts):
    return [Extract("nos", "nos", f"nos_events_{DAY:%Y%m%d}_{h:02d}", "json",
                    [json.dumps({"id": f"{h}-{i}"}) for i in range(n)], hour=h) for h, n in enumerate(counts)]


class LandingTest(unittest.TestCase):
    def setUp(self):
        self.volume = FakeVolume()
        settings = mock.patch.dict(os.environ, {"KAELO_DAYS_BEHIND": "", "BRMS_DROP_FOLDER": ""})  # not this machine's .env
        settings.start()
        self.addCleanup(settings.stop)
        self.clock = datetime(2026, 2, 11, 1, 0, tzinfo=timezone.utc)
        clock = mock.Mock(wraps=datetime)
        clock.now.side_effect = self.tick
        for name, value in (("databricks", self.volume), ("datetime", clock)):
            patch = mock.patch.object(landing, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def tick(self, tz=None):
        self.clock += timedelta(seconds=1)
        return self.clock

    def run_export(self, extract, *args, **kwargs):
        with mock.patch.object(sys, "argv", ["export", *args]), self.assertRaises(SystemExit) as end:
            landing.run(extract, "test", **kwargs)
        return end.exception.code

    def test_manifest_goes_last_and_counts_match(self):
        landing.land(hours([2, 0, 3]), DAY)
        self.assertIn("/manifests/", list(self.volume.files)[-1])
        entries = [json.loads(l) for l in self.volume.files[self.volume.named("/manifests/")[0]].splitlines()]
        self.assertEqual([e["record_count"] for e in entries], [2, 0, 3])
        self.assertIsNone(entries[1]["file_name"])  # quiet hour: listed, but no file
        self.assertEqual(len(self.volume.named("/nos/nos_events")), 2)

    def test_failed_upload_leaves_no_manifest_and_exits_1(self):
        self.volume.refuse = "_02__"
        self.assertEqual(self.run_export(lambda day: [hours([2, 1, 3])], "--date", str(DAY)), 1)
        self.assertEqual(self.volume.named("/manifests/"), [])

    def test_success_exits_0_and_rerun_sends_nothing(self):
        extract = lambda day: [hours([2, 1])]
        self.assertEqual(self.run_export(extract, "--date", str(DAY)), 0)
        before = len(self.volume.files)
        self.assertEqual(self.run_export(extract, "--date", str(DAY)), 0)
        self.assertEqual(len(self.volume.files), before)

    def test_resend_replaces_a_damaged_file(self):
        extract = lambda day: [hours([2, 1])]
        self.run_export(extract, "--date", str(DAY))
        self.assertEqual(self.run_export(extract, "--date", str(DAY), "--resend"), 0)
        self.assertEqual(len(self.volume.named("_00__")), 2)
        self.assertEqual(self.run_export(extract, "--resend"), 2)  # never the whole window by accident

    def test_late_event_resends_only_its_hour(self):
        landing.land(hours([2, 1]), DAY)
        self.assertEqual(landing.land(hours([2, 2]), DAY), 1)
        self.assertEqual(len(self.volume.named("_00__")), 1)
        self.assertEqual(len(self.volume.named("_01__")), 2)
        self.assertEqual(landing.land(hours([2, 2]), DAY), 0)

    def test_changed_value_is_noticed_but_row_order_is_not(self):
        def bills(*lines):
            return [Extract("brms", "brms", "brms_billing_20260210", "txt", list(lines), header="id|ngn")]
        landing.land(bills("a|1", "b|2"), DAY)
        self.assertEqual(landing.land(bills("b|2", "a|1"), DAY), 0)
        self.assertEqual(landing.land(bills("a|1", "b|9"), DAY), 1)

    def test_empty_day_fails(self):
        self.assertEqual(self.run_export(lambda day: [hours([0, 0])], "--date", str(DAY)), 1)

    def test_one_bad_day_does_not_stop_the_others(self):
        def extract(day):
            if day == DAY:
                raise RuntimeError("source down")
            return [hours([1])]
        code = self.run_export(extract, "--backfill-start", "2026-02-09", "--backfill-end", "2026-02-11")
        self.assertEqual(code, 1)
        self.assertEqual(len(self.volume.named("/manifests/")), 2)

    def test_scheduled_run_takes_yesterday_and_rechecks_three_days(self):
        seen = []
        self.run_export(lambda day: seen.append(day) or [hours([1])])
        self.assertEqual(seen, [date(2026, 2, 7), date(2026, 2, 8), date(2026, 2, 9), date(2026, 2, 10)])

    def deliver(self, day, sent):
        self.volume.files[f"{landing.LANDING_ROOT}/manifests/rvms/rvms_{day:%Y%m%d}__{sent:%Y%m%dT%H%M%SZ}.json"] = ""

    def test_old_day_is_found_only_if_changed_after_its_last_delivery(self):
        sent = datetime(2026, 2, 1, 2, 0, tzinfo=timezone.utc)
        untouched, corrected, resent, never_sent, during = (date(2026, 1, d) for d in (10, 11, 12, 13, 14))
        for day in (untouched, corrected, resent, during):
            self.deliver(day, sent)
        self.deliver(resent, sent + timedelta(days=5))
        changes = {untouched: sent - timedelta(days=9), corrected: sent + timedelta(days=2),
                   resent: sent + timedelta(days=2), never_sent: sent - timedelta(days=9),
                   during: sent - timedelta(minutes=5)}  # saved while that day was being read
        self.assertEqual(landing.days_changed_since_delivery("rvms", changes), [corrected, never_sent, during])

    def test_scheduled_run_also_sends_older_changed_days(self):
        seen = []
        extract = lambda day: seen.append(day) or [hours([1])]
        old = date(2026, 1, 20)
        self.assertEqual(self.run_export(extract, changed_days=lambda: [old, date(2026, 2, 9)]), 0)
        self.assertEqual(seen, [old] + [date(2026, 2, d) for d in (7, 8, 9, 10)])
        seen.clear()
        self.run_export(extract, "--date", str(DAY), changed_days=lambda: [old])
        self.assertEqual(seen, [DAY])  # a named day means that day only

    def test_failed_search_for_changes_is_reported_but_recent_days_still_go(self):
        def broken():
            raise RuntimeError("source down")
        self.assertEqual(self.run_export(lambda day: [hours([1])], changed_days=broken), 1)
        self.assertEqual(len(self.volume.named("/manifests/")), 4)

    def test_yesterday_uses_lagos_time(self):
        # 23:30 UTC on the 10th is already 00:30 on the 11th in Lagos
        self.assertEqual(landing.yesterday(datetime(2026, 2, 10, 23, 30, tzinfo=timezone.utc)), DAY)

    def test_days_behind_moves_the_whole_window(self):
        seen = []
        with mock.patch.dict(os.environ, {"KAELO_DAYS_BEHIND": "315"}):
            now = datetime(2026, 12, 27, 1, 20, tzinfo=timezone.utc)  # 02:20 in Lagos
            self.assertEqual(landing.yesterday(now), date(2026, 2, 14))
            self.clock = now
            self.run_export(lambda day: seen.append(day) or [hours([1])])
        self.assertEqual(seen, [date(2026, 2, d) for d in (11, 12, 13, 14)])

    def test_wrong_days_behind_stops_the_run(self):
        for value in ("-3", "315 days", "1.5"):
            with mock.patch.dict(os.environ, {"KAELO_DAYS_BEHIND": value}), self.assertRaises(ExportError):
                landing.yesterday()

    def test_billing_file_is_collected_from_the_drop_folder(self):
        import export_brms
        with mock.patch.object(export_brms, "databricks", self.volume):
            self.assertEqual(export_brms.extract_day(DAY)[0][0].lines, [])  # not delivered yet
            self.volume.files[f"{landing.brms_drop_folder()}/brms_billing_20260210.txt"] = "id|ngn\na|1\nb|2\n"
            bills = export_brms.extract_day(DAY)[0][0]
        self.assertEqual((bills.header, bills.lines), ("id|ngn", ["a|1", "b|2"]))

    def test_unreadable_drop_folder_is_an_error_not_an_empty_day(self):
        import export_brms
        with mock.patch.object(export_brms, "databricks", side_effect=ExportError("no permission")):
            self.assertEqual(self.run_export(export_brms.extract_day), 1)

    def test_partial_salesforce_result_is_refused(self):
        from export_crm import fetch_object
        sf = mock.Mock()
        sf.query_all.return_value = {"totalSize": 150, "records": [{"Id": "1", "attributes": {}}] * 75}
        with self.assertRaisesRegex(ExportError, "75 of 150"):
            fetch_object(sf, "NC_Dealer__c")


if __name__ == "__main__":
    unittest.main()
