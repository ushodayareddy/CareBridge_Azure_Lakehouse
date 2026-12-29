"""Isolated synthetic Mission E tests. No team data or database is modified."""

from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import json
import subprocess
import sys
import unittest

from quality import validate_batch, reconcile_batch, evaluate_gate, scorecards
from quality.run_batch import read_directory, run

FIXTURE = Path(__file__).parent / "fixtures" / "mission_e"
NOW = datetime(2025, 2, 1, tzinfo=timezone.utc)


class MissionETest(unittest.TestCase):
    def setUp(self):
        self.source, self.files = read_directory(FIXTURE)
        self.statuses = json.loads((FIXTURE / "statuses.json").read_text(encoding="utf-8"))

    def validate(self, source=None, **kwargs):
        return validate_batch(self.source if source is None else source, "TEST_BATCH", source_files=self.files,
                              status_values=self.statuses, as_of=NOW, **kwargs)

    def rules(self, result):
        return {i.rule for i in result.issues()}

    def test_clean_batch_and_weighted_scorecard(self):
        result = self.validate()
        recon = reconcile_batch(result, deepcopy(self.source))
        gate = evaluate_gate(result, recon)
        cards = scorecards(result, recon, gate)
        self.assertTrue(gate.publish_allowed)
        self.assertEqual(len(cards["datasets"]), 6)
        self.assertEqual(cards["batch"]["total_records"], sum(map(len, self.source.values())))
        self.assertEqual(cards["batch"]["acceptance_pct"], 100)
        self.assertEqual(recon["billing"].source_financial_totals["net_amount"], 90)

    def test_null_and_duplicate_keys_for_all_datasets(self):
        keys = {"patients": "patient_id", "clinics": "clinic_id", "appointments": "appointment_id",
                "visits": "visit_id", "billing": "bill_id", "payments": "payment_id"}
        for name, key in keys.items():
            with self.subTest(dataset=name):
                source = deepcopy(self.source)
                duplicate = deepcopy(source[name][0])
                missing = deepcopy(duplicate)
                missing[key] = "  "
                source[name].extend([duplicate, missing])
                result = self.validate(source)
                self.assertEqual(result.datasets[name].duplicate_count, 1)
                self.assertIn("required_" + key, self.rules(result))
                self.assertIn("duplicate_key", self.rules(result))
                self.assertFalse(evaluate_gate(result, reconcile_batch(result, self.source)).publish_allowed)

    def test_foreign_keys_and_visit_consistency(self):
        cases = [("appointments", "patient_id"), ("appointments", "clinic_id"),
                 ("visits", "appointment_id"), ("visits", "patient_id"), ("visits", "clinic_id"),
                 ("billing", "visit_id"), ("payments", "bill_id")]
        for name, column in cases:
            with self.subTest(dataset=name, column=column):
                source = deepcopy(self.source)
                source[name][0][column] = "MISSING_TEST"
                self.assertIn("missing_reference_" + column, self.rules(self.validate(source)))
        source = deepcopy(self.source)
        source["visits"][0]["patient_id"] = "P_TEST_02"
        self.assertIn("appointment_mismatch_patient_id", self.rules(self.validate(source)))

    def test_financial_checks_and_quarantine(self):
        source = deepcopy(self.source)
        source["billing"][0].update(gross_amount="-1", discount_amount="2", net_amount="-5")
        source["payments"][0]["payment_amount"] = "NaN"
        result = self.validate(source)
        self.assertTrue({"negative_gross_amount", "negative_net_amount", "discount_exceeds_gross",
                         "net_mismatch", "invalid_payment_amount"}.issubset(self.rules(result)))
        rejected = result.rejected_records()
        self.assertEqual({r["dataset"] for r in rejected}, {"billing", "payments"})
        self.assertTrue(all(r["batch_id"] == "TEST_BATCH" and r["source_file"] and r["reason"] for r in rejected))
        self.assertEqual(source["billing"][0]["gross_amount"], "-1")

    def test_financial_tolerance_and_negative_discount(self):
        source = deepcopy(self.source)
        source["billing"][0]["net_amount"] = "90.01"
        self.assertIn("net_mismatch", self.rules(self.validate(source)))
        self.assertNotIn("net_mismatch", self.rules(self.validate(source, financial_tolerance="0.01")))
        source["billing"][0]["discount_amount"] = "-1"
        self.assertIn("negative_discount_amount", self.rules(self.validate(source)))
        with self.assertRaises(ValueError):
            self.validate(financial_tolerance="-0.01")

    def test_offsetting_billing_differences_do_not_hide_mismatches(self):
        source = deepcopy(self.source)
        second = deepcopy(source["billing"][0])
        second.update(bill_id="B_TEST_02", gross_amount="200.00", net_amount="190.00")
        source["billing"].append(second)
        result = self.validate(source)
        target = deepcopy(source)
        target["billing"][0]["net_amount"] = "190.00"
        target["billing"][1]["net_amount"] = "90.00"
        report = reconcile_batch(result, target)["billing"]
        self.assertEqual(report.financial_difference["net_amount"], 0)
        self.assertEqual(report.status, "FAIL")

    def test_dates_status_and_required_business_fields(self):
        source = deepcopy(self.source)
        source["patients"][0].update(date_of_birth="2026-01-01", registration_date="bad")
        source["visits"][0]["visit_datetime"] = "2026-01-01T00:00:00Z"
        source["appointments"][0].update(appointment_status="UNKNOWN", booking_channel="")
        source["billing"][0]["updated_at"] = "2025-99-01T00:00:00Z"
        rules = self.rules(self.validate(source))
        self.assertTrue({"future_date_of_birth", "invalid_registration_date", "future_visit_datetime",
                         "invalid_status", "required_booking_channel", "invalid_updated_at"}.issubset(rules))

    def test_warning_late_and_format_do_not_reject(self):
        source = deepcopy(self.source)
        source["patients"][1]["updated_at"] = "2025-01-05 08:00:00Z"
        watermark = datetime(2025, 1, 5, 9, tzinfo=timezone.utc)
        result = self.validate(source, watermark=watermark)
        self.assertIn("timestamp_format_updated_at", self.rules(result))
        self.assertIn("late_arrival", self.rules(result))
        self.assertEqual(result.datasets["patients"].late_count, 2)
        self.assertFalse(result.rejected_records())
        self.assertTrue(evaluate_gate(result, reconcile_batch(result, source)).publish_allowed)

    def test_missing_status_contract_and_dataset_block(self):
        result = validate_batch({k: v for k, v in self.source.items() if k != "clinics"}, "TEST_BATCH", as_of=NOW)
        self.assertTrue({"dataset_missing", "status_contract_missing"}.issubset(self.rules(result)))
        self.assertFalse(evaluate_gate(result, reconcile_batch(result, self.source)).publish_allowed)

    def test_reconciliation_keys_financial_and_missing_targets(self):
        result = self.validate()
        target = deepcopy(self.source)
        target["patients"][0]["patient_id"] = "OTHER_TEST"
        target["billing"][0]["net_amount"] = "91.00"
        del target["payments"]
        recon = reconcile_batch(result, target)
        self.assertEqual([recon[n].status for n in ("patients", "billing", "payments")], ["FAIL"] * 3)
        self.assertEqual(recon["billing"].financial_difference["net_amount"], -1)
        self.assertFalse(evaluate_gate(result, recon).publish_allowed)

    def test_rejected_duplicate_and_documented_filter_accounting(self):
        source = deepcopy(self.source)
        source["patients"].append(deepcopy(source["patients"][0]))
        result = self.validate(source)
        targets = deepcopy(self.source)
        targets["patients"] = targets["patients"][:1]
        recon = reconcile_batch(result, targets, documented_filters={"patients": {"P_TEST_02": "Test-only scope"}})
        patient = recon["patients"]
        self.assertEqual((patient.source_count, patient.target_count, patient.rejected_count,
                          patient.duplicate_count, patient.filtered_count, patient.status), (3, 1, 1, 1, 1, "PASS"))
        self.assertFalse(evaluate_gate(result, recon).publish_allowed)
        with self.assertRaises(ValueError):
            reconcile_batch(result, targets, documented_filters={"patients": {"UNKNOWN": "reason"}})

    def test_corrected_rerun_and_partial_failure(self):
        bad = deepcopy(self.source)
        bad["billing"][0]["net_amount"] = "91.00"
        first = self.validate(bad)
        self.assertFalse(evaluate_gate(first, reconcile_batch(first, self.source)).publish_allowed)
        corrected = self.validate(self.source)
        self.assertTrue(evaluate_gate(corrected, reconcile_batch(corrected, self.source)).publish_allowed)
        self.assertEqual(len(corrected.datasets["billing"].accepted_rows), 1)
        incomplete = {k: v for k, v in self.source.items() if k != "billing"}
        self.assertFalse(evaluate_gate(corrected, reconcile_batch(corrected, incomplete)).publish_allowed)
        self.assertTrue(evaluate_gate(corrected, reconcile_batch(corrected, self.source)).publish_allowed)

    def test_batch_identity_and_stale_reconciliation(self):
        first = self.validate()
        old_recon = reconcile_batch(first, self.source)
        rerun = self.validate()
        self.assertFalse(evaluate_gate(rerun, old_recon).publish_allowed)
        source = deepcopy(self.source)
        source["patients"][0]["batch_id"] = "OTHER_BATCH"
        result = self.validate(source)
        self.assertIn("batch_mismatch", self.rules(result))
        target = deepcopy(self.source)
        target["patients"][0]["batch_id"] = "OTHER_BATCH"
        self.assertEqual(reconcile_batch(first, target)["patients"].status, "FAIL")

    def test_incremental_parent_references(self):
        source = deepcopy(self.source)
        source["patients"] = []
        source["clinics"] = []
        without = self.validate(source)
        self.assertIn("missing_reference_patient_id", self.rules(without))
        with_snapshot = self.validate(source, reference_datasets={"patients": self.source["patients"],
                                                               "clinics": self.source["clinics"]})
        self.assertTrue(evaluate_gate(with_snapshot, reconcile_batch(with_snapshot, source)).publish_allowed)
        with self.assertRaises(ValueError):
            self.validate(source, reference_datasets={"patients": self.source["patients"] * 2})

    def test_reporting_safe_target_and_cli(self):
        with TemporaryDirectory() as folder:
            target = Path(folder) / "target"
            target.mkdir()
            for name, rows in self.source.items():
                fields = [next(iter(rows[0]))]
                if name == "billing":
                    fields += ["gross_amount", "discount_amount", "net_amount"]
                with (target / (name + ".csv")).open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(rows)
            output = Path(folder) / "cli_run"
            command = [sys.executable, "-m", "quality.run_batch", "--source", str(FIXTURE), "--target", str(target),
                       "--batch", "TEST_BATCH", "--statuses", str(FIXTURE / "statuses.json"),
                       "--output", str(output), "--as-of", "2025-02-01T00:00:00Z"]
            completed = subprocess.run(command, capture_output=True, text=True, check=False)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertIn("PASS", completed.stdout)
            self.assertTrue((output / "report.json").is_file())
    def test_cli_artifacts_and_no_overwrite(self):
        with TemporaryDirectory() as folder:
            output = Path(folder) / "run"
            gate = run(FIXTURE, FIXTURE, "TEST_BATCH", self.statuses, output, as_of=NOW)
            self.assertTrue(gate.publish_allowed)
            report = (output / "report.json").read_text(encoding="utf-8")
            self.assertNotIn("SYNTHETIC PERSON", report)
            self.assertNotIn("1990-01-01", report)
            self.assertEqual(json.loads(report)["gate"]["status"], "PASS")
            self.assertTrue((output / "scorecards.csv").exists())
            self.assertTrue((output / "rejections.jsonl").exists())
            with self.assertRaises(FileExistsError):
                run(FIXTURE, FIXTURE, "TEST_BATCH", self.statuses, output, as_of=NOW)


if __name__ == "__main__":
    unittest.main()
