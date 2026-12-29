"""Isolated synthetic tests for the post-CDC export validator."""
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from quality.post_cdc_validation import FIELDS, validate


def fixture(folder, changes=None):
    data = {
        "clinics": [["C1", "Synthetic clinic", "Pune", "South", "True"]],
        "patients": [["P1", "Pune", "2020-01-01", "TEST", "2021-01-01 00:00:00"]],
        "appointments": [["A1", "P1", "C1", "2021-01-02 10:00:00", "COMPLETED", "ONLINE", "2021-01-02 10:00:00"]],
        "visits": [["V1", "A1", "P1", "C1", "2021-01-02 10:00:00", "FOLLOW_UP", "COMPLETED"]],
        "billing": [["B1", "V1", "2021-01-02", "100.00", "10.00", "90.00", "ISSUED", "2021-01-02 11:00:00"]],
        "payments": [["PAY1", "B1", "2021-01-02 12:00:00", "100.00", "SUCCESS", "REF1"]],
        "patient_history": [["P1", "Delhi", "2020-01-01 00:00:00", "2021-01-01 00:00:00", "False", "0"],
                            ["P1", "Pune", "2021-01-01 00:00:00", "", "True", "1"]],
        "billing_reconciliation": [["B1", "V1", "2021-01-02", "100.00", "10.00", "90.00", "100.00", "-10.00", "OVERPAID"]],
    }
    if changes: changes(data)
    for name, fields in FIELDS.items():
        with (folder / (name + ".csv")).open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(fields)
            writer.writerows(data[name])
    (folder / "export_summary.json").write_text(json.dumps({
        "batch": "TEST", "datasets": [{"dataset": k, "records": len(v)} for k, v in data.items()],
        "corrected_revenue": "90.00", "net_balance": "-10.00"}), encoding="utf-8")


class PostCdcValidationTest(unittest.TestCase):
    def check(self, changes=None):
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            fixture(folder, changes)
            return validate(folder)

    def test_valid_history_and_overpayment(self):
        result = self.check()
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["figures"]["payment_categories"], {"OVERPAID": 1})

    def test_duplicate_null_and_reference(self):
        def change(d):
            d["appointments"].append(d["appointments"][0].copy())
            d["visits"][0][1] = "MISSING"
            d["payments"][0][0] = ""
        result = self.check(change)
        issues = {r["dataset"]: r["issues"] for r in result["datasets"]}
        self.assertEqual(result["status"], "FAIL")
        self.assertIn("duplicate_key", issues["appointments"])
        self.assertIn("reference_appointment_id", issues["visits"])
        self.assertIn("null_payment_id", issues["payments"])

    def test_overlap_invalid_time_and_financial_mismatch(self):
        def change(d):
            d["patient_history"][0][3] = "2021-02-01 00:00:00"
            d["payments"][0][2] = "invalid"
            d["billing"][0][5] = "91.00"
            d["billing_reconciliation"][0][7] = "0.00"
        result = self.check(change)
        issues = {r["dataset"]: r["issues"] for r in result["datasets"]}
        self.assertIn("overlap", issues["patient_history"])
        self.assertIn("invalid_payment_datetime", issues["payments"])
        self.assertIn("financial_equation", issues["billing"])
        self.assertIn("balance_mismatch", issues["billing_reconciliation"])


if __name__ == "__main__":
    unittest.main()
