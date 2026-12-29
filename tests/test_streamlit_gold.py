"""Reporting-data and Streamlit page checks for the Gold dashboard."""

import json
from pathlib import Path
import unittest

from streamlit.testing.v1 import AppTest

from dashboard.streamlit_data import (
    ROOT, GOLD_DIR, VALIDATION, financial_totals, frequency_distribution, inr,
    load_gold, selected, to_paise,
)


class GoldDashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = load_gold()
        cls.report = json.loads(VALIDATION.read_text(encoding="utf-8-sig"))

    def test_financial_totals_match_validation(self):
        totals = financial_totals(self.data["revenue"])
        checks = {check["check"]: check for check in self.report["checks"]}
        for column, label in (("net_revenue", "Corrected revenue"), ("collections", "Successful collections"),
                              ("net_balance", "Net balance")):
            self.assertEqual(totals[column], to_paise(str(checks[label]["actual"])))
        self.assertEqual(totals["net_revenue"] - totals["collections"], totals["net_balance"])
        billing = self.data["billing"]
        self.assertEqual(int(billing.paid_amount_paise.sum()), totals["collections"])
        self.assertEqual(int(billing.balance_paise.sum()), totals["net_balance"])

    def test_record_counts_and_categories(self):
        expected = {row["table"]: row["rows"] for row in self.report["tables"]}
        for key, table in (("daily", "daily_appointments"), ("performance", "appointment_performance"),
                           ("revenue", "monthly_revenue"), ("billing", "billing_reconciliation"),
                           ("scorecard", "clinic_scorecard"), ("frequency", "patient_visit_frequency")):
            self.assertEqual(len(self.data[key]), expected[table])
        self.assertEqual(self.data["billing"].payment_category.value_counts().to_dict(), self.report["payment_category_counts"])
        self.assertEqual(int(self.data["daily"].total_appointments.sum()), int(self.data["performance"].total_appointments.sum()))
        self.assertEqual(int(frequency_distribution(self.data["frequency"]).patients.sum()), len(self.data["frequency"]))

    def test_filters_and_privacy(self):
        clinic = self.data["scorecard"].clinic_id.iloc[0]
        filtered = selected(self.data["revenue"], [clinic])
        self.assertEqual(set(filtered.clinic_id), {clinic})
        self.assertEqual(len(selected(self.data["revenue"], [])), 0)
        for frame in (value for value in self.data.values() if hasattr(value, "columns")):
            self.assertFalse({"full_name", "date_of_birth", "patient_id"} & set(frame.columns))

    def test_validation_report(self):
        self.assertEqual(self.report["status"], "PASS")
        self.assertEqual(len(self.report["checks"]), 18)
        self.assertTrue(all(c["status"] == "PASS" and c["upstream_pass"] for c in self.report["checks"]))
        self.assertTrue(all(t["status"] == "PASS" for t in self.report["tables"]))
        self.assertTrue((GOLD_DIR / "gold_patient_history.csv").is_file())

    def test_currency_and_precision(self):
        self.assertEqual(inr(7112338200), "₹7,11,23,382.00")
        self.assertEqual(inr(-15000), "−₹150.00")
        self.assertEqual(to_paise("0.01"), 1)
        with self.assertRaises(ValueError):
            to_paise("1.001")

    def test_all_pages_render(self):
        app = AppTest.from_file(str(ROOT / "dashboard" / "streamlit_app.py"), default_timeout=30).run()
        for page in ("Clinic Performance", "Revenue & Payments", "Data Quality & Reconciliation", "Clinic Operational Scorecard"):
            app.sidebar.radio[0].set_value(page).run(timeout=30)
            self.assertFalse(app.exception, f"{page}: {app.exception}")
            self.assertTrue(app.metric, page)
            if page == "Revenue & Payments":
                self.assertEqual(app.metric[0].value, "₹7,11,23,382.00")
                self.assertEqual(app.metric[1].value, "₹6,30,29,526.73")
                self.assertEqual(app.metric[2].value, "₹80,93,855.27")


if __name__ == "__main__":
    unittest.main()
