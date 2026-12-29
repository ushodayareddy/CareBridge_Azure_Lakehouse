"""Validate the Silver dashboard snapshot and report bindings without Power BI."""
import base64
import csv
from decimal import Decimal
import json
from pathlib import Path
import unittest
import zlib

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "dashboard/silver"


class SilverDashboardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with (SILVER / "data/carebridge_silver.csv").open(encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            cls.fields, cls.rows = set(reader.fieldnames), list(reader)
        cls.controls = json.loads((ROOT / "docs/Testing_Report/post_cdc_mysql_comparisons.json").read_text(encoding="utf-8"))
        cls.model = json.loads((SILVER / "CareBridge_Silver.SemanticModel/model.bim").read_text(encoding="utf-8"))

    def total(self, kind, field):
        return sum((Decimal(r[field] or "0") for r in self.rows if r["record_type"] == kind), Decimal(0))

    def test_financial_totals_and_quality(self):
        figures = self.controls["financial_figures"]
        self.assertEqual(self.total("BILL", "net_revenue"), Decimal(figures["corrected_revenue"]))
        self.assertEqual(self.total("PAYMENT", "successful_collections"), Decimal(figures["successful_payments"]))
        self.assertEqual(self.total("APPOINTMENT", "appointments"), 16000)
        self.assertEqual(self.total("VISIT", "visits"), 12000)
        self.assertEqual(self.total("BILL", "bill_count"), self.controls["queries"]["4"]["rows"])
        self.assertEqual(self.total("RECON", "mismatching_comparisons"), 0)
        self.assertEqual(self.total("QUALITY", "rejected_records"), 0)

    def test_privacy_and_embedded_snapshot(self):
        self.assertFalse(self.fields & {"full_name", "date_of_birth", "patient_id"})
        expr = self.model["model"]["tables"][0]["partitions"][0]["source"]["expression"]
        encoded = expr[1].split('Binary.FromText("', 1)[1].split('"', 1)[0]
        self.assertEqual(zlib.decompress(base64.b64decode(encoded), -15),
                         (SILVER / "data/carebridge_silver.csv").read_bytes())

    def test_four_pages_and_bindings(self):
        table = self.model["model"]["tables"][0]
        columns = {c["name"] for c in table["columns"]}
        measures = {m["name"] for m in table["measures"]}
        pages = SILVER / "CareBridge_Silver.Report/definition/pages"
        order = json.loads((pages / "pages.json").read_text(encoding="utf-8"))["pageOrder"]
        self.assertEqual(len(order), 4)
        for page in order:
            for path in (pages / page / "visuals").glob("*/visual.json"):
                visual = json.loads(path.read_text(encoding="utf-8"))["visual"]
                for role in visual.get("query", {}).get("queryState", {}).values():
                    for projection in role["projections"]:
                        kind, binding = next(iter(projection["field"].items()))
                        self.assertIn(binding["Property"], measures if kind == "Measure" else columns)


if __name__ == "__main__":
    unittest.main()
