"""Local tests for source import preparation; no database connection required."""
import csv
from decimal import Decimal
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from quality.source_bundle import read_bundle
from quality.run_source_validation import run

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "sql" / "mission_f"
sys.path.insert(0, str(SQL))
from load_baseline import FIELDS, convert
from mysql_connection import statements

FIXTURE = ROOT / "tests" / "fixtures" / "mission_e"


def make_bundle(path, bad_bill=False):
    with ZipFile(path, "w") as bundle:
        for name in FIELDS:
            text = (FIXTURE / (name + ".csv")).read_text(encoding="utf-8")
            if bad_bill and name == "billing": text = text.replace("90.00", "91.00")
            bundle.writestr(f"data/landing/{name}.csv", text)
        bundle.writestr("data/landing/cdc_changes.json", "[]")


class ServingSupportTest(unittest.TestCase):
    def test_bundle_and_source_scorecards(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            make_bundle(root / "test.zip")
            rows, _, hashes, _ = read_bundle(root / "test.zip")
            self.assertEqual(len(hashes), 6)
            report = run(root / "test.zip", "TEST", root / "report", FIXTURE / "statuses.json")
            self.assertEqual(report["gold_gate_status"], "PENDING_TARGET")
            self.assertEqual(sum(c["total_records"] for c in report["scorecards"]), sum(map(len, rows.values())))
            self.assertEqual((root / "report" / "rejections.jsonl").read_text(), "")

    def test_invalid_bill_is_reported(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            make_bundle(root / "test.zip", bad_bill=True)
            report = run(root / "test.zip", "TEST", root / "report", FIXTURE / "statuses.json")
            self.assertEqual(report["gold_gate_status"], "BLOCKED")
            self.assertIn("net_mismatch", {i["rule"] for i in report["issues"]})

    def test_projection_and_sql_scripts(self):
        self.assertNotIn("full_name", FIELDS["patients"])
        self.assertNotIn("date_of_birth", FIELDS["patients"])
        self.assertEqual(convert("net_amount", "12.34"), Decimal("12.34"))
        self.assertIsNone(convert("payment_reference", ""))
        self.assertIsNone(convert("updated_at", "2025-01-01T00:00:00Z").tzinfo)
        schema = statements(SQL / "01_baseline_schema.sql")
        self.assertEqual(len(schema), 10)
        for path in (SQL / "queries").glob("0[1-6]_*.sql"):
            self.assertEqual(len(statements(path)), 2)
        self.assertEqual(statements(SQL / "queries" / "07_historical_dimension_lookup.pending.sql"), [])
