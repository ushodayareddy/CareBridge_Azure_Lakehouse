"""Isolated recovery simulations. These do not execute the shared Delta pipeline."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import unittest

from quality import validate_batch, reconcile_batch, evaluate_gate
from quality.run_batch import read_directory

FIXTURE = Path(__file__).parent / "fixtures" / "mission_e"


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.source, _ = read_directory(FIXTURE)
        self.statuses = json.loads((FIXTURE / "statuses.json").read_text(encoding="utf-8"))

    def check(self, source, target):
        validation = validate_batch(source, "ISOLATED_TEST", status_values=self.statuses,
                                    as_of=datetime(2025, 2, 1, tzinfo=timezone.utc))
        return validation, reconcile_batch(validation, target)

    def test_late_billing_correction_and_repeated_delivery(self):
        baseline = deepcopy(self.source)
        corrected = deepcopy(baseline)
        corrected["billing"][0].update(gross_amount="95.00", net_amount="85.00")
        # Model a current-state target keyed by bill ID. The same correction is applied twice.
        current = {r["bill_id"]: r for r in baseline["billing"]}
        for _ in range(2):
            current[corrected["billing"][0]["bill_id"]] = corrected["billing"][0]
        target = deepcopy(corrected)
        target["billing"] = list(current.values())
        validation, recon = self.check(corrected, target)
        self.assertTrue(evaluate_gate(validation, recon).publish_allowed)
        self.assertEqual(len(target["billing"]), 1)
        self.assertEqual(target["payments"][0]["payment_amount"], "90.00")
        self.assertEqual(Decimal(target["payments"][0]["payment_amount"]) - Decimal(target["billing"][0]["net_amount"]), Decimal("5.00"))
        stale_target = deepcopy(target)
        stale_target["billing"] = baseline["billing"]
        self.assertEqual(reconcile_batch(validation, stale_target)["billing"].status, "FAIL")

    def test_partial_publication_retry(self):
        stages = {"ingestion": "SUCCEEDED", "transformation": "SUCCEEDED", "publication": "FAILED"}
        partial = {k: deepcopy(v) for k, v in self.source.items() if k != "payments"}
        validation, recon = self.check(self.source, partial)
        self.assertFalse(evaluate_gate(validation, recon).publish_allowed)
        self.assertEqual(recon["payments"].status, "FAIL")
        # Resume publication from the completed transformation output, using keyed replacement.
        published = {k: {next(iter(r.values())): r for r in v} for k, v in partial.items()}
        for _ in range(2):
            for name, rows in self.source.items():
                table = published.setdefault(name, {})
                for row in rows: table[next(iter(row.values()))] = deepcopy(row)
        target = {k: list(v.values()) for k, v in published.items()}
        stages["publication"] = "SUCCEEDED"
        validation, recon = self.check(self.source, target)
        self.assertTrue(evaluate_gate(validation, recon).publish_allowed)
        self.assertEqual(stages["publication"], "SUCCEEDED")
        self.assertEqual({k: len(v) for k, v in target.items()}, {k: len(v) for k, v in self.source.items()})
