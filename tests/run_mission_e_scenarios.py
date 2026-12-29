"""Run isolated synthetic failure and recovery scenarios in a new directory."""

import argparse
import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "mission_e"
DATASETS = ("patients", "appointments", "visits", "billing", "payments", "clinics")


def copy_inputs(destination, *, bad_bill=False, missing_target=False):
    source, target = destination / "source", destination / "target"
    source.mkdir(parents=True)
    target.mkdir()
    for name in DATASETS:
        filename = name + ".csv"
        shutil.copyfile(FIXTURE / filename, source / filename)
        if not (missing_target and name == "payments"):
            shutil.copyfile(FIXTURE / filename, target / filename)
    if bad_bill:
        path = source / "billing.csv"
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            fields, rows = reader.fieldnames, list(reader)
        rows[0]["net_amount"] = "91.00"
        with path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    return source, target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="New directory for all inputs and outputs")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    summary = []
    for name, bad_bill, missing_target, expected in (
        ("baseline", False, False, 0), ("financial_failure", True, False, 2),
        ("corrected_rerun", False, False, 0), ("partial_failure", False, True, 2),
        ("recovered", False, False, 0),
    ):
        source, target = copy_inputs(output / name, bad_bill=bad_bill, missing_target=missing_target)
        report_dir = output / name / "results"
        command = [sys.executable, "-m", "quality.run_batch", "--source", str(source), "--target", str(target),
                   "--batch", "TEST_BATCH", "--statuses", str(FIXTURE / "statuses.json"),
                   "--as-of", "2025-02-01T00:00:00Z", "--output", str(report_dir)]
        process = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
        if process.returncode != expected:
            raise RuntimeError(f"{name} returned {process.returncode}: {process.stderr}")
        report = json.loads((report_dir / "report.json").read_text(encoding="utf-8"))
        summary.append({"scenario": name, "exit_code": process.returncode, "gate": report["gate"]["status"],
                        "batch_scorecard": report["scorecards"]["batch"],
                        "failed_reconciliations": [k for k, v in report["reconciliation"].items() if v["status"] != "PASS"],
                        "critical_rules": sorted({i["rule"] for i in report["issues"] if i["severity"] == "CRITICAL"})})
        print(f"{name}: {report['gate']['status']}")
    (output / "summary.json").write_text(json.dumps({"scope": "isolated synthetic tests", "scenarios": summary}, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
