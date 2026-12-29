"""Validate the source snapshot. Gold reconciliation remains pending."""
import argparse
import csv
from dataclasses import asdict
import json
from pathlib import Path

from .source_bundle import read_bundle
from .validation import parse_time, validate_batch

DEFAULT_STATUSES = Path(__file__).with_name("baseline_statuses.json")


def run(archive, batch_id, output, status_file=DEFAULT_STATUSES, watermark=None):
    rows, locations, hashes, _ = read_bundle(archive)
    statuses = json.loads(Path(status_file).read_text(encoding="utf-8"))
    result = validate_batch(rows, batch_id, source_files=locations, status_values=statuses, watermark=watermark)
    cards = []
    for name, dataset in result.datasets.items():
        total = len(dataset.source_rows)
        critical = sum(i.severity == "CRITICAL" for i in dataset.issues)
        warnings = sum(i.severity == "WARNING" for i in dataset.issues)
        cards.append({"batch_id": batch_id, "dataset": name, "total_records": total,
                      "accepted_records": len(dataset.accepted_rows), "rejected_records": len(dataset.rejections),
                      "duplicate_records": dataset.duplicate_count,
                      "late_records": dataset.late_count if watermark and name != "clinics" else None,
                      "late_detection_status": "NO_EVENT_TIME" if name == "clinics" else "ENABLED" if watermark else "NOT_CONFIGURED",
                      "critical_issues": critical, "warnings": warnings,
                      "acceptance_pct": round(100 * len(dataset.accepted_rows) / total, 2) if total else None,
                      "rejection_pct": round(100 * len(dataset.rejections) / total, 2) if total else None,
                      "validation_status": "FAIL" if critical else "PASS",
                      "reconciliation_status": "PENDING_TARGET", "gold_gate_status": "BLOCKED" if critical else "PENDING_TARGET"})
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    with (output / "scorecards.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(cards[0]))
        writer.writeheader()
        writer.writerows(cards)
    with (output / "rejections.jsonl").open("w", encoding="utf-8") as handle:
        for row in result.rejected_records():
            handle.write(json.dumps(row) + "\n")
    lines = ["CAREBRIDGE | SOURCE QUALITY SCORECARD", f"Batch: {batch_id}",
             "Source baseline only - Gold reconciliation pending", "",
             f"{'Dataset':<16} {'Total':>8} {'Accepted':>9} {'Rejected':>9} {'Dup':>5} {'Status':>8}", "-" * 64]
    for card in cards:
        lines.append(f"{card['dataset']:<16} {card['total_records']:>8,} {card['accepted_records']:>9,} "
                     f"{card['rejected_records']:>9,} {card['duplicate_records']:>5,} {card['validation_status']:>8}")
    lines += ["", f"Gold gate: {'BLOCKED' if any(c['critical_issues'] for c in cards) else 'PENDING_TARGET'}",
              "Late detection: see scorecards.csv for watermark status"]
    (output / "scorecard_summary.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    total = sum(c["total_records"] for c in cards)
    accepted = sum(c["accepted_records"] for c in cards)
    report = {"scope": "SOURCE_BASELINE_ONLY", "batch_id": batch_id, "validation_id": result.validation_id,
              "source_sha256": hashes, "status_rules": "Source-observed baseline values; team approval pending",
              "reconciliation_status": "PENDING_TARGET", "gold_gate_status": "BLOCKED" if any(
                  i.severity == "CRITICAL" for i in result.issues()) else "PENDING_TARGET",
              "scorecards": cards, "batch_scorecard": {"total_records": total, "accepted_records": accepted,
                  "rejected_records": sum(c["rejected_records"] for c in cards),
                  "duplicate_records": sum(c["duplicate_records"] for c in cards),
                  "acceptance_pct": round(100 * accepted / total, 2) if total else None},
              "issues": [asdict(i) for i in result.issues()]}
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--statuses", type=Path, default=DEFAULT_STATUSES)
    parser.add_argument("--watermark", type=parse_time, help="Optional UTC event watermark for late detection")
    args = parser.parse_args()
    report = run(args.archive, args.batch, args.output, args.statuses, args.watermark)
    for card in report["scorecards"]:
        print(f"{card['dataset']}: {card['total_records']} total, {card['accepted_records']} accepted, "
              f"{card['rejected_records']} rejected, {card['duplicate_records']} duplicates, {card['validation_status']}")
    print(f"Gold gate: {report['gold_gate_status']}; reconciliation: {report['reconciliation_status']}")
    return 1 if any(c["validation_status"] == "FAIL" for c in report["scorecards"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
