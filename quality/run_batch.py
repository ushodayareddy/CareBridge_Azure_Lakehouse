"""Run Mission E against batch-scoped CSV exports. Outputs contain metadata only."""

import argparse
import csv
from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path

from .contracts import SPECS, FINANCIAL_FIELDS
from .validation import parse_time, validate_batch
from .reconciliation import reconcile_batch
from .gates import evaluate_gate, scorecards


def read_directory(directory, *, target=False):
    directory = Path(directory)
    if not directory.is_dir():
        raise ValueError(f"Directory not found: {directory}")
    datasets, files = {}, {}
    for name, spec in SPECS.items():
        path = directory / (name + ".csv")
        if not path.exists():
            continue
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            headers = reader.fieldnames or []
            required = ((spec.key,) + (FINANCIAL_FIELDS if name == "billing" else ())) if target else spec.required
            if len(headers) != len(set(headers)) or not set(required).issubset(headers):
                raise ValueError(f"Invalid or missing required headers in {path.name}")
            rows = list(reader)
            if any(None in row for row in rows):
                raise ValueError(f"Extra CSV fields in {path.name}")
        datasets[name], files[name] = rows, str(path.resolve())
    return datasets, files


def json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def run(source_dir, target_dir, batch_id, status_values, output, *, as_of=None, watermark=None, reference_dir=None):
    sources, files = read_directory(source_dir)
    targets, _ = read_directory(target_dir, target=True)
    references = read_directory(reference_dir, target=True)[0] if reference_dir else None
    validation = validate_batch(sources, batch_id, source_files=files, status_values=status_values,
                                as_of=as_of, watermark=watermark, reference_datasets=references)
    reconciliation = reconcile_batch(validation, targets)
    gate = evaluate_gate(validation, reconciliation)
    cards = scorecards(validation, reconciliation, gate)
    report = {"batch_id": batch_id, "validation_id": validation.validation_id, "issues": [asdict(i) for i in validation.issues()],
              "reconciliation": {k: asdict(v) for k, v in reconciliation.items()},
              "gate": asdict(gate), "scorecards": cards}
    # Never overwrite an earlier run, including a failed run of the same batch.
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    (output / "report.json").write_text(json.dumps(report, indent=2, default=json_default) + "\n", encoding="utf-8")
    with (output / "rejections.jsonl").open("w", encoding="utf-8") as handle:
        for record in validation.rejected_records():
            handle.write(json.dumps(record) + "\n")
    with (output / "scorecards.csv").open("w", newline="", encoding="utf-8") as handle:
        rows = cards["datasets"] + [cards["batch"]]
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    return gate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Directory of batch source CSVs")
    parser.add_argument("--target", required=True, help="Directory of batch target CSVs")
    parser.add_argument("--batch", required=True)
    parser.add_argument("--statuses", required=True, help="JSON mapping dataset names to approved status lists")
    parser.add_argument("--output", required=True, help="New directory for this run")
    parser.add_argument("--as-of", type=parse_time)
    parser.add_argument("--watermark", type=parse_time)
    parser.add_argument("--references", help="Optional trusted Silver snapshot CSV directory for existing parent keys")
    args = parser.parse_args()
    with open(args.statuses, encoding="utf-8-sig") as handle:
        statuses = json.load(handle)
    gate = run(args.source, args.target, args.batch, statuses, args.output, as_of=args.as_of,
               watermark=args.watermark, reference_dir=args.references)
    print(f"{gate.batch_id}: {gate.status}")
    for reason in gate.reasons:
        print(reason)
    return 0 if gate.publish_allowed else 2


if __name__ == "__main__":
    raise SystemExit(main())
