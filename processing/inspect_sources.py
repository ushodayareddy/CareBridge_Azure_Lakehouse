import json
import pandas as pd

from pathlib import Path
from collections import Counter
from decimal import Decimal, InvalidOperation

from processing.schemas import SCHEMAS, PRIMARY_KEYS


LANDING = Path("data/landing")
results = []


def inspect_csv(dataset):

    path = LANDING / f"{dataset}.csv"

    df = pd.read_csv(
        path,
        dtype=str,
        keep_default_na=False
    )

    expected = set(SCHEMAS[dataset].fieldNames())
    actual = set(df.columns)

    missing = sorted(expected - actual)
    extra = sorted(actual - expected)

    key = PRIMARY_KEYS[dataset]

    null_counts = {
        c: int(df[c].str.strip().eq("").sum())
        for c in df.columns
    }

    duplicates = None

    if key in df.columns:
        keys = df[key].str.strip()
        duplicates = int(
            keys[keys != ""].duplicated().sum()
        )

    print("\n" + "=" * 65)
    print("DATASET:", dataset.upper())
    print("=" * 65)

    print("Total records       :", len(df))
    print("Total columns       :", len(df.columns))
    print("Primary key         :", key)
    print("Duplicate keys      :", duplicates)
    print("Missing cells       :", sum(null_counts.values()))
    print("Missing columns     :", missing)
    print("Additional columns  :", extra)

    print(
        "Column compatibility:",
        "PASS" if not missing and not extra else "REVIEW"
    )

    print("\nCOLUMN NAMES")
    print(df.columns.tolist())

    print("\nMISSING VALUES")

    for c, count in null_counts.items():
        if count:
            print(f"{c}: {count}")

    for c in [
        "appointment_status",
        "visit_status",
        "payment_status",
        "bill_status",
        "active_flag",
        "booking_channel",
        "visit_type"
    ]:

        if c in df.columns:

            print(f"\n{c.upper()} DISTRIBUTION")

            print(
                df[c].value_counts().head(20).to_string()
            )

    for c in [
        "updated_at",
        "appointment_datetime",
        "visit_datetime",
        "payment_datetime",
        "bill_date"
    ]:

        if c in df.columns:

            print(f"\n{c.upper()} FORMAT SAMPLES")
            print(df[c].head(3).tolist())

    for c in [
        "gross_amount",
        "discount_amount",
        "net_amount",
        "payment_amount"
    ]:

        if c in df.columns:

            total = Decimal("0")
            invalid = 0
            negative = 0

            for value in df[c]:

                try:
                    amount = Decimal(value.strip())

                    if not amount.is_finite():
                        raise ValueError()

                    total += amount

                    if amount < 0:
                        negative += 1

                except (InvalidOperation, ValueError):
                    invalid += 1

            print(f"\n{c.upper()}")
            print("Raw total       :", total)
            print("Invalid amounts :", invalid)
            print("Negative values :", negative)

    results.append({
        "dataset": dataset,
        "rows": len(df),
        "columns": len(df.columns),
        "missing_cells": sum(null_counts.values()),
        "duplicate_keys": duplicates,
        "missing_columns": missing,
        "additional_columns": extra
    })


def inspect_cdc():

    path = LANDING / "cdc_changes.json"

    text = path.read_text(encoding="utf-8-sig")

    try:

        data = json.loads(text)

        if isinstance(data, list):
            records = data

        elif isinstance(data, dict):

            records = next(
                (
                    data[k]
                    for k in ["events", "changes", "records", "data"]
                    if isinstance(data.get(k), list)
                ),
                [data]
            )

        else:
            raise ValueError("Unsupported JSON structure")

    except json.JSONDecodeError:

        records = [
            json.loads(line)
            for line in text.splitlines()
            if line.strip()
        ]

    if not records:
        raise ValueError("CDC file is empty")

    print("\n" + "=" * 65)
    print("CDC DATASET INSPECTION")
    print("=" * 65)

    print("Total events :", len(records))

    print(
        "Available columns :",
        sorted(set().union(*(r.keys() for r in records)))
    )

    entities = Counter(
        str(r.get("entity")) for r in records
    )

    operations = Counter(
        str(r.get("operation")) for r in records
    )

    print("\nCDC ENTITIES")

    for name, count in entities.items():
        print(name, ":", count)

    print("\nCDC OPERATIONS")

    for name, count in operations.items():
        print(name, ":", count)

    print("\nCDC PAYLOAD STRUCTURE")

    seen = set()

    for record in records:

        entity = record.get("entity")
        operation = record.get("operation")

        combination = (entity, operation)

        if combination in seen:
            continue

        seen.add(combination)

        payload = record.get("payload")

        print("\nEntity          :", entity)
        print("Operation       :", operation)
        print("Payload type    :", type(payload).__name__)
        print("Source sequence :", record.get("source_sequence"))
        print("Event timestamp :", record.get("event_timestamp"))

        if isinstance(payload, str):

            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                pass

        if isinstance(payload, dict):
            print("Payload columns :", sorted(payload.keys()))

    event_keys = [
        (
            r.get("entity"),
            r.get("business_key"),
            r.get("source_sequence")
        )
        for r in records
    ]

    duplicates = len(event_keys) - len(set(event_keys))

    print("\nRepeated CDC event keys :", duplicates)

    results.append({
        "dataset": "cdc_changes",
        "rows": len(records),
        "entities": dict(entities),
        "operations": dict(operations),
        "repeated_event_keys": duplicates
    })


def main():

    print("=" * 65)
    print("CAREBRIDGE HEALTHCARE SOURCE PROFILING")
    print("=" * 65)

    for dataset in PRIMARY_KEYS:
        inspect_csv(dataset)

    inspect_cdc()

    print("\n" + "=" * 65)
    print("CAREBRIDGE SOURCE INSPECTION SUMMARY")
    print("=" * 65)

    total = 0

    for result in results:

        print(
            f"{result['dataset']:<25}"
            f"{result['rows']:>12,} records"
        )

        total += result["rows"]

    print("=" * 65)
    print("TOTAL DATASETS :", len(results))
    print("TOTAL RECORDS  :", f"{total:,}")
    print("=" * 65)

    output = Path("outputs/source_inspection.json")

    output.parent.mkdir(parents=True, exist_ok=True)

    output.write_text(
        json.dumps(results, indent=4),
        encoding="utf-8"
    )

    print("SOURCE INSPECTION COMPLETED")
    print("Report saved:", output)


if __name__ == "__main__":
    main()
