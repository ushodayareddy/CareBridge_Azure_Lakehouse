"""Validate the exported post-CDC Silver contract without changing source files."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path

from .contracts import SPECS
from .validation import money, parse_date, parse_time

FIELDS = {
    "clinics": ("clinic_id", "clinic_name", "city", "region", "active_flag"),
    "patients": ("patient_id", "city", "registration_date", "source_system", "updated_at"),
    "appointments": SPECS["appointments"].columns,
    "visits": SPECS["visits"].columns,
    "billing": SPECS["billing"].columns,
    "payments": SPECS["payments"].columns,
    "patient_history": ("patient_id", "city", "effective_from", "effective_to", "current_flag", "source_sequence"),
    "billing_reconciliation": ("bill_id", "visit_id", "bill_date", "gross_amount", "discount_amount",
                               "net_amount", "paid_amount", "balance", "payment_category"),
}
KEYS = {name: fields[0] for name, fields in FIELDS.items()}
REFERENCES = {
    "appointments": {"patient_id": "patients", "clinic_id": "clinics"},
    "visits": {"appointment_id": "appointments", "patient_id": "patients", "clinic_id": "clinics"},
    "billing": {"visit_id": "visits"}, "payments": {"bill_id": "billing"},
    "billing_reconciliation": {"bill_id": "billing", "visit_id": "visits"},
    "patient_history": {"patient_id": "patients"},
}
MONEY = {"gross_amount", "discount_amount", "net_amount", "payment_amount", "paid_amount", "balance"}
DATES = {"registration_date", "bill_date"}
TIMES = {"updated_at", "appointment_datetime", "visit_datetime", "payment_datetime", "effective_from", "effective_to"}
NULLABLE = {("patient_history", "effective_to"), ("payments", "payment_reference")}


def flag(value):
    if value.lower() in ("true", "1"): return True
    if value.lower() in ("false", "0"): return False
    raise ValueError("Invalid boolean")


def read_export(folder):
    data = {}
    for name, fields in FIELDS.items():
        with (folder / f"{name}.csv").open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if reader.fieldnames != list(fields):
                raise ValueError(f"{name}: expected {fields}, found {reader.fieldnames}")
            data[name] = list(reader)
    return data


def validate(folder, cdc_report=None):
    data = read_export(folder)
    summary = json.loads((folder / "export_summary.json").read_text(encoding="utf-8-sig"))
    reported = {item["dataset"]: item["records"] for item in summary["datasets"]}
    statuses = json.loads((Path(__file__).parent / "baseline_statuses.json").read_text(encoding="utf-8"))
    errors = {name: Counter() for name in FIELDS}
    indexes = {}
    now = datetime.now(timezone.utc)
    for name, rows in data.items():
        index = {}
        for row in rows:
            key = row[KEYS[name]].strip()
            if name == "patient_history":
                key = (key, row["effective_from"])
            if key in index: errors[name]["duplicate_key"] += 1
            index[key] = row
            for field, value in row.items():
                if field is None or value is None:
                    errors[name]["malformed_row"] += 1
                    continue
                if not value.strip():
                    if (name, field) not in NULLABLE: errors[name]["null_" + field] += 1
                    continue
                try:
                    if field in DATES:
                        parsed_date = parse_date(value)
                        if parsed_date > now.date(): errors[name]["future_" + field] += 1
                    if field in TIMES:
                        parsed = parse_time(value)
                        if field in {"updated_at", "visit_datetime", "payment_datetime"} and parsed > now:
                            errors[name]["future_" + field] += 1
                    if field in MONEY:
                        amount = money(value)
                        if field != "balance" and amount < 0: errors[name]["negative_" + field] += 1
                    if field in {"active_flag", "current_flag"}: flag(value)
                    if field == "source_sequence": int(value)
                except (ValueError, OverflowError):
                    errors[name]["invalid_" + field] += 1
            status = SPECS[name].status if name in SPECS else None
            if status and row[status] not in statuses[name]: errors[name]["invalid_status"] += 1
            if name == "billing" or name == "billing_reconciliation":
                try:
                    gross, discount, net = (money(row[f]) for f in ("gross_amount", "discount_amount", "net_amount"))
                    if discount > gross or net != gross - discount: errors[name]["financial_equation"] += 1
                except ValueError: pass
        indexes[name] = index
    for name, refs in REFERENCES.items():
        for row in data[name]:
            for field, parent in refs.items():
                if row[field] not in indexes[parent]:
                    # History may include a deleted patient with no active row.
                    if name != "patient_history": errors[name]["reference_" + field] += 1
    for row in data["visits"]:
        appointment = indexes["appointments"].get(row["appointment_id"])
        if appointment:
            for field in ("patient_id", "clinic_id"):
                if row[field] != appointment[field]: errors["visits"]["appointment_mismatch_" + field] += 1

    history = defaultdict(list)
    for row in data["patient_history"]:
        try:
            start = parse_time(row["effective_from"])
            end = parse_time(row["effective_to"]) if row["effective_to"] else None
            current = flag(row["current_flag"])
            if end and end <= start: errors["patient_history"]["invalid_interval"] += 1
            if current != (end is None): errors["patient_history"]["current_flag_mismatch"] += 1
            history[row["patient_id"]].append((start, end, current, row["city"]))
        except ValueError: pass
    current_ids = set()
    for patient, versions in history.items():
        versions.sort(key=lambda v: v[0])
        for i, (start, end, current, city) in enumerate(versions):
            if i and (versions[i-1][1] is None or versions[i-1][1] > start):
                errors["patient_history"]["overlap"] += 1
            if current:
                if patient in current_ids: errors["patient_history"]["multiple_current"] += 1
                current_ids.add(patient)
                if patient not in indexes["patients"] or indexes["patients"][patient]["city"] != city:
                    errors["patient_history"]["current_city_mismatch"] += 1
    if current_ids != set(indexes["patients"]):
        errors["patient_history"]["current_keys_mismatch"] += len(current_ids ^ set(indexes["patients"]))

    payments = defaultdict(Decimal)
    for row in data["payments"]:
        if row["payment_status"] == "SUCCESS":
            try: payments[row["bill_id"]] += money(row["payment_amount"])
            except ValueError: pass
    categories = Counter()
    balances = defaultdict(Decimal)
    if set(indexes["billing_reconciliation"]) != set(indexes["billing"]):
        errors["billing_reconciliation"]["bill_keys_mismatch"] += 1
    for row in data["billing_reconciliation"]:
        bill = indexes["billing"].get(row["bill_id"])
        if not bill: continue
        if any(row[f] != bill[f] for f in ("visit_id", "bill_date")):
            errors["billing_reconciliation"]["bill_identity_mismatch"] += 1
        try:
            for field in ("gross_amount", "discount_amount", "net_amount"):
                if money(row[field]) != money(bill[field]): errors["billing_reconciliation"]["bill_amount_mismatch"] += 1
            net, paid, balance = (money(row[f]) for f in ("net_amount", "paid_amount", "balance"))
            actual_paid = payments[row["bill_id"]]
            category = ("FULLY_PAID" if actual_paid == net else "UNPAID" if actual_paid == 0
                        else "PARTIALLY_PAID" if actual_paid < net else "OVERPAID")
            if paid != actual_paid: errors["billing_reconciliation"]["payment_total_mismatch"] += 1
            if balance != net - actual_paid: errors["billing_reconciliation"]["balance_mismatch"] += 1
            if row["payment_category"] != category: errors["billing_reconciliation"]["category_mismatch"] += 1
            categories[category] += 1
            balances[category] += net - actual_paid
        except ValueError: pass
    def sum_amount(rows, field):
        total = Decimal(0)
        for row in rows:
            try: total += money(row[field])
            except ValueError: pass  # The field validation above records the failure.
        return total
    revenue = sum_amount(data["billing"], "net_amount")
    paid = sum(payments.values(), Decimal(0))
    figures = {"corrected_revenue": str(revenue), "successful_payments": str(paid),
               "net_balance": str(revenue - paid), "history_rows": len(data["patient_history"]),
               "active_patients": len(data["patients"]), "payment_categories": dict(categories)}
    comparisons = []
    for name, rows in data.items():
        comparisons.append({"figure": name + ".records", "actual": len(rows), "reported": reported.get(name),
                            "match": len(rows) == reported.get(name)})
    for field in ("corrected_revenue", "net_balance"):
        comparisons.append({"figure": field, "actual": figures[field], "reported": summary.get(field),
                            "match": Decimal(figures[field]) == Decimal(summary[field])})
    if cdc_report:
        for field in ("corrected_revenue", "successful_payments", "net_balance", "history_rows", "active_patients"):
            expected = cdc_report[field]
            comparisons.append({"figure": "cdc." + field, "actual": figures[field], "reported": expected,
                                "match": Decimal(str(figures[field])) == Decimal(str(expected))})
    datasets = [{"dataset": name, "records": len(data[name]), "issues": dict(errors[name]),
                 "status": "FAIL" if errors[name] else "PASS"} for name in FIELDS]
    return {"batch": summary["batch"], "scope": "post-CDC Silver export, independent local validation",
            "datasets": datasets, "figures": figures, "balance_by_category": {k: str(v) for k, v in balances.items()},
            "comparisons": comparisons, "status": "PASS" if not any(errors.values()) and
            all(c["match"] for c in comparisons) else "FAIL"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=Path("outputs/post_cdc_silver"))
    parser.add_argument("--cdc-report", type=Path)
    parser.add_argument("--report", type=Path, help="New JSON report path")
    args = parser.parse_args()
    cdc = json.loads(args.cdc_report.read_text(encoding="utf-8-sig")) if args.cdc_report else None
    result = validate(args.folder, cdc)
    if args.report:
        with args.report.open("x", encoding="utf-8") as handle: json.dump(result, handle, indent=2)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
