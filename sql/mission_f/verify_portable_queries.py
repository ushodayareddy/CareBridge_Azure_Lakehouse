"""Exercise the six baseline SELECTs in SQLite. This is not MySQL verification."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.source_bundle import read_bundle
from load_baseline import FIELDS
from mysql_connection import statements

HERE = Path(__file__).resolve().parent
MONEY = {"gross_amount", "discount_amount", "net_amount", "payment_amount"}

QUERY_NAMES = {1: "Daily appointments", 2: "Appointment performance", 3: "Monthly revenue",
               4: "Billing/payment reconciliation", 5: "Patient visit frequency", 6: "Clinic scorecard"}


def summary_text(result):
    lines = ["CAREBRIDGE | SQL PORTABILITY CHECK", "Engine: SQLite in memory; MySQL execution pending", ""]
    for number, name in QUERY_NAMES.items():
        item = result["queries"][str(number)]
        lines.append(f"{number:02}  {name:<32} {item['result_rows']:>6,} rows  {item['status']}")
    lines += ["", f"Net revenue: {Decimal(result['net_revenue']):,.2f}",
              "Historical lookup: pending SCD output", "Amounts checked in integer minor units."]
    return "\n".join(lines) + "\n"


def verify(archive):
    rows, _, _, _ = read_bundle(archive)
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.create_function("DATE_FORMAT", 2, lambda value, fmt: datetime.fromisoformat(value.replace("Z", "+00:00")).strftime(fmt))
    try:
        for name, fields in FIELDS.items():
            types = ", ".join(f"{f} {'INTEGER' if f in MONEY else 'TEXT'}" for f in fields)
            db.execute(f"CREATE TABLE baseline_{name} ({types})")
            values = [tuple(int(Decimal(r[f]) * 100) if f in MONEY else r[f] for f in fields) for r in rows[name]]
            db.executemany(f"INSERT INTO baseline_{name} VALUES ({','.join('?' for _ in fields)})", values)
        results = {}
        for path in sorted((HERE / "queries").glob("0[1-6]_*.sql")):
            for statement in statements(path):
                if statement.upper().startswith("USE "): continue
                result = [dict(r) for r in db.execute(statement).fetchall()]
                results[int(path.name[:2])] = result
        assert sum(r["appointment_count"] for r in results[1]) == len(rows["appointments"])
        assert sum(r["total_appointments"] for r in results[2]) == len(rows["appointments"])
        net_cents = sum(int(Decimal(r["net_amount"]) * 100) for r in rows["billing"])
        assert sum(r["net_revenue"] for r in results[3]) == net_cents
        assert len(results[4]) == len(rows["billing"])
        paid = defaultdict(int)
        for r in rows["payments"]:
            if r["payment_status"] == "SUCCESS": paid[r["bill_id"]] += int(Decimal(r["payment_amount"]) * 100)
        buckets = Counter()
        for r in rows["billing"]:
            amount, net = paid[r["bill_id"]], int(Decimal(r["net_amount"]) * 100)
            buckets["FULLY_PAID" if amount == net else "UNPAID" if not amount else "PARTIALLY_PAID" if amount < net else "OVERPAID"] += 1
        assert Counter(r["collection_status"] for r in results[4]) == buckets
        assert sum(r["clinic_visit_count"] for r in results[5]) == len(rows["visits"])
        assert sum(r["visits"] for r in results[6]) == len(rows["visits"])
        assert sum(r["net_revenue"] for r in results[6]) == net_cents
        return {"scope": "SQLite in-memory portability check; monetary values stored as integer minor units",
                "mysql_execution": "PENDING_AUTHENTICATED_CONNECTION", "historical_query": "PENDING_SCD_OUTPUT",
                "queries": {str(n): {"result_rows": len(r), "status": "PASS"} for n, r in sorted(results.items())},
                "net_revenue": str(Decimal(net_cents) / 100), "collection_buckets": dict(buckets)}
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--summary", type=Path, help="Optional new human-readable summary file")
    args = parser.parse_args()
    result = verify(args.archive)
    with args.report.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    if args.summary:
        with args.summary.open("x", encoding="utf-8") as handle:
            handle.write(summary_text(result))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
