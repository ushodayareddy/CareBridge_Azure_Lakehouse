"""Execute seven post-CDC MySQL queries and verify financial and SCD2 controls."""
import argparse
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.post_cdc_validation import read_export
from quality.validation import parse_time
from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent


def run(folder, prompt_password=False, cdc_report=None, cdc_log=None):
    source = read_export(folder)
    connection = connect(prompt_password)
    cursor = connection.cursor(dictionary=True, buffered=True)
    results, checks = {}, {}
    try:
        for path in sorted((HERE / "queries/post_cdc").glob("0[1-7]_*.sql")):
            for sql in statements(path):
                cursor.execute(sql)
                if cursor.with_rows: rows = cursor.fetchall()
            number = int(path.name[:2])
            results[str(number)] = {"file": path.name, "rows": len(rows), "sample": rows[:3]}
            if number == 1: checks["daily_appointments"] = sum(r["appointment_count"] for r in rows) == len(source["appointments"])
            if number == 2: checks["appointment_totals"] = sum(r["total_appointments"] for r in rows) == len(source["appointments"])
            if number == 3:
                checks["monthly_net_revenue"] = sum((r["net_revenue"] for r in rows), Decimal(0)) == sum(
                    (Decimal(r["net_amount"]) for r in source["billing"]), Decimal(0))
            if number == 4:
                categories = Counter(r["collection_status"] for r in rows)
                examples = {}
                for row in rows: examples.setdefault(row["collection_status"], row)
                results["4"].update(categories=dict(categories), examples=examples)
                expected = Counter(r["payment_category"] for r in source["billing_reconciliation"])
                checks["payment_classifications"] = categories == expected
                checks["bill_rows"] = len(rows) == len(source["billing"])
            if number == 5: checks["patient_clinic_visit_total"] = sum(r["clinic_visit_count"] for r in rows) == len(source["visits"])
            if number == 6:
                checks["clinic_visit_total"] = sum(r["visits"] for r in rows) == len(source["visits"])
                checks["clinic_net_revenue"] = sum((r["net_revenue"] for r in rows), Decimal(0)) == sum(
                    (Decimal(r["net_amount"]) for r in source["billing"]), Decimal(0))
            if number == 7:
                expected = [r for r in source["patient_history"] if r["patient_id"] == "P00001"
                    and parse_time(r["effective_from"]) <= parse_time("2026-12-28 12:01:30")
                    and (not r["effective_to"] or parse_time("2026-12-28 12:01:30") < parse_time(r["effective_to"]))]
                checks["historical_lookup"] = len(rows) == len(expected) == 1 and rows[0]["city"] == expected[0]["city"]
        scd_checks = {}
        for sql in statements(HERE / "10_post_cdc_checks.sql"):
            cursor.execute(sql)
            if cursor.with_rows:
                row = cursor.fetchone()
                scd_checks.update(row)
        checks.update({name: value == 0 for name, value in scd_checks.items()})
        boundary_checks = []
        for item in source["patient_history"]:
            if item["source_sequence"] == "0":
                continue
            # Test each changed version at its exact start. Deleted versions have no later current row.
            cursor.execute("""SELECT city, source_sequence FROM silver_patient_history
                WHERE patient_id = %s AND effective_from <= %s
                AND (effective_to IS NULL OR %s < effective_to)""",
                (item["patient_id"], item["effective_from"], item["effective_from"]))
            found = cursor.fetchall()
            passed = len(found) == 1 and found[0]["city"] == item["city"] and found[0]["source_sequence"] == int(item["source_sequence"])
            boundary_checks.append({"patient_id": item["patient_id"], "effective_from": item["effective_from"], "pass": passed})
        checks["historical_start_boundaries"] = all(b["pass"] for b in boundary_checks) and bool(boundary_checks)
        cursor.execute("SELECT SUM(net_amount) AS net FROM silver_billing")
        corrected = cursor.fetchone()["net"]
        cursor.execute("SELECT SUM(net_amount) AS net FROM baseline_billing")
        original = cursor.fetchone()["net"]
        cursor.execute("SELECT COALESCE(SUM(payment_amount), 0) AS paid FROM silver_payments WHERE payment_status = 'SUCCESS'")
        paid = cursor.fetchone()["paid"]
        cursor.execute("""SELECT bill_id, net_amount, paid_amount, balance, payment_category
                          FROM silver_billing_reconciliation WHERE payment_category = 'OVERPAID'
                          ORDER BY balance, bill_id LIMIT 1""")
        example_overpaid = cursor.fetchone()
        cursor.execute("""SELECT bill_id, net_amount, paid_amount, balance, payment_category
                          FROM silver_billing_reconciliation WHERE bill_id = 'B000001'""")
        corrected_bill = cursor.fetchone()
        figures = {"original_revenue": original, "corrected_revenue": corrected, "successful_payments": paid,
                   "net_balance": corrected - paid, "revenue_reduction": original - corrected}
        comparisons = []
        if cdc_report:
            reported = json.loads(cdc_report.read_text(encoding="utf-8-sig"))
            for key in ("original_revenue", "corrected_revenue", "successful_payments", "net_balance"):
                comparisons.append({"figure": key, "actual": figures[key], "reported": reported[key],
                                    "match": figures[key] == Decimal(reported[key])})
            comparisons.append({"figure": "revenue_reduction", "actual": figures["revenue_reduction"],
                "reported": Decimal(reported["original_revenue"]) - Decimal(reported["corrected_revenue"]),
                "match": figures["revenue_reduction"] == Decimal(reported["original_revenue"]) - Decimal(reported["corrected_revenue"])})
        if cdc_log:
            log = cdc_log.read_text(encoding="utf-8-sig")
            reported_categories = re.findall(
                r"\|\s*(FULLY_PAID|UNPAID|PARTIALLY_PAID|OVERPAID)\s*\|\s*(\d+)\s*\|\s*(-?[\d.]+)\s*\|", log)
            checks["reported_categories_present"] = len({r[0] for r in reported_categories}) == 4
            for category, count, balance in reported_categories:
                cursor.execute("""SELECT COUNT(*) AS n, COALESCE(SUM(balance), 0) AS balance
                    FROM silver_billing_reconciliation WHERE payment_category = %s""", (category,))
                actual = cursor.fetchone()
                comparisons.append({"figure": category + ".count", "actual": actual["n"], "reported": int(count),
                                    "match": actual["n"] == int(count)})
                comparisons.append({"figure": category + ".balance", "actual": actual["balance"], "reported": balance,
                                    "match": actual["balance"] == Decimal(balance)})
        checks["reported_figures"] = all(c["match"] for c in comparisons)
        return {"scope": "MySQL post-CDC Silver queries; UTC half-open SCD2 intervals",
                "queries": results, "scd_violation_counts": scd_checks, "boundary_checks": boundary_checks,
                "financial_figures": figures, "corrected_bill": corrected_bill, "overpaid_example": example_overpaid,
                "reported_comparisons": comparisons,
                "checks": checks, "status": "PASS" if all(checks.values()) and len(results) == 7 else "FAIL"}
    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=ROOT / "outputs/post_cdc_silver")
    parser.add_argument("--prompt-password", action="store_true")
    parser.add_argument("--cdc-report", type=Path, help="Upstream actual_cdc_validation.json")
    parser.add_argument("--cdc-log", type=Path, help="Upstream actual CDC integration log")
    parser.add_argument("--report", type=Path, required=True, help="New JSON output path")
    args = parser.parse_args()
    result = run(args.folder, args.prompt_password, args.cdc_report, args.cdc_log)
    with args.report.open("x", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2, default=str)
    for number, query in result["queries"].items():
        print(f"Query {number}: {query['file']} | {query['rows']:,} rows")
    print("SCD and financial checks:", result["scd_violation_counts"])
    print("Verification:", result["status"])
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
