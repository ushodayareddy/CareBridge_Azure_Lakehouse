"""Export reporting aggregates from verified post-CDC MySQL Silver tables."""
import argparse
import csv
from decimal import Decimal
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sql/mission_f"))
from mysql_connection import connect

FIELDS = ("activity_date", "month_start", "clinic_id", "clinic_name", "city", "booking_channel",
          "record_type", "dataset_name", "batch_id", "appointments", "completed_appointments",
          "cancelled_appointments", "no_show_appointments", "visits", "gross_revenue", "discounts",
          "net_revenue", "successful_collections", "bill_count", "bill_status", "payment_category",
          "processed_records", "accepted_records", "rejected_records", "duplicate_records",
          "validation_status", "comparison_count", "matching_comparisons", "mismatching_comparisons",
          "gold_reconciliation")

QUERIES = [
    """SELECT DATE(a.appointment_datetime) AS activity_date, c.clinic_id, c.clinic_name, c.city,
        a.booking_channel, 'APPOINTMENT' AS record_type, COUNT(*) AS appointments,
        SUM(a.appointment_status='COMPLETED') AS completed_appointments,
        SUM(a.appointment_status='CANCELLED') AS cancelled_appointments,
        SUM(a.appointment_status='NO_SHOW') AS no_show_appointments
        FROM silver_appointments a JOIN silver_clinics c ON c.clinic_id=a.clinic_id
        GROUP BY DATE(a.appointment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel""",
    """SELECT DATE(v.visit_datetime) AS activity_date, c.clinic_id, c.clinic_name, c.city,
        a.booking_channel, 'VISIT' AS record_type, COUNT(*) AS visits
        FROM silver_visits v JOIN silver_appointments a ON a.appointment_id=v.appointment_id
        JOIN silver_clinics c ON c.clinic_id=v.clinic_id
        GROUP BY DATE(v.visit_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel""",
    """SELECT b.bill_date AS activity_date, c.clinic_id, c.clinic_name, c.city, a.booking_channel,
        'BILL' AS record_type, b.bill_status, r.payment_category, COUNT(*) AS bill_count,
        SUM(b.gross_amount) AS gross_revenue, SUM(b.discount_amount) AS discounts,
        SUM(b.net_amount) AS net_revenue
        FROM silver_billing b JOIN silver_billing_reconciliation r ON r.bill_id=b.bill_id
        JOIN silver_visits v ON v.visit_id=b.visit_id
        JOIN silver_appointments a ON a.appointment_id=v.appointment_id
        JOIN silver_clinics c ON c.clinic_id=v.clinic_id
        GROUP BY b.bill_date, c.clinic_id, c.clinic_name, c.city, a.booking_channel,
                 b.bill_status, r.payment_category""",
    """SELECT DATE(p.payment_datetime) AS activity_date, c.clinic_id, c.clinic_name, c.city,
        a.booking_channel, 'PAYMENT' AS record_type, SUM(p.payment_amount) AS successful_collections
        FROM silver_payments p JOIN silver_billing b ON b.bill_id=p.bill_id
        JOIN silver_visits v ON v.visit_id=b.visit_id
        JOIN silver_appointments a ON a.appointment_id=v.appointment_id
        JOIN silver_clinics c ON c.clinic_id=v.clinic_id
        WHERE p.payment_status='SUCCESS'
        GROUP BY DATE(p.payment_datetime), c.clinic_id, c.clinic_name, c.city, a.booking_channel""",
]


def export(output, prompt_password=False):
    validation = json.loads((ROOT / "docs/Testing_Report/post_cdc_validation.json").read_text(encoding="utf-8"))
    comparison = json.loads((ROOT / "docs/Testing_Report/post_cdc_mysql_comparisons.json").read_text(encoding="utf-8"))
    if validation["status"] != "PASS" or comparison["status"] != "PASS":
        raise ValueError("A passing Silver validation and comparison report is required")
    connection = connect(prompt_password)
    cursor = connection.cursor(dictionary=True)
    rows = []
    try:
        cursor.execute("USE CareBridge_Analytics_DB")
        cursor.execute("SELECT batch_id, row_counts, verification_status FROM silver_loads")
        loads = cursor.fetchall()
        if len(loads) != 1 or loads[0]["batch_id"] != validation["batch"] or loads[0]["verification_status"] != "VERIFIED":
            raise ValueError("Silver load metadata does not match the validation batch")
        counts = loads[0]["row_counts"]
        if isinstance(counts, str): counts = json.loads(counts)
        for dataset in validation["datasets"]:
            name = dataset["dataset"]
            if name not in {"clinics","patients","appointments","visits","billing","payments","patient_history","billing_reconciliation"}:
                raise ValueError("Unexpected dataset")
            cursor.execute(f"SELECT COUNT(*) AS n FROM silver_{name}")
            n = cursor.fetchone()["n"]
            if n != dataset["records"] or n != counts[name] or dataset["status"] != "PASS" or dataset["issues"]:
                raise ValueError(f"Quality report does not match verified table {name}")
            # All rows passed the recorded checks. No row-level failures were reported.
            rows.append(dict(record_type="QUALITY", dataset_name=name, batch_id=validation["batch"],
                processed_records=n, accepted_records=n, rejected_records=0, duplicate_records=0,
                validation_status="PASS", gold_reconciliation="PENDING"))
        cursor.execute("SELECT SUM(net_amount) AS net FROM silver_billing")
        if cursor.fetchone()["net"] != Decimal(comparison["financial_figures"]["corrected_revenue"]):
            raise ValueError("Silver revenue differs from the verified comparison")
        cursor.execute("SELECT COALESCE(SUM(payment_amount),0) AS paid FROM silver_payments WHERE payment_status='SUCCESS'")
        if cursor.fetchone()["paid"] != Decimal(comparison["financial_figures"]["successful_payments"]):
            raise ValueError("Silver collections differ from the verified comparison")
        checks = comparison["reported_comparisons"]
        rows.append(dict(record_type="RECON", batch_id=validation["batch"], dataset_name="Silver financial controls",
            comparison_count=len(checks), matching_comparisons=sum(bool(c["match"]) for c in checks),
            mismatching_comparisons=sum(not c["match"] for c in checks),
            validation_status="PASS" if all(c["match"] for c in checks) else "FAIL", gold_reconciliation="PENDING"))
        for query in QUERIES:
            cursor.execute(query)
            rows.extend(cursor.fetchall())
        for row in rows:
            if row.get("activity_date"):
                row["month_start"] = row["activity_date"].replace(day=1)
        rows.sort(key=lambda r: tuple(str(r.get(k, "")) for k in ("record_type","activity_date","clinic_id","booking_channel","bill_status","payment_category","dataset_name")))
        with output.open("x", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        return len(rows)
    finally:
        cursor.close()
        connection.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New CSV snapshot path")
    parser.add_argument("--prompt-password", action="store_true")
    args = parser.parse_args()
    print(f"Exported {export(args.output, args.prompt_password):,} aggregate rows")
