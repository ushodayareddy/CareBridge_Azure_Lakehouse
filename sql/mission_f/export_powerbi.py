"""Export a privacy-safe preliminary snapshot from the local MySQL baseline."""
import argparse
import csv
from pathlib import Path
import sys

from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent
FIELDS = ("activity_date", "month_start", "clinic_id", "clinic_name", "city", "booking_channel", "record_type",
          "dataset_name", "batch_id", "appointments", "completed_appointments", "cancelled_appointments", "no_show_appointments",
          "visits", "gross_revenue", "discounts", "net_revenue", "successful_collections", "processed_records",
          "accepted_records", "rejected_records", "duplicate_records", "validation_status", "gold_gate_status", "bill_status", "bill_count")


def export(output, prompt_password=False):
    connection = connect(prompt_password)
    cursor = connection.cursor(dictionary=True)
    try:
        for statement in statements(HERE / "08_powerbi_preliminary_views.sql"):
            cursor.execute(statement)
        cursor.execute("SELECT * FROM report_preliminary_activity ORDER BY activity_date, clinic_id, booking_channel, record_type")
        rows = cursor.fetchall()
        for row in rows:
            row["month_start"] = row["activity_date"].replace(day=1)
        cursor.execute("SELECT * FROM baseline_quality_scorecards ORDER BY batch_id, dataset_name")
        for card in cursor.fetchall():
            rows.append({"record_type": "QUALITY", "dataset_name": card["dataset_name"], "batch_id": card["batch_id"],
                "processed_records": card["total_records"], "accepted_records": card["accepted_records"],
                "rejected_records": card["rejected_records"], "duplicate_records": card["duplicate_records"],
                "validation_status": card["validation_status"], "gold_gate_status": card["gold_gate_status"]})
        with Path(output).open("x", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=FIELDS, restval="")
            writer.writeheader()
            writer.writerows(rows)
        return len(rows)
    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path, help="New CSV path")
    parser.add_argument("--prompt-password", action="store_true")
    args = parser.parse_args()
    try:
        print(f"Exported {export(args.output, args.prompt_password)} aggregate rows")
    except Exception as exc:
        print(f"Export failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
