"""Verify the loaded source baseline and test a correction in a session-local table."""
import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.source_bundle import read_bundle
from load_baseline import verify
from mysql_connection import connect


def run(archive, prompt_password=False):
    rows, _, _, events = read_bundle(archive)
    corrections = {(e["business_key"], e["source_sequence"]): e for e in events
                   if e.get("entity") == "billing" and e.get("operation") == "UPDATE"}
    if not corrections:
        raise ValueError("No billing correction found in the source CDC stream")
    (bill_id, sequence), event = sorted(corrections.items(), key=lambda pair: pair[0][1])[-1]
    payload = event["payload"]
    connection = connect(prompt_password)
    cursor = connection.cursor()
    try:
        cursor.execute("USE CareBridge_Analytics_DB")
        counts, totals = verify(cursor, rows)
        cursor.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'CareBridge_Analytics_DB' AND table_name = 'baseline_patients'")
        columns = {r[0] for r in cursor.fetchall()}
        if columns & {"full_name", "date_of_birth"}:
            raise RuntimeError("Patient reporting projection contains excluded fields")
        cursor.execute("CREATE TEMPORARY TABLE tmp_mission_e_bill_probe (bill_id VARCHAR(32) PRIMARY KEY, gross_amount DECIMAL(18,2) NOT NULL, discount_amount DECIMAL(18,2) NOT NULL, net_amount DECIMAL(18,2) NOT NULL, source_sequence BIGINT NOT NULL, CHECK (net_amount = gross_amount - discount_amount))")
        cursor.execute("INSERT INTO tmp_mission_e_bill_probe SELECT bill_id, gross_amount, discount_amount, net_amount, 0 FROM baseline_billing WHERE bill_id = %s", (bill_id,))
        if cursor.rowcount != 1:
            raise RuntimeError("Correction bill is absent from baseline")
        cursor.execute("SELECT COALESCE(SUM(payment_amount), 0) FROM baseline_payments WHERE bill_id = %s AND payment_status = 'SUCCESS'", (bill_id,))
        paid = cursor.fetchone()[0]

        def snapshot():
            cursor.execute("SELECT gross_amount, discount_amount, net_amount, source_sequence FROM tmp_mission_e_bill_probe WHERE bill_id = %s", (bill_id,))
            gross, discount, net, seq = cursor.fetchone()
            status = "FULLY_PAID" if paid == net else "UNPAID" if paid == 0 else "PARTIALLY_PAID" if paid < net else "OVERPAID"
            return {"gross": str(gross), "discount": str(discount), "net": str(net), "successful_payments": str(paid),
                    "collection_status": status, "source_sequence": seq}

        before = snapshot()
        update = "UPDATE tmp_mission_e_bill_probe SET gross_amount = %s, discount_amount = %s, net_amount = %s, source_sequence = %s WHERE bill_id = %s AND source_sequence < %s"
        values = (Decimal(payload["gross_amount"]), Decimal(payload["discount_amount"]), Decimal(payload["net_amount"]), sequence, bill_id, sequence)
        cursor.execute(update, values)
        first_update = cursor.rowcount
        after = snapshot()
        cursor.execute(update, values)
        duplicate_update = cursor.rowcount
        cursor.execute("SELECT COUNT(*) FROM tmp_mission_e_bill_probe")
        probe_count = cursor.fetchone()[0]
        if first_update != 1 or duplicate_update != 0 or probe_count != 1 or Decimal(after["net"]) != Decimal(payload["net_amount"]):
            raise RuntimeError("Correction retry verification failed")
        connection.rollback()
        return {"scope": "MySQL source baseline verification and session-local correction probe",
                "counts": counts, "billing_totals": totals, "patient_projection_verified": True,
                "correction_probe": {"bill_id": bill_id, "before": before, "after": after,
                    "net_delta": str(Decimal(after["net"]) - Decimal(before["net"])),
                    "first_update_rows": first_update, "duplicate_update_rows": duplicate_update, "bill_rows": probe_count},
                "silver_gold_reconciliation": "PENDING_TARGET"}
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--prompt-password", action="store_true")
    parser.add_argument("--report", type=Path, required=True, help="New JSON report path")
    args = parser.parse_args()
    try:
        result = run(args.archive, args.prompt_password)
        with args.report.open("x", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2)
            handle.write("\n")
        print(json.dumps(result, indent=2))
    except Exception as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
