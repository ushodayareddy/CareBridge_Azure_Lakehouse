"""Load the source ZIP into dedicated MySQL baseline tables without overwriting data."""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.source_bundle import read_bundle
from quality.validation import parse_date, parse_time, validate_batch
from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent
FIELDS = {
    "clinics": ("clinic_id", "clinic_name", "city", "region", "active_flag"),
    "patients": ("patient_id", "city", "registration_date", "source_system", "updated_at"),
    "appointments": ("appointment_id", "patient_id", "clinic_id", "appointment_datetime", "appointment_status", "booking_channel", "updated_at"),
    "visits": ("visit_id", "appointment_id", "patient_id", "clinic_id", "visit_datetime", "visit_type", "visit_status"),
    "billing": ("bill_id", "visit_id", "bill_date", "gross_amount", "discount_amount", "net_amount", "bill_status", "updated_at"),
    "payments": ("payment_id", "bill_id", "payment_datetime", "payment_amount", "payment_status", "payment_reference"),
}


def convert(column, value):
    if value == "": return None
    if column in ("registration_date", "bill_date"): return parse_date(value)
    if column.endswith("_at") or column.endswith("_datetime"): return parse_time(value).replace(tzinfo=None)
    if column.endswith("_amount"): return Decimal(value)
    if column == "active_flag": return int(value)
    return value


def verify(cursor, rows):
    counts = {}
    for name, expected in rows.items():
        cursor.execute(f"SELECT COUNT(*) FROM baseline_{name}")
        counts[name] = cursor.fetchone()[0]
        if counts[name] != len(expected):
            raise RuntimeError(f"Count mismatch for {name}")
    cursor.execute("SELECT SUM(gross_amount), SUM(discount_amount), SUM(net_amount) FROM baseline_billing")
    actual = cursor.fetchone()
    fields = ("gross_amount", "discount_amount", "net_amount")
    expected = tuple(sum((Decimal(r[f]) for r in rows["billing"]), Decimal(0)) for f in fields)
    if tuple(v or Decimal(0) for v in actual) != expected:
        raise RuntimeError("Billing totals differ from source")
    return counts, dict(zip(fields, map(str, expected)))


def load(archive, batch_id, prompt_password=False, resume_empty_schema=False):
    if not batch_id.strip() or len(batch_id) > 80: raise ValueError("Invalid batch ID")
    rows, locations, hashes, _ = read_bundle(archive)
    statuses = json.loads((ROOT / "quality" / "baseline_statuses.json").read_text(encoding="utf-8"))
    validation = validate_batch(rows, batch_id, source_files=locations, status_values=statuses)
    if any(i.severity == "CRITICAL" for i in validation.issues()):
        raise RuntimeError("Critical source validation errors; no data loaded")
    fingerprint = hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()
    connection = connect(prompt_password)
    cursor = connection.cursor()
    try:
        cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'CareBridge_Analytics_DB'")
        existing_tables = {row[0] for row in cursor.fetchall()}
        if existing_tables:
            if "baseline_loads" not in existing_tables:
                known = {"baseline_" + name for name in FIELDS}
                if not resume_empty_schema or not existing_tables.issubset(known):
                    raise RuntimeError("Existing database is not a recognized baseline; no changes made")
                for table in sorted(existing_tables):
                    cursor.execute(f"SELECT COUNT(*) FROM CareBridge_Analytics_DB.{table}")
                    if cursor.fetchone()[0]:
                        raise RuntimeError("Partial schema contains data; no changes made")
        for statement in statements(HERE / "01_baseline_schema.sql"):
            cursor.execute(statement)
        connection.commit()
        cursor.execute("SELECT batch_id, source_fingerprint FROM baseline_loads")
        loads = cursor.fetchall()
        if loads:
            if len(loads) != 1 or loads[0] != (batch_id, fingerprint):
                raise RuntimeError("A different baseline is already loaded; no data overwritten")
            counts, totals = verify(cursor, rows)
            connection.rollback()
            return {"status": "EXISTING_VERIFIED", "counts": counts, "billing_totals": totals}
        for name in FIELDS:
            cursor.execute(f"SELECT COUNT(*) FROM baseline_{name}")
            if cursor.fetchone()[0]:
                raise RuntimeError("Baseline tables contain untracked data; no data overwritten")
        cursor.execute("SELECT COUNT(*) FROM baseline_quality_scorecards")
        if cursor.fetchone()[0]: raise RuntimeError("Untracked scorecards exist; no data overwritten")
        for name, fields in FIELDS.items():
            columns = ", ".join(fields)
            placeholders = ", ".join(["%s"] * len(fields))
            values = [tuple(convert(f, r[f]) for f in fields) for r in rows[name]]
            for start in range(0, len(values), 500):
                cursor.executemany(f"INSERT INTO baseline_{name} ({columns}) VALUES ({placeholders})", values[start:start + 500])
        counts, totals = verify(cursor, rows)
        cursor.execute("INSERT INTO baseline_loads (batch_id, source_fingerprint, source_label, loaded_at_utc, row_counts, billing_totals, verification_status) VALUES (%s,%s,%s,UTC_TIMESTAMP(6),%s,%s,%s)",
            (batch_id, fingerprint, Path(archive).name, json.dumps(counts), json.dumps(totals), "VERIFIED"))
        for name, result in validation.datasets.items():
            status = "FAIL" if any(i.severity == "CRITICAL" for i in result.issues) else "PASS"
            cursor.execute("INSERT INTO baseline_quality_scorecards VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (batch_id, name, len(result.source_rows), len(result.accepted_rows), len(result.rejections),
                 result.duplicate_count, None, status, "PENDING_TARGET", "PENDING_TARGET"))
        connection.commit()
        return {"status": "LOADED_AND_VERIFIED", "counts": counts, "billing_totals": totals}
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", required=True, type=Path)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--prompt-password", action="store_true")
    parser.add_argument("--resume-empty-schema", action="store_true", help="Resume a failed schema creation only when all known partial tables are empty")
    args = parser.parse_args()
    try:
        print(json.dumps(load(args.archive, args.batch, args.prompt_password, args.resume_empty_schema), indent=2))
    except (ValueError, RuntimeError, OSError) as exc:
        print(f"Load failed: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"MySQL load failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
