"""Load and verify a post-CDC Silver export in separate MySQL reporting tables."""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.post_cdc_validation import FIELDS, MONEY, DATES, TIMES, flag, read_export, validate
from quality.validation import parse_date, parse_time
from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent


def convert(field, value):
    if value == "": return None
    if field in DATES: return parse_date(value)
    if field in TIMES: return parse_time(value).replace(tzinfo=None)
    if field in MONEY: return Decimal(value)
    if field in ("current_flag", "active_flag"): return int(flag(value))
    if field == "source_sequence": return int(value)
    return value


def fingerprint(folder):
    digest = hashlib.sha256()
    for name in FIELDS:
        digest.update(name.encode())
        digest.update((folder / (name + ".csv")).read_bytes())
    return digest.hexdigest()


def verify_tables(cursor, data):
    counts = {}
    for name, fields in FIELDS.items():
        expected = {tuple(convert(field, row[field]) for field in fields) for row in data[name]}
        cursor.execute(f"SELECT {', '.join(fields)} FROM silver_{name}")
        actual = set(cursor.fetchall())
        cursor.execute(f"SELECT COUNT(*) FROM silver_{name}")
        count = cursor.fetchone()[0]
        if count != len(data[name]) or actual != expected:
            raise RuntimeError(f"Stored rows differ from export for {name}")
        counts[name] = count
    return counts


def load(folder, prompt_password=False):
    result = validate(folder)
    if result["status"] != "PASS": raise ValueError("Silver validation failed; no data loaded")
    data = read_export(folder)
    digest = fingerprint(folder)
    connection = connect(prompt_password)
    cursor = connection.cursor()
    try:
        for statement in statements(HERE / "09_post_cdc_schema.sql"):
            cursor.execute(statement)
        connection.commit()  # MySQL DDL commits independently of the data transaction.
        cursor.execute("SELECT batch_id, source_fingerprint FROM silver_loads")
        existing = cursor.fetchall()
        if existing:
            if existing != [(result["batch"], digest)]:
                raise RuntimeError("Different Silver batch already loaded; no rows changed")
            counts = verify_tables(cursor, data)
            connection.rollback()
            return {"status": "EXISTING_VERIFIED", "counts": counts, "figures": result["figures"]}
        for name in FIELDS:
            cursor.execute(f"SELECT COUNT(*) FROM silver_{name}")
            if cursor.fetchone()[0]: raise RuntimeError(f"Untracked rows in silver_{name}; no rows changed")
        for name, fields in FIELDS.items():
            values = [tuple(convert(f, row[f]) for f in fields) for row in data[name]]
            sql = f"INSERT INTO silver_{name} ({', '.join(fields)}) VALUES ({', '.join(['%s'] * len(fields))})"
            for start in range(0, len(values), 500):
                cursor.executemany(sql, values[start:start + 500])
        counts = verify_tables(cursor, data)
        cursor.execute("INSERT INTO silver_loads VALUES (%s,%s,%s,UTC_TIMESTAMP(6),%s,%s,%s)",
                       (result["batch"], digest, "POST_CDC_SILVER", json.dumps(counts),
                        json.dumps(result["figures"]), "VERIFIED"))
        connection.commit()
        return {"status": "LOADED_AND_VERIFIED", "counts": counts, "figures": result["figures"]}
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=ROOT / "outputs/post_cdc_silver")
    parser.add_argument("--prompt-password", action="store_true")
    parser.add_argument("--report", type=Path, help="New JSON result file")
    args = parser.parse_args()
    result = load(args.folder, args.prompt_password)
    if args.report:
        with args.report.open("x", encoding="utf-8") as handle: json.dump(result, handle, indent=2)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
