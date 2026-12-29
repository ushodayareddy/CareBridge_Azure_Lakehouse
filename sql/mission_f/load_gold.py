"""Import verified Gold snapshots into separate, repeatable MySQL tables."""
import argparse
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.gold_validation import GOLD, SPECS, NUMERIC, read, run
from mysql_connection import connect, statements

ORDER = ('clinic_scorecard', 'daily_appointments', 'appointment_performance', 'monthly_revenue',
         'billing_reconciliation', 'patient_visit_frequency', 'patient_history')
INTEGER = {'total_appointments','completed','cancelled','no_show','total_visits','visit_count','source_sequence'}


def convert(field, value):
    if value == '': return None
    if field in INTEGER: return int(value)
    if field in NUMERIC: return Decimal(value)
    if field in ('effective_from','effective_to'): return datetime.fromisoformat(value)
    if field == 'appointment_date': return datetime.strptime(value, '%Y-%m-%d').date()
    if field == 'current_flag': return int(value.lower() == 'true')
    return value


def load(folder=GOLD, prompt_password=False):
    validation = run(folder)
    if validation['status'] != 'PASS': raise ValueError('Gold validation failed; nothing imported')
    batch, run_id = validation['batch_id'], validation['run_id']
    digest = hashlib.sha256()
    data = {}
    for name in ORDER:
        path = folder / (name + '.csv')
        digest.update(name.encode()); digest.update(path.read_bytes())
        fields, rows = read(path)
        data[name] = (fields, [tuple(convert(f, r[f]) for f in fields) for r in rows])
    fingerprint = digest.hexdigest()
    conn = connect(prompt_password); cur = conn.cursor(buffered=True)
    try:
        for statement in statements(Path(__file__).with_name('12_gold_schema.sql')): cur.execute(statement)
        conn.commit()
        cur.execute('SELECT source_fingerprint, run_id FROM gold_loads WHERE batch_id=%s', (batch,))
        existing = cur.fetchone()
        # A later publication can reuse the batch. It is accepted only after
        # comparing every stored row below, even if CSV ordering changed.
        cur.execute('SELECT batch_id, source_fingerprint FROM gold_verified_runs WHERE run_id=%s', (run_id,))
        verified_run = cur.fetchone()
        if verified_run and verified_run != (batch, fingerprint):
            raise RuntimeError('Conflicting Gold run fingerprint; existing data preserved')
        if not existing:
            for name in ORDER:
                cur.execute(f'SELECT COUNT(*) FROM gold_{name} WHERE batch_id=%s', (batch,))
                if cur.fetchone()[0]: raise RuntimeError(f'Untracked rows in gold_{name}; existing data preserved')
            for name in ORDER:
                fields, values = data[name]
                sql = f"INSERT INTO gold_{name} ({', '.join(fields)}) VALUES ({', '.join(['%s']*len(fields))})"
                for i in range(0, len(values), 500): cur.executemany(sql, values[i:i+500])
        counts = {}
        for name in ORDER:
            fields, values = data[name]
            cur.execute(f"SELECT {', '.join(fields)} FROM gold_{name} WHERE batch_id=%s", (batch,))
            actual = cur.fetchall()
            if len(actual) != len(values) or set(actual) != set(values):
                raise RuntimeError(f'Stored Gold rows differ from export: {name}')
            counts[name] = len(actual)
        if not existing:
            cur.execute('INSERT INTO gold_loads VALUES (%s,%s,%s,UTC_TIMESTAMP(6),%s)',
                        (batch, fingerprint, run_id, json.dumps(counts)))
        if not verified_run:
            cur.execute('INSERT INTO gold_verified_runs VALUES (%s,%s,%s,UTC_TIMESTAMP(6))', (run_id, batch, fingerprint))
        conn.commit()
        return dict(status='EXISTING_VERIFIED' if existing else 'LOADED_AND_VERIFIED', batch=batch,
                    run_id=run_id, counts=counts, fingerprint=fingerprint)
    except Exception:
        conn.rollback(); raise
    finally:
        cur.close(); conn.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--folder', type=Path, default=ROOT / GOLD)
    parser.add_argument('--prompt-password', action='store_true')
    args = parser.parse_args()
    print(json.dumps(load(args.folder, args.prompt_password), indent=2))
