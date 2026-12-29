"""Execute all seven Gold queries and compare their results with the exports."""
import argparse
from collections import Counter
from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from quality.gold_validation import GOLD, SPECS, read, classify
from load_gold import convert
from mysql_connection import connect, statements

HERE = Path(__file__).resolve().parent
REPORT = ROOT / 'docs/Testing_Report/gold_mysql_verification.json'
QUERY_TABLES = ('daily_appointments','appointment_performance','monthly_revenue','billing_reconciliation',
                'patient_visit_frequency','clinic_scorecard','patient_history')


def run(folder=GOLD, prompt_password=False):
    data = {name:read(folder / (name + '.csv')) for name in SPECS}
    batch = data['daily_appointments'][1][0]['batch_id']
    history = data['patient_history'][1]
    # Select an actual closed version, so the demonstration exercises history.
    version = next(r for r in history if r['effective_to'] and r['source_sequence'] != '0')
    pid, instant = version['patient_id'], datetime.fromisoformat(version['effective_from'])
    conn = connect(prompt_password); cur = conn.cursor(dictionary=True, buffered=True)
    checks, queries = {}, []
    try:
        cur.execute('USE CareBridge_Analytics_DB')
        upstream = json.loads((ROOT / 'outputs/gold_validation.json').read_text(encoding='utf-8'))
        cur.execute('SELECT batch_id FROM gold_verified_runs WHERE run_id=%s', (upstream['run_id'],))
        if cur.fetchone() != {'batch_id':batch}: raise RuntimeError('Gold run has not been verified in MySQL')
        cur.execute('SET @gold_batch=%s, @patient_id=%s, @as_of_utc=%s', (batch, pid, instant))
        for i, name in enumerate(QUERY_TABLES, 1):
            path = next((HERE / 'queries/gold').glob(f'{i:02d}_*.sql'))
            cur.execute(statements(path)[0]); result = cur.fetchall()
            fields, source = data[name]
            fields = [f for f in fields if f != 'batch_id']
            if i == 7:
                source = [r for r in source if r['patient_id'] == pid and datetime.fromisoformat(r['effective_from']) <= instant
                          and (not r['effective_to'] or instant < datetime.fromisoformat(r['effective_to']))]
            expected = {tuple(convert(f, r[f]) for f in fields) for r in source}
            actual = {tuple(r[f] for f in fields) for r in result}
            checks[f'query_{i}_matches_export'] = len(result) == len(source) and actual == expected
            if i == 4:
                checks['payment_categories'] = all(r['calculated_category'] == r['payment_category'] and
                    r['balance'] == r['net_amount'] - r['paid_amount'] for r in result)
                categories = dict(Counter(r['calculated_category'] for r in result))
            queries.append(dict(query=i, file=path.name, rows=len(result), sample=result[:2]))
        cur.execute('SET @gold_batch=%s', (batch,))
        index = 0
        for sql in statements(HERE / '13_gold_checks.sql'):
            cur.execute(sql); result = cur.fetchall(); index += 1
            if index <= 4:
                checks[next(iter(result[0]))] = next(iter(result[0].values())) == 0
            elif index == 5:
                financial = result[0]
                checks['financial_controls'] = (financial['net_revenue'] == Decimal(upstream['net_revenue']) and
                    financial['collections'] == Decimal(upstream['collections']) and financial['net_balance'] == Decimal(upstream['net_balance'])
                    and financial['gross_equation_difference'] == financial['balance_equation_difference'] == 0)
            elif index == 6:
                checks['category_counts_match'] = {r['payment_category']: r['bills'] for r in result} == categories
        boundaries = 0
        for r in history:
            if r['source_sequence'] == '0': continue
            cur.execute('''SELECT city, source_sequence FROM gold_patient_history WHERE batch_id=%s AND patient_id=%s
                AND effective_from <= %s AND (effective_to IS NULL OR %s < effective_to)''',
                (batch, r['patient_id'], r['effective_from'], r['effective_from']))
            found = cur.fetchall(); boundaries += 1
            checks[f"history_boundary_{r['patient_id']}_{r['source_sequence']}"] = len(found) == 1 and found[0] == {
                'city':r['city'], 'source_sequence':int(r['source_sequence'])}
        return dict(status='PASS' if all(checks.values()) else 'FAIL', batch=batch, run_id=upstream['run_id'], checks=checks, queries=queries,
                    financial=financial, payment_categories=categories, historical_parameters=dict(patient_id=pid, as_of_utc=instant),
                    historical_boundaries_tested=boundaries)
    finally:
        cur.close(); conn.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prompt-password', action='store_true')
    parser.add_argument('--report', type=Path, default=REPORT)
    args = parser.parse_args()
    result = run(prompt_password=args.prompt_password)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2, default=str) + '\n', encoding='utf-8')
    for q in result['queries']: print(f"Q{q['query']} {q['file']}: {q['rows']} rows")
    print(f"Checks: {sum(result['checks'].values())}/{len(result['checks'])} PASS; {result['status']}")
    print('Financial:', result['financial']); print('Categories:', result['payment_categories'])
    raise SystemExit(0 if result['status'] == 'PASS' else 1)
