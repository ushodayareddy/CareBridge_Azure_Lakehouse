"""Independent, row-grain validation of published Gold against post-CDC Silver.

Run from the repository root with python -m quality.gold_validation. No private
patient attributes are read or written to the report.
"""
import argparse
import csv
import json
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

GOLD = Path('outputs/gold_csv/ce3d782ff6b2')
SILVER = Path('outputs/post_cdc_silver')
REPORT = Path('docs/Testing_Report/gold_independent_validation.json')
SPECS = {
    'daily_appointments': ('appointment_date clinic_id booking_channel', 'total_appointments'),
    'appointment_performance': ('clinic_id', 'total_appointments completed cancelled no_show completed_rate cancelled_rate no_show_rate'),
    'monthly_revenue': ('bill_month clinic_id', 'gross_revenue total_discount net_revenue collections net_balance'),
    'billing_reconciliation': ('bill_id', 'net_amount paid_amount balance'),
    'patient_visit_frequency': ('patient_id', 'visit_count'),
    'clinic_scorecard': ('clinic_id', 'total_appointments completed cancelled no_show completed_rate cancelled_rate no_show_rate total_visits net_revenue collections net_balance'),
    'patient_history': ('patient_id effective_from', 'source_sequence'),
}
NUMERIC = {field for _, fields in SPECS.values() for field in fields.split()}
OPTIONAL = {'effective_to'}
CENT = Decimal('0.01')


def read(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        rows = list(reader)
        return reader.fieldnames, rows


def money(value):
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def rate(count, total):
    return money(Decimal(count) * 100 / total) if total else Decimal('0.00')


def normalize(field, value):
    if value is None or value == '':
        return None
    if field in NUMERIC:
        return Decimal(str(value))
    if field == 'current_flag':
        if str(value).lower() not in ('true', 'false'):
            raise ValueError('invalid boolean')
        return str(value).lower() == 'true'
    if field in ('effective_from', 'effective_to'):
        return datetime.fromisoformat(str(value)).isoformat(sep=' ')
    if field == 'appointment_date':
        return datetime.strptime(str(value), '%Y-%m-%d').date().isoformat()
    if field == 'bill_month':
        return datetime.strptime(str(value), '%Y-%m').strftime('%Y-%m')
    return str(value)


def keyed(rows, fields):
    return {tuple(r[f] for f in fields.split()): r for r in rows}


def expected_tables(silver):
    clinics = {r['clinic_id']: r for r in silver['clinics']}
    visits = {r['visit_id']: r for r in silver['visits']}
    daily, perf, monthly, frequency, score = {}, {}, {}, {}, {}
    billing = []
    for cid, c in clinics.items():
        perf[cid] = dict(clinic_id=cid, clinic_name=c['clinic_name'], total_appointments=0, completed=0, cancelled=0, no_show=0)
        score[cid] = dict(clinic_id=cid, clinic_name=c['clinic_name'], clinic_city=c['city'], region=c['region'], total_visits=0,
                          net_revenue=Decimal(0), collections=Decimal(0), net_balance=Decimal(0))
    for a in silver['appointments']:
        cid = a['clinic_id']; c = clinics[cid]; p = perf[cid]
        day = datetime.fromisoformat(a['appointment_datetime']).date().isoformat()
        key = (day, cid, a['booking_channel'])
        if key not in daily:
            daily[key] = dict(appointment_date=day, clinic_id=cid, clinic_name=c['clinic_name'], clinic_city=c['city'],
                              booking_channel=a['booking_channel'], total_appointments=0)
        daily[key]['total_appointments'] += 1
        p['total_appointments'] += 1
        field = {'COMPLETED':'completed', 'CANCELLED':'cancelled', 'NO_SHOW':'no_show'}.get(a['appointment_status'])
        if field:
            p[field] += 1
    for cid, p in perf.items():
        for name in ('completed', 'cancelled', 'no_show'):
            p[name + '_rate'] = rate(p[name], p['total_appointments'])
        score[cid].update({k:v for k,v in p.items() if k not in ('clinic_id', 'clinic_name')})
    visit_counts = Counter()
    for v in silver['visits']:
        visit_counts[v['patient_id']] += 1
        score[v['clinic_id']]['total_visits'] += 1
    for b in silver['billing_reconciliation']:
        cid = visits[b['visit_id']]['clinic_id']; c = clinics[cid]
        month = datetime.fromisoformat(b['bill_date']).strftime('%Y-%m')
        key = (month, cid)
        if key not in monthly:
            monthly[key] = dict(bill_month=month, clinic_id=cid, clinic_name=c['clinic_name'], gross_revenue=Decimal(0),
                                total_discount=Decimal(0), net_revenue=Decimal(0), collections=Decimal(0), net_balance=Decimal(0))
        for src, dst in [('gross_amount','gross_revenue'), ('discount_amount','total_discount'), ('net_amount','net_revenue'),
                         ('paid_amount','collections'), ('balance','net_balance')]:
            monthly[key][dst] += money(b[src])
        for src, dst in [('net_amount','net_revenue'), ('paid_amount','collections'), ('balance','net_balance')]:
            score[cid][dst] += money(b[src])
        billing.append(dict(bill_id=b['bill_id'], clinic_id=cid, clinic_name=c['clinic_name'], net_amount=money(b['net_amount']),
                            paid_amount=money(b['paid_amount']), balance=money(b['balance']), payment_category=b['payment_category']))
    frequency = [dict(patient_id=p['patient_id'], visit_count=visit_counts[p['patient_id']]) for p in silver['patients']]
    history = [{k:normalize(k,v) for k,v in r.items()} for r in silver['patient_history']]
    return dict(daily_appointments=list(daily.values()), appointment_performance=list(perf.values()),
                monthly_revenue=list(monthly.values()), billing_reconciliation=billing, patient_visit_frequency=frequency,
                clinic_scorecard=list(score.values()), patient_history=history)


def compare_table(name, fields, raw, expected, batch):
    key_fields = SPECS[name][0]
    issues, actual = [], []
    required = set(expected[0]) | {'batch_id'} if expected else {'batch_id'}
    if set(fields or ()) != required:
        issues.append(f'schema mismatch: expected {sorted(required)}, got {fields}')
    for row in raw:
        try:
            if any(row.get(k) in (None, '') for k in required - OPTIONAL):
                issues.append('missing required value')
            if row.get('batch_id') != batch:
                issues.append('unexpected batch')
            actual.append({k:normalize(k,v) for k,v in row.items() if k != 'batch_id'})
        except (ValueError, ArithmeticError, TypeError) as exc:
            issues.append(f'invalid value: {exc}')
    a, e = keyed(actual, key_fields), keyed(expected, key_fields)
    duplicates = len(actual) - len(a)
    missing, extra = e.keys() - a.keys(), a.keys() - e.keys()
    changed = [k for k in a.keys() & e.keys() if a[k] != e[k]]
    return dict(table=name, rows=len(raw), expected_rows=len(expected), duplicates=duplicates, missing=len(missing),
                unexpected=len(extra), changed=len(changed), issues=issues[:10], issue_count=len(issues),
                status='PASS' if not (issues or duplicates or missing or extra or changed) else 'FAIL')


def history_issues(rows):
    by_patient = defaultdict(list)
    for r in rows:
        by_patient[r['patient_id']].append(r)
    issues = []
    for pid, records in by_patient.items():
        try:
            ordered = sorted(records, key=lambda r: datetime.fromisoformat(r['effective_from']))
            if sum(normalize('current_flag', r['current_flag']) for r in ordered) > 1:
                issues.append(f'{pid}: multiple current rows')
            for i, r in enumerate(ordered):
                start = datetime.fromisoformat(r['effective_from'])
                end = datetime.fromisoformat(r['effective_to']) if r.get('effective_to') else None
                current = normalize('current_flag', r['current_flag'])
                if current != (end is None) or (end and end <= start):
                    issues.append(f'{pid}: invalid interval or flag')
                if i + 1 < len(ordered) and (end is None or end > datetime.fromisoformat(ordered[i+1]['effective_from'])):
                    issues.append(f'{pid}: overlapping intervals')
        except (ValueError, TypeError) as exc:
            issues.append(f'{pid}: {exc}')
    return issues


def classify(net, paid):
    if paid == net:
        return 'FULLY_PAID'
    if paid > net:
        return 'OVERPAID'
    if paid == 0:
        return 'UNPAID'
    return 'PARTIALLY_PAID'


def run(gold=GOLD, silver=SILVER, upstream=Path('outputs/gold_validation.json')):
    from .post_cdc_validation import validate as validate_silver
    silver_quality = validate_silver(silver)
    if silver_quality['status'] != 'PASS':
        raise ValueError('Post-CDC Silver validation failed')
    report = json.loads(upstream.read_text(encoding='utf-8'))
    names = ('clinics','patients','appointments','visits','billing','payments','billing_reconciliation','patient_history')
    s = {name:read(silver / f'{name}.csv')[1] for name in names}
    expected = expected_tables(s)
    raw = {name:read(gold / f'{name}.csv') for name in SPECS}
    tables = [compare_table(name, *raw[name], expected[name], report['batch_id']) for name in SPECS]
    rows = {name:raw[name][1] for name in SPECS}
    total = lambda name, field: sum((Decimal(r[field]) for r in rows[name]), Decimal(0))
    revenue, collections, balance = (total('monthly_revenue', f) for f in ('net_revenue','collections','net_balance'))
    categories = dict(Counter(r['payment_category'] for r in rows['billing_reconciliation']))
    perf_sum = lambda f: total('appointment_performance', f)
    silver_status = Counter(a['appointment_status'] for a in s['appointments'])
    sc_count = len(rows['clinic_scorecard'])
    actual_expected = {
        'Daily appointment reconciliation': (total('daily_appointments','total_appointments'), len(s['appointments'])),
        'Completed appointments': (perf_sum('completed'), silver_status['COMPLETED']),
        'Cancelled appointments': (perf_sum('cancelled'), silver_status['CANCELLED']),
        'No-show appointments': (perf_sum('no_show'), silver_status['NO_SHOW']),
        'Clinic scorecard count': (sc_count, len(s['clinics'])),
        'Visit reconciliation': (total('clinic_scorecard','total_visits'), len(s['visits'])),
        'Billing count': (len(rows['billing_reconciliation']), len(s['billing_reconciliation'])),
        'Unique bills': (len({r['bill_id'] for r in rows['billing_reconciliation']}), len(s['billing_reconciliation'])),
        'Active patient count': (len(rows['patient_visit_frequency']), len(s['patients'])),
        'Patient history count': (len(rows['patient_history']), len(s['patient_history'])),
        'Corrected revenue': (revenue, Decimal(report['net_revenue'])),
        'Successful collections': (collections, Decimal(report['collections'])),
        'Net balance': (balance, Decimal(report['net_balance'])),
        'Financial equation': (revenue - collections, balance),
        'Payment categories': (categories, dict(Counter(r['payment_category'] for r in s['billing_reconciliation']))),
        'Scorecard revenue reconciliation': (total('clinic_scorecard','net_revenue'), revenue),
        'Null appointment dates': (sum(not r['appointment_date'] for r in rows['daily_appointments']), 0),
        'Null billing months': (sum(not r['bill_month'] for r in rows['monthly_revenue']), 0),
    }
    checks = [dict(check=k, actual=a, expected=e, upstream_pass=report['checks'].get(k), status='PASS' if a == e and report['checks'].get(k) is True else 'FAIL')
              for k,(a,e) in actual_expected.items()]
    invalid_categories = sum(classify(money(r['net_amount']), money(r['paid_amount'])) != r['payment_category'] or
                             money(r['net_amount']) - money(r['paid_amount']) != money(r['balance'])
                             for r in rows['billing_reconciliation'])
    hi = history_issues(rows['patient_history'])
    passed = all(t['status'] == 'PASS' for t in tables + checks) and not invalid_categories and not hi and set(report['checks']) == set(actual_expected)
    return dict(status='PASS' if passed else 'FAIL', run_id=report['run_id'], batch_id=report['batch_id'],
                silver_validation=silver_quality['status'],
                tables=tables, checks=checks, payment_category_counts=categories, invalid_payment_classifications=invalid_categories,
                history_interval_issues=hi, comparison='All Gold rows independently reconstructed from post-CDC Silver; half-open history intervals.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gold', type=Path, default=GOLD)
    parser.add_argument('--silver', type=Path, default=SILVER)
    parser.add_argument('--report', type=Path, default=REPORT)
    args = parser.parse_args()
    result = run(args.gold, args.silver)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2, default=str) + '\n', encoding='utf-8')
    for t in result['tables']:
        print(f"{t['table']:<26} {t['rows']:>6}  {t['status']}  changed={t['changed']} missing={t['missing']} unexpected={t['unexpected']}")
    print(f"Gold checks: {sum(c['status']=='PASS' for c in result['checks'])}/{len(result['checks'])}; overall {result['status']}")
    return 0 if result['status'] == 'PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
