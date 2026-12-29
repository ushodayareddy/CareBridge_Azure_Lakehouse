"""Replay source CDC in memory and compare reporting-safe fields with Silver.

The original files are read from a Git ref without changing the worktree.
"""
import argparse
import csv
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import io
import json
from pathlib import Path
import subprocess

from .post_cdc_validation import FIELDS, MONEY, flag, read_export

ENTITIES = ('clinics','patients','appointments','visits','billing','payments')


def git_bytes(ref, path):
    return subprocess.check_output(['git', 'show', f'{ref}:{path}'])


def canonical(field, value):
    if value is None or value == '': return None
    if field in MONEY: return Decimal(str(value))
    if field == 'active_flag': return flag(str(value))
    if field.endswith('_at') or field.endswith('_datetime'):
        stamp = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return stamp.astimezone(timezone.utc).replace(tzinfo=None) if stamp.tzinfo else stamp
    return str(value)


def run(ref='origin/main', silver=Path('outputs/post_cdc_silver')):
    revision = subprocess.check_output(['git','rev-parse',ref], text=True).strip()
    events = json.loads(git_bytes(revision, 'data/landing/cdc_changes.json').decode('utf-8-sig'))
    silver_data = read_export(silver)
    results = []
    for entity in ENTITIES:
        fields = FIELDS[entity]; key = fields[0]
        raw = list(csv.DictReader(io.StringIO(git_bytes(revision, f'data/landing/{entity}.csv').decode('utf-8-sig'))))
        base = {r[key]:{f:canonical(f,r.get(f)) for f in fields} for r in raw}
        if len(base) != len(raw): raise ValueError(f'Duplicate source keys in {entity}')
        expected = dict(base); sequence = {}; applied = skipped = 0
        for event in sorted((e for e in events if e['entity'] == entity), key=lambda e:int(e['source_sequence'])):
            pk, seq = event['business_key'], int(event['source_sequence'])
            if seq <= sequence.get(pk, -1): skipped += 1; continue
            sequence[pk] = seq; applied += 1
            if event['operation'] == 'DELETE': expected.pop(pk, None)
            elif event['operation'] in ('INSERT','UPDATE'):
                payload = event['payload']
                if payload[key] != pk: raise ValueError('CDC key mismatch')
                expected[pk] = {f:canonical(f,payload.get(f)) for f in fields}
            else: raise ValueError(f"Unknown CDC operation {event['operation']}")
        actual = {r[key]:{f:canonical(f,r.get(f)) for f in fields} for r in silver_data[entity]}
        missing, extra = expected.keys()-actual.keys(), actual.keys()-expected.keys()
        changes = [(pk, [f for f in fields if expected[pk][f] != actual[pk][f]]) for pk in expected.keys() & actual.keys()
                   if expected[pk] != actual[pk]]
        results.append(dict(dataset=entity, source_rows=len(raw), cdc_applied=applied, cdc_repeated_or_stale=skipped,
            expected_rows=len(expected), silver_rows=len(silver_data[entity]), added_keys=len(expected.keys()-base.keys()),
            removed_keys=len(base.keys()-expected.keys()), changed_existing_keys=sum(expected[k] != base[k] for k in expected.keys() & base.keys()),
            missing=len(missing), unexpected=len(extra), changed=len(changes),
            mismatch_fields=dict(Counter(f for _,fs in changes for f in fs)),
            status='PASS' if not (missing or extra or changes) and len(actual)==len(silver_data[entity]) else 'FAIL'))
    return dict(source_revision=revision, status='PASS' if all(r['status']=='PASS' for r in results) else 'FAIL', datasets=results,
                scope='Six source entities, reporting-safe fields, latest sequence wins; Gold is separately compared to Silver.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ref', default='origin/main')
    parser.add_argument('--report', type=Path, default=Path('docs/Testing_Report/source_silver_cdc_reconciliation.json'))
    args = parser.parse_args(); result = run(args.ref)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(result, indent=2, default=str) + '\n', encoding='utf-8')
    for r in result['datasets']: print(r['dataset'], r['source_rows'], '->', r['silver_rows'], r['status'], r['mismatch_fields'])
    raise SystemExit(0 if result['status']=='PASS' else 1)
