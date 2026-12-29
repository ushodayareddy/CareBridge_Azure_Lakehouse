"""Export readable evidence from actual Gold validation and SQL reports."""
import argparse
import json
from pathlib import Path

from .gold_validation import GOLD, NUMERIC, read

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / 'docs/Testing_Report'


def export(destination):
    destination.mkdir(parents=True, exist_ok=True)
    validation = json.loads((REPORTS / 'gold_independent_validation.json').read_text(encoding='utf-8'))
    sql = json.loads((REPORTS / 'gold_mysql_verification.json').read_text(encoding='utf-8'))
    def save(name, lines):
        (destination / (name + '.txt')).write_text('\n'.join(lines) + '\n', encoding='utf-8')
    lines = [f'Gold export inspection | run {validation["run_id"]}', '']
    for table in validation['tables']:
        fields, rows = read(GOLD / (table['table'] + '.csv'))
        lines += [f'{table["table"]} | {len(rows):,} rows', ', '.join(fields), '']
    save('gold_schema_inspection', lines)
    lines = [f'Independent Gold validation | {validation["status"]}', '']
    lines += [f'{t["table"]:<26} {t["rows"]:>6,}  {t["status"]}  missing={t["missing"]} duplicate={t["duplicates"]} changed={t["changed"]}' for t in validation['tables']]
    lines += ['', 'Reported controls']
    lines += [f'{c["check"]}: {c["status"]}' for c in validation['checks']]
    save('gold_validation_results', lines)
    lines = [f'MySQL Gold verification | {sql["status"]}', f'Batch: {sql["batch"]}', '', 'Executed queries']
    lines += [f'Q{q["query"]}  {q["file"]}  {q["rows"]:,} rows' for q in sql['queries']]
    lines += ['', 'Checks'] + [f'{k}: {"PASS" if v else "FAIL"}' for k,v in sql['checks'].items()]
    save('gold_mysql_checks', lines)
    lines = ['MySQL Gold financial reconciliation', '']
    lines += [f'{k}: INR {v}' for k,v in sql['financial'].items()]
    lines += ['', 'Billing classifications'] + [f'{k}: {v:,}' for k,v in sql['payment_categories'].items()]
    save('gold_financial_reconciliation', lines)
    for q in sql['queries']:
        lines = [f'MySQL query {q["query"]} | {q["file"]}', f'Rows returned: {q["rows"]:,}', '', 'Actual result sample']
        for i,row in enumerate(q['sample'],1):
            lines += [f'Row {i}'] + [f'  {k}: {v}' for k,v in row.items()] + ['']
        save(f'query_{q["query"]:02d}', lines)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    export(parser.parse_args().output)
