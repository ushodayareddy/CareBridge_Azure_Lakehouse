"""Regression checks for Gold validation and the checked-in dashboard snapshot."""
import csv
from decimal import Decimal
import json
from pathlib import Path
import unittest

from quality.gold_validation import classify, compare_table, history_issues, rate

ROOT = Path(__file__).resolve().parents[1]
GOLD = ROOT / 'dashboard/gold'


class GoldValidationTest(unittest.TestCase):
    def test_classification_boundaries(self):
        for paid, status in [('0','UNPAID'), ('5','PARTIALLY_PAID'), ('10','FULLY_PAID'), ('11','OVERPAID')]:
            self.assertEqual(classify(Decimal('10'), Decimal(paid)), status)
        self.assertEqual(classify(Decimal('0'), Decimal('0')), 'FULLY_PAID')

    def test_rates_round_half_up(self):
        self.assertEqual(rate(1, 6), Decimal('16.67'))
        self.assertEqual(rate(0, 0), Decimal('0.00'))

    def test_compare_detects_duplicates_and_changed_values(self):
        fields = ['patient_id','visit_count','batch_id']
        expected = [dict(patient_id='P1',visit_count=Decimal(2))]
        raw = [dict(patient_id='P1',visit_count='3',batch_id='B'), dict(patient_id='P1',visit_count='3',batch_id='B')]
        result = compare_table('patient_visit_frequency',fields,raw,expected,'B')
        self.assertEqual((result['status'],result['duplicates'],result['changed']), ('FAIL',1,1))

    def test_compare_detects_missing_and_wrong_batch(self):
        fields = ['patient_id','visit_count','batch_id']
        expected = [dict(patient_id='P1',visit_count=Decimal(2))]
        result = compare_table('patient_visit_frequency',fields,[dict(patient_id='P2',visit_count='',batch_id='X')],expected,'B')
        self.assertEqual(result['status'],'FAIL')
        self.assertGreater(result['issue_count'],0)
        self.assertEqual(result['missing'],1)

    def test_history_half_open_and_overlap(self):
        rows = [dict(patient_id='P1',effective_from='2026-01-01 00:00:00',effective_to='2026-02-01 00:00:00',current_flag='False'),
                dict(patient_id='P1',effective_from='2026-02-01 00:00:00',effective_to='',current_flag='True')]
        self.assertEqual(history_issues(rows),[])
        rows[0]['effective_to'] = '2026-02-02 00:00:00'
        self.assertTrue(history_issues(rows))


class GoldDashboardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = json.loads((GOLD / 'CareBridge_Gold.SemanticModel/model.bim').read_text(encoding='utf-8'))['model']
        cls.tables = {t['name']:t for t in cls.model['tables']}

    def rows(self, name):
        with (GOLD / 'data' / (name + '.csv')).open(encoding='utf-8',newline='') as stream:
            return list(csv.DictReader(stream))

    def test_snapshot_sources_exist(self):
        for name, table in self.tables.items():
            self.assertTrue((GOLD / 'data' / (name + '.csv')).exists())
            expression = table['partitions'][0]['source']['expression']
            self.assertIn('File.Contents(GoldFolder', expression[1])

    def test_financial_snapshot_matches_validation(self):
        checks = json.loads((ROOT / 'docs/Testing_Report/gold_independent_validation.json').read_text(encoding='utf-8'))
        expected = {c['check']:Decimal(c['expected']) for c in checks['checks'] if c['check'] in
                    ('Corrected revenue','Successful collections','Net balance')}
        rows = self.rows('gold_monthly_revenue')
        for field, check in [('net_revenue','Corrected revenue'),('collections','Successful collections'),('net_balance','Net balance')]:
            self.assertEqual(sum((Decimal(r[field]) for r in rows),Decimal(0)),expected[check])

    def test_privacy_and_relationships(self):
        for t in self.tables.values():
            self.assertFalse({c['name'] for c in t['columns']} & {'full_name','date_of_birth'})
        for rel in self.model['relationships']:
            for t,c in [('fromTable','fromColumn'),('toTable','toColumn')]:
                self.assertIn(rel[c],{x['name'] for x in self.tables[rel[t]]['columns']})

    def test_four_pages_and_visual_bindings(self):
        pages = GOLD / 'CareBridge_Gold.Report/definition/pages'
        order = json.loads((pages/'pages.json').read_text(encoding='utf-8'))['pageOrder']
        self.assertEqual(len(order),4)
        for page in order:
            for path in (pages/page/'visuals').glob('*/visual.json'):
                visual = json.loads(path.read_text(encoding='utf-8'))['visual']
                for role in visual.get('query',{}).get('queryState',{}).values():
                    for p in role['projections']:
                        kind, binding = next(iter(p['field'].items()))
                        table = self.tables[binding['Expression']['SourceRef']['Entity']]
                        members = table.get('measures',[]) if kind == 'Measure' else table['columns']
                        self.assertIn(binding['Property'],{m['name'] for m in members})


if __name__ == '__main__': unittest.main()
