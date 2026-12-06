import importlib.util
import unittest
from copy import deepcopy
from pathlib import Path

path = Path(__file__).resolve().parents[1] / 'tpv/wallapop_item_import.py'
spec = importlib.util.spec_from_file_location('wallapop_item_import', path)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def rows(text='1,ASIN1,3.95,5,1\n'):
    return m.parse_csv(('item,asin,precio,tienda,ok_online\n' + text).encode())


class DB:
    def __init__(self, repo): self.repo = repo; self.snapshot = None
    def start_transaction(self): self.snapshot = deepcopy(self.repo.business)
    def commit(self): self.snapshot = None
    def rollback(self):
        if self.snapshot is not None: self.repo.business = self.snapshot; self.snapshot = None


class Repo:
    def __init__(self, lookups=None, fail_at=None):
        self.db = DB(self); self.business = []; self.audit = []; self.lookups = lookups or [({}, {})]
        self.lookup_calls = 0; self.fail_at = fail_at
    def start_run(self, context, rows): pass
    def held_codes(self, rows): return getattr(self, 'holds', {})
    def lookup(self, rows):
        result = self.lookups[min(self.lookup_calls, len(self.lookups)-1)]
        self.lookup_calls += 1
        return result
    def product_metadata(self, rows, enrich): return {}
    def create_item(self, row, context, metadata):
        self.business.append(row['code'])
        if len(self.business) == self.fail_at: raise ValueError('trigger: ITEM vendido')
        row.update(status='created', item_id=10 + len(self.business), reference_id=1)
    def save_result(self, context, rows, status, error=None): self.audit.append((status, deepcopy(rows)))


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.context = {'run_id':'c9b92772-882f-4a31-ab03-4bc300581a09', 'file_sha256':'a'*64,
                        'execution_id':'123', 'workflow_id':'gEKwfyNC6RjyYTtH'}
    def run_batch(self, repo, data=None, check=False):
        return m.import_batch(repo, data or rows(), self.context, lambda _: self.fail('unexpected enrichment'), check, isolate_conflicts=False)
    def test_bom_leading_zeros_and_decimal(self):
        data = b'\xef\xbb\xbfitem,asin,precio,tienda,ok_online\n108448,B083K2B95D,"3,95",5,1\n'
        row = m.parse_csv(data)[0]
        self.assertEqual(row['code'], '00108448'); self.assertEqual(row['price'], '3.95')
    def test_reject_nonfinite_negative_or_overprecision(self):
        for price in ('NaN', 'Infinity', '-1', '1.234', '10000'):
            self.assertIn('error', rows(f'1,ASIN1,{price},5,1\n')[0])
    def test_reject_duplicate_normalized_codes(self):
        self.assertTrue(all('error' in r for r in rows('1,ASIN1,1,5,1\n00000001,ASIN1,1,5,1\n')))
    def test_sold_code_rejects_whole_batch_before_any_create(self):
        repo = Repo([({}, {'00000001':[{'sales_id':123}]})])
        result = self.run_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'))
        self.assertEqual(result['status'], 'rejected'); self.assertEqual(repo.business, [])
        self.assertEqual(result['counts'], {'rejected':1,'blocked':1})
        self.assertEqual(repo.audit[0][1][0]['previous_sales'][0]['sales_id'],123)
    def test_existing_idempotent_and_matches_identity(self):
        stock = {'00000001':[{'id':90,'reference_id':1,'shop':'5','asin':'ASIN1','is_many':0}]}
        repo = Repo([(stock,{})]); result = self.run_batch(repo)
        self.assertEqual(result['status'],'committed'); self.assertEqual(result['counts'],{'existing':1})
        self.assertEqual(repo.business,[])
    def test_existing_wrong_asin_or_shop_rejected(self):
        for change in ({'asin':'ASIN2'},{'shop':'4'},{'is_many':1}):
            item = {'id':90,'reference_id':1,'shop':'5','asin':'ASIN1','is_many':0,**change}
            self.assertEqual(self.run_batch(Repo([({'00000001':[item]}, {})]))['status'],'rejected')
    def test_sold_wins_over_existing(self):
        stock={'00000001':[{'id':90,'reference_id':1,'shop':'5','asin':'ASIN1','is_many':0}]}
        self.assertEqual(self.run_batch(Repo([(stock,{'00000001':[{}]})]))['status'],'rejected')
    def test_sale_between_preflight_and_write_rejects(self):
        repo=Repo([({},{}),({}, {'00000001':[{}]})])
        self.assertEqual(self.run_batch(repo)['status'],'rejected'); self.assertEqual(repo.business,[])
    def test_trigger_failure_rolls_back_preceding_item_and_persists_failure(self):
        repo=Repo(fail_at=2)
        result=self.run_batch(repo,rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'))
        self.assertEqual(result['status'],'failed'); self.assertEqual(repo.business,[])
        self.assertTrue(all(r['item_id'] is None for r in repo.audit[-1][1]))
    def test_success_and_trace_have_all_rows(self):
        repo=Repo(); result=self.run_batch(repo)
        self.assertEqual(result['status'],'committed');self.assertEqual(result['run_id'],self.context['run_id'])
        self.assertEqual(repo.audit[0][1][0]['status'],'created')
    def test_check_only_does_not_create(self):
        repo=Repo();self.assertEqual(self.run_batch(repo,check=True)['status'],'checked');self.assertEqual(repo.business,[])
    def test_invalid_header_and_empty(self):
        for data in (b'item\n1\n', b'item,asin,precio,tienda\n'):
            with self.assertRaises(ValueError):m.parse_csv(data)

    def test_default_with_execution_metadata_keeps_valid_rows(self):
        repo = Repo([({}, {'00000001':[{'sales_id':123}]})])
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'), self.context, lambda _: {})
        self.assertEqual(result['status'], 'partial')
        self.assertEqual(repo.business, ['00000002'])

    def test_isolation_commits_valid_rows_and_reports_sold(self):
        repo = Repo([({}, {'00000001':[{'sales_id':123}]})])
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'),
                                self.context, lambda _: {}, isolate_conflicts=True)
        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['counts'], {'rejected':1, 'created':1})
        self.assertEqual(repo.business, ['00000002'])

    def test_liquidation_hold_is_not_reimported(self):
        repo = Repo(); repo.holds = {'00000001':'Liquidación pendiente de ticket'}
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'),
                                self.context, lambda _: {}, isolate_conflicts=True)
        self.assertEqual(repo.business, ['00000002'])
        self.assertEqual(result['rows'][0]['reason'], 'Liquidación pendiente de ticket')

    def test_isolated_trigger_failure_still_rolls_back_all_creates(self):
        repo = Repo(fail_at=2)
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'),
                                self.context, lambda _: {}, isolate_conflicts=True)
        self.assertEqual(result['status'], 'failed'); self.assertEqual(repo.business, [])

    def test_isolated_final_revalidation_excludes_new_sale(self):
        repo = Repo([({},{}), ({}, {'00000001':[{'sales_id':123}]})])
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'),
                                self.context, lambda _: {}, isolate_conflicts=True)
        self.assertEqual(result['status'], 'partial'); self.assertEqual(repo.business, ['00000002'])

    def test_isolated_check_only_reports_conflicts_without_writes(self):
        repo = Repo(); repo.holds = {'00000001':'Liquidación'}
        result = m.import_batch(repo, rows(), self.context, lambda _: {},
                                check_only=True, isolate_conflicts=True)
        self.assertEqual(result['status'], 'partial_checked'); self.assertEqual(repo.business, [])

    def test_missing_product_title_is_isolated(self):
        repo = Repo()
        repo.product_metadata = lambda rs, enrich: {'ASIN1': enrich('ASIN1'), 'ASIN2': {'title':'Verified'}}
        result = m.import_batch(repo, rows('1,ASIN1,1,5,1\n2,ASIN2,1,5,1\n'),
                                self.context, lambda _: None, isolate_conflicts=True)
        self.assertEqual(result['status'], 'partial'); self.assertEqual(repo.business, ['00000002'])

    def test_newly_released_hold_requires_retry_before_create(self):
        repo = Repo(); state = iter([{'00000001':'Liquidación'}, {}])
        repo.held_codes = lambda _: next(state)
        result = m.import_batch(repo, rows(), self.context, lambda _: {}, isolate_conflicts=True)
        self.assertEqual(result['status'], 'partial'); self.assertEqual(repo.business, [])

if __name__ == '__main__': unittest.main()
