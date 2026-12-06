"""Real pipeline transactions against synthetic, disposable MySQL fixtures only."""
import importlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

import mysql.connector
import pandas as pd
from inventory import Inventory, InventoryError
from mysql_test_support import connect, ensure_schema

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
with patch('dotenv.load_dotenv'):
    ingest = importlib.import_module('wholesale.pipeline.ingest')
    finance = importlib.import_module('wholesale.pipeline.finance')
DB = 'bestcash_storefront_integration_test'


class TrackedConnection:
    def __init__(self, connection, hook=None, before=False):
        self.connection, self.hook, self.before = connection, hook, before
        self.closed = self.rolled_back = False
    def __getattr__(self, name):
        return getattr(self.connection, name)
    def cursor(self, *args, **kwargs):
        cursor = self.connection.cursor(*args, **kwargs)
        hook, before = self.hook, self.before
        class Cursor:
            def __getattr__(self, name):
                return getattr(cursor, name)
            def execute(self, sql, params=()):
                if hook and before:
                    hook(sql, params)
                result = cursor.execute(sql, params)
                if hook and not before:
                    hook(sql, params)
                return result
        return Cursor()
    def rollback(self):
        self.rolled_back = True
        self.connection.rollback()
    def close(self):
        self.closed = True
        self.connection.close()


class PipelineOrderTests(unittest.TestCase):
    def query(self, sql, params=()):
        with connect(DB) as c:
            q = c.cursor(dictionary=True)
            q.execute(sql, params)
            result = q.fetchall() if q.with_rows else []
            c.commit()
            return result

    def setUp(self):
        ensure_schema(DB)
        self.query('DELETE FROM storefront_claims')
        self.query('DELETE FROM box_items')
        self.query('DELETE FROM boxes')
        self.query('DELETE FROM amazon_scraped_products')
        self.query('DELETE FROM amazon_delivery')
        for code in ('MP99001', 'MP99002'):
            self.query("INSERT INTO boxes(code,name,units,precio_final,status,margin_percent,discount) VALUES (%s,'Original',2,100,'Disponible',10,0)", (code,))
            self.query("INSERT INTO box_items(box_code,asin,quantity,pvp_ud,precio_lote_ud) VALUES (%s,'SYNTHETIC',2,50,5)", (code,))
        self.query("INSERT INTO amazon_scraped_products(asin,precio,precio_amazon,precio_coste) VALUES ('SYNTHETIC','50','50','4')")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.xlsx = Path(self.tmp.name)/'MP99001_synthetic.xlsx'
        pd.DataFrame([{'asin':'SYNTHETIC','units':3,'totalweightkg':2}]).to_excel(self.xlsx, index=False)
        self.connections = []
        self.hook = None
        self.before_hook = False
        def factory():
            c = connect(DB)
            c.autocommit = True  # Explicit transaction must also work with autocommit callers.
            wrapped = TrackedConnection(c, self.hook, self.before_hook)
            self.connections.append(wrapped)
            return wrapped
        for module in (ingest, finance):
            patcher = patch.object(module, 'get_connection', side_effect=factory)
            patcher.start()
            self.addCleanup(patcher.stop)
        # Never consume local commercial overrides, even when testing the mixed working tree.
        original_exists = Path.exists
        patcher = patch.object(Path, 'exists', lambda p: False if p.name == 'sale_price_overrides.json' else original_exists(p))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.inv = Inventory(lambda: connect(DB), 'pipeline-test')

    def claim(self, code='MP99001', owner='test-order'):
        self.inv.acquire([dict(code=code, owner=owner, price=10000)])

    def snapshot(self):
        return {t:self.query('SELECT * FROM '+t+' ORDER BY 1') for t in ('boxes','box_items','storefront_claims')}

    def run_ingest(self):
        ingest.process_file(str(self.xlsx), {'MP99001':'Updated'})

    def run_finance(self):
        finance.recalcular_finanzas(full_recalc=True, box_codes=['MP99001','MP99002'])

    def test_ingest_reserved_and_sold_orders_unchanged(self):
        self.claim()
        for state in ('reserved','sold'):
            if state == 'sold':
                self.inv.apply([dict(code='MP99001',owner='test-order',state='sold')])
            before = self.snapshot()
            with self.assertRaisesRegex(ValueError, 'bloqueado'):
                self.run_ingest()
            self.assertEqual(self.snapshot(), before)
            self.assertTrue(self.xlsx.exists())
            self.assertTrue(self.connections[-1].rolled_back)
            self.assertTrue(self.connections[-1].closed)

    def test_ingest_failure_after_insert_rolls_back_deleted_contents(self):
        before = self.snapshot()
        def fail(sql, params):
            if 'INSERT INTO box_items' in sql:
                raise RuntimeError('synthetic interruption after insert')
        self.hook = fail
        with self.assertRaisesRegex(RuntimeError, 'synthetic interruption'):
            self.run_ingest()
        self.assertEqual(self.snapshot(), before)
        self.assertTrue(self.connections[-1].rolled_back and self.connections[-1].closed)

    def test_ingest_new_box_failure_does_not_leave_parent(self):
        self.query("DELETE FROM box_items WHERE box_code='MP99001'")
        self.query("DELETE FROM boxes WHERE code='MP99001'")
        self.test_ingest_failure_after_insert_rolls_back_deleted_contents()

    def test_claim_read_failure_aborts_without_mutations(self):
        def fail(sql, params):
            if 'SELECT owner FROM storefront_claims' in sql:
                raise RuntimeError('synthetic unavailable claims')
        self.hook = fail
        for pipeline in (self.run_ingest, self.run_finance):
            with self.subTest(pipeline=pipeline.__name__):
                before = self.snapshot()
                with self.assertRaisesRegex(RuntimeError,'unavailable claims'):
                    pipeline()
                self.assertEqual(self.snapshot(),before)
                self.assertTrue(self.connections[-1].rolled_back and self.connections[-1].closed)

    def test_ingest_invalid_excel_never_opens_connection(self):
        pd.DataFrame([{'invalid':1}]).to_excel(self.xlsx, index=False)
        with self.assertRaisesRegex(ValueError, 'columnas obligatorias'):
            self.run_ingest()
        self.assertEqual(self.connections, [])

    def test_ingest_unclaimed_commits_and_closes(self):
        self.run_ingest()
        self.assertEqual(self.query("SELECT name,units FROM boxes WHERE code='MP99001'"),[dict(name='Updated',units=3)])
        self.assertEqual(self.query("SELECT quantity FROM box_items WHERE box_code='MP99001'"),[dict(quantity=3)])
        self.assertTrue(self.connections[-1].closed)
        self.assertFalse(self.connections[-1].rolled_back)

    def test_finance_preserves_claimed_and_updates_unclaimed(self):
        self.claim()
        before = self.snapshot()
        self.run_finance()
        after = self.snapshot()
        self.assertEqual(before['boxes'][0],after['boxes'][0])
        self.assertEqual(before['box_items'][0],after['box_items'][0])
        self.assertEqual(before['storefront_claims'],after['storefront_claims'])
        self.assertEqual(float(after['boxes'][1]['precio_final']),10)
        self.assertEqual(float(after['boxes'][1]['cost']),8)
        self.assertTrue(all(c.closed for c in self.connections))

    def test_finance_failure_rolls_back_entire_batch(self):
        before = self.snapshot()
        def fail(sql, params):
            if 'UPDATE box_items' in sql and params[-2] == 'MP99002':
                raise RuntimeError('synthetic failure on second pallet')
        self.hook = fail
        with self.assertRaisesRegex(RuntimeError,'second pallet'):
            self.run_finance()
        self.assertEqual(self.snapshot(),before)
        self.assertTrue(self.connections[-1].rolled_back and self.connections[-1].closed)

    def test_finance_refreshes_inputs_after_initial_selection(self):
        original = finance.obtener_datos_pallets
        def select(*args, **kwargs):
            result = original(*args, **kwargs)
            if kwargs.get('connection') is None:
                self.query("UPDATE amazon_scraped_products SET precio='80'")
                self.query("UPDATE boxes SET margin_percent=20 WHERE code='MP99001'")
            return result
        with patch.object(finance,'obtener_datos_pallets',side_effect=select):
            self.run_finance()
        row = self.query("SELECT pvp_total,precio_final FROM boxes WHERE code='MP99001'")[0]
        self.assertEqual((float(row['pvp_total']),float(row['precio_final'])),(160,32))

    def test_finance_rechecks_sale_after_selection(self):
        original = finance.obtener_datos_pallets
        def select(*args, **kwargs):
            result = original(*args, **kwargs)
            if kwargs.get('connection') is None:
                self.query("UPDATE boxes SET status='Vendido' WHERE code='MP99001'")
            return result
        with patch.object(finance,'obtener_datos_pallets',side_effect=select):
            self.run_finance()
        self.assertEqual(float(self.query("SELECT precio_final FROM boxes WHERE code='MP99001'")[0]['precio_final']),100)

    def race(self, pipeline, checkout_first):
        locked, proceed, competing = threading.Event(), threading.Event(), threading.Event()
        def hold(sql, params):
            if ('UPDATE boxes SET status=' in sql if checkout_first else sql.startswith('SELECT status FROM boxes') or sql.startswith('SELECT code FROM boxes')):
                if not locked.is_set():
                    locked.set()
                    if not proceed.wait(10):
                        raise RuntimeError('race synchronization timeout')
        def observe(sql, params):
            if 'FROM boxes' in sql and 'FOR UPDATE' in sql:
                competing.set()
        def checkout():
            try:
                self.claim()
                return True
            except InventoryError:
                return False
        if checkout_first:
            self.inv = Inventory(lambda: TrackedConnection(connect(DB),hold),'pipeline-test')
            self.hook = observe
            self.before_hook = True
        else:
            self.hook = hold
            self.inv = Inventory(lambda: TrackedConnection(connect(DB),observe,before=True),'pipeline-test')
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(checkout if checkout_first else pipeline)
            try:
                self.assertTrue(locked.wait(10))
                second = pool.submit(pipeline if checkout_first else checkout)
                self.assertTrue(competing.wait(10))
                self.assertFalse(second.done())
            finally:
                proceed.set()
            first_result = first.result(timeout=15)
            if checkout_first and pipeline == self.run_ingest:
                with self.assertRaisesRegex(ValueError,'bloqueado'):
                    second.result(timeout=15)
            else:
                second_result = second.result(timeout=15)
                if not checkout_first and pipeline == self.run_finance:
                    self.assertFalse(second_result) # Checkout rejects the now obsolete price.
                elif not checkout_first:
                    self.assertTrue(second_result)
            if checkout_first:
                self.assertTrue(first_result)
        self.assertEqual(len(self.query("SELECT * FROM storefront_claims WHERE code='MP99001'")),0 if not checkout_first and pipeline == self.run_finance else 1)

    def test_checkout_waits_for_ingest_commit(self):
        self.race(self.run_ingest,False)
        self.assertEqual(self.query("SELECT units,status FROM boxes WHERE code='MP99001'"),[dict(units=3,status='Reservado')])

    def test_ingest_waits_then_rejects_checkout_claim(self):
        self.race(self.run_ingest,True)
        self.assertEqual(self.query("SELECT units,status FROM boxes WHERE code='MP99001'"),[dict(units=2,status='Reservado')])

    def test_checkout_waits_then_rejects_recalculated_price(self):
        self.race(self.run_finance,False)

    def test_finance_waits_then_preserves_checkout_price(self):
        self.race(self.run_finance,True)
        self.assertEqual(float(self.query("SELECT precio_final FROM boxes WHERE code='MP99001'")[0]['precio_final']),100)
