"""Exceptional prices are exact and atomic; all rules and stock here are synthetic."""
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
import unittest
import test_pipeline_orders_mysql as fixture
from wholesale.pipeline.sale_prices import validate_overrides,load_overrides

finance=fixture.finance


class ExceptionalPriceTests(unittest.TestCase):
    setUp=fixture.PipelineOrderTests.setUp
    query=fixture.PipelineOrderTests.query
    snapshot=fixture.PipelineOrderTests.snapshot
    claim=fixture.PipelineOrderTests.claim

    def rules(self,price='10.00',minimum_profit='0.00',code='MP99001'):
        return validate_overrides({code:dict(price=price,minimum_profit=minimum_profit)})

    def run_finance(self,rules):
        with patch.object(finance,'load_overrides',return_value=rules):
            finance.recalcular_finanzas(full_recalc=True,box_codes=['MP99001','MP99002'])

    def assert_total(self,code,expected):
        self.assertEqual(self.query('SELECT precio_final FROM boxes WHERE code=%s',(code,))[0]['precio_final'],Decimal(expected))
        self.assertEqual(self.query('SELECT SUM(quantity*precio_lote_ud) AS total FROM box_items WHERE box_code=%s',(code,))[0]['total'],Decimal(expected))

    def test_duplicate_asin_variants_use_line_identity_and_correct_weights(self):
        self.query("DELETE FROM box_items WHERE box_code='MP99001'")
        for quantity,pvp,size in [(2,2,'S'),(1,6,'L')]:
            self.query("INSERT INTO box_items(box_code,asin,quantity,pvp_ud,size) VALUES ('MP99001','SYNTHETIC',%s,%s,%s)",(quantity,pvp,size))
        self.run_finance(self.rules(price='20'))
        self.assert_total('MP99001','20')
        self.assertEqual(self.query("SELECT size,quantity,precio_lote_ud FROM box_items WHERE box_code='MP99001' ORDER BY id"),[dict(size='S',quantity=2,precio_lote_ud=Decimal(4)),dict(size='L',quantity=1,precio_lote_ud=Decimal(12))])
        self.assert_total('MP99002','10')

    def test_profit_floor_and_request_above_floor(self):
        before=self.snapshot()
        with self.assertRaisesRegex(ValueError,'repartible'):
            self.run_finance(self.rules(price='1',minimum_profit='1.01'))
        self.assertEqual(self.snapshot(),before)

    def test_minimum_profit_reapplied_after_cost_changes(self):
        self.run_finance(self.rules(price='1',minimum_profit='2'))
        self.assert_total('MP99001','10')
        self.query("UPDATE amazon_scraped_products SET precio_coste='6'")
        self.run_finance(self.rules(price='1',minimum_profit='2'))
        self.assert_total('MP99001','14')
        self.run_finance(self.rules(price='20',minimum_profit='2'))
        self.assert_total('MP99001','20')

    def test_nonrepresentable_second_pallet_rolls_back_first(self):
        before=self.snapshot()
        with self.assertRaisesRegex(ValueError,'repartible'):
            self.run_finance(self.rules(price='9.01',code='MP99002'))
        self.assertEqual(self.snapshot(),before)
        self.assertTrue(self.connections[-1].rolled_back and self.connections[-1].closed)

    def test_failure_after_writing_override_line_rolls_back_batch(self):
        before=self.snapshot()
        def fail(sql,params):
            if 'UPDATE box_items SET precio_lote_ud=%s WHERE id=' in sql:
                raise RuntimeError('synthetic interruption')
        self.hook=fail
        with self.assertRaisesRegex(RuntimeError,'synthetic interruption'):
            self.run_finance(self.rules())
        self.assertEqual(self.snapshot(),before)

    def test_invalid_configuration_aborts_before_db_access(self):
        path=Path(self.tmp.name)/'synthetic.json'
        path.write_text('{"MP99001":{"price":true,"minimum_profit":0}}')
        with patch.object(finance,'load_overrides',side_effect=lambda _:load_overrides(path)):
            with self.assertRaises(ValueError):finance.recalcular_finanzas(full_recalc=True)
        self.assertEqual(self.connections,[])

    def test_claimed_orders_and_scanned_pallets_ignore_overrides(self):
        self.claim()
        before=self.snapshot()
        self.run_finance(self.rules(price='40'))
        after=self.snapshot()
        self.assertEqual(before['boxes'][0],after['boxes'][0])
        self.assertEqual(before['box_items'][0],after['box_items'][0])
        self.assertEqual(before['storefront_claims'],after['storefront_claims'])
        self.assert_total('MP99002','10')
        self.query("INSERT INTO boxes(code,name,units,status,precio_final,cost) VALUES ('BCP000001','Escaneado',1,'Disponible',50,1)")
        with patch.object(finance,'load_overrides',return_value={'BCP000001':dict(price=Decimal(1),minimum_profit=Decimal(0))}):
            finance.recalcular_finanzas(full_recalc=True,box_codes=['BCP000001'])
        self.assertEqual(self.query("SELECT precio_final,cost FROM boxes WHERE code='BCP000001'"),[dict(precio_final=Decimal(50),cost=Decimal(1))])

    def test_repeated_recalculation_is_idempotent(self):
        self.run_finance(self.rules(price='20'))
        before=self.snapshot()
        self.run_finance(self.rules(price='20'))
        self.assertEqual(self.snapshot(),before)
