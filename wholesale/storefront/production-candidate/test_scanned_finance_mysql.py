"""Scanned pallets keep their reviewed finances through every legacy recalculation mode."""
from decimal import Decimal
from pathlib import Path
import unittest
import test_pipeline_orders_mysql as fixture

finance = fixture.finance


class ScannedFinanceTests(unittest.TestCase):
    query = fixture.PipelineOrderTests.query
    setUp = fixture.PipelineOrderTests.setUp

    def scanned(self, code='BCP000001', incomplete=False):
        self.query("INSERT INTO boxes(code,name,units,status,precio_final,cost,pvp_total,base_price,rate,discount,margin_percent) VALUES (%s,'Escaneado ficticio',3,'Disponible',50,1.24,90,50,0,0,10)", (code,))
        self.query("INSERT INTO box_items(box_code,asin,quantity,pvp_ud,precio_lote_ud) VALUES (%s,'SYNTHETIC',3,30,16.67)",(code,))
        if incomplete:
            self.query('UPDATE boxes SET pvp_total=NULL,rate=NULL WHERE code=%s',(code,))
            self.query('UPDATE box_items SET precio_lote_ud=NULL WHERE box_code=%s',(code,))
        return self.snapshot(code)

    def snapshot(self, code):
        return (self.query('SELECT * FROM boxes WHERE code=%s',(code,)),
                self.query('SELECT * FROM box_items WHERE box_code=%s ORDER BY id',(code,)))

    def test_full_recalc_preserves_scanned_and_updates_legacy(self):
        before = self.scanned()
        finance.recalcular_finanzas(full_recalc=True)
        self.assertEqual(self.snapshot('BCP000001'),before)
        self.assertEqual(self.query("SELECT precio_final,cost FROM boxes WHERE code='MP99001'"),[dict(precio_final=Decimal('10'),cost=Decimal('8'))])

    def test_pending_recalc_leaves_incomplete_scanned_values_untouched(self):
        before = self.scanned(incomplete=True)
        self.assertNotIn('BCP000001',[r['code'] for r in finance.obtener_datos_pallets()])
        finance.recalcular_finanzas()
        self.assertEqual(self.snapshot('BCP000001'),before)

    def test_explicit_scanned_scope_does_not_expand_to_all_pallets(self):
        before = self.scanned()
        legacy = self.snapshot('MP99001')
        codes = finance.resolve_scope_codes(boxes=[' bcp000001 '])
        self.assertEqual(codes,['BCP000001'])
        self.assertEqual(finance.obtener_datos_pallets(full_recalc=True,box_codes=codes),[])
        finance.recalcular_finanzas(full_recalc=True,box_codes=codes)
        self.assertEqual(self.snapshot('BCP000001'),before)
        self.assertEqual(self.snapshot('MP99001'),legacy)

    def test_asin_scope_with_scanned_and_legacy_updates_only_legacy(self):
        before = self.scanned()
        path = Path(self.tmp.name)/'asins.txt'
        path.write_text('SYNTHETIC\n')
        codes = finance.resolve_scope_codes(from_asins=path)
        self.assertIn('BCP000001',codes)
        finance.recalcular_finanzas(full_recalc=True,box_codes=codes)
        self.assertEqual(self.snapshot('BCP000001'),before)
        self.assertEqual(float(self.query("SELECT precio_final FROM boxes WHERE code='MP99001'")[0]['precio_final']),10)

    def test_exclusion_matches_only_entire_numeric_bcp_series(self):
        for code in ('BCP000001','bcp000002','BCPX000003','XBCP000004','BCP000005X'):
            self.scanned(code)
        rows = {r['code'] for r in finance.obtener_datos_pallets(full_recalc=True)}
        self.assertNotIn('BCP000001',rows)
        self.assertNotIn('bcp000002',rows)
        self.assertTrue({'BCPX000003','XBCP000004','BCP000005X','MP99001','MP99002'} <= rows)

    def test_stale_scanned_candidate_is_rechecked_before_writes(self):
        from unittest.mock import patch
        before = self.scanned()
        original = finance.obtener_datos_pallets
        def select(*args, **kwargs):
            if kwargs.get('connection') is None:
                return [dict(code='BCP000001')]
            return original(*args, **kwargs)
        with patch.object(finance,'obtener_datos_pallets',side_effect=select):
            finance.recalcular_finanzas(full_recalc=True)
        self.assertEqual(self.snapshot('BCP000001'),before)
