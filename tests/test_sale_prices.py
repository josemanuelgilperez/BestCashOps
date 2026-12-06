import json
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from wholesale.pipeline.sale_prices import (validate_overrides, load_overrides,
    exceptional_price, allocate_unit_prices)


class SalePriceTests(unittest.TestCase):
    def rule(self, **changes):
        value = dict(price='10.00', minimum_profit='1.00')
        value.update(changes)
        return {'MP99001':value}

    def allocate(self, price, quantities, references):
        rows = [dict(id=i+1,quantity=q,pvp_ud=p) for i,(q,p) in enumerate(zip(quantities,references))]
        result = allocate_unit_prices(rows,Decimal(price))
        self.assertEqual(sum(q*result[i+1] for i,q in enumerate(quantities)),Decimal(price))
        return result

    def test_normalizes_and_preserves_decimal_money(self):
        result = validate_overrides({' mp99001 ':dict(price='10.20',minimum_profit=0)})
        self.assertEqual(result,{'MP99001':dict(price=Decimal('10.20'),minimum_profit=Decimal(0))})

    def test_rejects_bad_schema_and_codes(self):
        for value in ([],None,{'BCP000001':self.rule()['MP99001']},{'MP1':{}},
                      {'MP1':dict(price=1,minimum_profit=0,other=2)},
                      {'MP1':dict(price=1,minimum_profit=0),' mp1 ':dict(price=1,minimum_profit=0)}):
            with self.subTest(value=value),self.assertRaises(ValueError):
                validate_overrides(value)

    def test_optional_approval_metadata_and_disabled_rules(self):
        for approval in (True,'Revisión sintética'):
            self.assertIn('MP99001',validate_overrides(self.rule(approved=approval)))
        self.assertEqual(validate_overrides(self.rule(approved=False)),{})
        for approval in (None,1,{},'', ' '):
            with self.assertRaises(ValueError):validate_overrides(self.rule(approved=approval))

    def test_rejects_invalid_and_overprecise_amounts(self):
        for value in (True,False,None,[],{},'',-1,'NaN','Infinity','-Infinity','1.001','10000000000'):
            for field in ('price','minimum_profit'):
                with self.subTest(value=value,field=field),self.assertRaises(ValueError):
                    validate_overrides(self.rule(**{field:value}))
        with self.assertRaises(ValueError):validate_overrides(self.rule(price=0))

    def test_loads_missing_file_as_no_overrides_and_validates_whole_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'synthetic.json'
            self.assertEqual(load_overrides(path),{})
            path.write_text(json.dumps(self.rule()))
            self.assertEqual(load_overrides(path)['MP99001']['price'],Decimal(10))
            for raw in ('{"MP1":{"price":1,"price":2,"minimum_profit":0}}',
                        '{"MP1":{"price":1,"minimum_profit":0},"MP1":{"price":2,"minimum_profit":0}}',
                        '{"MP1":{"price":NaN,"minimum_profit":0}}','{broken'):
                path.write_text(raw)
                with self.assertRaises(ValueError):load_overrides(path)

    def test_profit_floor_rounds_up_and_enforces_storage_limit(self):
        rule=validate_overrides(self.rule(price='1'))['MP99001']
        self.assertEqual(exceptional_price(rule,'1.235'),Decimal('2.24'))
        self.assertEqual(exceptional_price(rule,'1.234'),Decimal('2.24'))
        with self.assertRaises(ValueError):exceptional_price(rule,'9999999999.99')
        with self.assertRaises(ValueError):exceptional_price(rule,'-1')

    def test_quantity_weighted_prices_ignore_stale_pallet_reference_total(self):
        self.assertEqual(self.allocate('10',[2,1],['2','6']),{1:Decimal('2'),2:Decimal('6')})

    def test_distributes_rounding_cents_deterministically(self):
        self.assertEqual(self.allocate('1',[1,1,1],['1','1','1']),{1:Decimal('.34'),2:Decimal('.33'),3:Decimal('.33')})
        rows=[dict(id=3,quantity=1,pvp_ud=1),dict(id=1,quantity=1,pvp_ud=1),dict(id=2,quantity=1,pvp_ud=1)]
        self.assertEqual(allocate_unit_prices(rows,Decimal(1)),self.allocate('1',[1,1,1],[1,1,1]))

    def test_quantity_blocks_and_repeated_increments(self):
        self.assertEqual(self.allocate('.07',[2,3],[1,1]),{1:Decimal('.02'),2:Decimal('.01')})
        self.assertEqual(self.allocate('.04',[2,3],[1,1]),{1:Decimal('.02'),2:Decimal('0')})

    def test_exact_fallback_can_lower_a_proportional_floor(self):
        self.assertEqual(self.allocate('.07',[2,3],[1,10]),{1:Decimal('.02'),2:Decimal('.01')})

    def test_all_zero_references_use_equal_price_per_unit(self):
        self.assertEqual(self.allocate('10',[2,3],[None,0]),{1:Decimal('2'),2:Decimal('2')})

    def test_rejects_unrepresentable_amount_without_changing_rows(self):
        rows=[dict(id=1,quantity=3,pvp_ud=10)]
        before=[dict(row) for row in rows]
        with self.assertRaises(ValueError):allocate_unit_prices(rows,Decimal('1'))
        with self.assertRaises(ValueError):self.allocate('.01',[2,3],[1,1])
        self.assertEqual(rows,before)

    def test_rejects_invalid_lines(self):
        for rows in ([],[dict(id=1,quantity=0,pvp_ud=1)],[dict(id=1,quantity=True,pvp_ud=1)],
                     [dict(id=1,quantity=1,pvp_ud=-1)], [dict(id=1,quantity=1,pvp_ud=1)]*2):
            with self.subTest(rows=rows),self.assertRaises(ValueError):allocate_unit_prices(rows,Decimal(1))
