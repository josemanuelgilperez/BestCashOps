import unittest,tempfile
from pathlib import Path
from decimal import Decimal
from unittest.mock import Mock
import envelope_costs as costs

class CostsTests(unittest.TestCase):
 def test_decimal_locales_and_bad_values(self):
  self.assertEqual(costs.amount('65,90 €'),Decimal('65.90'))
  self.assertEqual(costs.amount('1.234,56'),Decimal('1234.56'))
  for bad in ('NaN','Infinity','',None,'-1','65.901'):
   with self.assertRaises(ValueError):costs.amount(bad)
 def test_csv_explicit_recovery_only(self):
  with tempfile.TemporaryDirectory() as directory:
   path=Path(directory)/'input.csv';path.write_text('codigo;total_recovery;sobres\nMP1906;65,90;219\n')
   rows,digest=costs.read_file(path)
   self.assertEqual(rows[0]['total_recovery'],'65.90');self.assertEqual(rows[0]['packets'],219);self.assertEqual(len(digest),64)
   path.write_text('codigo;TotalCost\nMP1906;1960.46\n')
   with self.assertRaises(ValueError):costs.read_file(path)
 def test_snapshot_has_no_estimated_cost_fallback(self):
  import packet_store
  from contextlib import contextmanager
  cursor=Mock();cursor.fetchall.return_value=[]
  inventory=Mock()
  @contextmanager
  def tx():yield cursor
  inventory.tx=tx;packet_store.snapshot(inventory)
  sql=cursor.execute.call_args.args[0]
  self.assertIn('v.total_recovery AS cost',sql);self.assertNotIn('b.cost',sql)
 def test_duplicate_batch_never_writes(self):
  c=Mock();q=c.cursor.return_value;q.fetchone.side_effect=[{'category':'Sobre Sorpresa'},None]
  row={'code':'MP1906','total_recovery':'65.90'}
  with self.assertRaises(ValueError):costs.upsert(c,[row,row],'input.csv','a'*64,'Admin')
  self.assertFalse(any('INSERT' in call.args[0] for call in q.execute.call_args_list))
if __name__=='__main__':unittest.main()
