import sqlite3,unittest
from content_quantity import enrich_items,enrich
from commerce import RuleError
class QuantityTests(unittest.TestCase):
 def setUp(self):
  self.c=sqlite3.connect(':memory:');self.c.row_factory=sqlite3.Row
  self.c.execute('CREATE TABLE inventory_envelopes(code TEXT,name TEXT,packets INTEGER)')
  self.c.executemany('INSERT INTO inventory_envelopes VALUES (?,?,?)',[('A','SOBRES TIPO A',55),('B','SOBRES TIPO B',92),('M','SOBRES TIPO B',None)])
 def tearDown(self):self.c.close()
 def test_counts_and_normal_articles(self):
  items=[dict(code='A',name='SOBRES TIPO A',units=156,price=123510),dict(code='B',name='SOBRES TIPO B',units=274),dict(code='C',name='Hogar',units=7)]
  out=enrich_items(self.c,items,True)
  self.assertEqual([(x['content_quantity'],x['content_unit']) for x in out],[(55,'sobres'),(92,'sobres'),(7,'artículos')]);self.assertEqual(out[0]['price'],123510);self.assertEqual(items[0]['units'],156)
 def test_missing_never_uses_articles(self):
  i=dict(code='M',name='SOBRES TIPO B',units=999)
  self.assertIsNone(enrich_items(self.c,[i])[0]['content_quantity'])
  with self.assertRaises(RuleError):enrich_items(self.c,[i],True)
 def test_snapshot_preserved_and_historical_classification(self):
  i=dict(code='A',name='Calzado',units=156)
  self.assertEqual(enrich_items(self.c,[i],True)[0]['content_quantity'],55)
  i.update(content_unit='sobres',content_quantity=50)
  self.assertEqual(enrich_items(self.c,[i],True)[0]['content_quantity'],50)
