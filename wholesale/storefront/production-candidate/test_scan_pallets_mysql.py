import sys,unittest,json,secrets,ast
from contextlib import contextmanager
from decimal import Decimal
import mysql.connector
import scan_pallets as p
DB='bestcash_scan_test'
from pathlib import Path
from mysql_test_support import connect as test_connect, ensure_schema
def connect():return test_connect(DB)
class Shop:
 @contextmanager
 def tx(self):yield None
 def user(self,c,token,admin):
  if token!='admin':raise ValueError('Acceso denegado')
  return {'id':'test-admin','name':'Test admin'}
 @property
 def inventory(self):return self
 @contextmanager
 def inventory_tx(self):
  c=connect();q=c.cursor(dictionary=True)
  try:c.start_transaction();yield q;c.commit()
  except:c.rollback();raise
  finally:q.close();c.close()
class Inventory:
 tx=Shop.inventory_tx
class App(Shop):
 inventory=Inventory()
class Tests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  ensure_schema(DB)
  with App.inventory.tx() as q:p.install(q)
 def setUp(self):
  self.s=App()
  with self.s.inventory.tx() as q:
   for table in ['storefront_scan_events','storefront_scan_lines','storefront_scan_drafts','box_items','boxes','amazon_delivery','amazon_scraped_products']:q.execute('DELETE FROM '+table)
   for item,cost,lpn in [('test-1','1.235','LPN-TEST-1'),('test-2','2.50','LPN-TEST-2')]:
    q.execute('INSERT INTO amazon_delivery(ItemId,ShipmentRequestID,Asin,ItemDesc,Units,UnitRecovery,UnitCost,AmazonPrice,LPN,FNSku,manifest_date,ItemPkgWeight,ItemPkgWeightUOM) VALUES(%s,%s,%s,%s,3,%s,20,30,%s,%s,%s,100,%s)',(item,'shipment','TESTASIN01','Producto de prueba',cost,lpn,'XTEST00001','2026-12-01','g'))
 def draft(self):return p.create(self.s,'admin',{'request_key':secrets.token_hex(16)})
 def add(self,r,item='test-1',quantity=1):return p.quantity(self.s,'admin',{'id':r['id'],'version':r['version'],'item_id':item,'quantity':quantity})
 def ready(self):
  r=self.add(self.draft());return p.save(self.s,'admin',{'id':r['id'],'version':r['version'],'name':'Pallet prueba','category':'Hogar','price_cents':5000})
 def test_lookup_and_authorization(self):
  with self.assertRaises(ValueError):p.listing(self.s,'customer',{})
  self.assertEqual(len(p.lookup(self.s,'admin',{'barcode':'TESTASIN01'})['matches']),2)
  self.assertEqual(p.lookup(self.s,'admin',{'barcode':'LPN-TEST-1'})['matches'][0]['item_id'],'test-1')
 def test_quantities_concurrency_and_discard(self):
  r=self.draft();old=dict(r);r=self.add(r,quantity=2)
  with self.assertRaises(ValueError):self.add(old,quantity=2)
  other=self.draft()
  with self.assertRaises(ValueError):self.add(other,quantity=2)
  p.discard(self.s,'admin',{'id':r['id'],'version':r['version']});self.assertEqual(self.add(other,quantity=3)['totals']['units'],3)
 def test_missing_cost_and_sale_floor(self):
  r=self.ready();r=p.save(self.s,'admin',dict(id=r['id'],version=r['version'],name='Prueba',category='Hogar',price_cents=1))
  with self.assertRaises(ValueError):p.publish(self.s,'admin',dict(id=r['id'],version=r['version'],removed_from_origin=True))
 def test_publish_materialize_retry_cost_preserved(self):
  r=self.ready();data=dict(id=r['id'],version=r['version'],removed_from_origin=True)
  queued=p.publish(self.s,'admin',data);self.assertEqual(queued['state'],'queued');self.assertEqual(p.publish(self.s,'admin',data)['id'],r['id'])
  with self.assertRaises(ValueError):self.add(queued)
  # Execute the real worker's pure materialization function against the isolated database.
  tree=ast.parse((Path(__file__).resolve().parents[2]/'scripts/publish_scanned_pallets.py').read_text());fn=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=='materialize');ns={'full':p.full,'Decimal':Decimal,'event':p.event};exec(compile(ast.Module(body=[fn],type_ignores=[]),'worker','exec'),ns)
  with self.s.inventory.tx() as q:
   ns['materialize'](q,queued);ns['materialize'](q,queued)
   q.execute('SELECT cost,precio_final,units FROM boxes WHERE code=%s',(r['code'],));b=q.fetchone();self.assertEqual(b['precio_final'],Decimal('50'));self.assertEqual(b['cost'],Decimal('1.24'));self.assertEqual(b['units'],1)
   q.execute('SELECT count(*) n FROM box_items WHERE box_code=%s',(r['code'],));self.assertEqual(q.fetchone()['n'],1)
  # The legacy finance pipeline must preserve the real worker's source snapshots.
  from unittest.mock import patch
  import test_pipeline_orders_mysql as pipeline
  def financial_snapshot():
   with self.s.inventory.tx() as q:
    q.execute('SELECT * FROM boxes WHERE code=%s',(r['code'],));box=q.fetchone()
    q.execute('SELECT * FROM box_items WHERE box_code=%s ORDER BY id',(r['code'],));return box,q.fetchall()
  before=financial_snapshot()
  with patch.object(pipeline.finance,'get_connection',side_effect=connect):
   for full in (False,True):
    pipeline.finance.recalcular_finanzas(full_recalc=full,box_codes=[r['code']])
    self.assertEqual(financial_snapshot(),before)

 def test_require_physical_confirmation(self):
  r=self.ready()
  with self.assertRaises(ValueError):p.publish(self.s,'admin',{'id':r['id'],'version':r['version']})
if __name__=='__main__':unittest.main()
