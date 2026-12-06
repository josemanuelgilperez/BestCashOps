import json,tempfile,threading,unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import mysql.connector
from inventory import Inventory,InventoryError
from commerce import Commerce
from billing import Billing
DB='bestcash_storefront_integration_test'
from mysql_test_support import connect as test_connect, ensure_schema
def connect():return test_connect(DB)
class Tests(unittest.TestCase):
 def setUp(self):
  ensure_schema(DB)
  with connect() as c:
   q=c.cursor();q.execute('DELETE FROM storefront_claims');q.execute('DELETE FROM box_items');q.execute('DELETE FROM boxes')
   for code in ['TEST-A','TEST-B','TEST-C']:q.execute("INSERT INTO boxes(code,name,precio_final,status,units,show_pallet,finalized) VALUES (%s,'Pallet ficticio',400,'Disponible',1,1,0)",(code,))
   c.commit()
  self.inv=Inventory(connect,'isolated-test');self.tmp=tempfile.TemporaryDirectory();p=Path(self.tmp.name)
  (p/'catalog').write_text('[]');(p/'rates').write_text('{"enabled":false,"rates":[]}')
  self.shop=Commerce(p/'commerce.sqlite',p/'catalog',p/'rates',clock=lambda:1800000000,inventory=self.inv)
  self.shop.create_user('buyer@example.com','password-12345','Buyer');self.token=self.shop.login('buyer@example.com','password-12345')[0]
  # Valid synthetic customer data keeps inventory tests on the real order contract.
  import customer_details
  customer_details.save(self.shop,self.token,{'contact':{'name':'Buyer','phone':'600000000'}})
  Billing(self.shop).save_profile(self.token,{'profile':{'name':'Cliente ficticio','tax_id':'TEST-ONLY','address':'Dirección ficticia 1','city':'Madrid','province':'Madrid','postcode':'28001'}})
 def tearDown(self):self.tmp.cleanup()
 def query(self,sql,args=()):
  with connect() as c:
   q=c.cursor(dictionary=True);q.execute(sql,args);rows=q.fetchall() if q.with_rows else [];c.commit();return rows
 def create(self,mode='deposit'):
  return self.shop.create(self.token,{'codes':['TEST-A'],'mode':mode,'delivery':'pickup','request_key':'test-create-001'})
 def test_payment_and_balance(self):
  o=self.create();self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Reservado')
  for expected in ['Reservado','Vendido']:
   p=self.shop.prepare_payment(self.token,o['id']);session={'livemode':False,'id':'cs_test_'+p['id'],'amount_total':p['amount'],'currency':'eur','client_reference_id':p['id'],'payment_status':'paid'}
   self.shop.settle('evt_'+p['id'],session);self.shop.settle('evt_'+p['id'],session)
   self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],expected)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM receipts').fetchone()[0],2)
 def test_manual_sale_wins(self):
  self.query("UPDATE boxes SET status='Vendido' WHERE code='TEST-A'")
  with self.assertRaises(ValueError):self.create()
 def test_concurrent_claims_only_one_wins(self):
  gate=threading.Barrier(2)
  def claim(owner):
   gate.wait()
   try:self.inv.acquire([{'code':'TEST-A','owner':owner,'price':40000}]);return True
   except InventoryError:return False
  with ThreadPoolExecutor(2) as pool:self.assertEqual(sum(pool.map(claim,['order-1','order-2'])),1)
 def test_multi_pallet_atomic(self):
  self.query("UPDATE boxes SET status='Reservado' WHERE code='TEST-B'")
  with self.assertRaises(InventoryError):self.inv.acquire([{'code':c,'owner':'test','price':40000} for c in ['TEST-A','TEST-B']])
  self.assertEqual(self.query('SELECT COUNT(*) AS n FROM storefront_claims')[0]['n'],0)
 def test_manual_and_content_changes_blocked(self):
  self.create()
  for sql in ["UPDATE boxes SET status='Disponible' WHERE code='TEST-A'","UPDATE boxes SET status='Vendido' WHERE code='TEST-A'","UPDATE boxes SET precio_final=1 WHERE code='TEST-A'","DELETE FROM boxes WHERE code='TEST-A'","INSERT INTO box_items(box_code,asin,quantity) VALUES ('TEST-A','TESTASIN',1)"]:
   with self.assertRaises(mysql.connector.Error):self.query(sql)
 def test_outbox_after_failure_and_retry(self):
  o=self.create('purchase');p=self.shop.prepare_payment(self.token,o['id']);real=self.inv.apply
  session={'livemode':False,'id':'cs_test_'+p['id'],'amount_total':p['amount'],'currency':'eur','client_reference_id':p['id'],'payment_status':'paid'}
  self.inv.apply=lambda a:(_ for _ in ()).throw(ConnectionError('simulated outage'))
  with self.assertRaises(ConnectionError):self.shop.settle('event',session)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Reservado')
  self.inv.apply=real
  self.shop.settle('event',session)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Vendido')
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT COUNT(*) FROM inventory_outbox').fetchone()[0],0)
   self.assertEqual(c.execute('SELECT COUNT(*) FROM receipts').fetchone()[0],1)
 def test_offline_full_payment_marks_sold(self):
  o=self.create('purchase');self.shop.create_user('admin@bestcash.es','admin-password-123','Admin','admin');token=self.shop.login('admin@bestcash.es','admin-password-123')[0]
  Billing(self.shop).offline(token,{'request_key':'transfer-test-001','order_id':o['id'],'method':'transfer','reference':'bank-test-ref','amount':48400,'paid_at':1800000000,'reason':'Comprobante ficticio'})
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Vendido')
 def test_expired_checkout_releases(self):
  o=self.create();p=self.shop.prepare_payment(self.token,o['id'])
  self.shop.expire_session(p['id'],{'livemode':False,'id':'cs_test_example','status':'expired','payment_status':'unpaid','client_reference_id':p['id']})
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Disponible')
 def test_price_change_detected_at_claim(self):
  self.query("UPDATE boxes SET precio_final=450 WHERE code='TEST-A'")
  with self.assertRaises(InventoryError):self.inv.acquire([{'code':'TEST-A','owner':'old-price','price':40000}])
 def test_deleted_source_never_remains_available(self):
  self.shop.availability();self.query("DELETE FROM boxes WHERE code='TEST-A'")
  self.assertNotEqual(self.shop.availability()['TEST-A'],'available')
 def test_release_replay_does_not_overwrite_manual_sale(self):
  self.inv.acquire([{'code':'TEST-A','owner':'old','price':40000}]);action=[{'code':'TEST-A','owner':'old','state':'release'}]
  self.inv.apply(action);self.query("UPDATE boxes SET status='Vendido' WHERE code='TEST-A'");self.inv.apply(action)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Vendido')
 def test_release_replay_does_not_release_new_claim(self):
  self.inv.acquire([{'code':'TEST-A','owner':'old','price':40000}]);action=[{'code':'TEST-A','owner':'old','state':'release'}]
  self.inv.apply(action);self.inv.acquire([{'code':'TEST-A','owner':'new','price':40000}]);self.inv.apply(action)
  self.assertEqual(self.query("SELECT owner FROM storefront_claims WHERE code='TEST-A'")[0]['owner'],'new')
 def test_quote_no_claim(self):
  self.create('quote');self.assertEqual(self.query('SELECT COUNT(*) AS n FROM storefront_claims')[0]['n'],0)
 def test_orphan_claim_not_available(self):
  self.inv.acquire([{'code':'TEST-A','owner':'interrupted-order','price':40000}])
  with self.assertRaises(ValueError):self.create()
if __name__=='__main__':unittest.main()
