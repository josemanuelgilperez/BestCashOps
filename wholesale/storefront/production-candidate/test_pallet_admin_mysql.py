"""Only the isolated bestcash_storefront_integration_test database is mutated."""
import unittest,json,tempfile,secrets,threading
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import mysql.connector
from inventory import Inventory,InventoryError
from commerce import Commerce,RuleError
import pallet_admin as p
DB='bestcash_storefront_integration_test'
from mysql_test_support import connect as test_connect, ensure_schema
def connect():return test_connect(DB)
class PalletAdminTests(unittest.TestCase):
 def query(self,sql,args=()):
  with connect() as c:
   q=c.cursor(dictionary=True);q.execute(sql,args);rows=q.fetchall() if q.with_rows else [];c.commit();return rows
 def setUp(self):
  ensure_schema(DB)
  self.query(p.SCHEMA);self.query('DELETE FROM storefront_claims');self.query('DELETE FROM box_items');self.query('DELETE FROM boxes');self.query('DELETE FROM storefront_pallet_movements')
  for code in ['MP99001','MP99002','MA99003']:self.query("INSERT INTO boxes(code,name,category,status,units,precio_final,show_pallet,finalized) VALUES (%s,'Pallet ficticio','Hogar','Disponible',10,100,1,0)",(code,))
  self.inv=Inventory(connect,'pallet-admin-isolated');self.tmp=tempfile.TemporaryDirectory();root=Path(self.tmp.name);(root/'catalog').write_text('[]');(root/'rates').write_text('{"enabled":false,"rates":[]}');self.shop=Commerce(root/'commerce.sqlite',root/'catalog',root/'rates',inventory=self.inv);self.shop.require_customer_details=False
  self.shop.create_user('admin@bestcash.es','test-password-123','Administrador de prueba','admin');self.admin=self.shop.login('admin@bestcash.es','test-password-123')[0];self.admin_display=self.shop.snapshot(self.admin)['user']['name']
  self.shop.create_user('customer@example.com','test-password-123','Cliente');self.customer=self.shop.login('customer@example.com','test-password-123')[0]
 def tearDown(self):self.tmp.cleanup()
 def command(self,action='reserve',code='MP99001',**changes):
  detail=p.read(self.shop,self.admin,{'code':code})['pallet'];v=detail['version'];d={'code':code,'version':v,'action':action,'reason':'Motivo ficticio de prueba','destination':'Tienda o cliente de prueba','request_key':secrets.token_hex(16)};d.update(changes)
  if action=='reserve':
   with self.shop.tx() as c:d['client_id']=self.shop.user(c,self.customer)['id']
   d['destination']='Cliente'
  if detail.get('retirement'):d['retirement']=detail['retirement']
  return d
 def legacy_reserve(self,code='MP99001'):
  # Historical reservations remain readable; new ones must use manual orders.
  self.query("UPDATE boxes SET status='Reservado',reservado_para='Cliente',reservado_por=%s,fecha_reserva=CURRENT_DATE WHERE code=%s",(self.admin_display,code))
 def test_direct_reservation_requires_manual_order(self):
  with self.assertRaisesRegex(RuleError,'Reserva Manual'):p.apply(self.shop,self.admin,self.command())
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='MP99001'")[0]['status'],'Disponible')
  self.assertEqual(self.query('SELECT id FROM storefront_pallet_movements'),[])
 def test_legacy_reservation_sale_and_actor_audit(self):
  self.legacy_reserve();self.assertEqual(self.shop.availability()['MP99001'],'external_reserved')
  r=p.apply(self.shop,self.admin,self.command('sold'));self.assertEqual(r['after']['status'],'Vendido');self.assertTrue(r['after']['fecha_venta']);self.assertEqual(self.shop.availability()['MP99001'],'external_sold')
  history=p.read(self.shop,self.admin,{'code':'MP99001'})['history'];self.assertEqual(len(history),1);self.assertEqual(history[0]['actor_name'],self.admin_display)
  with self.shop.tx() as c:
   for table in ['orders','receipts','invoices']:self.assertEqual(c.execute('SELECT count(*) FROM '+table).fetchone()[0],0)
   self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='pallet_manual_movement'").fetchone()[0],1)
 def test_reservation_requires_existing_customer(self):
  d=self.command();d['client_id']='missing'
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,d)
 def test_retail_preserves_previous_customer_without_reason(self):
  self.legacy_reserve()
  d=self.command('sold');d['reason']='';d['destination']='forged'
  result=p.apply(self.shop,self.admin,d);self.assertEqual(result['destination'],'Cliente');self.assertEqual(result['after']['previous_reserved_for'],'Cliente');self.assertIsNone(result['after']['reservado_para'])
  self.assertTrue(p.apply(self.shop,self.admin,d)['duplicate'])
 def test_retail_linked_order_preserves_customer(self):
  self.reserve_order(['MP99001']);d=self.command('sold');d['reason']='';d['destination']='forged'
  r=p.apply(self.shop,self.admin,d);self.assertEqual(r['destination'],'Cliente');self.assertTrue(p.apply(self.shop,self.admin,d)['duplicate'])
 def test_other_existing_code_prefixes(self):
  r=p.apply(self.shop,self.admin,self.command('sold',code='MA99003'));self.assertEqual(r['after']['status'],'Vendido')
 def test_transfer_not_a_financial_sale(self):
  self.legacy_reserve()
  r=p.apply(self.shop,self.admin,self.command('transfer'));self.assertEqual(r['after']['status'],'Vendido');self.assertIsNone(r['after']['fecha_venta']);self.assertEqual(r['action'],'transfer');row=next(r for r in p.snapshot(self.shop,self.admin)['pallets'] if r['code']=='MP99001');self.assertEqual(row['last_action'],'transfer');self.assertEqual(self.shop.availability()['MP99001'],'external_sold');self.assertIsNone(r['after']['reservado_para']);self.assertIsNone(r['after']['fecha_reserva'])
 def test_duplicate_and_key_misuse(self):
  d=self.command('transfer');a=p.apply(self.shop,self.admin,d);b=p.apply(self.shop,self.admin,d);self.assertEqual(a['movement_id'],b['movement_id']);self.assertTrue(b['duplicate']);self.assertEqual(len(self.query('SELECT id FROM storefront_pallet_movements')),1)
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,dict(d,version='0'*64))
 def test_permissions_and_required_fields(self):
  for method,args in [(p.snapshot,()),(p.read,({'code':'MP99001'},)),(p.apply,(self.command(),))]:
   with self.assertRaises(RuleError):method(self.shop,self.customer,*args)
  for change in [{'action':'available'},{'version':'bad'}]:
   with self.assertRaises(RuleError):p.apply(self.shop,self.admin,self.command(**change))
  for change in [{'destination':''},{'reason':''}]:
   with self.assertRaises(RuleError):p.apply(self.shop,self.admin,self.command('transfer',**change))
  self.assertEqual(len(self.query('SELECT id FROM storefront_pallet_movements')),0)
 def test_stale_and_sold_guard(self):
  d=self.command();self.query("UPDATE boxes SET reservado_por='Otra persona' WHERE code='MP99001'")
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,d)
  p.apply(self.shop,self.admin,self.command('sold'))
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,self.command())
 def test_checkout_claim_prevents_manual_change(self):
  o=self.shop.create(self.customer,{'codes':['MP99001'],'mode':'purchase','delivery':'pickup','request_key':'order-test-request'})
  self.shop.prepare_payment(self.customer,o['id'])
  read=p.read(self.shop,self.admin,{'code':'MP99001'});self.assertEqual(read['pallet']['owner'],o['id'])
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,self.command('transfer'))
  self.assertEqual(len(self.query('SELECT id FROM storefront_pallet_movements')),0)
 def test_failed_audit_insert_rolls_back_state(self):
  d=self.command();self.query("ALTER TABLE storefront_pallet_movements ADD CONSTRAINT test_reject_transfer CHECK (action <> 'transfer')")
  try:
   with self.assertRaises(mysql.connector.Error):p.apply(self.shop,self.admin,dict(d,action='transfer'))
   self.assertEqual(self.query("SELECT status FROM boxes WHERE code='MP99001'")[0]['status'],'Disponible')
  finally:self.query('ALTER TABLE storefront_pallet_movements DROP CHECK test_reject_transfer')
 def test_checkout_race_only_one_wins(self):
  d=self.command('transfer');gate=threading.Barrier(2)
  with self.shop.tx() as c:admin=dict(self.shop.user(c,self.admin,True))
  def manual():
   gate.wait()
   try:p.move(self.inv,admin,d,self.shop.clock());return True
   except (RuleError,InventoryError):return False
  def checkout():
   gate.wait()
   try:self.inv.acquire([{'code':'MP99001','owner':'race-test','price':10000}]);return True
   except InventoryError:return False
  with ThreadPoolExecutor(2) as pool:a=pool.submit(manual);b=pool.submit(checkout);self.assertEqual(sum([a.result(),b.result()]),1)
 def reserve_order(self,codes):
  return self.shop.create(self.customer,{'codes':codes,'mode':'purchase','delivery':'pickup','request_key':secrets.token_hex(16)})
 def test_last_pallet_cancels_and_clears_every_active_hold(self):
  o=self.reserve_order(['MP99001']);d=self.command('transfer');result=p.apply(self.shop,self.admin,d)
  self.assertTrue(result['order_cancelled']);self.assertTrue(p.apply(self.shop,self.admin,d)['duplicate'])
  with self.shop.tx() as c:
   updated=self.shop.order(c,o['id']);self.assertEqual(updated['state'],'cancelled');self.assertEqual(updated['total'],0);self.assertEqual(json.loads(updated['items']),[]);self.assertIsNone(updated['deadline'])
   stock=c.execute("SELECT * FROM stock WHERE code='MP99001'").fetchone();self.assertIsNone(stock['order_id']);self.assertEqual(stock['state'],'external_sold');self.assertEqual(c.execute('SELECT COUNT(*) FROM inventory_outbox').fetchone()[0],0);self.assertEqual(c.execute('SELECT COUNT(*) FROM stock_retirement_intents').fetchone()[0],0)
  self.assertEqual(self.query("SELECT * FROM storefront_claims WHERE code='MP99001'"),[])
  row=self.query("SELECT * FROM boxes WHERE code='MP99001'")[0];self.assertEqual(row['status'],'Vendido')
  for field in ['reservado_para','reservado_por','fecha_reserva']:self.assertIsNone(row[field])
 def test_cancelled_order_cancels_pending_mail_only(self):
  from commerce import digest
  from mail_delivery import enqueue
  o=self.reserve_order(['MP99001']);key=digest(o['id']+':reminder-test')
  with self.shop.tx() as c:
   self.shop.message(c,o,'reminder-test','Recordatorio ficticio')
   enqueue(c,key,'test@example.com','Prueba','Prueba')
  p.apply(self.shop,self.admin,self.command('transfer'))
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT state FROM mail_queue WHERE id=?',(key,)).fetchone()[0],'cancelled')
 def test_multi_pallet_keeps_other_pallet_and_reprices(self):
  self.shop.save_rates(self.admin,{'enabled':True,'rates':[{'prefix':'28','zone':'Zona ficticia','amount_cents':1000,'tax_included':False}]})
  o=self.shop.create(self.customer,{'codes':['MP99001','MP99002'],'mode':'purchase','delivery':'shipping','postcode':'28001','address':'Dirección ficticia 1','request_key':secrets.token_hex(16)})
  self.assertEqual(o['shipping'],2420)
  d=self.command('sold');self.assertEqual(d['retirement']['shipping'],1210);result=p.apply(self.shop,self.admin,d);self.assertFalse(result['order_cancelled'])
  with self.shop.tx() as c:
   updated=self.shop.order(c,o['id']);self.assertEqual(updated['total'],13310);self.assertEqual(updated['shipping'],1210);self.assertEqual([i['code'] for i in json.loads(updated['items'])],['MP99002']);self.assertEqual(updated['state'],'awaiting_payment')
  claims=self.query('SELECT code FROM storefront_claims');self.assertEqual([r['code'] for r in claims],['MP99002'])
 def test_money_received_blocks_retirement(self):
  from billing import Billing
  o=self.shop.create(self.customer,{'codes':['MP99001'],'mode':'deposit','delivery':'pickup','request_key':secrets.token_hex(16)});Billing(self.shop).offline(self.admin,{'request_key':secrets.token_hex(16),'order_id':o['id'],'method':'cash','reference':'test-partial','amount':o['deposit'],'paid_at':self.shop.clock(),'reason':'Cobro ficticio de prueba'})
  detail=p.read(self.shop,self.admin,{'code':'MP99001'})['pallet'];self.assertIn('cobros',detail['blocked'])
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,self.command('transfer'))
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='MP99001'")[0]['status'],'Reservado')
 def test_outbox_recovers_after_source_commit_without_reopening_stock(self):
  self.reserve_order(['MP99001']);d=self.command('transfer');real=self.inv.apply;failed=[False]
  def interrupt(actions):
   real(actions)
   if any(a['state']=='retire' for a in actions) and not failed[0]:failed[0]=True;raise RuntimeError('Simulated interrupted acknowledgement')
  self.inv.apply=interrupt
  with self.assertRaises(RuntimeError):p.apply(self.shop,self.admin,d)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='MP99001'")[0]['status'],'Vendido')
  self.inv.apply=real;result=p.apply(self.shop,self.admin,d);self.assertTrue(result['duplicate']);self.assertEqual(len(self.query('SELECT id FROM storefront_pallet_movements')),1)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM inventory_outbox').fetchone()[0],0)
 def test_stale_order_preview_blocks_retirement(self):
  o=self.reserve_order(['MP99001']);d=self.command('transfer')
  with self.shop.tx() as c:c.execute('UPDATE orders SET deadline=? WHERE id=?',(self.shop.clock()+86400,o['id']))
  with self.assertRaises(RuleError):p.apply(self.shop,self.admin,d)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='MP99001'")[0]['status'],'Reservado')
if __name__=='__main__':unittest.main()
