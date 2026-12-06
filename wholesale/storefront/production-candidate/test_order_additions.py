import json,unittest,concurrent.futures
import test_billing as fixtures
from commerce import RuleError
import order_additions as a
class AdditionTests(unittest.TestCase):
 setUp=fixtures.BillingTests.setUp;tearDown=fixtures.BillingTests.tearDown;login=fixtures.BillingTests.login;make=fixtures.BillingTests.make;pay=fixtures.BillingTests.pay;get=fixtures.BillingTests.get;setup_billing=fixtures.BillingTests.setup_billing;offline=fixtures.BillingTests.offline
 def data(self,o,codes=None,token=None):
  r=a.read(self.shop,token or self.one,dict(order_id=o['id']));return dict(order_id=o['id'],version=r['version'],codes=codes or ['P1'],reason='Ampliación de prueba',request_key='test-addition-12345')
 def apply(self,d,token=None):
  d=dict(d,expected=a.preview(self.shop,token or self.one,d));return a.add(self.shop,token or self.one,d),d
 def test_customer_add_idempotency_preserves_original(self):
  o=self.make();d=self.data(o);r,d=self.apply(d);n=r['order'];self.assertEqual(n['items'][0],o['items'][0]);self.assertEqual((n['total'],n['deposit'],n['paid'],n['deadline']),(96800,19360,0,o['deadline']));self.assertTrue(a.add(self.shop,self.one,d)['duplicate']);self.assertEqual(self.shop.availability()['P1'],'checkout');self.assertEqual(self.shop.prepare_payment(self.one,o['id'])['amount'],19360)
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT COUNT(*) FROM audit WHERE action='order_pallets_added'").fetchone()[0],1)
 def test_admin_and_cross_customer_access(self):
  o=self.make();d=self.data(o)
  for fn in [a.read,a.preview,a.add]:
   with self.assertRaises(RuleError):fn(self.shop,self.two,d)
  uid=self.shop.snapshot(self.one)['user']['id']
  with self.assertRaises(RuleError):a.options(self.shop,self.two,dict(client_id=uid))
  self.assertEqual(a.options(self.shop,self.admin,dict(client_id=uid))['orders'][0]['id'],o['id']);self.apply(d,self.admin)
 def test_stock_and_stale_price_total(self):
  o=self.make();d=self.data(o);d['expected']=a.preview(self.shop,self.one,d)
  with self.shop.tx() as c:c.execute("UPDATE stock SET price=42000 WHERE code='P1'")
  # Catalog sync resets stock, so update the source too.
  raw=json.loads(self.catalog.read_text());raw[1]['precio_final']=420;self.catalog.write_text(json.dumps(raw))
  with self.assertRaises(RuleError):a.add(self.shop,self.one,d)
  self.make(codes=['P1'],token=self.two)
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,d)
  self.assertEqual(len(self.get(o['id'])['items']),1)
 def test_stale_order_and_duplicates(self):
  o=self.make();d=self.data(o)
  for codes in [['P0'],['P1','P1'],[],['missing']]:
   with self.assertRaises(RuleError):a.preview(self.shop,self.one,dict(d,codes=codes))
  self.apply(d)
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,dict(d,codes=['P2']))
 def test_paid_receipts_invoices_and_payment_sessions_block(self):
  self.setup_billing();o=self.make();self.pay(o);self.assertTrue(a.read(self.shop,self.one,dict(order_id=o['id']))['blocked'])
  o2=self.make(codes=['P2']);d=self.data(o2,['P3']);self.shop.prepare_payment(self.one,o2['id'])
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,d)
  # A draft invoice alone blocks even if no payment is yet registered.
  with self.shop.tx() as c:
   c.execute('UPDATE invoices SET order_id=?',(o2['id'],));c.execute('DELETE FROM payments WHERE order_id=?',(o2['id'],))
  self.assertIn('facturas',a.read(self.shop,self.one,dict(order_id=o2['id']))['blocked'])
 def test_normal_limit_and_vip_no_limit(self):
  o=self.make(codes=['P0','P2','P3','P4','P5']);d=self.data(o)
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,d)
  uid=self.shop.snapshot(self.one)['user']['id'];self.shop.admin_action(self.admin,dict(action='vip',user_id=uid,vip=True,reason='VIP prueba'));self.apply(self.data(o));self.assertEqual(len(self.get(o['id'])['items']),6)
 def test_admin_can_exceed_limit_without_changing_customer_vip(self):
  o=self.make(codes=['P0','P2','P3','P4','P5']);d=self.data(o)
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,d)
  result,confirmed=self.apply(d,self.admin)
  self.assertEqual(len(result['order']['items']),6)
  self.assertFalse(self.shop.snapshot(self.one)['user']['vip'])
  self.assertTrue(a.add(self.shop,self.admin,confirmed)['duplicate'])
  with self.assertRaises(RuleError):a.preview(self.shop,self.one,self.data(result['order'],['P6']))
  with self.shop.tx() as c:
   row=c.execute("SELECT actor,detail FROM audit WHERE action='order_pallets_added'").fetchone()
   self.assertEqual(json.loads(row['detail'])['source'],'admin')
 def test_customer_cannot_confirm_admin_limit_override(self):
  o=self.make(codes=['P0','P2','P3','P4','P5']);d=self.data(o)
  d['expected']=a.preview(self.shop,self.admin,d)
  with self.assertRaises(RuleError):a.add(self.shop,self.one,d)
  self.assertEqual(len(self.get(o['id'])['items']),5)
 def test_shipping_freezes_old_and_adds_current_tariff(self):
  def rate(amount):self.shop.save_rates(self.admin,dict(enabled=True,rates=[dict(prefix='28',zone='Madrid',amount_cents=amount,tax_included=False)]))
  rate(10000);o=self.make(delivery='shipping',postcode='28001',address='Calle prueba 123');rate(12000);d=self.data(o);r,d=self.apply(d);self.assertEqual((r['order']['shipping'],d['expected']['shipping_delta']),(26620,14520));self.assertEqual(r['order']['total'],123420)
 def test_manual_preserves_discount_and_claim_metadata(self):
  import manual_orders as m
  self.setup_billing();uid=self.shop.snapshot(self.one)['user']['id'];draft=m.save(self.shop,self.admin,dict(client_id=uid,origin='Teléfono',mode='purchase',delivery='pickup',operation_at=self.clock[0],items=[dict(code='P0',price=30000,discount=2500)],shipping_net=0));o=m.confirm(self.shop,self.admin,dict(id=draft['id'],version=draft['version']));r,_=self.apply(self.data(o),self.admin);n=r['order'];self.assertEqual(n['items'][0],o['items'][0]);self.assertEqual(n['net'],67500);self.assertEqual(n['terms']['manual_items'],n['items']);self.assertEqual(n['items'][1]['catalog_price'],40000)
 def test_export_enriches_manual_snapshot_without_rewriting_the_agreement(self):
  import manual_orders as m
  self.setup_billing();uid=self.shop.snapshot(self.one)['user']['id']
  draft=m.save(self.shop,self.admin,dict(client_id=uid,origin='Teléfono',mode='purchase',delivery='pickup',operation_at=self.clock[0],items=[dict(code='P0',price=30000,discount=2500)],shipping_net=0))
  order=m.confirm(self.shop,self.admin,dict(id=draft['id'],version=draft['version']))
  with self.shop.tx() as c:
   before=tuple(c.execute('SELECT items,terms FROM orders WHERE id=?',(order['id'],)).fetchone())
   exported=self.shop.export_order(c,self.shop.order(c,order['id']))
   after=tuple(c.execute('SELECT items,terms FROM orders WHERE id=?',(order['id'],)).fetchone())
  self.assertEqual(exported['terms']['manual_items'],exported['items'])
  self.assertIn('content_unit',exported['items'][0]);self.assertEqual(before,after)
  self.assertNotIn('content_unit',json.loads(before[0])[0])
 def test_concurrent_add_same_pallet_only_one_wins(self):
  o=self.make();other=self.make(codes=['P2'],token=self.two);ds=[self.data(o),self.data(other,token=self.two)]
  for d,t in zip(ds,[self.one,self.two]):d['expected']=a.preview(self.shop,t,d)
  def attempt(pair):
   t,d=pair
   try:return a.add(self.shop,t,d)['order']['id']
   except RuleError:return None
  with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:result=list(pool.map(attempt,zip([self.one,self.two],ds)))
  self.assertEqual(sum(x is not None for x in result),1)
if __name__=='__main__':unittest.main()
