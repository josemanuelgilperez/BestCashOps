import json,unittest
from test_billing import BillingTests
from commerce import RuleError
import order_offers as offers

class OfferTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;make=BillingTests.make;pay=BillingTests.pay;get=BillingTests.get;setup_billing=BillingTests.setup_billing;offline=BillingTests.offline;issue_all=BillingTests.issue_all
 def proposal(self,o,**changes):
  data=offers.read(self.shop,self.admin,{'order_id':o['id']})
  d=dict(order_id=o['id'],version=data['version'],prices={i['code']:30000 for i in o['items']},shipping_net=0,discount=0,reason='Precio acordado con cliente');d.update(changes);return d
 def apply(self,r,stripe=None):return offers.apply(self.shop,self.admin,{'offer_id':r['id']},stripe)
 def test_save_does_not_change_order_apply_preserves_payment_stock_price_and_deadline(self):
  self.setup_billing();o=self.make();self.pay(o);old=self.get(o['id']);d=self.proposal(o);r=offers.save(self.shop,self.admin,d)
  self.assertEqual(self.get(o['id']),old)
  new=self.apply(r);self.assertEqual((new['total'],new['paid'],new['balance']),(36300,9680,26620));self.assertEqual(new['deadline'],old['deadline']);self.assertEqual(new['state'],'reserved')
  self.assertEqual(self.apply(r)['total'],36300)
  with self.shop.tx() as c:
   self.assertEqual(c.execute("SELECT price FROM stock WHERE code='P0'").fetchone()[0],40000)
   self.assertEqual(c.execute('SELECT COUNT(*) FROM receipts').fetchone()[0],1)
   self.assertEqual(c.execute("SELECT COUNT(*) FROM audit WHERE action='order_offer_applied'").fetchone()[0],1)
  self.offline(o,26620);self.issue_all(o['id']);self.assertEqual(self.get(o['id'])['state'],'paid')
 def test_customer_access_and_stale_proposal_and_issued_invoice(self):
  self.setup_billing();o=self.make();d=self.proposal(o)
  for fn in (offers.read,offers.preview,offers.save):
   with self.assertRaises(RuleError):fn(self.shop,self.one,d)
  r=offers.save(self.shop,self.admin,d);self.pay(o)
  with self.assertRaises(RuleError):self.apply(r)
  d=self.proposal(o);r=offers.save(self.shop,self.admin,d);self.issue_all(o['id'])
  with self.assertRaises(RuleError):self.apply(r)
  self.assertTrue(offers.read(self.shop,self.admin,{'order_id':o['id']})['blocked'])
 def test_discount_allocation_tax_and_validation(self):
  o=self.make(codes=['P0','P1','P2']);d=self.proposal(o,prices={'P0':101,'P1':101,'P2':101},discount=2);v=offers.preview(self.shop,self.admin,d)
  self.assertEqual([i['price'] for i in v['items']],[100,100,101]);self.assertEqual((v['net'],v['vat'],v['total']),(301,63,364))
  for change in ({'shipping_net':100},{'discount':303},{'prices':{'P0':1}},{'prices':{'P0':True,'P1':100,'P2':100}},{'reason':''}):
   with self.assertRaises(RuleError):offers.save(self.shop,self.admin,dict(d,**change))
 def test_expired_offers_and_paid_orders_blocked(self):
  o=self.make();r=offers.save(self.shop,self.admin,self.proposal(o));self.clock[0]+=15*86400
  with self.assertRaises(RuleError):self.apply(r)
  self.clock[0]-=15*86400;self.pay(o);self.pay(o)
  with self.assertRaises(RuleError):offers.save(self.shop,self.admin,self.proposal(o))
 def test_partial_below_received_and_external_invoice_blocked(self):
  o=self.make();self.pay(o)
  with self.assertRaises(RuleError):offers.save(self.shop,self.admin,self.proposal(o,prices={'P0':1000}))
  with self.shop.tx() as c:
   row=self.shop.order(c,o['id']);terms=json.loads(row['terms']);terms['external_invoice']='EXT';c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(terms),o['id']))
  with self.assertRaises(RuleError):offers.save(self.shop,self.admin,self.proposal(o))
 def test_manual_shipping_and_distributor_recomputed(self):
  import manual_orders as m,distributors as dist
  self.setup_billing();uid=self.shop.snapshot(self.one)['user']['id']
  distributor=dist.save(self.shop,self.admin,dict(name='Distribuidor prueba',active=True,commission_percent='7.5'))
  dist.assign_client(self.shop,self.admin,dict(distributor_id=distributor['id'],client_id=uid,reason='Cliente asociado'))
  draft=m.save(self.shop,self.admin,dict(client_id=uid,origin='Teléfono',mode='purchase',delivery='shipping',postcode='28001',address='Calle Prueba 1',operation_at=self.clock[0],items=[dict(code='P0',price=40000)],shipping_net=10000))
  o=m.confirm(self.shop,self.admin,dict(id=draft['id'],version=draft['version']))
  r=offers.save(self.shop,self.admin,self.proposal(o,shipping_net=5000,discount=1000));new=self.apply(r)
  self.assertEqual((new['net'],new['shipping'],new['total']),(29000,6050,41140))
  row=self.shop.admin_snapshot(self.admin)['orders'][0];self.assertEqual(row['commission']['estimated_cents'],2175);self.assertEqual(row['commission']['earned_cents'],0)
  self.offline(o,41140);row=self.shop.admin_snapshot(self.admin)['orders'][0];self.assertEqual(row['commission']['earned_cents'],2175)
  self.issue_all(o['id'])
  with self.shop.tx() as c:
   doc=json.loads(c.execute('SELECT payload FROM invoices').fetchone()[0]);self.assertEqual((doc['shipping_net'],doc['full_net'],doc['total']),(5000,34000,41140))
 def test_second_offer_becomes_stale_after_first_applied(self):
  o=self.make();a=offers.save(self.shop,self.admin,self.proposal(o));b=offers.save(self.shop,self.admin,self.proposal(o,discount=1000));self.apply(a)
  with self.assertRaises(RuleError):self.apply(b)
  self.assertEqual(self.get(o['id'])['total'],36300)
 def session(self,o):
  p=self.shop.prepare_payment(self.one,o['id']);s=dict(id='cs_test_offer',client_reference_id=p['id'],livemode=False,amount_total=p['amount'],currency='eur',status='open',payment_status='unpaid',url='https://checkout.stripe.com/test');self.shop.attach_session(p['id'],s);return p,s
 def test_open_stripe_link_expires_without_releasing_stock(self):
  o=self.make();p,s=self.session(o);r=offers.save(self.shop,self.admin,self.proposal(o))
  class Stripe:
   def retrieve(self,sid):return s
   def expire(self,sid):return dict(s,status='expired')
  new=self.apply(r,Stripe());self.assertEqual(new['total'],36300)
  self.shop.expire_session(p['id'],dict(s,status='expired'));self.assertEqual(self.get(o['id'])['state'],'awaiting_payment');self.assertEqual(self.shop.availability()['P0'],'checkout')
  nextpay=self.shop.prepare_payment(self.one,o['id']);self.assertEqual(nextpay['amount'],7260);self.assertNotEqual(p['id'],nextpay['id'])
 def test_repriced_unpaid_checkout_does_not_hold_stock_forever(self):
  o=self.make();p,s=self.session(o);r=offers.save(self.shop,self.admin,self.proposal(o))
  class Stripe:
   def retrieve(self,sid):return s
   def expire(self,sid):return dict(s,status='expired')
  self.apply(r,Stripe());self.clock[0]+=3601
  self.assertEqual(self.get(o['id'])['state'],'payment_expired');self.assertEqual(self.shop.availability()['P0'],'available')
 def test_stripe_completed_or_failure_blocks_changes(self):
  o=self.make();p,s=self.session(o);r=offers.save(self.shop,self.admin,self.proposal(o))
  class Stripe:
   def retrieve(self,sid):return dict(s,status='complete',payment_status='paid')
  with self.assertRaises(RuleError):self.apply(r,Stripe())
  self.assertEqual(self.get(o['id'])['total'],48400)
  class Failed:
   def retrieve(self,sid):return s
   def expire(self,sid):raise RuleError('Connection lost')
  with self.assertRaises(RuleError):self.apply(r,Failed())
  self.assertEqual(self.get(o['id'])['total'],48400)
 def test_creating_session_blocks_and_document_escapes_text(self):
  o=self.make();self.shop.prepare_payment(self.one,o['id']);r=offers.save(self.shop,self.admin,self.proposal(o,reason='<script>test</script>'))
  with self.assertRaises(RuleError):self.apply(r)
  document=offers.document(self.shop,self.admin,{'offer_id':r['id']})['html'];self.assertNotIn('<script>',document);self.assertIn('&lt;script&gt;',document)
  with self.assertRaises(RuleError):offers.document(self.shop,self.two,{'offer_id':r['id']})
if __name__=='__main__':unittest.main()
