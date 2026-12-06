import json,unittest
import test_billing as fixtures
import equivalence as eq,manual_orders as m,order_additions as additions,order_offers as offers
from documents import proforma,read_proforma
class EquivalenceTests(unittest.TestCase):
 setUp=fixtures.BillingTests.setUp;tearDown=fixtures.BillingTests.tearDown;login=fixtures.BillingTests.login;make=fixtures.BillingTests.make;pay=fixtures.BillingTests.pay;get=fixtures.BillingTests.get;setup_billing=fixtures.BillingTests.setup_billing;offline=fixtures.BillingTests.offline
 def subject(self,value='yes'):
  with self.shop.tx() as c:p=self.billing.profile(c,self.uid)
  self.billing.save_profile(self.admin,{'owner':self.uid,'profile':dict(p,equivalence=value)})
 def setup_eq(self):
  self.setup_billing();self.uid=self.shop.snapshot(self.one)['user']['id'];self.subject()
 def test_rates_base_and_transport(self):
  t=dict(vat_percent=21,deposit_percent=20,**eq.terms({'equivalence':'yes'},21));v=eq.calculate(100000,10000,t)
  self.assertEqual((v['total'],v['deposit'],v['taxes']['surcharge'],v['taxes']['full_vat']),(138820,25240,5720,23100))
  self.assertEqual(eq.rate_for(10,'yes'),1.4);self.assertEqual(eq.rate_for(4,'yes'),0.5)
  with self.assertRaises(ValueError):eq.status({'equivalence':'5.2'})
 def test_checkout_estimate_create_stripe_and_frozen_order(self):
  self.setup_eq();o=self.make();self.assertEqual((o['net'],o['vat'],o['total'],o['deposit']),(40000,8400,50480,10096))
  p,session=self.pay(o);self.assertEqual(p['amount'],10096)
  self.subject('no');self.assertEqual(self.get(o['id'])['total'],50480)
  with self.assertRaises(ValueError):self.billing.preview(self.admin,{'order_id':o['id']})
 def test_preview_uses_form_choice_and_confirmation_rejects_stale_profile(self):
  self.setup_eq();self.subject('no')
  d=dict(codes=['P0'],mode='purchase',delivery='pickup',equivalence='yes',buyer_type='business')
  self.assertEqual(self.shop.preview(self.one,d)['total'],50480)
  with self.assertRaises(ValueError):self.shop.create(self.one,dict(d,request_key='equivalence-stale-profile'))
 def test_manual_proforma_and_full_invoice(self):
  self.setup_eq();self.shop.save_rates(self.admin,dict(enabled=True,rates=[dict(prefix='28',zone='Madrid',amount_cents=10000,tax_included=False)]))
  draft=m.save(self.shop,self.admin,dict(client_id=self.uid,origin='Otro',mode='deposit',delivery='shipping',address='Calle ejemplo 123',postcode='28001',shipping_net=10000,operation_at=self.clock[0],items=[dict(code='P0',price=100000)]))
  o=m.confirm(self.shop,self.admin,draft);self.assertEqual(o['total'],138820)
  pf=proforma(self.billing,self.admin,{'order_id':o['id']});payload=read_proforma(self.billing,self.admin,pf['id']);self.assertEqual(payload['surcharge'],5720)
  preview=self.billing.preview(self.admin,{'order_id':o['id']});self.assertIn('Recargo 5,2%',preview['html']);self.assertIn('57,20',preview['html'])
  result=self.billing.issue(self.admin,{'order_id':o['id'],'version':preview['version']})
  self.subject('no');self.assertIn('57,20',self.billing.document(self.admin,result['invoice_id']))
  with self.assertRaises(ValueError):eq.preview(self.shop,self.admin,{'order_id':o['id']})
 def test_deposit_final_deducts_surcharge_exactly(self):
  self.setup_eq();o=self.make();self.pay(o)
  inv=self.billing.snapshot(self.admin)['invoices'][0];self.billing.issue(self.admin,{'invoice_id':inv['id']})
  final=self.billing.preview(self.admin,{'order_id':o['id']});self.assertEqual(final['total'],40384)
  self.billing.issue(self.admin,{'order_id':o['id'],'version':final['version']})
  with self.shop.tx() as c:rows=[json.loads(r[0]) for r in c.execute("SELECT payload FROM invoices WHERE state='issued'")]
  self.assertEqual(sum(p['surcharge'] for p in rows),2080);self.assertEqual(sum(p['vat'] for p in rows),8400);self.assertEqual(sum(p['net'] for p in rows),40000)
 def test_receipt_final_allocation_and_rounding(self):
  self.setup_eq();draft=m.save(self.shop,self.admin,dict(client_id=self.uid,origin='Otro',mode='deposit',delivery='pickup',operation_at=self.clock[0],items=[dict(code='P0',price=10003)]));o=m.confirm(self.shop,self.admin,draft)
  for n,amount in enumerate([3333,o['total']-3333]):
   self.offline(o,amount,key='equivalence-receipt-'+str(n),ref='eq-ref-'+str(n))
   inv=next(i for i in self.billing.snapshot(self.admin)['invoices'] if i['state']=='draft');self.billing.issue(self.admin,{'invoice_id':inv['id']})
  with self.shop.tx() as c:rows=[json.loads(r[0]) for r in c.execute("SELECT payload FROM invoices WHERE state='issued'")]
  self.assertEqual(sum(p['surcharge'] for p in rows),o['taxes']['surcharge']);self.assertEqual(sum(p['net'] for p in rows),10003);self.assertEqual(sum(p['vat'] for p in rows),o['vat']);self.assertTrue(all(p['net']+p['vat']+p['surcharge']==p['total'] for p in rows))
 def test_update_preserves_receipts_checks_version_and_sessions(self):
  self.setup_eq();self.subject('no');o=self.make();self.pay(o);self.subject('yes')
  preview=eq.preview(self.shop,self.admin,{'order_id':o['id']});self.assertEqual(preview['paid'],9680)
  with self.assertRaises(ValueError):eq.apply(self.shop,self.admin,{'order_id':o['id'],'version':'old'})
  n=eq.apply(self.shop,self.admin,{'order_id':o['id'],'version':preview['version']});self.assertEqual(n['balance'],40800)
  with self.assertRaises(ValueError):eq.preview(self.shop,self.one,{'order_id':o['id']})
  self.shop.prepare_payment(self.one,o['id'])
  with self.assertRaises(ValueError):eq.preview(self.shop,self.admin,{'order_id':o['id']})
 def test_additions_offers_keep_surcharge(self):
  self.setup_eq();o=self.make();d={'order_id':o['id'],'codes':['P1'],'version':additions.version(self._row(o['id'])),'request_key':'eq-addition-key','reason':'Ampliación'}
  d['expected']=additions.preview(self.shop,self.admin,d);n=additions.add(self.shop,self.admin,d)['order'];self.assertEqual(n['taxes']['surcharge'],4160);self.assertEqual(n['total'],100960)
  v=offers.proposal(self._row(o['id']),dict(prices={'P0':30000,'P1':30000},discount=0,shipping_net=0));self.assertEqual(v['total'],75720);self.assertEqual(v['taxes']['surcharge'],3120)
 def _row(self,oid):
  with self.shop.tx() as c:return dict(self.shop.order(c,oid))
if __name__=='__main__':unittest.main()
