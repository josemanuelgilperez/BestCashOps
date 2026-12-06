import json,unittest,concurrent.futures,sqlite3
from billing import Billing,BillingError
import test_commerce as fixtures
class BillingTests(unittest.TestCase):
 setUp=fixtures.CommerceTests.setUp;tearDown=fixtures.CommerceTests.tearDown;login=fixtures.CommerceTests.login;make=fixtures.CommerceTests.make;pay=fixtures.CommerceTests.pay;get=fixtures.CommerceTests.get
 def setup_billing(self):
  self.billing=Billing(self.shop)
  self.billing.save_profile(self.admin,{'owner':'issuer','profile':{'name':'Emisor ficticio','tax_id':'TEST-ISSUER','address':'Domicilio ficticio 1'}})
  uid=self.shop.snapshot(self.one)['user']['id'];self.billing.save_profile(self.one,{'profile':{'name':'Cliente ficticio','tax_id':'TEST-CUSTOMER','address':'Domicilio ficticio 2'}})
 def offline(self,o,amount,method='transfer',ref='ref-001',key='request-billing-001'):
  return self.billing.offline(self.admin,{'order_id':o['id'],'amount':amount,'method':method,'reference':ref,'request_key':key,'paid_at':self.clock[0],'reason':'Cobro ficticio verificado'})
 def issue_all(self,oid):
  rows=[i for i in self.billing.snapshot(self.admin)['invoices'] if i['order_id']==oid]
  return [self.billing.issue(self.admin,{'invoice_id':i['id']}) for i in reversed(rows)]
 def test_deposit_balance_tax_numbering_and_immutable_snapshot(self):
  self.setup_billing();o=self.make();self.pay(o);first=self.issue_all(o['id'])[0];self.assertTrue(first['number'].startswith('PRUEBAS-'))
  self.offline(o,38720,'cash');self.issue_all(o['id']);v=self.billing.snapshot(self.one);self.assertEqual(sum(r['amount'] for r in v['receipts']),48400)
  with self.shop.tx() as c:docs=[json.loads(r[0]) for r in c.execute('SELECT payload FROM invoices ORDER BY rowid')]
  self.assertEqual(sum(p['net'] for p in docs),40000);self.assertEqual(sum(p['vat'] for p in docs),8400);self.assertEqual(docs[1]['prior'][0]['number'],first['number'])
  iid=v['invoices'][0]['id'];before=self.billing.document(self.one,iid)
  self.billing.save_profile(self.one,{'profile':{'name':'Otro nombre','tax_id':'TEST-OTHER','address':'Otro domicilio'}});self.assertEqual(before,self.billing.document(self.one,iid));self.assertIn('SIN VALIDEZ FISCAL',before)
  with self.assertRaises(sqlite3.IntegrityError):
   with self.shop.tx() as c:c.execute("UPDATE invoices SET number='CHANGED' WHERE id=?",(iid,))
 def test_offline_idempotency_limits_and_permissions(self):
  self.setup_billing();o=self.make();r=self.offline(o,9680,'bizum');self.assertEqual(r['receipt_id'],self.offline(o,9680,'bizum')['receipt_id']);self.assertEqual(self.get(o['id'])['paid'],9680)
  with self.assertRaises(BillingError):self.offline(o,10000,'bizum')
  with self.assertRaises(BillingError):self.offline(o,50000,'cash','ref-002','request-billing-002')
  with self.assertRaises(ValueError):self.billing.offline(self.one,{})
  self.issue_all(o['id']);iid=self.billing.snapshot(self.one)['invoices'][0]['id']
  with self.assertRaises(BillingError):self.billing.document(self.two,iid)
 def test_offline_without_reference_or_reason_is_idempotent(self):
  self.setup_billing();o=self.make()
  data={'order_id':o['id'],'amount':9680,'method':'transfer','request_key':'automatic-receipt-001','paid_at':self.clock[0]}
  first=self.billing.offline(self.admin,data)
  self.assertEqual(first['receipt_id'],self.billing.offline(self.admin,data)['receipt_id'])
  with self.assertRaises(BillingError):self.billing.offline(self.admin,dict(data,amount=10000))
  self.billing.offline(self.admin,dict(data,amount=38720,request_key='automatic-receipt-002'))
  with self.shop.tx() as c:
   rows=c.execute('SELECT reference FROM receipts WHERE order_id=?',(o['id'],)).fetchall()
   self.assertEqual({r[0] for r in rows},{'COBRO-automatic-receipt-001','COBRO-automatic-receipt-002'})
  self.assertEqual(self.get(o['id'])['paid'],48400)
 def test_historical_collection_receipts_keep_fulfilled_and_sold(self):
  self.setup_billing();o=self.make()
  with self.shop.tx() as c:
   terms=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0]);terms['historical_collection']={'payment_status':'unverified'}
   c.execute("UPDATE orders SET state='fulfilled',deadline=NULL,terms=? WHERE id=?",(json.dumps(terms),o['id']))
   c.execute("UPDATE stock SET state='sold' WHERE order_id=?",(o['id'],))
  self.offline(o,10000)
  self.assertEqual(self.get(o['id'])['state'],'fulfilled')
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT state FROM stock WHERE order_id=?',(o['id'],)).fetchone()[0],'sold')
  self.offline(o,38400,key='collected-second-payment',ref='collected-second-reference')
  self.assertEqual(self.get(o['id'])['state'],'fulfilled');self.assertEqual(self.get(o['id'])['paid'],48400)
 def test_pending_stripe_blocks_offline(self):
  self.setup_billing();o=self.make();self.shop.prepare_payment(self.one,o['id'])
  with self.assertRaises(BillingError):self.offline(o,9680)
  self.assertEqual(len(self.billing.snapshot(self.admin)['receipts']),0)
 def test_number_allocated_only_once_concurrently(self):
  self.setup_billing();o=self.make(mode='purchase');self.offline(o,48400);iid=self.billing.snapshot(self.admin)['invoices'][0]['id'];self.assertIsNone(self.billing.snapshot(self.admin)['invoices'][0]['number'])
  with concurrent.futures.ThreadPoolExecutor(2) as pool:r=list(pool.map(lambda _:self.billing.issue(self.admin,{'invoice_id':iid}),range(2)))
  self.assertEqual(r[0]['number'],r[1]['number'])
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT last_number FROM invoice_counters').fetchone()[0],1)
 def test_missing_profile_and_prior_invoice_do_not_consume_number(self):
  self.billing=Billing(self.shop);o=self.make();self.pay(o);iid=self.billing.snapshot(self.admin)['invoices'][0]['id']
  with self.assertRaises(BillingError):self.billing.issue(self.admin,{'invoice_id':iid})
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM invoice_counters').fetchone()[0],0)
  self.setup_billing();self.offline(o,38720);last=self.billing.snapshot(self.admin)['invoices'][0]['id']
  with self.assertRaises(BillingError):self.billing.issue(self.admin,{'invoice_id':last})
 def test_migration_and_duplicate_webhook_create_single_draft(self):
  self.setup_billing();o=self.make();p,s=self.pay(o);self.shop.settle('another_event',s);Billing(self.shop);Billing(self.shop)
  v=self.billing.snapshot(self.admin);self.assertEqual(len(v['receipts']),1);self.assertEqual(len(v['invoices']),1)
 def test_item_bases_and_issuer_bank_snapshot(self):
  self.setup_billing();self.billing.save_profile(self.admin,{'owner':'issuer','profile':{'name':'Emisor ficticio','tax_id':'TEST-ISSUER','address':'Domicilio ficticio 1','iban':'TEST BANK'}})
  o=self.make(mode='purchase');self.offline(o,48400);self.issue_all(o['id']);iid=self.billing.snapshot(self.admin)['invoices'][0]['id']
  with self.shop.tx() as c:p=json.loads(c.execute('SELECT payload FROM invoices WHERE id=?',(iid,)).fetchone()[0])
  self.assertEqual(sum(x['net'] for x in p['lines'])+p['shipping_net'],p['full_net']);self.assertEqual(p['remaining_after'],0)
  doc=self.billing.document(self.one,iid);self.assertIn('TEST BANK',doc);self.assertIn('Base sin IVA',doc)
  self.billing.save_profile(self.admin,{'owner':'issuer','profile':{'name':'Nuevo emisor','tax_id':'TEST-ISSUER','address':'Otra dirección','iban':'NEW BANK'}})
  self.assertEqual(self.billing.document(self.one,iid),doc)
 def test_combined_manual_payments_one_invoice(self):
  self.setup_billing();o=self.make()
  with self.shop.tx() as c:
   terms=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0]);terms['manual']=True;c.execute("UPDATE orders SET state='reserved',terms=? WHERE id=?",(json.dumps(terms),o['id']))
  first=self.offline(o,30000,'bank_deposit','deposit-proof','deposit-request-key')
  iid='inv_'+first['receipt_id']
  with self.assertRaises(BillingError):self.billing.issue(self.admin,{'invoice_id':iid,'consolidate':True})
  self.offline(o,18400,'transfer','transfer-proof','transfer-request-key')
  with self.assertRaises(ValueError):self.billing.issue(self.one,{'invoice_id':iid,'consolidate':True})
  result=self.billing.issue(self.admin,{'invoice_id':iid,'consolidate':True})
  self.assertEqual(result,self.billing.issue(self.admin,{'invoice_id':iid,'consolidate':True}) | {'duplicate':False})
  snap=self.billing.snapshot(self.admin);self.assertEqual(len(snap['receipts']),2);self.assertEqual(len(snap['invoices']),1);self.assertEqual(snap['invoices'][0]['amount'],48400)
  with self.shop.tx() as c:
   payload=json.loads(c.execute('SELECT payload FROM invoices WHERE id=?',(iid,)).fetchone()[0]);self.assertEqual(len(payload['receipts']),2);self.assertEqual(payload['total'],48400);self.assertEqual(payload['net'],40000);self.assertEqual(payload['vat'],8400)
   from billing import receipt
   row=c.execute('SELECT * FROM receipts WHERE id=?',(first['receipt_id'],)).fetchone();receipt(c,*[row[k] for k in ('id','order_id','method','reference','amount','paid_at','recorded_at','actor','request_key')])
   self.assertEqual(c.execute('SELECT count(*) FROM invoices').fetchone()[0],1)
  document=self.billing.document(self.admin,iid);self.assertIn('Ingreso bancario',document);self.assertIn('deposit-proof',document);self.assertIn('transfer-proof',document)
 def test_shipping_profile_is_private_and_does_not_change_orders(self):
  self.setup_billing()
  address={'recipient':'Persona de prueba','phone':'600000000','city':'Madrid','province':'Madrid','notes':'','address':'Calle habitual 12, Madrid','postcode':'28001'}
  self.billing.save_shipping(self.one,{'profile':address})
  self.assertEqual(self.billing.snapshot(self.one)['shipping'],dict(address,address='Calle Habitual 12, Madrid',recipient='Persona De Prueba'))
  self.assertEqual(self.billing.snapshot(self.two)['shipping'],{})
  owner=self.shop.snapshot(self.two)['user']['id']
  with self.assertRaises(BillingError):self.billing.save_shipping(self.one,{'owner':owner,'profile':address})
  with self.assertRaises(BillingError):self.billing.save_shipping(self.one,{'profile':dict(address,postcode='28')})
  order=self.make(mode='quote')
  self.billing.save_shipping(self.one,{'profile':dict(address,address='Otra calle 22, Madrid')})
  self.assertEqual(self.get(order['id'])['address'],order['address'])
  self.assertEqual(self.get(order['id'])['postcode'],order['postcode'])

if __name__=='__main__':unittest.main()
