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
if __name__=='__main__':unittest.main()
