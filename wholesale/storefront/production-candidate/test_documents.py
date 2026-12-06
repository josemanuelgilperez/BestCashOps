import json,unittest,concurrent.futures
from test_billing import BillingTests
from test_manual_orders import ManualTests
import documents,manual_orders,customer_mail,order_offers
from billing import BillingError,Billing

class DocumentsTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;make=BillingTests.make;pay=BillingTests.pay;get=BillingTests.get;setup_billing=BillingTests.setup_billing;offline=BillingTests.offline
 def init(self):self.setup_billing()
 def full(self,o):
  v=self.billing.preview(self.admin,{'order_id':o['id']});return self.billing.issue(self.admin,{'order_id':o['id'],'version':v['version']})
 def test_unpaid_final_no_receipt_then_pay_without_duplicate(self):
  self.init();o=self.make(mode='purchase');v=self.billing.preview(self.admin,{'order_id':o['id']})
  self.assertIn('Pendiente de cobro al emitir',v['html'])
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT count(*) FROM invoices').fetchone()[0],0)
  final=self.full(o);self.assertEqual(self.get(o['id'])['paid'],0)
  self.clock[0]+=7200;self.assertEqual(self.get(o['id'])['state'],'awaiting_payment')
  self.offline(o,o['total']);Billing(self.shop)
  snap=self.billing.snapshot(self.one);self.assertEqual(len(snap['receipts']),1);self.assertEqual(len(snap['invoices']),1);self.assertEqual(snap['invoices'][0]['id'],final['invoice_id'])
  self.assertEqual(self.get(o['id'])['balance'],0)
 def test_advance_deducted_and_partial_cash_transfer(self):
  self.init();o=self.make();self.offline(o,9680);iid=self.billing.snapshot(self.admin)['invoices'][0]['id'];v=self.billing.preview(self.admin,{'invoice_id':iid});self.billing.issue(self.admin,{'invoice_id':iid,'version':v['version']})
  self.offline(o,10000,'cash','cash-second','cash-second-001');self.full(o)
  with self.shop.tx() as c:
   docs=[json.loads(r[0]) for r in c.execute("SELECT payload FROM invoices WHERE state='issued'")]
   self.assertEqual(sum(p['total'] for p in docs),o['total']);self.assertEqual(sum(p['net'] for p in docs),o['net']);self.assertEqual(sum(p['vat'] for p in docs),o['vat'])
   self.assertEqual(c.execute("SELECT count(*) FROM invoices WHERE state='draft'").fetchone()[0],0)
  self.offline(o,o['total']-19680,'transfer','last-transfer','last-transfer-001');self.assertEqual(len(self.billing.snapshot(self.admin)['invoices']),2)
 def test_preview_stale_and_permissions_concurrency(self):
  self.init();o=self.make(mode='purchase');v=self.billing.preview(self.admin,{'order_id':o['id']});self.offline(o,o['total'])
  with self.assertRaises(BillingError):self.billing.issue(self.admin,{'order_id':o['id'],'version':v['version']})
  with self.assertRaises(ValueError):self.billing.preview(self.one,{'order_id':o['id']})
  v=self.billing.preview(self.admin,{'order_id':o['id']})
  with concurrent.futures.ThreadPoolExecutor(2) as pool:results=list(pool.map(lambda _:self.billing.issue(self.admin,{'order_id':o['id'],'version':v['version']}),range(2)))
  self.assertEqual(results[0]['number'],results[1]['number'])
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT last_number FROM invoice_counters').fetchone()[0],1)
 def test_proforma_versions_no_inventory_no_invoice_number(self):
  self.init();o=self.make(mode='quote');pf=documents.proforma(self.billing,self.admin,{'order_id':o['id']});p=documents.read_proforma(self.billing,self.one,pf['id']);self.assertEqual(p['expires'],self.clock[0]+14*86400);self.assertEqual(self.shop.availability()['P0'],'available')
  self.assertEqual(documents.proforma(self.billing,self.admin,{'order_id':o['id']})['id'],pf['id'])
  with self.assertRaises(ValueError):documents.read_proforma(self.billing,self.two,pf['id'])
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT count(*) FROM invoice_counters').fetchone()[0],0)
   c.execute('UPDATE orders SET net=30000,vat=6300,goods=36300,total=36300 WHERE id=?',(o['id'],))
  new=documents.proforma(self.billing,self.admin,{'order_id':o['id']});self.assertNotEqual(new['id'],pf['id']);self.assertEqual(documents.read_proforma(self.billing,self.one,pf['id'])['total'],o['total']);self.assertEqual(documents.read_proforma(self.billing,self.one,new['id'])['revision'],2)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT count(*) FROM mail_queue').fetchone()[0],0)
 def test_vip_quote_no_expiry_and_stock_conflict(self):
  self.init()
  with self.shop.tx() as c:c.execute("UPDATE users SET vip=1 WHERE email='one@example.com'")
  o=self.make(mode='quote');self.assertIsNone(o['deadline']);pf=documents.proforma(self.billing,self.admin,{'order_id':o['id']});self.assertIsNone(documents.read_proforma(self.billing,self.one,pf['id'])['expires'])
  self.make(token=self.two)
  with self.assertRaises(ValueError):documents.convert(self.billing,self.admin,{'order_id':o['id'],'mode':'deposit'})
  self.assertEqual(self.get(o['id'])['state'],'quoted')
 def test_convert_and_no_invoice_for_quote(self):
  self.init();o=self.make(mode='quote')
  with self.assertRaises(ValueError):self.full(o)
  out=documents.convert(self.billing,self.admin,{'order_id':o['id'],'mode':'deposit'});self.assertEqual(out['state'],'reserved');self.assertEqual(out['total'],o['total']);self.assertIn('manual_items',out['terms']);self.assertEqual(self.shop.availability()['P0'],'reserved')
 def test_proforma_mail_preview_pdf_and_no_automatic_send(self):
  self.init();o=self.make(mode='quote');pf=documents.proforma(self.billing,self.admin,{'order_id':o['id']});v=customer_mail.read(self.shop,self.admin,{'kind':'proforma','proforma_id':pf['id']});self.assertIn('Proforma',v['subject']);self.assertEqual(v['recipient'],'one@example.com');self.assertEqual(v['history'],[])
  self.clock[0]+=15*86400;self.admin=self.login('admin');v=customer_mail.read(self.shop,self.admin,{'kind':'proforma','proforma_id':pf['id']});self.assertIn('caducado',v['blocked'])
 def test_explicit_proforma_send_attaches_pdf_once(self):
  from unittest.mock import patch
  self.init();o=self.make(mode='quote');pf=documents.proforma(self.billing,self.admin,{'order_id':o['id']});ref={'kind':'proforma','proforma_id':pf['id']};v=customer_mail.read(self.shop,self.admin,ref)
  with patch('invoice_pdf.render_pdf',return_value=b'%PDF-test'):
   first=customer_mail.send(self.shop,self.admin,dict(ref,version=v['version'],recipient=v['recipient']));again=customer_mail.send(self.shop,self.admin,dict(ref,version=v['version'],recipient=v['recipient']))
  self.assertTrue(again['duplicate']);self.assertEqual(first['mail_id'],again['mail_id'])
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT count(*) FROM mail_attachments').fetchone()[0],1)
   self.assertEqual(c.execute('SELECT count(*) FROM mail_queue').fetchone()[0],1)
 def test_invoice_survives_checkout_failure_and_blocks_cancel(self):
  self.init();o=self.make();p=self.shop.prepare_payment(self.one,o['id']);self.full(o);self.clock[0]+=7200;self.shop.fail_uncreated(p['id']) if hasattr(self.shop,'fail_uncreated') else None
  self.shop.expire_session(p['id'],{'id':'cs_expired','livemode':False,'status':'expired','payment_status':'unpaid','client_reference_id':p['id']})
  self.assertEqual(self.get(o['id'])['state'],'awaiting_payment');self.assertEqual(self.shop.availability()['P0'],'checkout')
  with self.assertRaises(ValueError):self.shop.admin_action(self.admin,{'action':'cancel','order_id':o['id'],'reason':'Cancelación de prueba'})

class ManualProformaTests(unittest.TestCase):
 setUp=ManualTests.setUp;tearDown=ManualTests.tearDown;login=ManualTests.login;setup_billing=ManualTests.setup_billing;profile=ManualTests.profile;client=ManualTests.client;draft=ManualTests.draft;confirm=ManualTests.confirm
 def test_manual_quote_does_not_reserve_and_converts(self):
  self.setup_billing();d=self.draft(mode='quote');o=self.confirm(d);self.assertEqual(o['state'],'quoted');self.assertEqual(self.shop.availability()['P0'],'available');self.assertEqual(o['deadline'],self.clock[0]+14*86400)
  documents.convert(self.billing,self.admin,{'order_id':o['id'],'mode':'purchase'});self.assertEqual(self.shop.availability()['P0'],'reserved')
 def test_manual_vip_ignores_entered_deadline(self):
  uid=self.client()
  with self.shop.tx() as c:c.execute('UPDATE users SET vip=1 WHERE id=?',(uid,))
  # Supply the existing client without calling draft(), which creates another one.
  d=manual_orders.save(self.shop,self.admin,{'client_id':uid,'origin':'Almacén','mode':'quote','delivery':'pickup','operation_at':self.clock[0],'deadline':self.clock[0]+86400,'items':[{'code':'P0','price':30000}]})
  self.assertIsNone(self.confirm(d)['deadline'])
if __name__=='__main__':unittest.main()
