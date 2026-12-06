import json,unittest
from test_billing import BillingTests
from commerce import RuleError
from billing import BillingError
import manual_orders as m
class ManualTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;setup_billing=BillingTests.setup_billing
 def profile(self):return {'name':'Cliente manual','tax_id':'TEST-MANUAL','address':'Calle de pruebas 123','postcode':'28001'}
 def client(self):return m.client(self.shop,self.admin,{'name':'Cliente manual','email':'','profile':self.profile()})['id']
 def draft(self,**changes):
  d={'client_id':self.client(),'origin':'WhatsApp','mode':'purchase','delivery':'pickup','operation_at':self.clock[0]-86400,'deadline':None,'items':[{'code':'P0','price':30000,'discount':2500}],'shipping_net':0};d.update(changes);return m.save(self.shop,self.admin,d)
 def confirm(self,d):return m.confirm(self.shop,self.admin,{'id':d['id'],'version':d['version']})
 def test_draft_confirm_partial_receipts_invoice(self):
  self.setup_billing();d=self.draft();self.assertEqual(d['payload']['total'],33275);self.assertEqual(self.shop.availability()['P0'],'available')
  o=self.confirm(d);self.assertEqual(o['paid'],0);self.assertEqual(self.shop.availability()['P0'],'reserved');self.assertEqual(self.confirm(d)['id'],o['id'])
  for idx,amount in enumerate([10000,23275]):
   self.billing.offline(self.admin,{'order_id':o['id'],'method':'transfer','reference':'manual-test-'+str(idx),'amount':amount,'paid_at':self.clock[0]-100,'reason':'Transferencia comprobada','request_key':'manual-receipt-'+str(idx)})
  with self.shop.tx() as c:
   o=self.shop.order(c,o['id']);self.assertEqual(o['state'],'paid');self.assertEqual(o['paid'],33275);self.assertEqual(c.execute('SELECT count(*) FROM invoices').fetchone()[0],2)
  invoices=list(reversed(self.billing.snapshot(self.admin)['invoices']))
  for i in invoices:self.billing.issue(self.admin,{'invoice_id':i['id']})
  with self.shop.tx() as c:
   payload=json.loads(c.execute("SELECT payload FROM invoices WHERE id=?",(invoices[-1]['id'],)).fetchone()[0]);self.assertEqual(payload['customer']['tax_id'],'TEST-MANUAL');self.assertEqual(payload['order_total'],33275)
 def test_external_invoice_does_not_duplicate(self):
  self.setup_billing();d=self.draft(external_invoice='EXTERNA-ADRIAN-001');o=self.confirm(d)
  self.billing.offline(self.admin,{'order_id':o['id'],'method':'cash','reference':'manual-external','amount':o['total'],'paid_at':self.clock[0],'reason':'Cobro comprobado','request_key':'manual-external-001'})
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT count(*) FROM invoices').fetchone()[0],0);self.assertEqual(c.execute('SELECT count(*) FROM receipts').fetchone()[0],1)
 def test_permissions_versions_conflicts(self):
  with self.assertRaises(RuleError):m.snapshot(self.shop,self.one)
  d=self.draft()
  with self.assertRaises(RuleError):m.confirm(self.shop,self.admin,{'id':d['id'],'version':0})
  self.shop.create(self.one,{'codes':['P0'],'mode':'purchase','delivery':'pickup','request_key':'web-conflict-1234'})
  with self.assertRaises(RuleError):self.confirm(d)
 def test_link_requires_identity_and_preserves_fiscal_snapshot(self):
  d=self.draft();o=self.confirm(d)
  self.shop.create_user('registered@example.com','registered-password','Cuenta registrada');target=self.shop.login('registered@example.com','registered-password')[1]['id']
  with self.assertRaises(RuleError):m.link(self.shop,self.admin,{'source':d['payload']['client_id'],'target':target,'reason':'Identidad confirmada'})
  m.link(self.shop,self.admin,{'source':d['payload']['client_id'],'target':target,'reason':'Identidad y NIF comprobados','identity_verified':True})
  with self.shop.tx() as c:
   row=self.shop.order(c,o['id']);self.assertEqual(row['user_id'],target);self.assertEqual(json.loads(row['terms'])['fiscal_snapshot']['tax_id'],'TEST-MANUAL')
 def test_add_email_only_completes_offline_placeholder(self):
  uid=self.client();data={'client_id':uid,'email':'Confirmed@example.com','reason':'Cliente confirma por correo'}
  with self.assertRaises(RuleError):m.add_email(self.shop,self.one,data)
  with self.assertRaises(RuleError):m.add_email(self.shop,self.admin,dict(data,email='one@example.com'))
  registered=self.shop.snapshot(self.one)['user']['id']
  with self.assertRaises(RuleError):m.add_email(self.shop,self.admin,dict(data,client_id=registered))
  self.assertFalse(m.add_email(self.shop,self.admin,data)['duplicate']);self.assertTrue(m.add_email(self.shop,self.admin,data)['duplicate'])
  with self.assertRaises(RuleError):m.add_email(self.shop,self.admin,dict(data,email='other@example.com'))
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT email FROM users WHERE id=?',(uid,)).fetchone()[0],'confirmed@example.com')
   self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='manual_client_email_added'").fetchone()[0],1)
   self.assertEqual(c.execute('SELECT count(*) FROM mail_queue').fetchone()[0],0)
 def test_adjust_unpaid_before_receipts_only(self):
  self.setup_billing();o=self.confirm(self.draft());d={'order_id':o['id'],'previous_total':o['total'],'previous_created':o['created'],'operation_at':o['created']-86400,'discounts':{'P0':83},'expected_total':33175,'reason':'Rebaja acordada de un euro y fecha de operación corregida'}
  with self.assertRaises(RuleError):m.adjust_unpaid(self.shop,self.one,d)
  with self.assertRaises(RuleError):m.adjust_unpaid(self.shop,self.admin,dict(d,expected_total=1))
  changed=m.adjust_unpaid(self.shop,self.admin,d);self.assertEqual(changed['total'],o['total']-100);self.assertEqual(changed['created'],d['operation_at']);self.assertEqual(changed['paid'],0)
  with self.assertRaises(RuleError):m.adjust_unpaid(self.shop,self.admin,d)
  self.billing.offline(self.admin,{'order_id':o['id'],'method':'cash','reference':'adjust-test-payment','amount':10000,'paid_at':d['operation_at'],'request_key':'adjust-payment-key','reason':'Cobro histórico confirmado'})
  with self.assertRaises(RuleError):m.adjust_unpaid(self.shop,self.admin,dict(d,previous_total=changed['total'],previous_created=changed['created']))
 def test_source_email_cannot_claim_admin(self):
  uid=m.client(self.shop,self.admin,{'name':'Ficha corporativa','email':'staff@bestcash.es','profile':self.profile()})['id']
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT role FROM users WHERE id=?',(uid,)).fetchone()[0],'customer')
if __name__=='__main__':unittest.main()
