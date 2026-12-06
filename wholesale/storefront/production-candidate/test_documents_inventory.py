import unittest,json
import test_inventory_mysql as fixtures
from billing import Billing
import documents
class DocumentInventoryTests(unittest.TestCase):
 setUp=fixtures.Tests.setUp;tearDown=fixtures.Tests.tearDown;query=fixtures.Tests.query
 def test_quote_acquires_only_when_converted_and_invoice_does_not_sell(self):
  self.shop.create_user('admin@bestcash.es','admin-password-123','Admin','admin');admin=self.shop.login('admin@bestcash.es','admin-password-123')[0];b=Billing(self.shop)
  profile={'name':'Empresa ficticia','tax_id':'TEST-ONLY','address':'Dirección ficticia 1','city':'Madrid','province':'Madrid','postcode':'28001'}
  b.save_profile(admin,{'owner':'issuer','profile':profile});b.save_profile(self.token,{'profile':profile})
  import customer_details
  customer_details.save(self.shop,self.token,{'contact':{'name':'Cliente ficticio','phone':'600000000'}})
  q=self.shop.create(self.token,{'codes':['TEST-A'],'mode':'quote','delivery':'pickup','request_key':'document-quote-test'})
  documents.proforma(b,admin,{'order_id':q['id']});self.assertFalse(self.query('SELECT * FROM storefront_claims'))
  # Agreed quote prices survive a later catalogue price change.
  self.query("UPDATE boxes SET precio_final=450 WHERE code='TEST-A'")
  out=documents.convert(b,admin,{'order_id':q['id'],'mode':'purchase'});self.assertEqual(out['total'],48400)
  self.assertEqual(self.query('SELECT owner FROM storefront_claims')[0]['owner'],q['id'])
  v=b.preview(admin,{'order_id':q['id']});b.issue(admin,{'order_id':q['id'],'version':v['version']})
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Reservado')
  b.offline(admin,{'order_id':q['id'],'method':'transfer','amount':48400,'reference':'test-only-bank','request_key':'test-document-bank-key','reason':'Cobro ficticio','paid_at':self.shop.clock()})
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Vendido');self.assertEqual(len(b.snapshot(admin)['invoices']),1)
if __name__=='__main__':unittest.main()
