import unittest
from datetime import datetime,timezone
from test_billing import BillingTests
from billing import Billing,BillingError
class LiveBillingTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;make=BillingTests.make;offline=BillingTests.offline;issue_all=BillingTests.issue_all;setup_billing=BillingTests.setup_billing
 def prepare(self):
  self.clock[0]=int(datetime(2026,9,23,tzinfo=timezone.utc).timestamp());self.shop.live=True;self.setup_billing()
  o=self.make(mode='purchase');self.offline(o,48400);return o
 def test_numbering_requires_confirmed_cutover(self):
  o=self.prepare()
  with self.assertRaises(BillingError):self.issue_all(o['id'])
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM invoice_counters').fetchone()[0],0)
 def test_confirmed_cutover_continues_series(self):
  o=self.prepare();self.billing=Billing(self.shop,live_numbering=(2026,51));r=self.issue_all(o['id'])[0];self.assertEqual(r['number'],'2026/S052')
  Billing(self.shop,live_numbering=(2026,51));self.assertEqual(self.issue_all(o['id'])[0]['number'],'2026/S052')
  inv=self.billing.snapshot(self.admin)['invoices'][0];doc=self.billing.document(self.admin,inv['id']);self.assertNotIn('SIN VALIDEZ FISCAL',doc);self.assertNotIn('/pruebas-lotes/',doc)
 def test_live_rejects_test_payment(self):
  self.shop.live=True
  with self.assertRaises(ValueError):self.shop.settle('test-event',{'livemode':False})
if __name__=='__main__':unittest.main()
