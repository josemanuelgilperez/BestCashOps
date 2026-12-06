import json,unittest,concurrent.futures
from test_documents import DocumentsTests
from billing import BillingError
import credit_notes as n
class CreditTests(unittest.TestCase):
 setUp=DocumentsTests.setUp;tearDown=DocumentsTests.tearDown;login=DocumentsTests.login;make=DocumentsTests.make;pay=DocumentsTests.pay;get=DocumentsTests.get;setup_billing=DocumentsTests.setup_billing;offline=DocumentsTests.offline;full=DocumentsTests.full
 def init(self):
  self.setup_billing();o=self.make(codes=['P0','P1'],mode='purchase');i=self.full(o);return o,{'invoice_id':i['invoice_id'],'reason':'Cancelación por falta de retirada'}
 def test_preview_issue_idempotent_original_unchanged(self):
  o,d=self.init()
  with self.shop.tx() as c:original=c.execute('SELECT payload FROM invoices WHERE id=?',(d['invoice_id'],)).fetchone()[0]
  v=n.preview(self.billing,self.admin,d);self.assertTrue(v['number'].endswith('/R001'));self.assertEqual(v['total'],-o['total']);self.assertIn('BORRADOR',v['html']);self.assertIn('Sin cobros registrados: no procede',v['html']);self.assertNotIn('Pendiente de cobro al emitir',v['html']);self.assertEqual(self.get(o['id'])['state'],'awaiting_payment')
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT count(*) FROM credit_note_counters').fetchone()[0],0)
  args=dict(d,version=v['version'])
  with concurrent.futures.ThreadPoolExecutor(2) as p:results=list(p.map(lambda _:n.issue(self.billing,self.admin,args),range(2)))
  self.assertEqual(results[0]['number'],results[1]['number']);self.assertEqual(self.shop.availability()['P0'],'available');self.assertEqual(self.get(o['id'])['balance'],0);self.assertEqual(self.get(o['id'])['paid'],0)
  with self.shop.tx() as c:
   self.assertEqual(original,c.execute('SELECT payload FROM invoices WHERE id=?',(d['invoice_id'],)).fetchone()[0]);self.assertEqual(c.execute('SELECT count(*) FROM receipts').fetchone()[0],0);self.assertEqual(c.execute('SELECT last_number FROM credit_note_counters').fetchone()[0],1);self.assertEqual(c.execute("SELECT count(*) FROM mail_queue WHERE state='pending'").fetchone()[0],0)
  self.assertIn('Factura rectificativa',self.billing.document(self.admin,results[0]['invoice_id']))
 def test_permissions_stale_and_paid_block(self):
  o,d=self.init();v=n.preview(self.billing,self.admin,d)
  with self.assertRaises(ValueError):n.preview(self.billing,self.one,d)
  with self.assertRaises(ValueError):n.issue(self.billing,self.admin,dict(d,version='stale'))
  self.offline(o,100)
  with self.assertRaises(ValueError):n.issue(self.billing,self.admin,dict(d,version=v['version']))
 def test_departure_block(self):
  o,d=self.init()
  with self.shop.tx() as c:
   t=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0]);t['warehouse_departures']={'P0':{'departed_at':self.clock[0]}};c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(t),o['id']))
  with self.assertRaises(ValueError):n.preview(self.billing,self.admin,d)
