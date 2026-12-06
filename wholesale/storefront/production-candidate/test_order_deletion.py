import json,unittest
from commerce import RuleError
from test_commerce import CommerceTests
import order_deletion as deletion
class DeletionTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login;make=CommerceTests.make;pay=CommerceTests.pay
 def remove(self,o,**kw):
  v=deletion.read(self.shop,self.admin,{'order_id':o['id']});return deletion.apply(self.shop,self.admin,dict(order_id=o['id'],version=v.get('version'),reason='Pedido duplicado por error',kind='duplicate',**kw))
 def test_archive_release_and_retry(self):
  o=self.make();self.remove(o)
  with self.shop.tx() as c:
   r=self.shop.order(c,o['id']);self.assertEqual(r['state'],'cancelled');self.assertEqual(json.loads(r['terms'])['deletion']['name'],'Admin');self.assertIsNone(c.execute("SELECT order_id FROM stock WHERE code='P0'").fetchone()[0])
  self.assertTrue(deletion.apply(self.shop,self.admin,{'order_id':o['id']})['duplicate'])
  self.assertFalse(self.shop.snapshot(self.one)['orders'])
 def test_paid_and_pending_blocked(self):
  o=self.make();self.shop.prepare_payment(self.one,o['id'])
  with self.assertRaises(RuleError):self.remove(o)
  o2=self.make(codes=['P1']);self.pay(o2)
  with self.assertRaises(RuleError):self.remove(o2)
 def test_permission_and_stale(self):
  o=self.make()
  with self.assertRaises(RuleError):deletion.read(self.shop,self.one,{'order_id':o['id']})
  v=deletion.read(self.shop,self.admin,{'order_id':o['id']})
  with self.shop.tx() as c:c.execute('UPDATE orders SET total=total+1 WHERE id=?',(o['id'],))
  with self.assertRaises(RuleError):deletion.apply(self.shop,self.admin,dict(order_id=o['id'],version=v['version'],reason='Error corregido',kind='mistake'))
 def test_does_not_release_another_owner_and_replacement(self):
  o=self.make();other=self.make(codes=['P1'])
  with self.shop.tx() as c:c.execute("UPDATE stock SET order_id=? WHERE code='P0'",(other['id'],))
  self.remove(o,replacement=other['id'])
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT order_id FROM stock WHERE code='P0'").fetchone()[0],other['id'])
 def test_external_invoice_and_receipt_guard(self):
  o=self.make()
  with self.shop.tx() as c:
   t=json.loads(self.shop.order(c,o['id'])['terms']);t['external_invoice']='2026/S999';c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(t),o['id']))
  with self.assertRaises(RuleError):self.remove(o)
 def test_historical_receipts_and_invoices_block_even_if_balance_reset(self):
  o=self.make();self.pay(o)
  with self.shop.tx() as c:c.execute("UPDATE orders SET paid=0,state='reserved' WHERE id=?",(o['id'],));c.execute('DELETE FROM payments WHERE order_id=?',(o['id'],))
  with self.assertRaisesRegex(RuleError,'cobros'):self.remove(o)
  with self.shop.tx() as c:c.execute('DELETE FROM receipts WHERE order_id=?',(o['id'],))
  with self.assertRaisesRegex(RuleError,'facturas'):self.remove(o)
 def test_cancel_pending_reminder(self):
  o=self.make()
  with self.shop.tx() as c:self.shop.message(c,self.shop.order(c,o['id']),'reminder-fixture','Recordatorio de prueba')
  self.remove(o)
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT count(*) FROM mail_queue WHERE state='pending'").fetchone()[0],0)
if __name__=='__main__':unittest.main()
