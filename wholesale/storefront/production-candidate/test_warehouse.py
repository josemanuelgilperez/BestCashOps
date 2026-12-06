import unittest,json
from datetime import datetime
from zoneinfo import ZoneInfo
from test_billing import BillingTests
from commerce import RuleError,DAY
import customer_mail,warehouse
class WarehouseTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;make=BillingTests.make;pay=BillingTests.pay;get=BillingTests.get;setup_billing=BillingTests.setup_billing;offline=BillingTests.offline
 def exit(self,o,codes=None,**extra):
  self.shop.admin_action(self.admin,dict(action='warehouse_departure',order_id=o['id'],reason='Salida comprobada',codes=codes or [i['code'] for i in o['items']],payment_due_date=datetime.fromtimestamp(self.clock[0]+30*DAY,ZoneInfo('Europe/Madrid')).date().isoformat(),**extra))
 def test_unpaid_departure_payment_and_expiry(self):
  self.setup_billing();o=self.make(mode='purchase');self.exit(o);v=self.get(o['id']);self.assertEqual(v['paid'],0);self.assertEqual(v['state'],'fulfilled');self.assertEqual(self.shop.availability()['P0'],'sold');self.assertIsNone(v['deadline'])
  self.clock[0]+=31*DAY;self.admin=self.login('admin');self.one=self.login('one');self.assertEqual(self.get(o['id'])['state'],'fulfilled')
  self.offline(o,10000);self.assertEqual(self.get(o['id'])['state'],'fulfilled');self.offline(o,38400,key='second-payment-key',ref='second');self.assertEqual(self.get(o['id'])['balance'],0);self.assertEqual(self.shop.availability()['P0'],'sold')
 def test_partial_departure_and_partial_receipt_preserve(self):
  self.setup_billing();o=self.make(['P0','P1']);self.exit(o,['P0']);self.offline(o,10000);v=self.get(o['id']);self.assertEqual(v['state'],'reserved');self.assertIsNone(v['deadline']);self.assertEqual(self.shop.availability()['P0'],'sold');self.assertEqual(self.shop.availability()['P1'],'reserved');self.exit(o,['P1']);self.assertEqual(self.get(o['id'])['state'],'fulfilled')
 def test_later_stripe_balance(self):
  o=self.make();self.exit(o);self.pay(o);v=self.get(o['id']);self.assertEqual(v['paid'],v['total']);self.assertEqual(v['state'],'fulfilled')
 def test_date_required_and_no_release(self):
  o=self.make()
  with self.assertRaises(RuleError):self.shop.admin_action(self.admin,dict(action='warehouse_departure',order_id=o['id'],reason='Salida',codes=['P0']))
  self.assertEqual(self.shop.availability()['P0'],'checkout');self.exit(o)
  with self.assertRaises(RuleError):
   with self.shop.tx() as c:self.shop.release(c,self.shop.order(c,o['id']))
 def test_unpaid_tracking_and_delivery(self):
  o=self.make()
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='shipping' WHERE id=?",(o['id'],))
  self.exit(o);customer_mail.save_tracking(self.shop,self.admin,dict(order_id=o['id'],version=0,carrier='Palletways',code='TEST',url=''))
  self.shop.admin_action(self.admin,dict(action='confirm_delivery',order_id=o['id'],reason='Entrega comprobada'));v=self.get(o['id']);self.assertEqual(v['paid'],0);self.assertTrue(v['terms']['delivery_confirmed_at'])
 def test_due_edit_and_duplicate_departure(self):
  o=self.make();self.exit(o);old=self.get(o['id'])['terms']['warehouse_departures'];self.clock[0]+=60;self.exit(o);self.assertEqual(old,self.get(o['id'])['terms']['warehouse_departures'])
  self.shop.admin_action(self.admin,dict(action='payment_due',order_id=o['id'],payment_due_date='2027-02-14',reason='Fecha acordada'));self.assertEqual(self.get(o['id'])['terms']['payment_due_at'],warehouse.due_date('2027-02-14'))
 def test_permissions_and_pending_stripe(self):
  o=self.make();self.shop.prepare_payment(self.one,o['id'])
  with self.assertRaises(RuleError):self.exit(o)
  with self.assertRaises(RuleError):self.shop.admin_action(self.one,dict(action='warehouse_departure',order_id=o['id'],reason='Salida',codes=['P0']))
if __name__=='__main__':unittest.main()
