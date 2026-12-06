import unittest,json
from test_commerce import CommerceTests
from commerce import RuleError
import pallet_visibility as v
class VisibilityTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;make=CommerceTests.make;pay=CommerceTests.pay;get=CommerceTests.get;login=CommerceTests.login
 def change(self,code='P0',hidden=True,version=0,token=None):return v.change(self.shop,token or self.admin,dict(code=code,hidden=hidden,visibility_version=version))
 def test_hide_available_and_show_without_stock_change(self):
  self.change();self.assertEqual(self.shop.availability()['P0'],'hidden')
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT state FROM stock WHERE code='P0'").fetchone()[0],'available')
  with self.assertRaises(RuleError):self.make()
  self.change(hidden=False,version=1);self.assertEqual(self.shop.availability()['P0'],'available');self.make()
 def test_reserved_order_and_payment_preserved(self):
  o=self.make();self.pay(o);before=self.get(o['id']);self.change();self.assertEqual(self.get(o['id']),before);self.assertEqual(self.shop.availability()['P0'],'hidden');self.pay(o,event='balance');self.assertEqual(self.get(o['id'])['balance'],0);self.change(hidden=False,version=1);self.assertEqual(self.shop.availability()['P0'],'sold')
 def test_permissions_and_conflict(self):
  with self.assertRaises(RuleError):self.change(token=self.one)
  with self.assertRaises(RuleError):self.change(code='MISSING')
  self.change()
  with self.assertRaises(RuleError):self.change(hidden=False)
  self.assertEqual(self.shop.availability()['P0'],'hidden')
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='pallet_visibility'").fetchone()[0],1)
if __name__=='__main__':unittest.main()
