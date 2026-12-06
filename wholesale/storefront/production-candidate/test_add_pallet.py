import unittest,json
from test_commerce import CommerceTests
from commerce import RuleError
class AddPalletTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login;make=CommerceTests.make;get=CommerceTests.get
 def prepare(self):
  uid=self.shop.snapshot(self.one)['user']['id'];self.shop.admin_action(self.admin,dict(action='vip',user_id=uid,vip=True,reason='VIP autorizado'));o=self.make(mode='vip');return o,dict(action='add_pallet',order_id=o['id'],user_id=uid,code='P1',previous_codes=['P0'],previous_total=48400,expected_price=40000,expected_total=96800,request_key='add-pallet-test-001',reason='Ampliación solicitada')
 def test_add_and_repeat_preserves_existing_and_totals(self):
  o,d=self.prepare();self.shop.admin_action(self.admin,d);self.shop.admin_action(self.admin,d);new=self.get(o['id']);self.assertEqual((new['total'],new['paid'],new['state'],new['deadline']),(96800,0,'reserved',None));self.assertEqual(new['items'][0],o['items'][0]);self.assertEqual(len(new['items']),2)
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT order_id FROM stock WHERE code='P1'").fetchone()[0],o['id']);self.assertEqual(c.execute("SELECT COUNT(*) FROM audit WHERE action='order_pallet_added'").fetchone()[0],1)
 def test_permissions_versions_prices_and_unavailable(self):
  o,d=self.prepare()
  with self.assertRaises(RuleError):self.shop.admin_action(self.one,d)
  for extra in [dict(user_id='other'),dict(previous_total=1),dict(previous_codes=[]),dict(expected_price=1),dict(expected_total=1),dict(code='P0')]:
   with self.assertRaises(RuleError):self.shop.admin_action(self.admin,dict(d,**extra))
  self.shop.create(self.two,dict(codes=['P1'],mode='purchase',delivery='pickup',request_key='other-order-1234'))
  with self.assertRaises(RuleError):self.shop.admin_action(self.admin,d)
  self.assertEqual(len(self.get(o['id'])['items']),1)
 def test_pending_payment_prevents_addition(self):
  o,d=self.prepare();self.shop.prepare_payment(self.one,o['id'])
  with self.assertRaises(RuleError):self.shop.admin_action(self.admin,d)
if __name__=='__main__':unittest.main()
