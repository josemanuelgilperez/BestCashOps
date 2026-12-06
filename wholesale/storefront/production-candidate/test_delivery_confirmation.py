import unittest,json
from commerce import RuleError
from test_commerce import CommerceTests
class DeliveryTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login;make=CommerceTests.make;pay=CommerceTests.pay
 def prepared(self,paid=True):
  o=self.make(mode='purchase')
  if paid:self.pay(o)
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='shipping' WHERE id=?",(o['id'],))
  return o['id']
 def act(self,oid,action='confirm_delivery',token=None):self.shop.admin_action(token or self.admin,{'order_id':oid,'action':action,'reason':'Entrega comprobada con el transportista'})
 def row(self,oid):
  with self.shop.tx() as c:return self.shop.export_order(c,self.shop.order(c,oid))
 def test_confirm_paid_and_idempotent(self):
  oid=self.prepared();before=self.row(oid);self.act(oid);after=self.row(oid)
  self.assertEqual(after['state'],'fulfilled');self.assertEqual(after['terms']['delivery_confirmed_at'],self.clock[0])
  for k in ['items','total','net','vat','paid','shipping']:self.assertEqual(before[k],after[k])
  self.clock[0]+=10;self.act(oid);self.assertEqual(self.row(oid)['terms']['delivery_confirmed_at'],after['terms']['delivery_confirmed_at'])
 def test_shipment_then_delivery(self):
  oid=self.prepared();self.act(oid,'fulfill');self.assertNotIn('delivery_confirmed_at',self.row(oid)['terms']);self.act(oid);self.assertIn('delivery_confirmed_at',self.row(oid)['terms'])
 def test_permissions_unpaid_and_pickup(self):
  oid=self.prepared(False)
  with self.assertRaises(RuleError):self.act(oid)
  with self.assertRaises(RuleError):self.act(oid,token=self.one)
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='pickup',state='paid',paid=total WHERE id=?",(oid,))
  with self.assertRaises(RuleError):self.act(oid)
 def test_own_carrier(self):
  oid=self.prepared()
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='own-carrier' WHERE id=?",(oid,))
  self.act(oid);self.assertIn('delivery_confirmed_at',self.row(oid)['terms'])
if __name__=='__main__':unittest.main()
