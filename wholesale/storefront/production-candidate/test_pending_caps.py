import json
from test_pending_reservations import SplitTests
import manual_orders as m
class CappedGroups(SplitTests):
 def cap(self,limit=100000):
  uid=self.seed_many()
  with self.shop.tx() as c:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'max_order_total':limit,'agreed_prices':{'P0':80000}})))
  return uid
 def test_saved_price_is_presented(self):
  self.cap();r=next(o for o in self.shop.admin_snapshot(self.admin)['orders'] if o['id']=='RM-TEST')
  self.assertEqual(r['items'][0]['price'],80000);self.assertEqual(r['terms']['max_order_total'],100000)
 def test_discount_and_tax_cap_preserve_remaining(self):
  uid=self.cap();d=self.data(uid,['P0']);d['items'][0].update(price=100000,discount=0)
  with self.assertRaisesRegex(ValueError,'no puede superar'):m.save(self.shop,self.admin,d)
  d['items'][0]['discount']=20000
  draft=m.save(self.shop,self.admin,d);self.assertEqual(draft['payload']['total'],96800)
  order=m.confirm(self.shop,self.admin,draft);self.assertEqual(order['total'],96800)
  with self.shop.tx() as c:self.assertEqual(json.loads(c.execute('select codes from pending_reservations').fetchone()[0]),['P1','P2'])
 def test_confirmation_checks_current_cap(self):
  uid=self.cap();draft=m.save(self.shop,self.admin,self.data(uid,['P0']))
  with self.shop.tx() as c:c.execute('update pending_reservation_context set payload=?',(json.dumps({'max_order_total':10000}),))
  with self.assertRaisesRegex(ValueError,'no puede superar'):m.confirm(self.shop,self.admin,draft)
