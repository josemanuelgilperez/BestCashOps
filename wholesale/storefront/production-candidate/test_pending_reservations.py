import json,unittest
import test_billing as fixtures
import pending_reservations as p
import manual_orders as m
class PendingTests(unittest.TestCase):
 login=fixtures.BillingTests.login
 setUp=fixtures.BillingTests.setUp
 tearDown=fixtures.BillingTests.tearDown
 setup_billing=fixtures.BillingTests.setup_billing
 def seed(self):
  self.setup_billing();uid=self.shop.snapshot(self.one)['user']['id']
  with self.shop.tx() as c:c.execute('INSERT INTO pending_reservations VALUES (?,?,?,?,?,?,NULL)',('RM-TEST',uid,json.dumps(['P0']),self.clock[0],'Teo','Reserva antigua'))
  return uid
 def test_admin_lists_no_money_and_customer_cannot_access(self):
  self.seed();r=next(o for o in self.shop.admin_snapshot(self.admin)['orders'] if o['id']=='RM-TEST');self.assertIsNone(r['total']);self.assertTrue(r['terms']['incomplete_reservation']);self.assertEqual(r['availability_issues'],['P0'])
  with self.assertRaises(ValueError):self.shop.admin_snapshot(self.one)
 def test_conversion_preserves_reservation_and_no_duplicate(self):
  uid=self.seed()
  data={'pending_reservation_id':'RM-TEST','client_id':uid,'origin':'Otro','mode':'deposit','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':'P0','price':40000}],'notes':'Completar reserva'}
  draft=m.save(self.shop,self.admin,data);self.assertEqual(draft['payload']['pending_reservation_id'],'RM-TEST')
  order=m.confirm(self.shop,self.admin,draft);self.assertEqual(order['state'],'reserved');self.assertEqual(order['paid'],0)
  self.assertEqual(m.confirm(self.shop,self.admin,draft)['id'],order['id'])
  self.assertNotIn('RM-TEST',[o['id'] for o in self.shop.admin_snapshot(self.admin)['orders']])
  with self.assertRaises(ValueError):m.save(self.shop,self.admin,data)
 def test_reject_changed_client_codes_or_mode(self):
  uid=self.seed();base={'pending_reservation_id':'RM-TEST','client_id':uid,'mode':'deposit','items':[{'code':'P0'}]}
  for patch in [{'client_id':'other'},{'items':[{'code':'P1'}]},{'mode':'purchase'}]:
   with self.shop.tx() as c:
    with self.assertRaises(ValueError):p.validate(c,dict(base,**patch))
if __name__=='__main__':unittest.main()

class SplitTests(PendingTests):
 def seed_many(self,collected=False):
  uid=self.seed()
  with self.shop.tx() as c:
   c.execute('UPDATE pending_reservations SET codes=? WHERE id=?',(json.dumps(['P0','P1','P2']),'RM-TEST'))
   if collected:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'historical_collection':{'collected':True,'collected_at':None,'payment_status':'unverified'}})))
  return uid
 def data(self,uid,codes):return {'pending_reservation_id':'RM-TEST','client_id':uid,'origin':'Otro','mode':'deposit','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':code,'price':10000} for code in codes]}
 def test_partial_then_finish_history_and_idempotency(self):
  uid=self.seed_many();first=m.save(self.shop,self.admin,self.data(uid,['P1']));order=m.confirm(self.shop,self.admin,first)
  pending=next(o for o in self.shop.admin_snapshot(self.admin)['orders'] if o['id']=='RM-TEST')
  self.assertEqual([i['code'] for i in pending['items']],['P0','P2']);self.assertEqual(pending['manual_creator']['name'],'Teo');self.assertEqual(pending['created'],self.clock[0]);self.assertEqual(pending['split_orders'][0]['order_id'],order['id']);self.assertEqual(order['terms']['source_reservation'],'RM-TEST');self.assertEqual(order['total'],12100)
  self.assertEqual(m.confirm(self.shop,self.admin,first)['id'],order['id'])
  second=m.confirm(self.shop,self.admin,m.save(self.shop,self.admin,self.data(uid,['P0','P2'])))
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT COUNT(*) FROM pending_reservation_splits').fetchone()[0],2)
   self.assertEqual(c.execute('SELECT codes FROM pending_reservations').fetchone()[0],'[]')
   self.assertEqual(c.execute('SELECT COUNT(*) FROM invoices').fetchone()[0],0)
   self.assertEqual(c.execute('SELECT COUNT(*) FROM receipts').fetchone()[0],0)
  self.assertNotIn('RM-TEST',[o['id'] for o in self.shop.admin_snapshot(self.admin)['orders']])
 def test_overlapping_drafts_cannot_duplicate(self):
  uid=self.seed_many();one=m.save(self.shop,self.admin,self.data(uid,['P0']));two=m.save(self.shop,self.admin,self.data(uid,['P0','P1']));m.confirm(self.shop,self.admin,one)
  with self.assertRaises(ValueError):m.confirm(self.shop,self.admin,two)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM orders').fetchone()[0],1)
 def test_collected_stays_collected_and_unpaid(self):
  uid=self.seed_many(True);d=m.save(self.shop,self.admin,self.data(uid,['P0']));o=m.confirm(self.shop,self.admin,d)
  self.assertEqual(o['state'],'fulfilled');self.assertEqual(o['mode'],'purchase');self.assertEqual(o['paid'],0);self.assertEqual(o['balance'],12100);self.assertTrue(o['terms']['historical_collection']['collected'])
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT state FROM stock WHERE code='P0'").fetchone()[0],'sold')
  with self.assertRaises(ValueError):m.save(self.shop,self.admin,dict(self.data(uid,['P1']),delivery='shipping'))
 def test_client_cannot_forge_collection_or_move_outside_reservation(self):
  uid=self.seed_many();d=m.save(self.shop,self.admin,dict(self.data(uid,['P0']),historical_collection={'collected':True}));self.assertIsNone(d['payload']['historical_collection'])
  for codes in [[],['P0','P0'],['P3']]:
   with self.assertRaises(ValueError):m.save(self.shop,self.admin,self.data(uid,codes))
  with self.assertRaises(ValueError):m.save(self.shop,self.admin,dict(self.data(uid,['P0']),external_invoice='2026/S047'))
 def test_context_change_requires_new_review(self):
  uid=self.seed_many();d=m.save(self.shop,self.admin,self.data(uid,['P0']))
  with self.shop.tx() as c:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'historical_collection':{'collected':True}})))
  with self.assertRaises(ValueError):m.confirm(self.shop,self.admin,d)

class MixedCollectionTests(SplitTests):
 def test_mixed_group_must_be_split_without_false_delivery(self):
  uid=self.seed_many()
  with self.shop.tx() as c:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'collected_codes':{'P0':{'collected':True}}})))
  with self.assertRaises(ValueError):m.save(self.shop,self.admin,self.data(uid,['P0','P1']))
  collected=m.confirm(self.shop,self.admin,m.save(self.shop,self.admin,self.data(uid,['P0'])))
  self.assertEqual(collected['state'],'fulfilled');self.assertEqual(collected['paid'],0)
  normal=m.confirm(self.shop,self.admin,m.save(self.shop,self.admin,self.data(uid,['P1'])))
  self.assertEqual(normal['state'],'reserved');self.assertNotIn('historical_collection',normal['terms'])
