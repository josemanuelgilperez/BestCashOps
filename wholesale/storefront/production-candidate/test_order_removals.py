import unittest,json
from commerce import RuleError
import test_billing as f
import order_removals as r
class Tests(unittest.TestCase):
 setUp=f.BillingTests.setUp;tearDown=f.BillingTests.tearDown;login=f.BillingTests.login;make=f.BillingTests.make;pay=f.BillingTests.pay;get=f.BillingTests.get;setup_billing=f.BillingTests.setup_billing;offline=f.BillingTests.offline
 def draft(self,o):
  v=r.read(self.shop,self.admin,{'order_id':o['id']})
  return dict(order_id=o['id'],version=v['version'],codes=['P1'],shipping_net=v['shipping_net'],request_key='remove-pallet-test-123')
 def test_remove_release_idempotence_and_no_mail(self):
  o=self.make(codes=['P0','P1']);d=self.draft(o);d['expected']=r.preview(self.shop,self.admin,d)
  n=r.apply(self.shop,self.admin,d)['order'];self.assertEqual(n['total'],48400);self.assertEqual(n['items'],[o['items'][0]])
  self.assertEqual(self.shop.availability()['P1'],'available');self.assertTrue(r.apply(self.shop,self.admin,d)['duplicate'])
  self.make(codes=['P1'],token=self.two)
 def test_invalid_and_permissions(self):
  o=self.make(codes=['P0','P1']);d=self.draft(o)
  with self.assertRaises(RuleError):r.preview(self.shop,self.one,d)
  for codes in [[],['P0','P1'],['P1','P1'],['missing']]:
   with self.assertRaises(RuleError):r.preview(self.shop,self.admin,dict(d,codes=codes))
  d['expected']=r.preview(self.shop,self.admin,d);d['expected']['total']+=1
  with self.assertRaises(RuleError):r.apply(self.shop,self.admin,d)
 def test_paid_and_departed_block(self):
  self.setup_billing();o=self.make(codes=['P0','P1']);self.offline(o,o['deposit'])
  self.assertTrue(r.read(self.shop,self.admin,{'order_id':o['id']})['blocked'])
  o=self.make(codes=['P2','P3'])
  with self.shop.tx() as c:
   terms=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0]);terms['warehouse_departures']={'P2':{}}
   c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(terms),o['id']))
  self.assertTrue(r.read(self.shop,self.admin,{'order_id':o['id']})['blocked'])
 def test_visibility(self):
  single=self.make(codes=['P0']);self.assertTrue(single['can_remove_pallets'])
  multi=self.make(codes=['P1','P2']);self.assertTrue(multi['can_remove_pallets'])
  self.setup_billing();self.offline(multi,multi['deposit'])
  self.assertFalse(r.read(self.shop,self.admin,{'order_id':multi['id']})['order']['can_remove_pallets'])
 def test_stale_after_removal(self):
  o=self.make(codes=['P0','P1','P2']);d=self.draft(o);d['expected']=r.preview(self.shop,self.admin,d);r.apply(self.shop,self.admin,d)
  with self.assertRaises(RuleError):r.preview(self.shop,self.admin,dict(d,codes=['P2']))
