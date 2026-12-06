import unittest
import test_inventory_mysql as f
import order_additions as a
class AdditionInventoryTests(unittest.TestCase):
 tearDown=f.Tests.tearDown;query=f.Tests.query;create=f.Tests.create
 def setUp(self):
  f.Tests.setUp(self);self.shop.require_customer_details=False
 def data(self,o,codes):
  d=dict(order_id=o['id'],version=a.read(self.shop,self.token,dict(order_id=o['id']))['version'],codes=codes,reason='Prueba aislada',request_key='inventory-add-12345');d['expected']=a.preview(self.shop,self.token,d);return d
 def test_shared_claims_and_later_full_payment(self):
  o=self.create('purchase');d=self.data(o,['TEST-B']);r=a.add(self.shop,self.token,d);self.assertEqual(r['order']['total'],96800);self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-B'")[0]['status'],'Reservado');self.assertEqual(self.query("SELECT owner FROM storefront_claims WHERE code='TEST-B'")[0]['owner'],o['id']);p=self.shop.prepare_payment(self.token,o['id']);self.assertEqual(p['amount'],96800);self.shop.settle('evt_addition_test',dict(livemode=False,id='cs_test_'+p['id'],client_reference_id=p['id'],amount_total=p['amount'],currency='eur',payment_status='paid'));self.assertEqual({x['status'] for x in self.query("SELECT status FROM boxes WHERE code IN ('TEST-A','TEST-B')")},{'Vendido'})
 def test_other_sale_after_preview_cannot_partially_add(self):
  o=self.create();d=self.data(o,['TEST-B','TEST-C']);self.query("UPDATE boxes SET status='Vendido' WHERE code='TEST-C'")
  with self.assertRaises(ValueError):a.add(self.shop,self.token,d)
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-B'")[0]['status'],'Disponible')
  with self.shop.tx() as c:self.assertEqual(len(__import__('json').loads(self.shop.order(c,o['id'])['items'])),1)
if __name__=='__main__':unittest.main()
