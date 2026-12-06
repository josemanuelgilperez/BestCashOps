import unittest,json
import test_manual_inventory as fixtures
import manual_orders as m,equivalence as eq
from billing import Billing
class EquivalenceInventory(unittest.TestCase):
 setUp=fixtures.ManualInventory.setUp;tearDown=fixtures.ManualInventory.tearDown;query=fixtures.ManualInventory.query;prepare=fixtures.ManualInventory.prepare
 def test_paid_order_tax_balance_keeps_stock_sold(self):
  self.prepare();b=Billing(self.shop)
  d=m.save(self.shop,self.admin,{'client_id':self.client,'origin':'Otro','mode':'deposit','delivery':'pickup','operation_at':self.shop.clock(),'items':[{'code':'TEST-A','price':40000,'reservation_owner':'Adrián'}],'same_reservation_client':True});o=m.confirm(self.shop,self.admin,d)
  b.offline(self.admin,{'order_id':o['id'],'amount':48400,'method':'transfer','paid_at':self.shop.clock(),'request_key':'eq-inventory-receipt-1'})
  with self.shop.tx() as c:p=b.profile(c,self.client)
  b.save_profile(self.admin,{'owner':self.client,'profile':dict(p,equivalence='yes')})
  v=eq.preview(self.shop,self.admin,{'order_id':o['id']});n=eq.apply(self.shop,self.admin,{'order_id':o['id'],'version':v['version']})
  self.assertEqual((n['paid'],n['balance']),(48400,2080));self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Vendido')
  b.offline(self.admin,{'order_id':o['id'],'amount':1000,'method':'cash','paid_at':self.shop.clock(),'request_key':'eq-inventory-receipt-2'})
  self.assertEqual(self.query("SELECT state FROM storefront_claims WHERE code='TEST-A'")[0]['state'],'sold')
  b.offline(self.admin,{'order_id':o['id'],'amount':1080,'method':'cash','paid_at':self.shop.clock(),'request_key':'eq-inventory-receipt-3'})
  with self.shop.tx() as c:self.assertEqual(self.shop.order(c,o['id'])['state'],'paid')
