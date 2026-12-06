import json,unittest
from test_manual_inventory import ManualInventory
import manual_orders as m
from inventory import InventoryError
class SplitInventory(ManualInventory):
 def pending(self,collected):
  self.prepare();self.query("UPDATE boxes SET show_pallet=0 WHERE code='TEST-A'")
  with self.shop.tx() as c:
   c.execute('INSERT INTO pending_reservations VALUES (?,?,?,?,?,?,NULL)',('RM-TEST',self.client,json.dumps(['TEST-A']),self.shop.clock(),'Teo','Historical'))
   if collected:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'historical_collection':{'collected':True,'payment_status':'unverified'}})))
 def selected(self):return m.save(self.shop,self.admin,{'pending_reservation_id':'RM-TEST','client_id':self.client,'origin':'Otro','mode':'deposit','delivery':'pickup','operation_at':self.shop.clock(),'items':[{'code':'TEST-A','price':20000,'reservation_owner':'Adrián'}],'same_reservation_client':True})
 def test_hidden_collected_stays_sold_and_hidden(self):
  self.pending(True);d=self.selected();o=m.confirm(self.shop,self.admin,d);self.assertEqual(o['state'],'fulfilled');self.assertEqual(o['paid'],0)
  b=self.query("SELECT status,show_pallet FROM boxes WHERE code='TEST-A'")[0];self.assertEqual(b['status'],'Vendido');self.assertEqual(b['show_pallet'],0)
  self.assertEqual(self.query('SELECT state FROM storefront_claims')[0]['state'],'sold')
 def test_hidden_without_verified_collection_blocked(self):
  self.pending(False);d=self.selected()
  with self.assertRaises(InventoryError):m.confirm(self.shop,self.admin,d)
  self.assertEqual(self.query('SELECT COUNT(*) AS n FROM storefront_claims')[0]['n'],0)
  with self.shop.tx() as c:
   self.assertIsNone(c.execute('SELECT order_id FROM pending_reservations').fetchone()[0]);self.assertEqual(c.execute('SELECT COUNT(*) FROM orders').fetchone()[0],0)
 def test_sold_collected_pallet_adopted_without_reoffering(self):
  self.pending(False)
  self.query("UPDATE boxes SET status='Vendido' WHERE code='TEST-A'")
  with self.shop.tx() as c:c.execute('INSERT INTO pending_reservation_context VALUES (?,?)',('RM-TEST',json.dumps({'collected_codes':{'TEST-A':{'collected':True}}})))
  d=self.selected();o=m.confirm(self.shop,self.admin,d)
  self.assertEqual(o['state'],'fulfilled');self.assertEqual(o['paid'],0)
  b=self.query("SELECT status,show_pallet FROM boxes WHERE code='TEST-A'")[0]
  self.assertEqual(b['status'],'Vendido');self.assertEqual(b['show_pallet'],0)
