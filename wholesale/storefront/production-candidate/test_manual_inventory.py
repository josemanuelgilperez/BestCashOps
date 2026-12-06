import unittest,json
from test_inventory_mysql import Tests
from inventory import InventoryError
from commerce import RuleError
import manual_orders as m
class ManualInventory(unittest.TestCase):
 setUp=Tests.setUp;tearDown=Tests.tearDown;query=Tests.query
 def prepare(self,owner='Adrián'):
  self.shop.create_user('admin@bestcash.es','admin-password-123','Admin','admin');self.admin=self.shop.login('admin@bestcash.es','admin-password-123')[0]
  self.client=m.client(self.shop,self.admin,{'name':'Adrián','contact':{'name':'Adrián','phone':'600000000'},'profile':{'name':'Cliente ficticio','tax_id':'TEST-ADRIAN','address':'Calle pruebas 10','postcode':'28001','city':'Madrid','province':'Madrid'}})['id']
  self.query("UPDATE boxes SET status='Reservado',reservado_para=%s,reservado_por='Manual',fecha_reserva='2026-09-24' WHERE code='TEST-A'",(owner,))
 def draft(self):return m.save(self.shop,self.admin,{'client_id':self.client,'origin':'Teléfono','mode':'deposit','delivery':'pickup','operation_at':self.shop.clock()-100,'items':[{'code':'TEST-A','price':20000,'reservation_owner':'Adrián'}],'same_reservation_client':True})
 def test_adopt_preserve_date_and_negotiate_price(self):
  self.prepare();d=self.draft();self.assertFalse(self.query('SELECT * FROM storefront_claims'))
  o=m.confirm(self.shop,self.admin,{'id':d['id'],'version':d['version']});self.assertEqual(o['net'],20000)
  b=self.query("SELECT status,fecha_reserva,precio_final FROM boxes WHERE code='TEST-A'")[0];self.assertEqual(str(b['fecha_reserva']),'2026-09-24');self.assertEqual(float(b['precio_final']),400)
  self.assertEqual(self.query('SELECT owner FROM storefront_claims')[0]['owner'],o['id'])
 def test_other_owner_rejected_and_race_rolls_back(self):
  self.prepare('Otra persona')
  with self.assertRaises(RuleError):self.draft()
  self.query("UPDATE boxes SET reservado_para='Adrián' WHERE code='TEST-A'");d=self.draft()
  self.query("UPDATE boxes SET reservado_para='Otra persona' WHERE code='TEST-A'")
  with self.assertRaises(InventoryError):m.confirm(self.shop,self.admin,{'id':d['id'],'version':d['version']})
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM orders').fetchone()[0],0)
  self.assertFalse(self.query('SELECT * FROM storefront_claims'))
if __name__=='__main__':unittest.main()
