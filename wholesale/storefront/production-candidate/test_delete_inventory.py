import unittest
import test_inventory_mysql as fixture
import order_deletion as deletion
class DeleteInventory(unittest.TestCase):
 setUp=fixture.Tests.setUp;tearDown=fixture.Tests.tearDown;query=fixture.Tests.query;create=fixture.Tests.create
 def test_release_shared_inventory(self):
  self.shop.require_customer_details=False
  self.shop.create_user('admin@bestcash.es','admin-password-123','Admin','admin');token=self.shop.login('admin@bestcash.es','admin-password-123')[0]
  o=self.create();v=deletion.read(self.shop,token,{'order_id':o['id']});self.assertEqual(v['release_codes'],['TEST-A'])
  deletion.apply(self.shop,token,dict(order_id=o['id'],version=v['version'],kind='mistake',reason='Prueba aislada de eliminación'))
  self.assertEqual(self.query("SELECT status FROM boxes WHERE code='TEST-A'")[0]['status'],'Disponible');self.assertEqual(self.query('SELECT count(*) AS n FROM storefront_claims')[0]['n'],0)
if __name__=='__main__':unittest.main()
