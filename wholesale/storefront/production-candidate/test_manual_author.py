import unittest,json
import test_manual_orders as fixtures
import manual_orders as m
class AuthorTests(unittest.TestCase):
 setUp=fixtures.ManualTests.setUp;tearDown=fixtures.ManualTests.tearDown;login=fixtures.ManualTests.login;profile=fixtures.ManualTests.profile;client=fixtures.ManualTests.client;draft=fixtures.ManualTests.draft
 def test_confirmer_not_draft_editor_immutable_and_admin_only(self):
  d=self.draft();uid=self.shop.create_user('staff@bestcash.es','staff-password-123','Segundo administrador','admin');token=self.shop.login('staff@bestcash.es','staff-password-123')[0];o=m.confirm(self.shop,token,dict(id=d['id'],version=d['version']))
  confirmed_name=self.shop.snapshot(token)['user']['name'];self.assertEqual(confirmed_name,'Segundo Administrador')
  with self.shop.tx() as c:c.execute('UPDATE users SET name=? WHERE id=?',('Nombre nuevo',uid))
  a=self.shop.admin_snapshot(self.admin)['orders'][0]['manual_creator'];self.assertEqual(a,dict(id=uid,name=confirmed_name,email='staff@bestcash.es',created_at=self.clock[0]));self.assertNotIn('manual_creator',o)
  # Retrying another administrator does not replace the original author.
  m.confirm(self.shop,self.admin,dict(id=d['id'],version=d['version']));self.assertEqual(self.shop.admin_snapshot(self.admin)['orders'][0]['manual_creator'],a)
 def test_legacy_resolves_existing_audit(self):
  d=self.draft();o=m.confirm(self.shop,self.admin,dict(id=d['id'],version=d['version']))
  with self.shop.tx() as c:
   row=c.execute("SELECT id,detail FROM audit WHERE target=? AND action='manual_order_confirmed'",(o['id'],)).fetchone();detail=json.loads(row['detail']);del detail['administrator'];c.execute('UPDATE audit SET detail=? WHERE id=?',(json.dumps(detail),row['id']))
  a=self.shop.admin_snapshot(self.admin)['orders'][0]['manual_creator'];self.assertEqual(a['email'],'admin@bestcash.es');self.assertEqual(a['created_at'],self.clock[0]);self.assertNotEqual(a['created_at'],o['created'])
if __name__=='__main__':unittest.main()
