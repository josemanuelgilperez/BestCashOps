import json, tempfile, unittest
from pathlib import Path
from alerts_server import Store

class AlertsTest(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name);self.catalog=self.root/'catalog.json'
  self.lots=[{'code':'A','name':'Uno','category_slug':'hogar','status':'Disponible'},{'code':'B','name':'Dos','category_slug':'textil','status':'Disponible'}]
  self.catalog.write_text(json.dumps(self.lots));self.store=Store(self.root/'private/db.sqlite',self.catalog)
 def tearDown(self):self.tmp.cleanup()
 def subscribe(self,**kwargs):return self.store.action('subscribe',dict(email='prueba@example.com',categories=['hogar'],consent=True,**kwargs))
 def test_confirm_filter_dedupe_update_delete(self):
  s=self.subscribe();token=s['token'];self.assertEqual(s['state'],'pending')
  with self.assertRaises(ValueError):self.store.action('sample',{'token':token})
  s=self.store.action('confirm',{'token':token});self.assertEqual(s['state'],'active')
  s=self.store.action('confirm',{'token':token});self.assertEqual(len(s['messages']),2)
  self.lots += [{'code':'C','name':'Tres','category_slug':'hogar','status':'Disponible'},{'code':'D','name':'Cuatro','category_slug':'textil','status':'Disponible'},{'code':'E','name':'Cinco','category_slug':'hogar','status':'Reservado'}]
  self.catalog.write_text(json.dumps(self.lots));self.store.sync();self.store.sync()
  s=self.store.action('status',{'token':token});self.assertEqual(len(s['messages']),3);self.assertEqual([x['code'] for x in s['messages'][0]['lots']],['C']);self.assertFalse(s['messages'][0]['demo'])
  s=self.store.action('sample',{'token':token});self.assertTrue(s['messages'][0]['demo']);self.assertTrue(all(x['code'] in ['A','C'] for x in s['messages'][0]['lots']))
  self.store=Store(self.root/'private/db.sqlite',self.catalog);self.assertEqual(self.store.action('status',{'token':token})['state'],'active')
  updated=self.store.action('subscribe',{'token':token,'email':'otro@example.com','categories':['textil'],'consent':True});self.assertEqual(updated['token'],token);self.assertEqual(updated['state'],'pending');self.assertEqual(updated['categories'],['textil'])
  self.store.action('unsubscribe',{'token':token})
  with self.store.connect() as c:self.assertEqual(c.execute('SELECT count(*) FROM subscribers').fetchone()[0],0);self.assertEqual(c.execute('SELECT count(*) FROM messages').fetchone()[0],0)
 def test_validation_and_isolation(self):
  for change in [{'email':'bad'},{'consent':False},{'categories':['unknown']},{'categories':'hogar'}]:
   with self.assertRaises(ValueError):self.store.action('subscribe',{'email':'test@example.com','categories':[],'consent':True,**change})
  a=self.subscribe();b=self.subscribe();self.assertNotEqual(a['token'],b['token'])
  self.store.action('unsubscribe',{'token':a['token']});self.assertEqual(self.store.action('status',{'token':b['token']})['state'],'pending')
  with self.assertRaises(ValueError):self.store.action('status',{'token':'bad'})
 def test_retention(self):
  s=self.subscribe()
  with self.store.connect() as c:c.execute('UPDATE subscribers SET updated=0')
  self.store.sync()
  with self.assertRaises(ValueError):self.store.action('status',{'token':s['token']})
if __name__=='__main__':unittest.main()
