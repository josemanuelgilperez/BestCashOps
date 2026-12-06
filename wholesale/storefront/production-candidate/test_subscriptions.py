import json,unittest
import test_commerce as fixtures
from subscriptions import Subscriptions
class SubscriptionTests(unittest.TestCase):
 setUp=fixtures.CommerceTests.setUp;tearDown=fixtures.CommerceTests.tearDown;login=fixtures.CommerceTests.login
 def prepare(self):
  self.shop.live=True
  rows=json.loads(self.catalog.read_text())
  for r in rows:r['category_slug']='hogar'
  self.catalog.write_text(json.dumps(rows));self.alerts=Subscriptions(self.shop)
 def subscribe(self):return self.alerts.action('subscribe',{'email':'reader@example.com','categories':['hogar'],'consent':True})
 def test_only_email_confirmation_can_activate(self):
  self.prepare();r=self.subscribe()
  with self.assertRaises(ValueError):self.alerts.action('confirm',{'token':r['token']})
  with self.shop.tx() as c:
   body=c.execute("SELECT body FROM mail_queue WHERE id LIKE 'subscribe-%'").fetchone()[0];confirm=body.split('#confirmar=')[1].split('\n')[0]
  confirmed=self.alerts.action('confirm',{'confirmation':confirm});self.assertEqual(confirmed['state'],'active')
  with self.assertRaises(ValueError):self.alerts.action('confirm',{'confirmation':confirm})
  self.assertEqual(self.alerts.action('status',{'token':confirmed['token']})['state'],'active')
  self.alerts.action('unsubscribe',{'token':confirmed['token']});self.assertIsNone(self.alerts.action('status',{'token':confirmed['token']})['state'])
 def test_reserved_lot_alert_waits_for_release_and_sends_once(self):
  self.prepare()
  with self.shop.tx() as c:c.execute("UPDATE stock SET state='external_reserved' WHERE code='P0'")
  self.alerts.action('subscribe',{'email':'watch@example.com','categories':['lote:P0'],'consent':True})
  with self.shop.tx() as c:
   body=c.execute("SELECT body FROM mail_queue WHERE recipient='watch@example.com'").fetchone()[0];confirmation=body.split('#confirmar=')[1].split('\n')[0]
  self.alerts.action('confirm',{'confirmation':confirmation});self.alerts.sync()
  with self.shop.tx() as c:
   self.assertEqual(c.execute("SELECT COUNT(*) FROM mail_queue WHERE subject='BestCash · Nuevos lotes'").fetchone()[0],0)
   c.execute("UPDATE stock SET state='available' WHERE code='P0'")
  self.alerts.sync();self.alerts.sync()
  with self.shop.tx() as c:
   rows=c.execute("SELECT body FROM mail_queue WHERE subject='BestCash · Nuevos lotes'").fetchall();self.assertEqual(len(rows),1);self.assertIn('/lotes/P0.html',rows[0][0]);self.assertNotIn('/lotes/P1.html',rows[0][0])

 def test_expired_confirmation_removed(self):
  self.prepare();self.subscribe();self.clock[0]+=86401;self.alerts.sync()
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT COUNT(*) FROM subscriptions').fetchone()[0],0)
   self.assertEqual(c.execute('SELECT COUNT(*) FROM mail_queue').fetchone()[0],0)
if __name__=='__main__':unittest.main()
