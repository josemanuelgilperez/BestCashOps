import json,unittest,os
from unittest.mock import patch,MagicMock
import test_commerce as fixtures
import newsletters as n
from subscriptions import Subscriptions
from commerce import RuleError
class NewsTests(unittest.TestCase):
 setUp=fixtures.CommerceTests.setUp;tearDown=fixtures.CommerceTests.tearDown;login=fixtures.CommerceTests.login
 def prepare(self):
  rows=json.loads(self.catalog.read_text())
  for r in rows:r.update(category_slug='hogar',category_name='Hogar',is_new=True,images=[],total_units=10)
  self.catalog.write_text(json.dumps(rows));Subscriptions(self.shop);n.sync(self.shop)
 def test_publications_not_changes_or_initial_catalog(self):
  self.prepare()
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM newsletter_publications').fetchone()[0],0)
  rows=json.loads(self.catalog.read_text());rows.append(dict(rows[0],code='NEW'));self.catalog.write_text(json.dumps(rows));n.sync(self.shop);n.sync(self.shop)
  rows[0]['precio_final']=10;self.catalog.write_text(json.dumps(rows));n.sync(self.shop)
  with self.shop.tx() as c:
   self.assertEqual(c.execute('SELECT COUNT(*) FROM newsletter_publications').fetchone()[0],1)
   self.assertEqual(c.execute('SELECT COUNT(*) FROM mail_queue').fetchone()[0],0)
 def test_preview_all_and_access_and_idempotence(self):
  self.prepare();p=n.preview(self.shop,self.admin,{})
  self.assertEqual(p['count'],20);self.assertIn('P19.html',p['html'])
  for fn in (n.read,n.preview,n.test):
   with self.assertRaises(RuleError):fn(self.shop,self.one,{})
  d=dict(p,request_key='same-request-key-1234',recipient='wrong@example.com');a=n.test(self.shop,self.admin,d);b=n.test(self.shop,self.admin,d);self.assertEqual(a,b)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT recipient FROM mail_queue').fetchone()[0],n.TEST_TO)
  self.assertFalse(n.read(self.shop,self.admin)['enabled'])
 def test_final_availability_and_stale_preview(self):
  self.prepare();p=n.preview(self.shop,self.admin,{});d=dict(p,request_key='request-key-availability');a=n.test(self.shop,self.admin,d)
  with self.shop.tx() as c:
   c.execute("UPDATE stock SET state='sold' WHERE code='P0'")
   row=dict(c.execute('SELECT * FROM mail_queue WHERE id=?',(a['id'],)).fetchone());self.assertTrue(n.prepare_delivery(self.shop,c,row));self.assertNotIn('/P0.html',row['body'])
  with self.assertRaises(RuleError):n.test(self.shop,self.admin,dict(d,request_key='other-request-key-1234'))
  with self.shop.tx() as c:
   c.execute("UPDATE stock SET state='sold'");self.assertFalse(n.prepare_delivery(self.shop,c,row))
 def test_exclusions_and_unsubscribe_persistence(self):
  self.prepare();rows=json.loads(self.catalog.read_text());rows[0]['category_slug']='iluminacion';self.catalog.write_text(json.dumps(rows))
  with self.shop.tx() as c:
   import pallet_visibility
   pallet_visibility.schema(c);c.execute("INSERT INTO pallet_visibility VALUES ('P1',1,1,'admin',0)");c.execute("UPDATE stock SET state='reserved' WHERE code='P2'")
  p=n.preview(self.shop,self.admin,{})
  self.assertEqual(p['count'],17)
  for code in ['P0','P1','P2','R']:self.assertNotIn(code,p['codes'])
  with self.shop.tx() as c:n.suppress(c,'ONE@example.com',self.shop.clock())
  r=n.read(self.shop,self.admin);self.assertEqual(next(x for x in r['recipients'] if x['email']=='one@example.com')['status'],'Baja')
 def test_html_smtp_and_old_pause(self):
  self.prepare();p=n.preview(self.shop,self.admin,{});a=n.test(self.shop,self.admin,dict(p,request_key='request-smtp-123456'))
  import mail_delivery
  with self.shop.tx() as c:mail_delivery.enqueue(c,'old','old@example.com','BestCash · Nuevos lotes','old');mail_delivery.enqueue(c,'transaction','one@example.com','Factura','test')
  cfg=self.root/'smtp.json';cfg.write_text(json.dumps(dict(sender='sender@example.com',host='mock',port=465,user='mock',password='mock')))
  self.shop.live=True;conn=MagicMock()
  with patch.dict(os.environ,{'MAIL_ENABLED':'true','COMMERCE_MAIL_CONFIG':str(cfg)}),patch('smtplib.SMTP_SSL',return_value=conn),patch('shipping_notifications.sync'):
   mail_delivery.deliver(self.shop)
  messages=[x.args[0] for x in conn.send_message.call_args_list]
  self.assertEqual(len(messages),2);m=next(m for m in messages if m['To']==n.TEST_TO);self.assertEqual(m.get_content_type(),'multipart/alternative');self.assertIn('P19.html',m.get_body(preferencelist=('html',)).get_content())
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT state FROM mail_queue WHERE id='old'").fetchone()[0],'cancelled')
if __name__=='__main__':unittest.main()
