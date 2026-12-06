import json,unittest,os,tempfile
from unittest.mock import patch
from test_billing import BillingTests
from commerce import RuleError
import customer_mail as mail
import mail_delivery

class MailTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login;make=BillingTests.make;pay=BillingTests.pay;get=BillingTests.get;setup_billing=BillingTests.setup_billing;offline=BillingTests.offline;issue_all=BillingTests.issue_all
 def shipping_order(self):
  o=self.make(mode='purchase');self.pay(o)
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='shipping' WHERE id=?",(o['id'],))
  return o
 def track(self,o,**kw):
  d=dict(order_id=o['id'],version=0,carrier='Palletways',code='TEST-123',url='');d.update(kw);return mail.save_tracking(self.shop,self.admin,d)
 def read(self,o):return mail.read(self.shop,self.admin,dict(kind='tracking',order_id=o['id']))
 def send(self,v,**extra):return mail.send(self.shop,self.admin,dict(v,invoice_id=v['target'] if v['kind']=='invoice' else None,**extra))
 def test_tracking_save_does_not_send_explicit_send_deduplicates_and_contains_link(self):
  o=self.shipping_order();self.track(o)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM mail_queue').fetchone()[0],0)
  v=self.read(o);self.assertIn('https://track2.palletways.com',v['body']);self.assertEqual(v['recipient'],'one@example.com')
  first=self.send(v);self.assertFalse(first['duplicate']);self.assertTrue(self.send(v)['duplicate'])
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM mail_queue').fetchone()[0],1)
  self.track(o,version=1,code='CORREGIDO');v2=self.read(o);self.assertEqual(v2['history'][0]['state'],'cancelled')
  with self.assertRaises(RuleError):self.send(v)
  self.send(v2)
 def test_tracking_marks_sent_preserves_delivery_and_amounts(self):
  o=self.shipping_order();before=self.get(o['id']);self.track(o);after=self.get(o['id'])
  self.assertEqual(after['state'],'fulfilled')
  for key in ('paid','total','items'):self.assertEqual(before[key],after[key])
  self.assertFalse(after['terms'].get('delivery_confirmed_at'))
  self.shop.admin_action(self.admin,dict(order_id=o['id'],action='confirm_delivery',reason='Comprobado con transportista'))
  confirmed=self.get(o['id'])['terms']['delivery_confirmed_at']
  self.track(o,version=1,code='OTRO')
  self.assertEqual(self.get(o['id'])['terms']['delivery_confirmed_at'],confirmed)
 def test_permissions_pickup_draft_invoice_and_bad_link(self):
  o=self.make(mode='purchase')
  with self.assertRaises(RuleError):self.track(o)
  o2=self.shipping_order_other(o)
  with self.assertRaises(RuleError):mail.read(self.shop,self.one,dict(kind='tracking',order_id=o2['id']))
  with self.assertRaises(RuleError):self.track(o2,url='javascript:alert(1)')
  with self.assertRaises(RuleError):mail.read(self.shop,self.admin,dict(kind='invoice',invoice_id='missing'))
 def shipping_order_other(self,o):
  self.pay(o)
  with self.shop.tx() as c:c.execute("UPDATE orders SET delivery='shipping' WHERE id=?",(o['id'],))
  return o
 def test_missing_email_and_recipient_changes_block(self):
  o=self.shipping_order();self.track(o);v=self.read(o)
  with self.shop.tx() as c:c.execute("UPDATE users SET email='changed@example.com' WHERE id=?",(o['user_id'],))
  with self.assertRaises(RuleError):self.send(v)
  with self.shop.tx() as c:c.execute("UPDATE users SET email='manual@clientes.invalid' WHERE id=?",(o['user_id'],))
  self.assertTrue(self.read(o)['blocked'])
  with self.assertRaises(RuleError):self.send(self.read(o))
 def test_pdf_attachment_from_issued_invoice_only_and_resend(self):
  self.setup_billing();o=self.make(mode='purchase');self.pay(o);inv=self.billing.snapshot(self.admin)['invoices'][0]
  with self.assertRaises(RuleError):mail.read(self.shop,self.admin,dict(kind='invoice',invoice_id=inv['id']))
  self.issue_all(o['id']);v=mail.read(self.shop,self.admin,dict(kind='invoice',invoice_id=inv['id']))
  with patch('invoice_pdf.render_pdf',return_value=b'%PDF-1.7 fixture') as render:
   result=self.send(v);self.assertEqual(render.call_args[0][0]['order_id'],o['id'])
   with self.shop.tx() as c:
    a=c.execute('SELECT * FROM mail_attachments').fetchone();self.assertEqual(a['subtype'],'pdf');self.assertEqual(a['data'],b'%PDF-1.7 fixture');c.execute("UPDATE mail_queue SET state='sent',sent_at=? WHERE id=?",(self.clock[0],result['mail_id']))
   resend=self.send(v,resend=True,request_key='resend-request-12345');self.assertNotEqual(resend['mail_id'],result['mail_id']);self.assertTrue(self.send(v,resend=True,request_key='resend-request-12345')['duplicate'])
 def test_pdf_failure_does_not_queue_email(self):
  self.setup_billing();o=self.make(mode='purchase');self.pay(o);self.issue_all(o['id']);inv=self.billing.snapshot(self.admin)['invoices'][0];v=mail.read(self.shop,self.admin,dict(kind='invoice',invoice_id=inv['id']))
  with patch('invoice_pdf.render_pdf',side_effect=RuntimeError('PDF unavailable')):
   with self.assertRaises(RuntimeError):self.send(v)
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM mail_queue').fetchone()[0],0)
 def test_smtp_mime_attachment_and_sent_timestamp(self):
  self.setup_billing();o=self.make(mode='purchase');self.pay(o);self.issue_all(o['id']);inv=self.billing.snapshot(self.admin)['invoices'][0];v=mail.read(self.shop,self.admin,dict(kind='invoice',invoice_id=inv['id']))
  with patch('invoice_pdf.render_pdf',return_value=b'%PDF-1.7 fixture'):self.send(v)
  cfg=self.root/'mail.json';cfg.write_text(json.dumps(dict(sender='test@example.com',host='smtp.test',user='test',password='fake')))
  self.shop.live=True
  with patch.dict(os.environ,{'MAIL_ENABLED':'true','COMMERCE_MAIL_CONFIG':str(cfg)}),patch('shipping_notifications.sync'),patch('mail_delivery.smtplib.SMTP') as smtp:
   mail_delivery.deliver(self.shop);message=smtp.return_value.send_message.call_args[0][0];self.assertEqual(message['To'],'one@example.com');attachment=list(message.iter_attachments())[0];self.assertEqual(attachment.get_content_type(),'application/pdf');self.assertEqual(attachment.get_payload(decode=True),b'%PDF-1.7 fixture')
  with self.shop.tx() as c:r=c.execute('SELECT * FROM mail_queue').fetchone();self.assertEqual((r['state'],r['sent_at']),('sent',self.clock[0]))
 def test_smtp_failure_is_visible_and_can_be_retried_explicitly(self):
  o=self.shipping_order();self.track(o);v=self.read(o);self.send(v)
  cfg=self.root/'mail.json';cfg.write_text(json.dumps(dict(sender='test@example.com',host='smtp.test',user='test',password='fake')));self.shop.live=True
  with patch.dict(os.environ,{'MAIL_ENABLED':'true','COMMERCE_MAIL_CONFIG':str(cfg)}),patch('shipping_notifications.sync'),patch('mail_delivery.smtplib.SMTP',side_effect=OSError('SMTP unavailable')):
   for _ in range(5):mail_delivery.deliver(self.shop);self.clock[0]+=4000
  status=self.read(o);self.assertEqual(status['history'][0]['state'],'failed')
  self.send(status,resend=True,request_key='retry-after-failure-1234');self.assertEqual(self.read(o)['history'][0]['state'],'pending')
if __name__=='__main__':unittest.main()
