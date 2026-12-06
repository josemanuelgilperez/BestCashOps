import unittest,json
from commerce import digest
from test_commerce import CommerceTests
class PasswordTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login;make=CommerceTests.make;pay=CommerceTests.pay;get=CommerceTests.get
 def test_reset_single_use_and_revokes_sessions(self):
  self.shop.live=True
  self.assertEqual(self.shop.request_reset('one@example.com'),self.shop.request_reset('missing@example.com'))
  with self.shop.tx() as c:
   row=c.execute('SELECT body FROM mail_queue').fetchone();token=row[0].split('#restablecer=')[1]
   self.assertEqual(c.execute('SELECT token FROM password_resets').fetchone()[0],digest(token))
  self.shop.reset_password(token,'new-password-12345')
  with self.assertRaises(ValueError):self.shop.snapshot(self.one)
  with self.assertRaises(ValueError):self.shop.reset_password(token,'another-password-123')
  self.shop.login('one@example.com','new-password-12345')
 def test_expired_reset_fails(self):
  self.shop.live=True;self.shop.request_reset('one@example.com')
  with self.shop.tx() as c:token=c.execute('SELECT body FROM mail_queue').fetchone()[0].split('#restablecer=')[1]
  self.clock[0]+=901
  with self.assertRaises(ValueError):self.shop.reset_password(token,'new-password-12345')
 def test_consumer_expiry_does_not_forfeit_automatically(self):
  o=self.make(buyer_type='consumer');self.pay(o);self.clock[0]+=15*86400;self.one=self.login('one')
  self.assertEqual(self.get(o['id'])['forfeited'],0)
if __name__=='__main__':unittest.main()
