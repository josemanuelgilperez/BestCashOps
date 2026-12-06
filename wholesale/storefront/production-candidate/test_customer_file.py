import unittest,json
from test_customer_details import CustomerDetailsTests
import customer_details as d
import manual_orders as m
from commerce import RuleError
class CustomerFileTests(unittest.TestCase):
 setUp=CustomerDetailsTests.setUp;tearDown=CustomerDetailsTests.tearDown;login=CustomerDetailsTests.login;setup_details=CustomerDetailsTests.setup_details;make=CustomerDetailsTests.make
 def test_atomic_save_history_permissions_and_conflicts(self):
  self.setup_details();o=self.make(delivery='pickup',address='',postcode='');record=d.admin_read(self.shop,self.admin,{'owner':self.uid})
  change=dict(record,name='Nombre actualizado',contact=dict(record['contact'],phone='600999888'),fiscal=dict(record['fiscal'],name='Razón social actualizada'),shipping=self.shipping)
  with self.assertRaises(RuleError):d.admin_save(self.shop,self.one,change)
  with self.assertRaises(RuleError):d.admin_read(self.shop,self.two,{'owner':self.uid})
  with self.assertRaises(RuleError):d.admin_save(self.shop,self.admin,dict(change,shipping=dict(self.shipping,province='Sevilla')))
  self.assertEqual(d.admin_read(self.shop,self.admin,{'owner':self.uid}),record)
  after=d.admin_save(self.shop,self.admin,change);self.assertEqual(after['name'],'Nombre Actualizado');self.assertEqual(after['contact']['phone'],'600999888')
  self.assertEqual(self.shop.snapshot(self.one)['orders'][0]['terms'],o['terms'])
  with self.assertRaises(RuleError):d.admin_save(self.shop,self.admin,change)
  with self.assertRaises(RuleError):d.admin_save(self.shop,self.admin,dict(after,contact=dict(after['contact'],email='hijack@example.com')))
 def test_manual_empty_profile_and_first_email(self):
  uid=m.client(self.shop,self.admin,{'name':'Cliente manual','profile':{'name':'Nombre fiscal','tax_id':'NIFTEST','address':'Calle ejemplo'}})['id']
  r=d.admin_read(self.shop,self.admin,{'owner':uid});self.assertTrue(r['can_set_email'])
  r['contact']['email']='manual@example.com';r['shipping']={};after=d.admin_save(self.shop,self.admin,r);self.assertFalse(after['can_set_email']);self.assertEqual(after['contact']['email'],'manual@example.com')
  self.assertEqual(after['shipping']['phone'],'')
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT count(*) FROM mail_queue').fetchone()[0],0)
if __name__=='__main__':unittest.main()
