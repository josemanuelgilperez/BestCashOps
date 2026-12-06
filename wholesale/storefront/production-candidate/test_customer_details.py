import unittest,json,re
from test_commerce import CommerceTests
from billing import Billing
from commerce import RuleError
import customer_details as d
import manual_orders as m
import delivery_changes
class CustomerDetailsTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login
 def setup_details(self):
  self.shop.require_customer_details=True;self.billing=Billing(self.shop);self.uid=self.shop.snapshot(self.one)['user']['id']
  self.profile={'name':'Cliente ficticio','tax_id':'TEST-ONE','address':'Calle de pruebas 12','postcode':'28001','city':'Madrid','province':'Madrid'}
  self.shipping=dict(self.profile,recipient='Destinatario prueba',phone='+34 600 123 456',notes='Horario de mañana');self.shipping.pop('name');self.shipping.pop('tax_id')
  self.billing.save_profile(self.one,{'profile':self.profile});d.save(self.shop,self.one,{'contact':{'name':'Contacto prueba','phone':'600123456'}})
 def make(self,**extra):
  data={'codes':['P0'],'mode':'purchase','delivery':'shipping','address':self.shipping['address'],'postcode':'28001','delivery_details':self.shipping,'request_key':'customer-details-order'};data.update(extra);return self.shop.create(self.one,data)
 def test_required_fields_cannot_be_bypassed(self):
  self.setup_details()
  for key in ('recipient','phone','address','postcode','city','province'):
   with self.subTest(key=key):
    with self.assertRaises(RuleError):self.make(delivery_details=dict(self.shipping,**{key:''}))
  with self.assertRaises(RuleError):self.make(delivery_details=dict(self.shipping,province='Sevilla'))
  with self.shop.tx() as c:c.execute('DELETE FROM customer_contacts WHERE user_id=?',(self.uid,))
  with self.assertRaises(RuleError):self.make(delivery='pickup',address='',postcode='')
  self.assertEqual(self.shop.availability()['P0'],'available')
 def test_snapshot_and_saved_profiles_are_independent(self):
  self.setup_details()
  # Shipping rate fixture is disabled; pickup still stores full contact/fiscal data.
  o=self.make(delivery='pickup',address='',postcode='');self.assertEqual(o['terms']['contact_snapshot']['phone'],'600123456');self.assertEqual(o['terms']['fiscal_snapshot']['city'],'Madrid')
  d.save(self.shop,self.one,{'contact':{'name':'Nuevo contacto','phone':'600987654'}});self.billing.save_profile(self.one,{'profile':dict(self.profile,city='Otra localidad')})
  got=self.shop.snapshot(self.one)['orders'][0];self.assertEqual(got['terms'],o['terms'])
  self.billing.save_shipping(self.admin,{'owner':self.uid,'profile':self.shipping});self.assertEqual(d.read(self.shop,self.one,{})['shipping']['phone'],'+34600123456')
  with self.assertRaises(RuleError):d.read(self.shop,self.two,{'owner':self.uid})
  with self.assertRaises(RuleError):d.save(self.shop,self.two,{'owner':self.uid,'contact':{'name':'Otro','phone':'600000000'}})
 def test_shipping_correction_audited_without_money_change(self):
  self.setup_details();self.shop.save_rates(self.admin,{'enabled':True,'rates':[{'prefix':'28','zone':'Madrid','amount_cents':1000,'tax_included':False}]})
  o=self.make();before={'contact':o['terms']['contact_snapshot'],'shipping':o['terms']['delivery_snapshot'],'address':o['address'],'postcode':o['postcode']}
  data={'order_id':o['id'],'previous':before,'contact':{'name':'Contacto corregido','phone':'600000001','email':'contact@example.com'},'shipping':dict(self.shipping,address='Dirección corregida 45'),'reason':'Confirmación de datos del cliente'}
  with self.assertRaises(RuleError):d.correct_order(self.shop,self.one,data)
  with self.assertRaises(RuleError):d.correct_order(self.shop,self.admin,dict(data,shipping=dict(self.shipping,postcode='28002')))
  d.correct_order(self.shop,self.admin,data)
  got=self.shop.snapshot(self.one)['orders'][0];self.assertEqual(got['total'],o['total']);self.assertEqual(got['shipping'],o['shipping']);self.assertEqual(got['address'],'Dirección Corregida 45')
  self.assertEqual(d.read(self.shop,self.one,{})['contact']['phone'],'600123456')
  with self.assertRaises(RuleError):d.correct_order(self.shop,self.admin,data)
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='order_delivery_corrected'").fetchone()[0],1)
 def test_admin_can_add_shipping_and_reactivate_expired_payment(self):
  self.setup_details();self.shop.save_rates(self.admin,{'enabled':True,'rates':[{'prefix':'28','zone':'Madrid','amount_cents':1000,'tax_included':False}]})
  o=self.make(delivery='pickup',address='',postcode='');shipping=dict(self.shipping);data={'order_id':o['id'],'shipping':shipping,'reason':'El cliente solicita entrega'}
  preview=delivery_changes.preview(self.shop,self.admin,data);self.assertEqual((preview['shipping'],preview['total']),(1210,o['total']+1210))
  changed=delivery_changes.apply(self.shop,self.admin,dict(data,version=preview['version']));self.assertEqual((changed['delivery'],changed['postcode'],changed['shipping']),('shipping','28001',1210))
  with self.shop.tx() as c:self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='order_shipping_added'").fetchone()[0],1)
  expired=self.make(codes=['P1'],delivery='pickup',address='',postcode='',request_key='expired-delivery-change')
  with self.shop.tx() as c:
   c.execute("UPDATE orders SET state='payment_expired' WHERE id=?",(expired['id'],));c.execute("UPDATE stock SET state='available',order_id=NULL WHERE code='P1'")
  data['order_id']=expired['id'];preview=delivery_changes.preview(self.shop,self.admin,data);changed=delivery_changes.apply(self.shop,self.admin,dict(data,version=preview['version']))
  self.assertEqual(changed['state'],'reserved')
  with self.shop.tx() as c:self.assertEqual(tuple(c.execute("SELECT state,order_id FROM stock WHERE code='P1'").fetchone()),('reserved',expired['id']))
 def test_manual_order_requires_and_snapshots_contacts(self):
  self.setup_details();args={'client_id':self.uid,'origin':'WhatsApp','mode':'purchase','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':'P0','price':10000}],'contact':{'name':'Manual contacto','phone':'600000000'}}
  draft=m.save(self.shop,self.admin,args);o=m.confirm(self.shop,self.admin,draft);self.assertEqual(o['terms']['contact_snapshot']['phone'],'600000000')
 def test_admin_pickup_without_phone_is_explicit_and_scoped(self):
  self.setup_details()
  with self.shop.tx() as c:c.execute('DELETE FROM customer_contacts WHERE user_id=?',(self.uid,))
  args={'client_id':self.uid,'origin':'Otro','mode':'purchase','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':'P0','price':10000}]}
  self.assertEqual(m.save(self.shop,self.admin,args)["payload"]["details"]["contact_snapshot"]["phone"],"")
  args['missing_phone_reason']='Cliente sin teléfono disponible, recogida presencial'
  with self.assertRaises(RuleError):m.save(self.shop,self.one,args)
  with self.assertRaises(RuleError):m.save(self.shop,self.admin,dict(args,delivery='own-carrier'))
  draft=m.save(self.shop,self.admin,args);o=m.confirm(self.shop,self.admin,draft)
  self.assertEqual(o['terms']['contact_snapshot']['phone'],'');self.assertEqual(o['terms']['missing_phone_reason'],args['missing_phone_reason'])
  self.assertEqual(o['state'],'reserved')
  with self.assertRaises(RuleError):self.make(delivery='pickup',address='',postcode='',codes=['P1'],missing_phone_reason=args['missing_phone_reason'])
 def test_email_change_verification_and_revocation(self):
  self.setup_details()
  with self.assertRaises(RuleError):d.email_request(self.shop,self.one,{'email':'nuevo@example.com','password':'wrong'})
  d.email_request(self.shop,self.one,{'email':'nuevo@example.com','password':'customer-password-123'})
  self.assertEqual(self.shop.snapshot(self.one)['user']['email'],'one@example.com')
  with self.shop.tx() as c:
   body=c.execute("SELECT body FROM mail_queue WHERE recipient='nuevo@example.com'").fetchone()[0];token=body.split('#confirmar-correo=')[1];stored=c.execute('SELECT token FROM email_changes').fetchone()[0]
  self.assertNotEqual(token,stored)
  with self.assertRaises(RuleError):d.email_confirm(self.shop,None,{'token':'wrong'})
  d.email_confirm(self.shop,None,{'token':token})
  with self.assertRaises(RuleError):self.shop.snapshot(self.one)
  with self.assertRaises(RuleError):d.email_confirm(self.shop,None,{'token':token})
  login,user=self.shop.login('nuevo@example.com','customer-password-123');self.assertEqual(user['id'],self.uid)
 def test_email_expiry_duplicate_and_admin_domain(self):
  self.setup_details()
  with self.assertRaises(RuleError):d.email_request(self.shop,self.one,{'email':'two@example.com','password':'customer-password-123'})
  with self.assertRaises(RuleError):d.email_request(self.shop,self.admin,{'email':'admin@outside.com'})
  d.email_request(self.shop,self.admin,{'owner':self.uid,'email':'new-contact@example.com'})
  with self.shop.tx() as c:token=c.execute("SELECT body FROM mail_queue WHERE recipient='new-contact@example.com'").fetchone()[0].split('#confirmar-correo=')[1]
  self.clock[0]+=1801
  with self.assertRaises(RuleError):d.email_confirm(self.shop,None,{'token':token})
if __name__=='__main__':unittest.main()
