import concurrent.futures,json,tempfile,unittest
from pathlib import Path
from commerce import Commerce,RuleError,DAY

class CommerceTests(unittest.TestCase):
 def setUp(self):
  self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name);self.clock=[1800000000];self.catalog=self.root/'catalog.json';self.rates=self.root/'rates.json'
  self.catalog.write_text(json.dumps([{'code':f'P{i}','name':f'Lote {i}','precio_final':400,'status':'Disponible'} for i in range(20)]+[{'code':'R','name':'Reservado','precio_final':100,'status':'Reservado'}]));self.rates.write_text(json.dumps({'enabled':False,'rates':[]}));self.shop=Commerce(self.root/'db',self.catalog,self.rates,clock=lambda:self.clock[0]);self.shop.require_customer_details=False;self.shop.create_user('admin@bestcash.es','admin-password-123','Admin','admin');self.shop.create_user('one@example.com','customer-password-123','Cliente');self.shop.create_user('two@example.com','customer-password-123','Otro');self.admin=self.login('admin');self.one=self.login('one');self.two=self.login('two')
 def test_admin_domain_and_explicit_role(self):
  for email in ['outsider@example.com','fake@bestcash.es.evil.com']:
   with self.assertRaises(RuleError):self.shop.create_user(email,'secure-password-123','Admin','admin')
  self.shop.create_user('staff@bestcash.es','secure-password-123','Staff')
  token,user=self.shop.login('staff@bestcash.es','secure-password-123')
  self.assertEqual(user['role'],'customer')
  with self.assertRaises(RuleError):self.shop.admin_snapshot(token)
  self.shop.create_user('second@bestcash.es','secure-password-123','Second','admin')
  second=self.shop.login('second@bestcash.es','secure-password-123')[0]
  self.shop.admin_snapshot(second)
  with self.shop.tx() as c:c.execute("UPDATE users SET email='outside@example.com' WHERE email='second@bestcash.es'")
  with self.assertRaises(RuleError):self.shop.admin_snapshot(second)
  with self.assertRaises(RuleError):self.shop.login('outside@example.com','secure-password-123')
 def tearDown(self):self.temp.cleanup()
 def login(self,name):return self.shop.login(name+('@bestcash.es' if name=='admin' else '@example.com'),'admin-password-123' if name=='admin' else 'customer-password-123')[0]
 def make(self,codes=['P0'],mode='deposit',token=None,**kwargs):
  return self.shop.create(token or self.one,{'codes':codes,'mode':mode,'delivery':'pickup','request_key':__import__('secrets').token_urlsafe(18),**kwargs})
 def pay(self,o,token=None,event='ev'):
  p=self.shop.prepare_payment(token or self.one,o['id']);s={'id':'cs_test_'+p['id'],'livemode':False,'amount_total':p['amount'],'currency':'eur','client_reference_id':p['id'],'payment_status':'paid'};self.shop.settle(event+p['id'],s);return p,s
 def get(self,oid,token=None):return next(o for o in self.shop.snapshot(token or self.one)['orders'] if o['id']==oid)
 def test_vat_deposit_balance_full_payment_and_dedupe(self):
  o=self.make();self.assertEqual((o['net'],o['vat'],o['goods'],o['deposit']),(40000,8400,48400,9680));self.assertEqual(self.shop.availability()['P0'],'checkout');self.clock[0]+=120;p,s=self.pay(o);o=self.get(o['id']);self.assertEqual(o['deadline'],self.clock[0]+14*DAY);self.assertEqual(o['paid'],9680);self.assertEqual(o['balance'],38720);self.shop.settle('other-event-same-payment',s);self.assertEqual(self.get(o['id'])['paid'],9680);self.pay(o,event='balance');o=self.get(o['id']);self.assertEqual(o['state'],'paid');self.assertEqual(o['paid'],48400);self.assertEqual(o['pickup_deadline'],self.clock[0]+14*DAY);self.assertEqual(self.shop.availability()['P0'],'sold')
 def test_quote_no_lock_convert_and_expiry(self):
  o=self.make(mode='quote');self.assertEqual(self.shop.availability()['P0'],'available');self.assertEqual(o['deadline'],self.clock[0]+14*DAY)
  self.shop.set_settings(self.admin,{'vat_percent':10})
  x=self.make(mode='purchase',quote_id=o['id']);self.assertEqual(x['vat'],8400);self.assertEqual(self.get(o['id'])['state'],'converted')
  q=self.make(['P1'],mode='quote');self.clock[0]+=14*DAY+1;self.one=self.login('one');self.assertEqual(self.get(q['id'])['state'],'expired')
  with self.assertRaises(RuleError):self.make(['P1'],mode='deposit',quote_id=q['id'])
 def test_limits_and_vip_no_limit_no_expiry(self):
  self.make(['P0','P1','P2','P3','P4'])
  with self.assertRaises(RuleError):self.make(['P5'])
  with self.assertRaises(RuleError):self.make(['P5'],mode='vip')
  uid=self.shop.snapshot(self.one)['user']['id'];self.shop.admin_action(self.admin,{'action':'vip','user_id':uid,'vip':True,'reason':'Cliente autorizado'})
  o=self.make(['P5','P6','P7','P8','P9','P10'],mode='vip');self.assertIsNone(o['deadline']);self.assertEqual(o['state'],'reserved')
 def test_expiry_forfeit_reminder_extension(self):
  o=self.make(buyer_type='business');self.pay(o);self.clock[0]+=13*DAY;self.one=self.login('one');self.admin=self.login('admin');s=self.shop.snapshot(self.one);self.assertTrue(any('reminder' in x['kind'] for x in s['messages']));self.shop.admin_action(self.admin,{'action':'extend','order_id':o['id'],'deadline':self.clock[0]+3*DAY,'reason':'Ampliación autorizada'});self.clock[0]+=4*DAY;self.one=self.login('one');o=self.get(o['id']);self.assertEqual(o['state'],'expired');self.assertEqual(o['forfeited'],9680);self.assertEqual(self.shop.availability()['P0'],'available')
 def test_concurrent_orders_and_access(self):
  def attempt(token):
   try:return self.make(token=token)['id']
   except RuleError:return None
  with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:r=list(pool.map(attempt,[self.one,self.two]))
  self.assertEqual(sum(x is not None for x in r),1)
  winner=r[0] or r[1];loser=self.two if r[0] else self.one
  with self.assertRaises(RuleError):self.shop.prepare_payment(loser,winner)
  with self.assertRaises(RuleError):self.shop.admin_snapshot(self.one)
  with self.assertRaises(RuleError):self.shop.set_settings(self.one,{'deposit_percent':1})
 def test_cash_external_sale_and_idempotent_order(self):
  data={'codes':['P0'],'mode':'deposit','delivery':'pickup','request_key':'request-key-0001'};o=self.shop.create(self.one,data);self.assertEqual(o['id'],self.shop.create(self.one,data)['id']);self.pay(o);self.shop.admin_action(self.admin,{'action':'cash','order_id':o['id'],'reason':'Saldo recibido al recoger'});self.assertEqual(self.get(o['id'])['paid'],48400);self.shop.admin_action(self.admin,{'action':'fulfill','order_id':o['id'],'reason':'Retirado por cliente'});self.assertEqual(self.get(o['id'])['state'],'fulfilled')
  self.shop.admin_action(self.admin,{'action':'external_sale','code':'P1','reason':'Venta por teléfono'})
  with self.assertRaises(RuleError):self.make(['P1'])
 def test_transport_freeze_and_delivery(self):
  with self.assertRaises(RuleError):self.make(delivery='shipping',postcode='28001',address='Dirección de pruebas 123')
  self.shop.save_rates(self.admin,{'enabled':True,'rates':[{'prefix':'','zone':'General','amount_cents':10000,'tax_included':False},{'prefix':'28','zone':'Madrid','amount_cents':8000,'tax_included':True}]})
  o=self.make(delivery='shipping',postcode='28001',address='Dirección de pruebas 123');self.assertEqual(o['shipping'],8000);self.assertEqual(o['deposit'],9680);self.shop.save_rates(self.admin,{'enabled':False,'rates':[]});self.assertEqual(self.get(o['id'])['shipping'],8000);self.pay(o);self.pay(self.get(o['id']),event='balance');self.assertIsNone(self.get(o['id'])['pickup_deadline'])
 def test_payment_validation_and_safely_reconcile_expiration(self):
  o=self.make();p=self.shop.prepare_payment(self.one,o['id']);s={'id':'cs_test_'+p['id'],'livemode':False,'amount_total':p['amount'],'currency':'eur','client_reference_id':p['id'],'payment_status':'paid'}
  for changes in [{'livemode':True},{'amount_total':1},{'currency':'usd'}]:
   with self.assertRaises(RuleError):self.shop.settle('bad',dict(s,**changes))
  self.shop.attach_session(p['id'],s);self.clock[0]+=DAY*15;self.one=self.login('one');self.assertEqual(self.shop.availability()['P0'],'checkout')
  self.shop.expire_session(p['id'],dict(s,status='expired',payment_status='unpaid'));self.assertEqual(self.shop.availability()['P0'],'available');self.assertEqual(self.get(o['id'])['state'],'payment_expired')
 def test_balance_session_holds_stock_until_reconciled(self):
  o=self.make();self.pay(o);p=self.shop.prepare_payment(self.one,o['id']);s={'id':'cs_test_'+p['id'],'client_reference_id':p['id'],'livemode':False,'status':'expired','payment_status':'unpaid'}
  self.clock[0]+=15*DAY;self.assertEqual(self.shop.availability()['P0'],'reserved');self.shop.expire_session(p['id'],s);self.assertEqual(self.shop.availability()['P0'],'available')
 def test_settings_do_not_rewrite_reservations(self):
  o=self.make();self.shop.set_settings(self.admin,{'reservation_days':30,'deposit_percent':50});self.pay(o);o=self.get(o['id']);self.assertEqual(o['paid'],9680);self.assertEqual(o['deadline'],self.clock[0]+14*DAY)
 def test_checkout_without_payment_expires(self):
  o=self.make(mode='purchase');self.clock[0]+=3601;self.assertEqual(self.shop.availability()['P0'],'available')

 def test_quote_keeps_shipping_even_if_tariff_changes(self):
  self.shop.save_rates(self.admin,{'enabled':True,'rates':[{'prefix':'28','zone':'Madrid','amount_cents':8000,'tax_included':True}]})
  q=self.make(mode='quote',delivery='shipping',postcode='28001',address='Dirección de prueba 123')
  self.shop.save_rates(self.admin,{'enabled':False,'rates':[]})
  o=self.make(mode='purchase',delivery='shipping',postcode='28001',address='Dirección de prueba 123',quote_id=q['id']);self.assertEqual(o['shipping'],8000)
 def test_delayed_webhook_uses_confirmation_time(self):
  o=self.make();p=self.shop.prepare_payment(self.one,o['id']);confirmed=self.clock[0]+10;self.clock[0]+=120
  s={'id':'cs_test_'+p['id'],'livemode':False,'amount_total':p['amount'],'currency':'eur','client_reference_id':p['id'],'payment_status':'paid'}
  self.shop.settle('delayed',s,confirmed_at=confirmed);self.assertEqual(self.get(o['id'])['deadline'],confirmed+14*DAY)


 def test_recovery_missing_session_releases_only_after_search_and_grace(self):
  from commerce_server import resolve_payment
  from unittest.mock import Mock
  o=self.make();p=self.shop.prepare_payment(self.one,o['id']);gateway=Mock();gateway.recover_session.return_value=None
  self.clock[0]=p['expires']+30
  with self.assertRaises(RuleError):resolve_payment(self.shop,gateway,p)
  self.assertEqual(self.shop.availability()['P0'],'checkout')
  self.clock[0]+=31;resolve_payment(self.shop,gateway,p)
  self.assertEqual(self.shop.availability()['P0'],'available');gateway.checkout.assert_not_called()
 def test_recovery_outage_never_releases_stock(self):
  from commerce_server import resolve_payment
  from unittest.mock import Mock
  o=self.make();p=self.shop.prepare_payment(self.one,o['id']);self.clock[0]=p['expires']+61
  gateway=Mock();gateway.recover_session.side_effect=RuleError('network unavailable')
  with self.assertRaises(RuleError):resolve_payment(self.shop,gateway,p)
  self.assertEqual(self.shop.availability()['P0'],'checkout')
 def test_recovered_paid_session_preserves_stripe_date(self):
  from commerce_server import resolve_payment
  from unittest.mock import Mock
  for i,mode in enumerate(['deposit','purchase']):
   o=self.make(['P'+str(i)],mode=mode);p=self.shop.prepare_payment(self.one,o['id']);confirmed=p['created']+10
   session={'id':'cs_test_recovered'+str(i),'livemode':False,'client_reference_id':p['id'],'amount_total':p['amount'],'currency':'eur','payment_status':'paid','status':'complete'}
   gateway=Mock();gateway.recover_session.return_value=session;gateway.confirmation.return_value={'id':'evt_recovered'+str(i),'created':confirmed,'data':{'object':session}}
   self.clock[0]=p['expires']+61;resolve_payment(self.shop,gateway,p)
   result=self.get(o['id']);self.assertEqual(result['deadline' if mode=='deposit' else 'pickup_deadline'],confirmed+14*DAY)
   self.shop.settle('evt_later'+str(i),session,confirmed);self.assertEqual(self.get(o['id'])['paid'],p['amount']);gateway.checkout.assert_not_called()
 def test_balance_failed_creation_keeps_valid_reservation(self):
  from commerce_server import resolve_payment
  from unittest.mock import Mock
  o=self.make();self.pay(o);p=self.shop.prepare_payment(self.one,o['id']);self.clock[0]=p['expires']+61
  gateway=Mock();gateway.recover_session.return_value=None;resolve_payment(self.shop,gateway,p)
  self.assertEqual(self.shop.availability()['P0'],'reserved');self.assertNotEqual(self.shop.prepare_payment(self.one,o['id'])['id'],p['id'])
 def test_near_deadline_has_network_margin(self):
  o=self.make();self.pay(o);deadline=self.get(o['id'])['deadline'];self.clock[0]=deadline-1830;self.one=self.login('one')
  with self.assertRaises(RuleError):self.shop.prepare_payment(self.one,o['id'])

 def test_resale_boundary_and_order_evidence(self):
  from commerce import require_resale,RESALE_DECLARATION
  for value in (None,False,'true',1):
   with self.assertRaises(RuleError):require_resale({'buyer_type':'business','resale_confirmed':value})
  with self.assertRaises(RuleError):require_resale({'buyer_type':'consumer','resale_confirmed':True})
  for i,mode in enumerate(('purchase','deposit','quote')):
   data=require_resale({'buyer_type':'business','resale_confirmed':True})
   order=self.make([f'P{i}'],mode=mode,**data)
   self.assertEqual(order['terms']['resale_declaration'],RESALE_DECLARATION)
   self.assertEqual(order['terms']['resale_confirmed_at'],self.clock[0])
  legacy=self.make(['P5'],mode='quote')
  self.assertEqual(legacy['terms']['buyer_type'],'consumer')
  with self.assertRaises(RuleError):self.make(['P5'],mode='purchase',quote_id=legacy['id'],**data)
  self.assertEqual(self.get(legacy['id'])['state'],'quoted')

 def test_guest_preview_does_not_reserve_or_create_order(self):
  data={'codes':['P0'],'mode':'deposit','delivery':'pickup'}
  result=self.shop.preview_guest(data)
  self.assertEqual(result['deposit'],9680)
  self.assertEqual(self.shop.availability()['P0'],'available')
  with self.shop.tx() as c:self.assertEqual(c.execute('SELECT COUNT(*) FROM orders').fetchone()[0],0)
  with self.assertRaises(RuleError):self.shop.preview_guest(dict(data,mode='vip'))
  self.make(['P0'])
  with self.assertRaises(RuleError):self.shop.preview_guest(data)

if __name__=='__main__':unittest.main()
