import json,unittest
from test_manual_orders import ManualTests
from commerce import RuleError
import distributors as d
import manual_orders as m

class DistributorTests(unittest.TestCase):
 setUp=ManualTests.setUp;tearDown=ManualTests.tearDown;login=ManualTests.login
 profile=ManualTests.profile;client=ManualTests.client;draft=ManualTests.draft;confirm=ManualTests.confirm
 def create_dist(self,**extra):return d.save(self.shop,self.admin,dict(name='Distribuidor prueba',tax_id='DIST-TEST',active=True,notes='Acuerdo interno',**extra))
 def test_permissions_and_private_attribution(self):
  with self.assertRaises(RuleError):d.save(self.shop,self.one,{'name':'No autorizado'})
  with self.assertRaises(RuleError):d.snapshot(self.shop,self.one)
  identity=self.create_dist()['id'];draft=self.draft(origin='Distribuidor',distributor_id=identity)
  self.assertEqual(d.snapshot(self.shop,self.admin)['orders'],[])
  order=self.confirm(draft);self.assertNotIn('distributor',order);self.assertNotIn('Acuerdo interno',json.dumps(order))
  snapshot=self.shop.admin_snapshot(self.admin);self.assertEqual(snapshot['orders'][0]['distributor']['id'],identity)
  self.assertEqual(len(d.snapshot(self.shop,self.admin)['orders']),1)
  self.confirm(draft);self.assertEqual(len(d.snapshot(self.shop,self.admin)['orders']),1)
 def test_invalid_or_inactive_and_stale_draft(self):
  with self.assertRaises(RuleError):self.draft(origin='Distribuidor',distributor_id='missing')
  dist=self.create_dist()
  # Reuse the client created by the rejected draft to avoid duplicate fiscal data.
  with self.shop.tx() as c:uid=c.execute('SELECT user_id FROM manual_clients').fetchone()[0]
  draft=m.save(self.shop,self.admin,{'client_id':uid,'origin':'Distribuidor','distributor_id':dist['id'],'mode':'purchase','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':'P0','price':30000}], 'deadline':None})
  d.save(self.shop,self.admin,dict(dist,name='Distribuidor editado',active=False))
  with self.assertRaises(RuleError):self.confirm(draft)
  self.assertEqual(self.shop.availability()['P0'],'available')
 def test_snapshots_versions_and_reassignment(self):
  dist=self.create_dist();order=self.confirm(self.draft())
  args={'order_id':order['id'],'distributor_id':dist['id'],'previous_id':None,'reason':'Pedido captado por distribuidor'}
  with self.assertRaises(RuleError):d.assign(self.shop,self.one,args)
  d.assign(self.shop,self.admin,args)
  d.save(self.shop,self.admin,dict(dist,name='Nombre cambiado',active=True))
  self.assertEqual(self.shop.admin_snapshot(self.admin)['orders'][0]['distributor']['name'],'Distribuidor prueba')
  with self.assertRaises(RuleError):d.assign(self.shop,self.admin,args)
  with self.assertRaises(RuleError):d.save(self.shop,self.admin,dict(dist,name='Edición antigua'))
 def test_commission_excludes_shipping_tax_discount_and_requires_full_payment(self):
  self.setup_billing=ManualTests.setup_billing.__get__(self);self.setup_billing()
  dist=self.create_dist(commission_percent='7.50')
  draft=self.draft(origin='Distribuidor',distributor_id=dist['id'],delivery='shipping',address='Calle de pruebas 123 Madrid',postcode='28001',shipping_net=8000)
  order=self.confirm(draft)
  def report():return d.snapshot(self.shop,self.admin)['orders'][0]['commission']
  self.assertEqual(report()['base_cents'],27500);self.assertEqual(report()['estimated_cents'],2063);self.assertEqual(report()['earned_cents'],0)
  for idx,amount in enumerate([10000,order['total']-10000]):
   self.billing.offline(self.admin,{'order_id':order['id'],'method':'transfer','reference':'commission-'+str(idx),'amount':amount,'paid_at':self.clock[0],'reason':'Cobro comprobado','request_key':'commission-'+str(idx)})
   self.assertEqual(report()['earned_cents'],0 if idx==0 else 2063)
  d.save(self.shop,self.admin,dict(dist,name='Distribuidor prueba',active=True,commission_percent='20'))
  self.assertEqual(report()['percent'],7.5);self.assertEqual(report()['earned_cents'],2063)
  with self.assertRaises(RuleError):d.assign(self.shop,self.admin,{'order_id':order['id'],'distributor_id':dist['id'],'previous_id':dist['id'],'reason':'Cambiar porcentaje después del cobro'})
 def test_percent_validation_and_missing_percentage(self):
  for value in [True,-1,101,'NaN','Infinity','1.234','abc']:
   with self.assertRaises(RuleError):d.percentage(value)
  self.assertEqual(d.percentage('3,25'),325);self.assertEqual(d.percentage('0'),0);self.assertIsNone(d.percentage(''))
  order={'net':10000,'total':12100,'paid':12100,'state':'paid'}
  self.assertEqual(d.commission(order,{'profile':{}})['status'],'rate_pending')
  for state in ['cancelled','expired','quoted','converted']:
   order['state']=state;self.assertEqual(d.commission(order,{'profile':{'commission_bps':1000}})['earned_cents'],0)
class PortalTests(DistributorTests):
 def bind(self,dist,token):
  u=self.shop.snapshot(token)['user'];d.access(self.shop,self.admin,{'distributor_id':dist['id'],'email':u['email'],'previous_user_id':None});return u['id']
 def assign_customer(self,uid,dist):return d.assign_client(self.shop,self.admin,{'client_id':uid,'distributor_id':dist['id'],'reason':'Acuerdo de exclusividad'})
 def test_history_future_and_privacy(self):
  uid=self.shop.snapshot(self.one)['user']['id'];dist=self.create_dist(commission_percent=10)
  old=self.shop.create(self.one,{'codes':['P0'],'mode':'quote','delivery':'pickup','request_key':'historical-portal'})
  self.assign_customer(uid,dist);self.bind(dist,self.two)
  new=self.shop.create(self.one,{'codes':['P1'],'mode':'purchase','delivery':'pickup','request_key':'future-web-portal'})
  portal=d.portal(self.shop,self.two);self.assertEqual({o['id'] for o in portal['orders']},{old['id'],new['id']})
  self.assertTrue(all(o['commission']['percent']==10 for o in portal['orders']))
  for o in portal['orders']:
   self.assertFalse(set(o)&{'terms','address','postcode','payments','request_key','snapshot'})
   self.assertEqual(set(o['items'][0]),{'code','name','price'})
  with self.assertRaises(RuleError):d.portal(self.shop,self.one)
  with self.shop.tx() as c:
   with self.assertRaises(RuleError):self.shop.order(c,new['id'],self.shop.user(c,self.two))
  self.assertNotIn('Acuerdo interno',json.dumps(portal))
  d.access(self.shop,self.admin,{'distributor_id':dist['id'],'email':'','previous_user_id':self.shop.snapshot(self.two)['user']['id']})
  self.assertIsNone(self.shop.snapshot(self.two)['distributor_portal'])
  with self.assertRaises(RuleError):d.portal(self.shop,self.two)
 def test_exclusivity_manual_web_and_merge(self):
  dist=self.create_dist(commission_percent=5);other=d.save(self.shop,self.admin,{'name':'Otro distribuidor','commission_percent':8})
  uid=self.client();self.assign_customer(uid,dist)
  with self.assertRaises(RuleError):self.assign_customer(uid,other)
  draft=m.save(self.shop,self.admin,{'client_id':uid,'origin':'WhatsApp','mode':'purchase','delivery':'pickup','operation_at':self.clock[0],'items':[{'code':'P0','price':30000}]})
  self.assertEqual(draft['payload']['distributor']['id'],dist['id']);self.assertEqual(draft['payload']['origin'],'Distribuidor')
  self.confirm(draft)
  target=self.shop.snapshot(self.one)['user']['id'];self.assign_customer(target,other)
  with self.assertRaises(RuleError):m.link(self.shop,self.admin,{'source':uid,'target':target,'reason':'Verificación de identidad','identity_verified':True})
  d.save(self.shop,self.admin,dict(dist,name='Distribuidor prueba',active=False))
  target2=self.shop.snapshot(self.two)['user']['id']
  m.link(self.shop,self.admin,{'source':uid,'target':target2,'reason':'Verificación de identidad','identity_verified':True})
  with self.assertRaises(RuleError):self.shop.create(self.two,{'codes':['P1'],'mode':'purchase','delivery':'pickup','request_key':'inactive-dist-web'})
 def test_access_permissions_and_isolation(self):
  a=self.create_dist();b=d.save(self.shop,self.admin,{'name':'Otro distribuidor'})
  with self.assertRaises(RuleError):d.access(self.shop,self.one,{'distributor_id':a['id'],'email':'anyone@example.com'})
  self.bind(a,self.one);self.bind(b,self.two)
  uid=self.client();self.assign_customer(uid,a)
  self.assertEqual(len(d.portal(self.shop,self.one)['clients']),1);self.assertEqual(d.portal(self.shop,self.two)['clients'],[])
  with self.assertRaises(RuleError):self.bind(b,self.one)
 def test_concurrent_client_assignment_has_one_winner(self):
  import concurrent.futures
  uid=self.client();a=self.create_dist();b=d.save(self.shop,self.admin,{'name':'Otro distribuidor'})
  def run(dist):
   try:self.assign_customer(uid,dist);return True
   except RuleError:return False
  with concurrent.futures.ThreadPoolExecutor(2) as pool:results=list(pool.map(run,[a,b]))
  self.assertEqual(sum(results),1)

if __name__=='__main__':unittest.main()
