import unittest,json
import customer_names as n
import customer_details as d
import manual_orders as m
from test_commerce import CommerceTests
from billing import Billing
from commerce import RuleError

class NamesTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login
 def test_registration_and_self_edit(self):
  uid=self.shop.create_user('names@example.com','customer-password-123','  PERSONA   COMPUESTA ',surname='APELLIDO PRUEBA')
  token,_=self.shop.login('names@example.com','customer-password-123')
  self.assertEqual(self.shop.snapshot(token)['user']['name'],'Persona Compuesta Apellido Prueba')
  self.assertEqual(d.read(self.shop,token,{})['identity'],{'first_name':'Persona Compuesta','surname':'Apellido Prueba'})
  d.save(self.shop,token,{'first_name':'persona compuesta','surname':'APELLIDO','contact':{'name':'PERSONA COMPUESTA APELLIDO','phone':'600123456'}})
  self.assertEqual(self.shop.snapshot(token)['user']['name'],'Persona Compuesta Apellido')
  with self.assertRaises(RuleError):d.save(self.shop,self.two,{'owner':uid,'first_name':'Otro','contact':{'name':'Otro','phone':'600123456'}})
 def test_admin_round_trip(self):
  uid=self.shop.snapshot(self.one)['user']['id'];r=d.admin_read(self.shop,self.admin,{'owner':uid})
  after=d.admin_save(self.shop,self.admin,dict(r,first_name='PERSONA SEGUNDA',surname='APELLIDO SINTÉTICO',contact=dict(r['contact'],name='PERSONA SEGUNDA'),fiscal={'name':'PERSONA SEGUNDA APELLIDO SINTÉTICO','address':'CALLE MAYOR 2B','city':'MADRID'},shipping={}))
  self.assertEqual(after['name'],'Persona Segunda Apellido Sintético');self.assertEqual(after['identity']['surname'],'Apellido Sintético');self.assertEqual(after['fiscal']['address'],'Calle Mayor 2B')
  again=d.admin_save(self.shop,self.admin,after);self.assertEqual(again['identity'],after['identity'])
 def test_manual_company_and_name(self):
  uid=m.client(self.shop,self.admin,{'name':'PERSONA','surname':'APELLIDO','profile':{'name':'PERSONA APELLIDO','tax_id':'TEST-NAMES','address':'CALLE EJEMPLO'}})['id']
  v=d.admin_read(self.shop,self.admin,{'owner':uid});self.assertEqual(v['identity'],{'first_name':'Persona','surname':'Apellido'})
 def test_inference_preserves_compounds_and_labels(self):
  approved={'persona compuesta apellido de prueba':('Persona Compuesta','Apellido De Prueba')}
  self.assertEqual(n.infer('PERSONA COMPUESTA APELLIDO DE PRUEBA',approved),dict(first_name='Persona Compuesta',surname='Apellido De Prueba'))
  for source,first,last in [('Empresa Ejemplo SL','Empresa Ejemplo Sl',''),('Cliente de Prueba','Cliente De Prueba',''),('Nombre','Nombre','')]:
   self.assertEqual(n.infer(source),dict(first_name=first,surname=last))
 def test_migration_rules_are_explicit_validated_and_not_global(self):
  import tempfile
  from pathlib import Path
  with tempfile.TemporaryDirectory() as folder:
   path=Path(folder)/'rules.json';path.write_text(json.dumps({'persona compuesta apellido de prueba':['Persona Compuesta','Apellido De Prueba']}))
   rules=n.load_overrides(path)
   self.assertEqual(n.infer('Persona Compuesta Apellido De Prueba',rules)['first_name'],'Persona Compuesta')
   self.assertEqual(n.infer('Persona Compuesta Apellido De Prueba')['first_name'],'Persona')
  with self.assertRaises(ValueError):n.normalize_overrides({'Persona':['Persona']})
  with self.assertRaises(ValueError):n.normalize_overrides({'PERSONA':['Persona',''], 'persona':['Persona','']})
 def test_migration_audited_idempotent_preserves_transactions(self):
  uid=self.shop.snapshot(self.one)['user']['id'];o=self.shop.create(self.one,{'codes':['P0'],'mode':'purchase','delivery':'pickup','request_key':'migration-test-order'})
  with self.shop.tx() as c:
   c.execute('DELETE FROM customer_names WHERE user_id=?',(uid,));c.execute('UPDATE users SET name=? WHERE id=?',('PERSONA COMPUESTA APELLIDO PRUEBA',uid))
   c.execute('INSERT INTO billing_profiles VALUES (?,?)',(uid,json.dumps({'name':'PERSONA APELLIDO','address':'CALLE MAYOR','tax_id':'X123','equivalence':'yes'})))
   before=[tuple(x) for x in c.execute('SELECT * FROM orders')]
   result=n.migrate(c,self.clock[0],{'persona compuesta apellido prueba':('Persona Compuesta','Apellido Prueba')});self.assertEqual(result['customers'],1);self.assertEqual(result['split'],1)
   self.assertEqual(before,[tuple(x) for x in c.execute('SELECT * FROM orders')]);self.assertEqual(n.migrate(c,self.clock[0])['customers'],0)
   self.assertEqual(c.execute("SELECT count(*) FROM audit WHERE action='customer_names_normalized'").fetchone()[0],1)
   p=json.loads(c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(uid,)).fetchone()[0]);self.assertEqual(p['tax_id'],'X123');self.assertEqual(p['equivalence'],'yes')
if __name__=='__main__':unittest.main()
