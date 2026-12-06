import unittest,sqlite3,json
from invoice_contact import enrich
class Tests(unittest.TestCase):
 def test_distributor_or_bestcash_and_escaping(self):
  c=sqlite3.connect(':memory:');c.row_factory=sqlite3.Row
  c.executescript('CREATE TABLE orders(id,user_id);CREATE TABLE client_distributors(user_id,distributor_id);CREATE TABLE distributors(id,name,profile);INSERT INTO orders VALUES ("O","U");')
  p={'order_id':'O'}
  self.assertEqual(enrich(c,p)['contact_header']['phone'],'606 378 826');self.assertNotIn('contact_header',p)
  c.execute('insert into distributors values (?,?,?)',('D','Distribuidor',json.dumps({'phone':'612 345 678'})));c.execute('insert into client_distributors values (?,?)',('U','D'))
  self.assertEqual(enrich(c,p)['contact_header'],dict(name='Distribuidor',phone='612 345 678',source='distributor'))
  c.execute('update distributors set profile=?',(json.dumps({'phone':' '}),));self.assertEqual(enrich(c,p)['contact_header']['source'],'bestcash')
if __name__=='__main__':unittest.main()
