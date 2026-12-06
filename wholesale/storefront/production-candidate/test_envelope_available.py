import unittest
from unittest.mock import patch, Mock
from test_billing import BillingTests
from commerce import RuleError
import envelopes
class AvailableTableTests(unittest.TestCase):
 setUp=BillingTests.setUp
 tearDown=BillingTests.tearDown
 login=BillingTests.login
 def rows(self):
  return [dict(code=f'P{i}',name='Sobres',status='Disponible',owner=None,show_pallet=1,finalized=0,units=300,precio_final=80,cost=25,pvp_total=1000,packets=100,source='Datos administración',source_hash='test',updated_at=None) for i in range(6)]
 def test_admin_only_and_no_mutation(self):
  self.shop.inventory=Mock(namespace="test-table")
  with patch.object(envelopes.packet_store,'snapshot',return_value=self.rows()) as source:
   with self.assertRaises(RuleError):envelopes.available_table(self.shop,self.one)
   source.assert_not_called()
   with self.shop.tx() as c:before=[tuple(r) for r in c.execute('SELECT * FROM stock')]
   data=envelopes.available_table(self.shop,self.admin)
   self.assertEqual(len(data['items']),6);self.assertEqual(data['items'][0]['cost'],2500)
   with self.shop.tx() as c:self.assertEqual(before,[tuple(r) for r in c.execute('SELECT * FROM stock')])
 def test_exclude_sold_reserved_claimed_hidden_and_local_block(self):
  self.shop.inventory=Mock(namespace="test-table");rows=self.rows()
  rows[0]['status']='Vendido';rows[1]['status']='Reservado';rows[2]['owner']='another';rows[3]['show_pallet']=0;rows[4]['finalized']=1
  with self.shop.tx() as c:c.execute("UPDATE stock SET order_id='OTHER' WHERE code='P5'")
  with patch.object(envelopes.packet_store,'snapshot',return_value=rows):self.assertEqual(envelopes.available_table(self.shop,self.admin)['items'],[])
 def test_missing_metrics_remain_visible_but_not_calculable(self):
  self.shop.inventory=Mock(namespace="test-table");rows=self.rows();rows[0]['packets']=None;rows[1]['cost']=None
  with patch.object(envelopes.packet_store,'snapshot',return_value=rows):
   data=envelopes.available_table(self.shop,self.admin)['items']
   self.assertEqual(len(data),6);self.assertFalse(data[0]['calculable']);self.assertFalse(data[1]['calculable'])
   self.assertIsNone(data[1]['cost']);self.assertTrue(data[2]['calculable'])
   with self.shop.tx() as c:valid,_=envelopes.stock(self.shop,c)
   self.assertEqual([r['code'] for r in valid],[r['code'] for r in data if r['calculable']])
if __name__=='__main__':unittest.main()
