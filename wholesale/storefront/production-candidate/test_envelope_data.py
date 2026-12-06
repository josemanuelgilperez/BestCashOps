import unittest,sqlite3,copy
import envelope_data as e
class SourceTests(unittest.TestCase):
 def data(self):return {'pallet_number':'MP1007','items':[{'id':1,'BOL':'A','PkgID':'X','Units':2,'TotalRecovery':'0.12','TotalCost':'4.25'},{'id':2,'BOL':'A','PkgID':'X','Units':1,'TotalRecovery':'0.23','TotalCost':'2.15'},{'id':3,'BOL':'B','PkgID':'Y','Units':1,'TotalRecovery':'0.15','TotalCost':'3.60'}]}
 def test_packets_not_units_and_exact_money(self):
  m=e.normalize('MP1007',self.data());self.assertEqual((m['packets'],m['units'],m['recovery_cents'],m['source_value_cents']),(2,4,50,1000))
 def test_invalid_and_mismatched_data_block(self):
  for field,value in [('BOL',''),('id',2),('TotalRecovery',None),('Units','NaN'),('Units','1.2'),('PkgID','DIFFERENT')]:
   d=self.data();d['items'][0][field]=value
   with self.assertRaises(e.SourceError):e.normalize('MP1007',d)
  with self.assertRaises(e.SourceError):e.normalize('MP9999',self.data())
 def test_persistence_quality_and_failed_refresh(self):
  c=sqlite3.connect(':memory:');m=e.normalize('MP1007',self.data());self.assertEqual(e.save(c,m,4,100)['quality'],'ok');self.assertEqual(e.save(c,m,5,200)['quality'],'review');e.mark_error(c,'MP1007','No disponible',300)
  self.assertEqual(c.execute('SELECT packets,fetched_at,checked_at,quality FROM pallet_packet_metrics').fetchone(),(2,200,300,'error'))
if __name__=='__main__':unittest.main()
