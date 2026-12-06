import json,unittest
from test_commerce import CommerceTests
from billing import Billing
import customer_details
from shipping_notifications import sync
class ShippingNotificationsTests(unittest.TestCase):
 setUp=CommerceTests.setUp;tearDown=CommerceTests.tearDown;login=CommerceTests.login;make=CommerceTests.make;pay=CommerceTests.pay
 def order(self,complete=True):
  o=self.make(mode='purchase');self.pay(o)
  with self.shop.tx() as c:
   t=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0])
   if complete:t['delivery_snapshot']={'recipient':'Receptor','phone':'600000000','address':'Calle Prueba 123','postcode':'28001','city':'Madrid','province':'Madrid','notes':'Horario de mañana'}
   c.execute("UPDATE orders SET delivery='shipping',terms=? WHERE id=?",(json.dumps(t),o['id']))
  self.shop.live=True;return o
 def rows(self):
  with self.shop.tx() as c:return [dict(r) for r in c.execute("SELECT * FROM mail_queue WHERE id LIKE 'shipping-admin-%'")]
 def test_complete_once_and_body(self):
  o=self.order();sync(self.shop);sync(self.shop);rows=self.rows();self.assertEqual(len(rows),1);self.assertEqual(rows[0]['recipient'],'administracion@bestcash.es');self.assertIn('Calle Prueba 123',rows[0]['body']);self.assertIn(o['id'],rows[0]['subject']);self.assertIn('484,00',rows[0]['body'])
  with self.shop.tx() as c:c.execute("UPDATE mail_queue SET state='sent',body='' WHERE id=?",(rows[0]['id'],))
  sync(self.shop);self.assertEqual(len(self.rows()),1);self.assertEqual(self.rows()[0]['body'],'')
 def test_missing_then_ready_and_cancel_obsolete(self):
  o=self.order(False);sync(self.shop);row=self.rows()[0];self.assertIn('No tramitar',row['body'])
  with self.shop.tx() as c:
   t=json.loads(c.execute('SELECT terms FROM orders WHERE id=?',(o['id'],)).fetchone()[0]);t['delivery_snapshot']={'recipient':'Receptor','phone':'600000000','address':'Calle Prueba 123','postcode':'28001','city':'Madrid','province':'Madrid','notes':''};c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(t),o['id']))
  sync(self.shop);rows=self.rows();self.assertEqual(sum(r['state']=='pending' for r in rows),1);self.assertEqual(sum(r['state']=='cancelled' for r in rows),1)
 def test_pickup_partial_fulfilled_and_test_mode_excluded(self):
  o=self.order();self.shop.live=False;sync(self.shop);self.assertEqual(self.rows(),[]);self.shop.live=True
  for column,value in [('delivery','pickup'),('state','fulfilled'),('paid',1)]:
   with self.shop.tx() as c:
    c.execute("UPDATE orders SET delivery='shipping',state='paid',paid=total WHERE id=?",(o['id'],));c.execute('UPDATE orders SET '+column+'=? WHERE id=?',(value,o['id']))
   sync(self.shop);self.assertEqual(self.rows(),[])
 def test_fulfilled_before_send_cancels_pending(self):
  o=self.order();sync(self.shop)
  with self.shop.tx() as c:c.execute("UPDATE orders SET state='fulfilled' WHERE id=?",(o['id'],))
  sync(self.shop);self.assertEqual(self.rows()[0]['state'],'cancelled')
if __name__=='__main__':unittest.main()
