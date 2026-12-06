import unittest,json
from unittest.mock import patch
from test_envelopes import WorkflowTests
import envelopes as e
class CleanupTests(unittest.TestCase):
 setUp=WorkflowTests.setUp;tearDown=WorkflowTests.tearDown;login=WorkflowTests.login;rows=WorkflowTests.rows;calculate=WorkflowTests.calculate
 def archive(self):
  with self.shop.tx() as c:e.cleanup(self.shop,c,'test')
 def test_seven_days_original_date_after_recalculation(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   old=self.calculate();self.clock[0]+=6*86400;self.admin=self.login('admin')
   new=e.recalculate(self.shop,self.admin,{'id':old['id']})
   self.archive();self.assertFalse(e.read(self.shop,self.admin,{'id':new['id']})['archived'])
   self.clock[0]+=86400;self.admin=self.login('admin');self.archive()
   self.assertTrue(e.read(self.shop,self.admin,{'id':new['id']})['archived'])
 def test_order_never_archived(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   r=self.calculate()
   with self.shop.tx() as c:c.execute("UPDATE envelope_proposals SET order_id='KEEP' WHERE id=?",(r['id'],))
   self.clock[0]+=8*86400;self.admin=self.login('admin');self.archive()
   self.assertFalse(e.read(self.shop,self.admin,{'id':r['id']})['archived'])
 def test_partial_sold_keeps_valid_indices_and_all_sold_archives(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   r=self.calculate();p=r['payload']['proposals']
   with self.shop.tx() as c:
    c.execute("UPDATE stock SET state='external_sold' WHERE code=?",(p[0]['items'][0]['code'],))
   r=e.read(self.shop,self.admin,{'id':r['id']})
   expected=[a['index'] for a in p if any(i['code']==p[0]['items'][0]['code'] for i in a['items'])]
   self.assertEqual(r['invalid_alternatives'],expected);self.assertEqual(r['payload']['proposals'],p)
   with self.shop.tx() as c:c.execute("UPDATE stock SET state='external_sold'")
   self.archive();self.assertTrue(e.read(self.shop,self.admin,{'id':r['id']})['archived'])
 def test_expired_draft_removed_and_cleanup_idempotent(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   r=self.calculate();r=e.select(self.shop,self.admin,{'id':r['id'],'index':0})
   with self.shop.tx() as c:c.execute('INSERT INTO manual_drafts VALUES (?,?,?,?,?,NULL)',(r['draft_id'],1,'{}','test',self.clock[0]))
   self.clock[0]+=7*86400;self.archive();self.archive()
   with self.shop.tx() as c:
    self.assertIsNone(c.execute('SELECT * FROM manual_drafts WHERE id=?',(r['draft_id'],)).fetchone())
    self.assertEqual(c.execute('SELECT COUNT(*) FROM envelope_archives WHERE id=?',(r['id'],)).fetchone()[0],1)
if __name__=='__main__':unittest.main()
