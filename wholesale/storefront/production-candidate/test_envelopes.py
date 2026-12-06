import unittest,itertools,random,json
from unittest.mock import patch
from decimal import Decimal
import envelope_optimizer as opt,envelopes as e,manual_orders as m
from commerce import RuleError
from test_billing import BillingTests
class OptimizerTests(unittest.TestCase):
 def test_unique_and_exact_against_bruteforce(self):
  rng=random.Random(4)
  for _ in range(20):
   items=[{'code':str(i),'packets':rng.randint(1,8),'cost':rng.randint(1,700)} for i in range(7)]
   target=15;price=Decimal('1');out=opt.optimize(items,target,str(price));brute=[]
   for mask in range(1,1<<len(items)):
    chosen=[i for ix,i in enumerate(items) if mask&(1<<ix)];qty=sum(i['packets'] for i in chosen);cost=sum(i['cost'] for i in chosen);net=qty*100
    if net>cost and (target*90+99)//100<=qty<=target*110//100:brute.append((-(net-cost),abs(qty-target),cost,mask))
   expected=[tuple(items[ix]['code'] for ix in range(len(items)) if mask&(1<<ix)) for *_,mask in sorted(brute)[:4]]
   actual=[tuple(i['code'] for i in p['items']) for p in out if p['group']=='profit'];self.assertEqual(actual,expected)
   self.assertLessEqual(len(out),4)
   seen=set()
   for p in out:
    codes=tuple(i['code'] for i in p['items']);self.assertEqual(len(codes),len(set(codes)));self.assertNotIn(codes,seen);seen.add(codes)
    self.assertEqual(p['net'],sum(i['price'] for i in p['items']));self.assertGreater(p['profit'],0)
    self.assertTrue((target*90+99)//100<=p['packets']<=target*110//100)
    self.assertEqual(Decimal(p['unit_price']),price)
 def test_profit_before_exact_quantity_and_inclusive_bounds(self):
  items=[{'code':str(n),'packets':n,'cost':cost} for n,cost in [(449,0),(450,10000),(500,20000),(550,10000),(551,0)]]
  out=opt.optimize(items,500,'0.8')
  self.assertEqual([p['packets'] for p in out],[550,450,500])
  self.assertEqual([p['profit'] for p in out],[34000,26000,20000])
 def test_small_target_and_no_combination_in_range(self):
  self.assertEqual(opt.optimize([{'code':'A','packets':449,'cost':0}],500,'1'),[])
  out=opt.optimize([{'code':'A','packets':1,'cost':0},{'code':'B','packets':2,'cost':0}],1,'1')
  self.assertEqual([p['packets'] for p in out],[1])
 def test_original_predecessor_bug(self):
  items=[{'code':'A','packets':1,'cost':1000},{'code':'B','packets':1,'cost':100}]
  out=opt.optimize(items,2,'20');self.assertEqual([i['code'] for i in out[0]['items']],['A','B']);self.assertEqual(out[0]['cost'],1100)
 def test_no_loss_invalid_empty(self):
  self.assertEqual(opt.optimize([{'code':'A','packets':10,'cost':10000}],10,'1'),[])
  self.assertEqual(opt.optimize([],10,'1'),[])
  for v in ['NaN','Infinity','0','-1','0.00001']:
   with self.assertRaises(ValueError):opt.optimize([],10,v)
class WorkflowTests(unittest.TestCase):
 setUp=BillingTests.setUp;tearDown=BillingTests.tearDown;login=BillingTests.login
 def rows(self):return [{'code':f'P{i}','name':'SOBRES TIPO A','packets':100+i,'cost':100,'pvp':1000,'catalog_price':40000,'fingerprint':str(i)} for i in range(6)]
 def calculate(self):return e.calculate(self.shop,self.admin,{'envelope_type':'A','quantity':202,'unit_price':'1'})
 def test_type_filter_excludes_cheaper_other_type_and_unknown(self):
  rows=self.rows()+[dict(self.rows()[0],code='CHEAP',name='SOBRES TIPO B',packets=202,cost=1),dict(self.rows()[0],code='UNKNOWN',name='Sobres',packets=202,cost=1)]
  with patch.object(e,'stock',return_value=(rows,[])):
   a=self.calculate();self.assertEqual(a['payload']['envelope_type'],'A')
   self.assertTrue(all(e.envelope_type(i)=='A' for p in a['payload']['proposals'] for i in p['items']))
   b=e.calculate(self.shop,self.admin,{'envelope_type':'B','quantity':202,'unit_price':'1'})
   self.assertEqual([i['code'] for i in b['payload']['proposals'][0]['items']],['CHEAP'])
   with self.assertRaises(RuleError):e.calculate(self.shop,self.admin,{'quantity':202,'unit_price':'1'})
   with self.assertRaises(RuleError):e.calculate(self.shop,self.admin,{'envelope_type':'C','quantity':202,'unit_price':'1'})
   again=e.recalculate(self.shop,self.admin,{'id':b['id']});self.assertEqual(again['payload']['envelope_type'],'B')
   self.assertTrue(all(e.envelope_type(i)=='B' for p in again['payload']['proposals'] for i in p['items']))
 def test_permissions_save_no_hold_and_confirm_idempotent(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   with self.assertRaises(RuleError):e.calculate(self.shop,self.one,{'envelope_type':'A','quantity':202,'unit_price':'1'})
   r=self.calculate();p=r['payload']['proposals'][0]
   self.assertTrue(all(self.shop.availability()[i['code']]=='available' for i in p['items']))
   r=e.select(self.shop,self.admin,{'id':r['id'],'index':0})
   with self.assertRaises(RuleError):e.select(self.shop,self.admin,{'id':r['id'],'index':1})
   uid=self.shop.snapshot(self.one)['user']['id']
   d={'id':r['draft_id'],'client_id':uid,'profile':{'name':'Cliente','tax_id':'TEST','address':'Calle de prueba 123','postcode':'28001'},'origin':'WhatsApp','mode':'deposit','delivery':'pickup','operation_at':self.clock[0],'deadline':None,'items':[{'code':i['code'],'price':i['price']} for i in p['items']]}
   bad=dict(d,items=[dict(i,price=1) for i in d['items']])
   with self.assertRaises(RuleError):m.save(self.shop,self.admin,bad)
   saved=m.save(self.shop,self.admin,d)
   order=m.confirm(self.shop,self.admin,saved);self.assertEqual(order['net'],p['net']);self.assertEqual(order['paid'],0)
   self.assertEqual(m.confirm(self.shop,self.admin,saved)['id'],order['id'])
   self.assertEqual(e.read(self.shop,self.admin,{'id':r['id']})['order_id'],order['id'])
   self.assertNotIn('cost',order['terms']);self.assertNotIn('profit',json.dumps(order))
 def test_delete_blocks_stale_selection_and_removes_draft(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   r=self.calculate();e.select(self.shop,self.admin,{'id':r['id'],'index':0});r=e.read(self.shop,self.admin,{'id':r['id']})
   with self.shop.tx() as c:c.execute('INSERT INTO manual_drafts VALUES (?,?,?,?,?,NULL)',(r['draft_id'],1,'{}','test',self.clock[0]))
   with self.assertRaises(RuleError):e.delete(self.shop,self.one,{'id':r['id']})
   e.delete(self.shop,self.admin,{'id':r['id']});e.delete(self.shop,self.admin,{'id':r['id']})
   self.assertFalse(e.snapshot(self.shop,self.admin)['saved'])
   with self.assertRaises(RuleError):e.select(self.shop,self.admin,{'id':r['id'],'index':0})
   with self.shop.tx() as c:self.assertIsNone(c.execute('SELECT * FROM manual_drafts WHERE id=?',(r['draft_id'],)).fetchone())
 def test_recalculate_preserves_linked_original_and_is_idempotent(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   r=self.calculate()
   with self.shop.tx() as c:c.execute("UPDATE envelope_proposals SET order_id='TEST-ORDER',chosen=0 WHERE id=?",(r['id'],))
   with self.assertRaises(RuleError):e.delete(self.shop,self.admin,{'id':r['id']})
   new=e.recalculate(self.shop,self.admin,{'id':r['id']});again=e.recalculate(self.shop,self.admin,{'id':r['id']})
   self.assertEqual(new['id'],again['id']);self.assertIsNone(new['order_id']);self.assertIsNone(new['chosen']);self.assertLessEqual(len(new['payload']['proposals']),4)
   old=e.read(self.shop,self.admin,{'id':r['id']});self.assertEqual(old['order_id'],'TEST-ORDER');self.assertTrue(old['archived']);self.assertEqual(old['payload'],r['payload'])
   self.assertEqual([x['id'] for x in e.snapshot(self.shop,self.admin)['saved']],[new['id']])
 def test_original_author_survives_multiple_recalculations(self):
  self.shop.create_user('second@bestcash.es','test-password-123','Otro Administrador','admin');second=self.shop.login('second@bestcash.es','test-password-123')[0]
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   first=self.calculate();self.clock[0]+=60
   new=e.recalculate(self.shop,second,{'id':first['id']});self.clock[0]+=60
   final=e.recalculate(self.shop,second,{'id':new['id']})
   self.assertEqual(final['author'],first['author']);self.assertEqual(final['original_created'],first['created']);self.assertEqual(final['original_id'],first['id']);self.assertEqual(final['recalculated_by'],'Otro Administrador')
   self.assertEqual(e.snapshot(self.shop,second)['saved'][0]['author'],first['author'])
   with self.shop.tx() as c:self.assertEqual(c.execute('SELECT author FROM envelope_proposals WHERE id=?',(final['id'],)).fetchone()[0],'Otro Administrador')
 def test_stale_source_or_expired(self):
  with patch.object(e,'stock',return_value=(self.rows(),[])):r=self.calculate()
  with patch.object(e,'stock',return_value=([],[])):
   with self.assertRaises(RuleError):e.select(self.shop,self.admin,{'id':r['id'],'index':0})
  self.clock[0]+=15*86400
  # Refresh login, because sessions also expire.
  self.admin=self.login('admin')
  with patch.object(e,'stock',return_value=(self.rows(),[])):
   with self.assertRaises(RuleError):e.select(self.shop,self.admin,{'id':r['id'],'index':0})
if __name__=='__main__':unittest.main()
