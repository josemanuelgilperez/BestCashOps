from invoice_contact import enrich as invoice_contact
"""Versioned proformas and complete invoices, independent from payment recording."""
import equivalence as eq
from content_quantity import enrich as quantities
import hashlib,json,secrets
from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal
from billing import check,fiscal,round_cent
from invoice_template import render

def schema(c):
 c.execute('CREATE TABLE IF NOT EXISTS proformas(id TEXT PRIMARY KEY,order_id TEXT NOT NULL,version INTEGER NOT NULL,number TEXT UNIQUE NOT NULL,created INTEGER NOT NULL,expires INTEGER,payload TEXT NOT NULL,source TEXT NOT NULL,actor TEXT NOT NULL,UNIQUE(order_id,version))')
 c.execute('CREATE TABLE IF NOT EXISTS proforma_counters(year INTEGER PRIMARY KEY,last_number INTEGER NOT NULL)')

def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
def version(c,o,issuer,customer):
 return digest([dict(o),quantities(c,{'items':json.loads(o['items'])}),issuer,customer,[dict(r) for r in c.execute('SELECT * FROM receipts WHERE order_id=? ORDER BY rowid',(o['id'],))],[dict(r) for r in c.execute("SELECT * FROM invoices WHERE order_id=? AND state='issued' ORDER BY rowid",(o['id'],))]])

def payload(b,c,o):
 t=json.loads(o['terms']);issuer=fiscal(b.profile(c,'issuer'));customer=fiscal(t.get('fiscal_snapshot') or b.profile(c,o['user_id']))
 rate=Decimal(str(t['vat_percent']));taxes=eq.breakdown(o);fullnet=taxes['full_net'];items=json.loads(o['items']);lines=[];acc=allocated=0
 for item in items:
  acc+=item['price'];target=round_cent(Decimal(o['net'])*acc/sum(i['price'] for i in items));lines.append(dict(code=item['code'],name=item['name'],units=item.get('units'),net=target-allocated,discount=item.get('discount',0)));allocated=target
 return dict(lines=lines,items=items,shipping_net=fullnet-o['net'],number='VISTA PREVIA · SIN NÚMERO',issued_at=b.shop.clock(),operation_at=o['created'],order_id=o['id'],kind='final',issuer=issuer,customer=customer,vat_percent=str(rate),net=fullnet,vat=taxes['full_vat'],surcharge=taxes['surcharge'],surcharge_percent=taxes['surcharge_percent'],full_surcharge=taxes['surcharge'],total=o['total'],order_total=o['total'],full_net=fullnet,full_vat=taxes['full_vat'],prior=[],test_only=not b.live,method='agreed',reference='Según condiciones acordadas',payment_independent=True,paid_at_issue=o['paid'],balance_at_issue=o['total']-o['paid'],delivery=o['delivery'],receipts=[dict(r) for r in c.execute('SELECT * FROM receipts WHERE order_id=? ORDER BY rowid',(o['id'],))])

def full_invoice(b,token,d,preview=False):
 s=b.shop
 with s.tx() as c:
  a=s.user(c,token,True);o=s.order(c,d.get('order_id'));iid='inv_order_'+o['id']
  old=c.execute('SELECT * FROM invoices WHERE id=?',(iid,)).fetchone()
  if old:return {'number':old['number'],'invoice_id':iid,'duplicate':True}
  check(o['mode']!='quote' and o['state'] in ('awaiting_payment','reserved','paid','fulfilled'),'Convierte primero la proforma en compra o reserva.')
  check(not json.loads(o['terms']).get('external_invoice'),'Este pedido ya tiene una factura externa registrada.')
  priors=[json.loads(r[0]) for r in c.execute("SELECT payload FROM invoices WHERE order_id=? AND state='issued' ORDER BY rowid",(o['id'],))]
  check(all(p['kind']=='advance' for p in priors),'El pedido ya tiene una factura final.')
  eq.document_guard(c,o)
  p=quantities(c,invoice_contact(c,payload(b,c,o)),True);v=version(c,o,p['issuer'],p['customer']);p['prior']=[dict({k:x[k] for k in ('number','net','vat','total')},surcharge=x.get('surcharge',0)) for x in priors]
  for k in ('net','vat','total','surcharge'):p[k]-=sum(x.get(k,0) for x in priors)
  check(p['total']>0 and p['net']>=0 and p['vat']>=0,'El pedido ya está facturado por completo.')
  if preview:return {'html':render(p),'version':v,'total':p['total']}
  check(d.get('version')==v,'El pedido o los cobros han cambiado. Revisa de nuevo la factura.');check(b.numbering_ready,'Falta confirmar la numeración.')
  year=datetime.fromtimestamp(s.clock(),ZoneInfo('Europe/Madrid')).year
  c.execute('INSERT OR IGNORE INTO invoice_counters VALUES (?,0)',(year,));c.execute('UPDATE invoice_counters SET last_number=last_number+1 WHERE year=?',(year,));n=c.execute('SELECT last_number FROM invoice_counters WHERE year=?',(year,)).fetchone()[0]
  p['number']=('' if b.live else 'PRUEBAS-')+f'{year}/S{n:03d}'
  # A document reference is deliberately not a receipt: no artificial payment is created.
  c.execute("INSERT INTO invoices VALUES (?,?,?,'issued',?,?,?)",(iid,'document:'+o['id'],o['id'],p['number'],s.clock(),json.dumps(p)))
  c.execute("DELETE FROM invoices WHERE order_id=? AND state='draft'",(o['id'],))
  # Keep an invoiced unpaid operation pending; expiry must not release invoiced goods.
  c.execute('UPDATE orders SET deadline=NULL WHERE id=?',(o['id'],))
  s.audit(c,a['id'],'invoice_issued',o['id'],{'invoice_id':iid,'number':p['number'],'total':p['total'],'independent_of_payment':True})
  return {'invoice_id':iid,'number':p['number'],'duplicate':False}

def proforma(b,token,d):
 s=b.shop
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);o=s.order(c,d.get('order_id'));check(o['state'] in ('quoted','reserved','awaiting_payment','paid','fulfilled'),'La operación está cerrada.')
  eq.document_guard(c,o)
  p=quantities(c,payload(b,c,o),True);vip=bool(c.execute('SELECT vip FROM users WHERE id=?',(o['user_id'],)).fetchone()[0]);source=digest([dict(o),p['issuer'],p['customer'],vip,p['lines']])
  old=c.execute('SELECT * FROM proformas WHERE order_id=? ORDER BY version DESC LIMIT 1',(o['id'],)).fetchone()
  if old and old['source']==source and (old['expires'] is None or old['expires']>s.clock()):return {'id':old['id'],'number':old['number'],'duplicate':True}
  year=datetime.fromtimestamp(s.clock(),ZoneInfo('Europe/Madrid')).year
  c.execute('INSERT OR IGNORE INTO proforma_counters VALUES (?,0)',(year,));c.execute('UPDATE proforma_counters SET last_number=last_number+1 WHERE year=?',(year,));n=c.execute('SELECT last_number FROM proforma_counters WHERE year=?',(year,)).fetchone()[0]
  expires=None if vip else s.clock()+14*86400;rev=old['version']+1 if old else 1;iid='PF-'+secrets.token_hex(8).upper()
  if o['state']=='quoted':
   c.execute('UPDATE orders SET deadline=? WHERE id=?',(expires,o['id']))
   source=digest([dict(s.order(c,o['id'])),p['issuer'],p['customer'],vip,p['lines']])
  p.update(kind='proforma',number=('' if b.live else 'PRUEBAS-')+f'{year}/PF{n:03d}',expires=expires,revision=rev)
  c.execute('INSERT INTO proformas VALUES (?,?,?,?,?,?,?,?,?)',(iid,o['id'],rev,p['number'],s.clock(),expires,json.dumps(p),source,a['id']))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='customer_mail_jobs'").fetchone():
   c.execute("UPDATE mail_queue SET state='cancelled' WHERE state='pending' AND id IN (SELECT id FROM customer_mail_jobs WHERE kind='proforma' AND target IN (SELECT id FROM proformas WHERE order_id=? AND version<?))",(o['id'],rev))
  s.audit(c,a['id'],'proforma_created',o['id'],{'id':iid,'number':p['number'],'version':rev,'expires':expires})
  return {'id':iid,'number':p['number'],'duplicate':False}

def read_proforma(b,token,iid):
 with b.shop.tx() as c:
  u=b.shop.user(c,token);schema(c);r=c.execute('SELECT p.*,o.user_id FROM proformas p JOIN orders o ON o.id=p.order_id WHERE p.id=?',(iid,)).fetchone()
  check(r and (u['role']=='admin' or r['user_id']==u['id']),'Proforma no encontrada.');return quantities(c,json.loads(r['payload']))

def convert(b,token,d):
 s=b.shop
 with s.tx() as c:
  a=s.user(c,token,True);o=s.order(c,d.get('order_id'));mode=d.get('mode');check(mode in ('purchase','deposit'),'Selecciona compra o Reserva Manual.')
  if o['mode']!='quote' and json.loads(o['terms']).get('converted_from_quote'):return s.export_order(c,o)
  check(o['state']=='quoted' and (o['deadline'] is None or o['deadline']>s.clock()),'La proforma ya no está vigente.')
  manual_items=[]
  for i in json.loads(o['items']):
   r=c.execute('SELECT * FROM stock WHERE code=?',(i['code'],)).fetchone();check(r and r['state']=='available' and not r['order_id'],'Pallet no disponible: '+i['code'])
   manual_items.append(dict(i,catalog_price=r['price'],reservation_owner=''))
  terms=json.loads(o['terms']);terms.update(manual=True,manual_items=manual_items,converted_from_quote=True);terms.setdefault('created_by',a['id'])
  c.execute("UPDATE orders SET mode=?,state='reserved',deadline=NULL,terms=? WHERE id=?",(mode,json.dumps(terms),o['id']))
  for i in json.loads(o['items']):c.execute("UPDATE stock SET state='reserved',order_id=? WHERE code=?",(o['id'],i['code']))
  s.audit(c,a['id'],'quote_converted',o['id'],{'mode':mode});return s.export_order(c,s.order(c,o['id']))
