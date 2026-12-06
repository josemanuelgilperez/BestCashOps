"""Full credit and cancellation of an unpaid, uncollected final invoice."""
import copy,hashlib,json,html,re
from datetime import datetime
from zoneinfo import ZoneInfo
from billing import check

def schema(c):
 c.execute('CREATE TABLE IF NOT EXISTS credit_note_counters(year INTEGER PRIMARY KEY,last_number INTEGER NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS credit_note_links(original_id TEXT PRIMARY KEY,credit_id TEXT UNIQUE NOT NULL,actor TEXT NOT NULL,created INTEGER NOT NULL)')

def prepare(b,c,d):
 s=b.shop;schema(c)
 r=c.execute("SELECT * FROM invoices WHERE id=? AND state='issued'",(d.get('invoice_id'),)).fetchone();check(r,'Factura no encontrada.')
 original=json.loads(r['payload']);check(original['kind']=='final','Solo admite facturas finales completas.')
 o=s.order(c,r['order_id']);t=json.loads(o['terms'])
 check(not c.execute('SELECT 1 FROM credit_note_links WHERE original_id=?',(r['id'],)).fetchone(),'Esta factura ya tiene un abono.')
 check(o['state'] in ('reserved','awaiting_payment') and not t.get('deletion'),'El pedido no es una reserva o compra abierta.')
 check(not t.get('warehouse_departures') and not t.get('historical_collection') and not t.get('delivery_confirmed_at'),'Hay salidas o entregas registradas. Requiere gestionar la devolución.')
 check(o['paid']==0 and o['forfeited']==0 and not c.execute('SELECT 1 FROM receipts WHERE order_id=?',(o['id'],)).fetchone(),'Hay cobros registrados. Este circuito no realiza devoluciones de dinero.')
 check(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open','paid')",(o['id'],)).fetchone(),'Hay un pago en curso o confirmado.')
 docs=c.execute('SELECT id FROM invoices WHERE order_id=?',(o['id'],)).fetchall()
 check(len(docs)==1 and not original.get('prior') and original['total']==o['total'],'El pedido requiere revisar sus facturas o importes antes del abono.')
 held=[dict(x) for x in c.execute('SELECT code,state FROM stock WHERE order_id=? ORDER BY code',(o['id'],))]
 check({x['code'] for x in held}=={x['code'] for x in json.loads(o['items'])} and all(x['state'] in ('reserved','checkout') for x in held),'El inventario del pedido requiere conciliación.')
 reason=d.get('reason','').strip();check(5<=len(reason)<=500,'Indica el motivo del abono.')
 year=datetime.fromtimestamp(s.clock(),ZoneInfo('Europe/Madrid')).year
 n=c.execute('SELECT last_number FROM credit_note_counters WHERE year=?',(year,)).fetchone();next_number=(n[0] if n else 0)+1
 number=('' if b.live else 'PRUEBAS-')+f'{year}/R{next_number:03d}'
 v=hashlib.sha256(json.dumps([dict(o),dict(r),held,reason,number],sort_keys=True).encode()).hexdigest()
 p=copy.deepcopy(original)
 for k in ('net','vat','total','surcharge','full_net','full_vat','full_surcharge','order_total','shipping_net'):
  if k in p:p[k]=-p[k]
 for line in p.get('lines',[]):line['net']=-line['net'];line['discount']=0
 p.update(kind='credit',number=number,issued_at=s.clock(),credit_original_number=r['number'],credit_original_id=r['id'],credit_original_date=r['issued_at'],credit_reason=reason,credit_preview=True,paid_at_issue=0,balance_at_issue=0,receipts=[],prior=[])
 return r,o,p,v,year,next_number,held

def preview(b,token,d):
 with b.shop.tx() as c:
  b.shop.user(c,token,True);r,o,p,v,y,n,held=prepare(b,c,d)
  from invoice_template import render
  return {'html':render(p),'version':v,'number':p['number'],'total':p['total'],'release_codes':[x['code'] for x in held]}

def issue(b,token,d):
 s=b.shop
 with s.tx() as c:
  a=s.user(c,token,True);schema(c)
  old=c.execute('SELECT i.id,i.number FROM credit_note_links l JOIN invoices i ON i.id=l.credit_id WHERE l.original_id=?',(d.get('invoice_id'),)).fetchone()
  if old:return dict(invoice_id=old['id'],number=old['number'],duplicate=True)
  r,o,p,v,year,n,held=prepare(b,c,d);check(d.get('version')==v,'La factura, el pedido o la numeración han cambiado. Revisa otra vez el abono.')
  iid='credit_'+r['id'];p['credit_preview']=False
  c.execute('INSERT INTO credit_note_counters VALUES (?,?) ON CONFLICT(year) DO UPDATE SET last_number=excluded.last_number',(year,n))
  c.execute("INSERT INTO invoices VALUES (?,?,?,'issued',?,?,?)",(iid,'credit:'+r['id'],o['id'],p['number'],s.clock(),json.dumps(p)))
  c.execute('INSERT INTO credit_note_links VALUES (?,?,?,?)',(r['id'],iid,a['id'],s.clock()))
  t=json.loads(o['terms']);t['credit_cancellation']={'invoice_id':iid,'number':p['number'],'original':r['number'],'reason':p['credit_reason'],'actor':a['id'],'name':a['name'],'created':s.clock()}
  s.release(c,o)
  c.execute("UPDATE orders SET state='cancelled',deadline=NULL,pickup_deadline=NULL,terms=? WHERE id=?",(json.dumps(t),o['id']))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='order_offers'").fetchone():c.execute('UPDATE order_offers SET expires=MIN(expires,?) WHERE order_id=? AND applied IS NULL',(s.clock(),o['id']))
  from commerce import digest
  for msg in c.execute('SELECT kind FROM messages WHERE order_id=?',(o['id'],)).fetchall():c.execute("UPDATE mail_queue SET state='cancelled' WHERE id=? AND state='pending'",(digest(o['id']+':'+msg['kind']),))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='customer_mail_jobs'").fetchone():
   c.execute("UPDATE mail_queue SET state='cancelled' WHERE state='pending' AND id IN (SELECT id FROM customer_mail_jobs WHERE target IN (?,?))",(o['id'],r['id']))
  s.audit(c,a['id'],'credit_note_issued_and_order_cancelled',o['id'],{'original':r['number'],'number':p['number'],'total':p['total'],'reason':p['credit_reason'],'released':[x['code'] for x in held]})
  return {'invoice_id':iid,'number':p['number'],'duplicate':False}

def render_credit(p):
 from invoice_template import render
 display=dict(p,kind='final',payment_independent=True)
 source=render(display);e=html.escape
 source=source.replace('<h1>Factura</h1>','<h1>Factura rectificativa</h1>').replace('TOTAL FACTURA','TOTAL ABONO').replace('Venta completa','Rectificación total por diferencias')
 notice='<div class="notice">'+('BORRADOR · SIN EMITIR · Numeración prevista, no consumida.<br>' if p.get('credit_preview') else '')+'Rectifica íntegramente la factura '+e(p['credit_original_number'])+' de '+datetime.fromtimestamp(p['credit_original_date'],ZoneInfo('Europe/Madrid')).strftime('%d/%m/%Y')+'.<br>Motivo: '+e(p['credit_reason'])+'</div>'
 source=source.replace('<header>',notice+'<header>',1)
 source=re.sub(r'<section class="payment">.*?</section>','<section class="payment"><h2>Información del abono</h2><p>Sin cobros registrados: no procede devolución de dinero. El abono cancela el saldo pendiente de la operación.</p></section>',source,flags=re.S)
 return source
