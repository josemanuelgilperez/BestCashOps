"""Isolated preview billing: immutable test invoices and reconciled receipts."""
import json,secrets,sqlite3,html
from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal,ROUND_HALF_UP

class BillingError(ValueError):pass
def check(ok,message):
 if not ok:raise BillingError(message)
def init_schema(c):
 c.executescript('''
 CREATE TABLE IF NOT EXISTS billing_profiles(owner TEXT PRIMARY KEY, payload TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS receipts(id TEXT PRIMARY KEY,order_id TEXT NOT NULL,method TEXT NOT NULL,reference TEXT NOT NULL,amount INTEGER NOT NULL,paid_at INTEGER NOT NULL,recorded_at INTEGER NOT NULL,actor TEXT NOT NULL,request_key TEXT UNIQUE,UNIQUE(method,reference));
 CREATE TABLE IF NOT EXISTS invoices(id TEXT PRIMARY KEY,receipt_id TEXT UNIQUE NOT NULL,order_id TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'draft',number TEXT UNIQUE,issued_at INTEGER,payload TEXT);
 CREATE TABLE IF NOT EXISTS invoice_counters(year INTEGER PRIMARY KEY,last_number INTEGER NOT NULL);
 CREATE TRIGGER IF NOT EXISTS issued_invoice_immutable BEFORE UPDATE ON invoices WHEN OLD.state='issued' BEGIN SELECT RAISE(ABORT,'Issued test invoice is immutable'); END;
 CREATE TRIGGER IF NOT EXISTS issued_invoice_no_delete BEFORE DELETE ON invoices WHEN OLD.state='issued' BEGIN SELECT RAISE(ABORT,'Issued test invoice is immutable'); END;
 ''')
def receipt(c,rid,order_id,method,reference,amount,paid_at,recorded_at,actor,request_key=None):
 c.execute('INSERT OR IGNORE INTO receipts VALUES (?,?,?,?,?,?,?,?,?)',(rid,order_id,method,reference,amount,paid_at,recorded_at,actor,request_key))
 c.execute("INSERT OR IGNORE INTO invoices(id,receipt_id,order_id) VALUES (?,?,?)",('inv_'+rid,rid,order_id))
def round_cent(x):return int(Decimal(x).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def fiscal(data):
 check(isinstance(data,dict),'Completa los datos fiscales.')
 result={}
 for key,label,limit in [('name','razón social',160),('tax_id','NIF o identificador fiscal',40),('address','domicilio fiscal',500)]:
  value=data.get(key,'');check(isinstance(value,str) and 2<=len(value.strip())<=limit,'Revisa '+label+'.');result[key]=value.strip()
 for key,limit in [('iban',42)]:
  value=data.get(key,'');check(isinstance(value,str) and len(value)<=limit,'Revisa el IBAN.');result[key]=value.strip()
 return result

class Billing:
 def __init__(self,shop):
  self.shop=shop
  # Historical test transactions predate the ledger. Preserve their provenance.
  with shop.tx() as c:
   for p in c.execute("SELECT * FROM payments WHERE state='paid'").fetchall():
    audit=None
    for a in c.execute("SELECT * FROM audit WHERE action='payment_confirmed' AND target=? ORDER BY id",(p['order_id'],)):
     if json.loads(a['detail']).get('payment')==p['id']:audit=a;break
    stamp=audit['created'] if audit else p['created'];method='simulation' if (p['session_id'] or '').startswith('sim_') else 'stripe'
    receipt(c,p['id'],p['order_id'],method,p['session_id'] or p['id'],p['amount'],stamp,stamp,'legacy')
   for a in c.execute("SELECT * FROM audit WHERE action='cash_received'").fetchall():
    detail=json.loads(a['detail']);
    if detail.get('receipt_id'):continue
    receipt(c,'legacy_cash_'+str(a['id']),a['target'],'cash','legacy-audit-'+str(a['id']),detail['amount'],a['created'],a['created'],a['actor'])
 def profile(self,c,owner):
  r=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(owner,)).fetchone();return json.loads(r[0]) if r else {}
 def save_profile(self,token,data):
  with self.shop.tx() as c:
   u=self.shop.user(c,token);owner=data.get('owner',u['id'])
   check(owner==u['id'] or u['role']=='admin','No puedes cambiar estos datos fiscales.')
   check(owner=='issuer' or c.execute('SELECT 1 FROM users WHERE id=?',(owner,)).fetchone(),'Cliente no encontrado.')
   value=fiscal(data.get('profile'));
   if owner!='issuer':value.pop('iban',None)
   c.execute('INSERT INTO billing_profiles VALUES (?,?) ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload',(owner,json.dumps(value)))
   self.shop.audit(c,u['id'],'billing_profile_updated',owner,{'fields':list(value)})
  return {'ok':True}
 def offline(self,token,data):
  s=self.shop
  with s.tx() as c:
   s.sweep(c);u=s.user(c,token,True);key=data.get('request_key');check(isinstance(key,str) and 12<=len(key)<=100,'Falta la referencia de la operación.')
   method=data.get('method');check(method in ('transfer','bizum','cash'),'Método de cobro no permitido.')
   ref=data.get('reference','');check(isinstance(ref,str) and 3<=len(ref.strip())<=160,'Indica una referencia única del cobro.');ref=ref.strip()
   amount=data.get('amount');check(type(amount)==int and amount>0,'Importe no válido.')
   paid_at=data.get('paid_at');check(type(paid_at)==int,'Indica la fecha del cobro.')
   existing=c.execute('SELECT * FROM receipts WHERE request_key=? OR (method=? AND reference=?)',(key,method,ref)).fetchone()
   if existing:
    check(existing['order_id']==data.get('order_id') and existing['method']==method and existing['amount']==amount and existing['paid_at']==paid_at and existing['reference']==ref,'Esta referencia ya corresponde a otro cobro.')
    return {'receipt_id':existing['id'],'duplicate':True}
   o=s.order(c,data.get('order_id'));check(o['state'] in ('awaiting_payment','reserved'),'El pedido no admite cobros.')
   check(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open')",(o['id'],)).fetchone(),'Hay un pago de Stripe pendiente. Resuélvelo antes de registrar otro cobro.')
   check(o['created']<=paid_at<=s.clock(),'La fecha debe estar entre la creación del pedido y ahora.')
   if method=='cash':check(o['delivery']=='pickup','El efectivo se registra para recogidas en almacén.')
   balance=o['total']-o['paid'];check(amount<=balance,'El importe supera el saldo pendiente.')
   if o['state']=='awaiting_payment':check(amount==balance or (o['mode']=='deposit' and amount==o['deposit']),'Registra la señal acordada o el importe completo.')
   reason=data.get('reason','');check(isinstance(reason,str) and 3<=len(reason.strip())<=500,'Indica el motivo o comprobante de la operación.')
   paid=o['paid']+amount;full=paid==o['total'];terms=json.loads(o['terms'])
   deadline=None if full or o['mode']=='vip' else o['deadline'] or paid_at+terms['reservation_days']*86400
   check(full or deadline is None or deadline>s.clock(),'El plazo del anticipo ya ha vencido; revisa el pedido antes de registrarlo.')
   pickup=paid_at+terms['pickup_days']*86400 if full and o['delivery']!='shipping' else None
   rid=secrets.token_urlsafe(18);receipt(c,rid,o['id'],method,ref,amount,paid_at,s.clock(),u['id'],key)
   c.execute('UPDATE orders SET paid=?,state=?,deadline=?,pickup_deadline=? WHERE id=?',(paid,'paid' if full else 'reserved',deadline,pickup,o['id']))
   c.execute('UPDATE stock SET state=? WHERE order_id=?',('sold' if full else 'reserved',o['id']))
   s.audit(c,u['id'],'offline_receipt',o['id'],{'receipt_id':rid,'method':method,'amount':amount,'reference':ref,'reason':reason,'test':True})
   s.message(c,o,'receipt-'+rid,'Cobro de prueba registrado por administración. Consulta el saldo actualizado.')
   return {'receipt_id':rid,'duplicate':False}
 def issue(self,token,data):
  s=self.shop
  with s.tx() as c:
   u=s.user(c,token,True);inv=c.execute('SELECT * FROM invoices WHERE id=?',(data.get('invoice_id'),)).fetchone();check(inv is not None,'Borrador no encontrado.')
   if inv['state']=='issued':return {'number':inv['number'],'duplicate':True}
   r=c.execute('SELECT * FROM receipts WHERE id=?',(inv['receipt_id'],)).fetchone();o=s.order(c,inv['order_id'])
   issuer=fiscal(self.profile(c,'issuer'));customer=fiscal(self.profile(c,o['user_id']))
   check(o['state'] not in ('cancelled','expired'),'Pedido cancelado o caducado: requiere revisión contable antes de emitir.')
   rows=c.execute('SELECT rowid,* FROM receipts WHERE order_id=? ORDER BY rowid',(o['id'],)).fetchall();prior=[];cumulative=0
   for row in rows:
    cumulative+=row['amount']
    if row['id']==r['id']:break
    previous=c.execute('SELECT * FROM invoices WHERE receipt_id=?',(row['id'],)).fetchone()
    check(previous and previous['state']=='issued','Emite primero los anticipos anteriores de este pedido.');prior.append(json.loads(previous['payload']))
   check(cumulative<=o['total'],'El registro de cobros requiere revisión.')
   rate=Decimal(str(json.loads(o['terms'])['vat_percent']));fullnet=o['net']+round_cent(Decimal(o['shipping'])/(1+rate/100))
   target=round_cent(Decimal(fullnet)*cumulative/o['total']);net=target-sum(i['net'] for i in prior);tax=r['amount']-net
   final=cumulative==o['total'];stamp=s.clock();year=datetime.fromtimestamp(stamp,ZoneInfo('Europe/Madrid')).year
   c.execute('INSERT OR IGNORE INTO invoice_counters VALUES (?,0)',(year,));c.execute('UPDATE invoice_counters SET last_number=last_number+1 WHERE year=?',(year,));seq=c.execute('SELECT last_number FROM invoice_counters WHERE year=?',(year,)).fetchone()[0]
   number=f'PRUEBAS-{year}/S{seq:03d}'
   items=json.loads(o['items']);lines=[];accumulated=0;allocated=0
   for item in items:
    accumulated+=item['price'];target_net=round_cent(Decimal(o['net'])*accumulated/sum(x['price'] for x in items));line_net=target_net-allocated;allocated=target_net
    lines.append({'code':item['code'],'name':item['name'],'units':item.get('units'),'net':line_net})
   payload={'lines':lines,'shipping_net':fullnet-o['net'],'remaining_after':o['total']-cumulative,'number':number,'issued_at':stamp,'operation_at':r['paid_at'],'order_id':o['id'],'kind':'final' if final else 'advance','issuer':issuer,'customer':customer,'items':json.loads(o['items']),'vat_percent':str(rate),'net':net,'vat':tax,'total':r['amount'],'method':r['method'],'reference':r['reference'],'order_total':o['total'],'full_net':fullnet,'full_vat':o['total']-fullnet,'prior':[{'number':i['number'],'net':i['net'],'vat':i['vat'],'total':i['total']} for i in prior],'test_only':True}
   c.execute("UPDATE invoices SET state='issued',number=?,issued_at=?,payload=? WHERE id=?",(number,stamp,json.dumps(payload),inv['id']))
   s.audit(c,u['id'],'test_invoice_issued',o['id'],{'number':number,'invoice_id':inv['id'],'total':r['amount']})
   return {'number':number,'duplicate':False}
 def snapshot(self,token):
  with self.shop.tx() as c:
   u=self.shop.user(c,token);admin=u['role']=='admin';condition='' if admin else ' WHERE o.user_id=?';args=() if admin else (u['id'],)
   receipts=[dict(r) for r in c.execute('SELECT r.* FROM receipts r JOIN orders o ON o.id=r.order_id'+condition+' ORDER BY r.recorded_at DESC,r.rowid DESC LIMIT 1000',args)]
   invoices=[dict(r) for r in c.execute('SELECT i.id,i.receipt_id,i.order_id,i.state,i.number,i.issued_at,r.amount,r.method FROM invoices i JOIN orders o ON o.id=i.order_id JOIN receipts r ON r.id=i.receipt_id'+condition+' ORDER BY r.rowid DESC LIMIT 1000',args)]
   result={'receipts':receipts,'invoices':invoices,'profile':self.profile(c,u['id']),'test_only':True}
   if admin:result.update(issuer=self.profile(c,'issuer'),profiles={r['owner']:json.loads(r['payload']) for r in c.execute('SELECT * FROM billing_profiles')})
   return result
 def document(self,token,iid):
  with self.shop.tx() as c:
   u=self.shop.user(c,token);r=c.execute('SELECT i.*,o.user_id FROM invoices i JOIN orders o ON o.id=i.order_id WHERE i.id=?',(iid,)).fetchone()
   check(r is not None and (u['role']=='admin' or r['user_id']==u['id']),'Factura no encontrada.')
   check(r['state']=='issued','El borrador aún no está emitido.');return render(json.loads(r['payload']))

from invoice_template import render
