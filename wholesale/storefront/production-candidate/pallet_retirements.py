import equivalence as eq
"""Remove an unpaid reserved pallet; source stock retires through durable outbox."""
import json,hashlib,re
from decimal import Decimal,ROUND_HALF_UP
from commerce import require,portion,RuleError,digest as message_digest

def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS stock_retirement_intents(code TEXT PRIMARY KEY,payload TEXT NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS pallet_retirement_requests(request_key TEXT PRIMARY KEY,actor TEXT NOT NULL,fingerprint TEXT NOT NULL,payload TEXT NOT NULL)')
def digest(v):return hashlib.sha256(json.dumps(v,sort_keys=True).encode()).hexdigest()
def impact(s,c,row):
 require(row['namespace']==s.inventory.namespace,'La reserva pertenece a otro sistema.')
 o=s.order(c,row['owner']);terms=json.loads(o['terms'])
 require(not terms.get('warehouse_departures'),'Hay salidas registradas en el pedido; revisa la operación antes de retirar pallets.')
 require(o['state'] in ('reserved','awaiting_payment') and row['claim_state']=='reserved','El pedido ya no es una reserva abierta.')
 require(o['paid']==0 and not c.execute('SELECT 1 FROM receipts WHERE order_id=?',(o['id'],)).fetchone(),'La reserva tiene señal u otros cobros. No se puede cambiar el estado del pallet.')
 require(not c.execute('SELECT 1 FROM invoices WHERE order_id=?',(o['id'],)).fetchone() and not terms.get('external_invoice'),'La reserva tiene facturas. No se puede retirar el pallet desde inventario.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open','paid')",(o['id'],)).fetchone(),'Hay un pago en curso o confirmado. No se puede cambiar el estado del pallet.')
 require(terms.get('prices_include_vat') is False,'La reserva requiere revisión de sus precios.')
 items=json.loads(o['items']);remaining=[i for i in items if i['code']!=row['code']]
 require(len(remaining)==len(items)-1,'El contenido del pedido requiere revisión.')
 net=sum(i['price'] for i in remaining);vat=portion(net,terms['vat_percent']);goods=net+vat
 shipping=int((Decimal(o['shipping'])*len(remaining)/len(items)).quantize(Decimal('1'),rounding=ROUND_HALF_UP)) if remaining else 0
 v=eq.calculate(net,int((Decimal(eq.shipping_net(o))*len(remaining)/len(items)).quantize(Decimal('1'),rounding=ROUND_HALF_UP)),terms)
 return dict(v,**{'order_id':o['id'],'order_version':digest(dict(o)),'remaining_codes':[i['code'] for i in remaining],'items':remaining,'cancel_order':not remaining,'previous_total':o['total'],'previous_shipping':o['shipping']})
def decorate(s,c,row):
 row['previous_reserved_for']=row.get('reservado_para') or ''
 if row.get('owner'):
  u=c.execute('SELECT u.name FROM users u JOIN orders o ON o.user_id=u.id WHERE o.id=?',(row['owner'],)).fetchone()
  if u:row['previous_reserved_for']=u['name']
 if row.get('owner'):
  try:row['retirement']=impact(s,c,row);row['blocked']=''
  except RuleError as err:row['blocked']=str(err)
 return row

def apply_tx(s,c,admin,d):
 import pallet_admin as p
 init(c);key=d.get('request_key');require(isinstance(key,str) and re.fullmatch(r'[A-Za-z0-9_-]{16,100}',key),'Solicitud no válida.')
 fingerprint=digest(dict(d,actor=admin['id']))
 previous=c.execute('SELECT * FROM pallet_retirement_requests WHERE request_key=?',(key,)).fetchone()
 if previous:
  require(previous['actor']==admin['id'] and previous['fingerprint']==fingerprint,'Esta solicitud ya se utilizó para otro cambio.');return dict(json.loads(previous['payload']),duplicate=True)
 with s.inventory.tx() as q:row=p.fetch(q,d.get('code'))
 if not row['owner']:return None
 require(d.get('action') in ('sold','transfer'),'Una reserva vinculada solo puede retirarse para venta al menor o traslado.')
 require(d.get('version')==p.version(row),'El pallet ha cambiado. Vuelve a abrir la ficha.')
 proposal=impact(s,c,row);require(d.get('retirement')==proposal,'El pedido o sus importes han cambiado. Revisa otra vez el cambio.')
 reason=p.clean(d.get('reason',''),'el motivo',500,d['action']=='transfer');destination=p.clean(d.get('destination',''),'la tienda de destino',150,d['action']=='transfer')
 o=s.order(c,proposal['order_id']);terms=json.loads(o['terms']);old_items=json.loads(o['items'])
 if terms.get('manual'):terms['manual_items']=proposal['items']
 terms['last_pallet_retirement_at']=s.clock();eq.put(terms,proposal)
 state='cancelled' if proposal['cancel_order'] else o['state']
 c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,shipping=?,total=?,deposit=?,state=?,deadline=?,pickup_deadline=?,terms=? WHERE id=?',(json.dumps(proposal['items']),proposal['net'],proposal['vat'],proposal['goods'],proposal['shipping'],proposal['total'],proposal['deposit'],state,None if proposal['cancel_order'] else o['deadline'],None if proposal['cancel_order'] else o['pickup_deadline'],json.dumps(terms),o['id']))
 c.execute("UPDATE stock SET state='external_sold',order_id=NULL WHERE code=? AND order_id=?",(row['code'],o['id']))
 # Stage consumes the intent into the same transaction's durable inventory outbox.
 intent={'state':'retire','code':row['code'],'owner':o['id'],'admin':{k:admin[k] for k in ('id','name')},'request':d,'stamp':s.clock()}
 c.execute('INSERT INTO stock_retirement_intents VALUES (?,?)',(row['code'],json.dumps(intent)))
 # Pending offers and confirmations must not retain an actionable old composition.
 if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='order_offers'").fetchone():c.execute('UPDATE order_offers SET expires=MIN(expires,?) WHERE order_id=? AND applied IS NULL',(s.clock(),o['id']))
 if proposal['cancel_order']:
  for message in c.execute('SELECT kind FROM messages WHERE order_id=?',(o['id'],)).fetchall():
   c.execute("UPDATE mail_queue SET state='cancelled' WHERE id=? AND state='pending'",(message_digest(o['id']+':'+message['kind']),))
 # The original confirmed manual draft is retained as history, with no active reservation.
 result={'code':row['code'],'action':d['action'],'actor_name':admin['name'],'created':s.clock(),'reason':reason,'destination':destination,'duplicate':False,'order_id':o['id'],'order_cancelled':proposal['cancel_order'],'total':proposal['total']}
 c.execute('INSERT INTO pallet_retirement_requests VALUES (?,?,?,?)',(key,admin['id'],fingerprint,json.dumps(result)))
 s.audit(c,admin['id'],'reserved_pallet_retired',o['id'],dict(result,before_items=old_items,after_items=proposal['items'],previous_total=o['total'],previous_shipping=o['shipping'],shipping=proposal['shipping'],request_key=key))
 return result
