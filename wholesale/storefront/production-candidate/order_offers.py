"""Audited order price proposals; never changes public inventory prices."""
import equivalence as eq
import hashlib,json,secrets,html
from datetime import datetime
from zoneinfo import ZoneInfo
from commerce import require,portion

def schema(c):
 c.execute("CREATE TABLE IF NOT EXISTS order_offers(id TEXT PRIMARY KEY,order_id TEXT NOT NULL,version TEXT NOT NULL,payload TEXT NOT NULL,reason TEXT NOT NULL,actor TEXT NOT NULL,created INTEGER NOT NULL,expires INTEGER NOT NULL,applied INTEGER)")
def version(o):return hashlib.sha256(json.dumps(dict(o),sort_keys=True).encode()).hexdigest()
def eligible(s,c,o):
 require(not json.loads(o['terms']).get('warehouse_departures'),'El pedido tiene salidas de almacén registradas; no admite esta modificación.')
 require(o['state'] in ('reserved','awaiting_payment','quoted') and o['paid']<o['total'],'Solo se pueden editar proformas, reservas o pedidos pendientes de completar el pago.')
 require(o['deadline'] is None or o['deadline']>s.clock(),'La reserva ha vencido; revisa su plazo antes de modificarla.')
 require(not json.loads(o['terms']).get('external_invoice'),'El pedido tiene una factura externa; requiere revisión de facturación.')
 require(not c.execute("SELECT 1 FROM invoices WHERE order_id=? AND state='issued'",(o['id'],)).fetchone(),'El pedido tiene una factura emitida. Requiere una corrección de facturación.')
def cents(v,label):
 require(type(v)==int and 0<=v<=100000000,label+': importe no válido.');return v

def proposal(o,d):
 old=json.loads(o['items']);prices=d.get('prices');require(isinstance(prices,dict) and set(prices)=={i['code'] for i in old},'Deben incluirse exactamente los pallets del pedido.')
 items=[dict(i,price=cents(prices[i['code']],'Precio')) for i in old]
 require(all(i['price']>0 for i in items),'Cada pallet debe tener un precio mayor que cero.')
 gross_net=sum(i['price'] for i in items);discount=cents(d.get('discount',0),'Descuento');require(discount<gross_net,'El descuento supera la mercancía.')
 # Allocate cents proportionally; stable largest remainder avoids rounding drift.
 shares=[discount*i['price']//gross_net for i in items]
 for j in sorted(range(len(items)),key=lambda j:-(discount*items[j]['price']%gross_net))[:discount-sum(shares)]:shares[j]+=1
 for i,reduction in zip(items,shares):
  i['offer_price']=i['price'];i['price']-=reduction;i['discount']=reduction
 require(all(i['price']>0 for i in items),'El descuento deja un pallet sin importe.')
 terms=json.loads(o['terms']);net=sum(i['price'] for i in items);vat=portion(net,terms['vat_percent']);goods=net+vat
 shipping_net=cents(d.get('shipping_net',0),'Transporte');require(o['delivery']=='shipping' or shipping_net==0,'No corresponde transporte para recogida o agencia propia.')
 shipping_vat=portion(shipping_net,terms['vat_percent']);shipping=shipping_net+shipping_vat;total=goods+shipping
 v=eq.calculate(net,shipping_net,terms);total=v['total'];goods=v['goods'];shipping=v['shipping']
 require(total>o['paid'],'El nuevo total debe superar lo ya cobrado. Para saldar o devolver importes utiliza la gestión de cobros y reembolsos.')
 return dict(v,items=items,shipping_net=shipping_net,shipping_vat=shipping_vat,paid=o['paid'],balance=total-o['paid'],discount=discount)

def record(r):
 d=dict(r);d['payload']=json.loads(d['payload']);return d

def read(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);schema(c);o=s.order(c,d.get('order_id'));error=''
  try:eligible(s,c,o)
  except ValueError as e:error=str(e)
  return dict(order=s.export_order(c,o),version=version(o),blocked=error,offers=[record(r) for r in c.execute('SELECT * FROM order_offers WHERE order_id=? ORDER BY created DESC,rowid DESC',(o['id'],))])
def prepare(s,token,d,save=False):
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);o=s.order(c,d.get('order_id'));eligible(s,c,o);require(d.get('version')==version(o),'El pedido ha cambiado. Vuelve a abrir el editor.');value=proposal(o,d)
  require(isinstance(d.get('reason'),str),'Indica el motivo de la oferta.');reason=d['reason'].strip();require(3<=len(reason)<=1000,'Indica el motivo o las condiciones de la oferta (3–1000 caracteres).')
  if not save:return value
  oid='OF-'+secrets.token_hex(6).upper();stamp=s.clock()
  c.execute('INSERT INTO order_offers VALUES (?,?,?,?,?,?,?,?,NULL)',(oid,o['id'],version(o),json.dumps(value),reason,a['id'],stamp,stamp+14*86400))
  s.audit(c,a['id'],'order_offer_saved',o['id'],dict(offer_id=oid,proposal=value,reason=reason));return record(c.execute('SELECT * FROM order_offers WHERE id=?',(oid,)).fetchone())
def preview(s,token,d):return prepare(s,token,d)
def save(s,token,d):return prepare(s,token,d,True)

def apply(s,token,d,stripe):
 # HTTP caller serializes payment creation, reconciliation and webhooks with PAYMENT_LOCK.
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);r=c.execute('SELECT * FROM order_offers WHERE id=?',(d.get('offer_id'),)).fetchone();require(r is not None,'Oferta no encontrada.')
  o=s.order(c,r['order_id'])
  if r['applied'] is not None:return s.export_order(c,o)
  eligible(s,c,o);require(r['expires']>s.clock(),'La oferta ha caducado. Prepara una nueva.');require(r['version']==version(o),'El pedido ha cambiado desde la oferta. Prepara una nueva con los datos actuales.')
  value=json.loads(r['payload'])
  pending=c.execute("SELECT * FROM payments WHERE order_id=? AND state IN ('creating','open')",(o['id'],)).fetchall()
  require(len(pending)<=1,'Hay varios intentos de pago pendientes; requieren conciliación antes de cambiar importes.')
  require(all(p['session_id'] for p in pending),'Hay un pago en comprobación. Espera a que se resuelva antes de aplicar la oferta.')
  for p in pending:
   session=stripe.retrieve(p['session_id'])
   require(session.get('client_reference_id')==p['id'] and session.get('amount_total')==p['amount'] and session.get('livemode') is s.live,'La sesión de pago no coincide.')
   require(session.get('payment_status')!='paid' and session.get('status')!='complete','Stripe está confirmando un cobro. Espera y revisa el saldo antes de cambiarlo.')
   if session.get('status')=='open':session=stripe.expire(p['session_id'])
   require(session.get('id')==p['session_id'] and session.get('client_reference_id')==p['id'] and session.get('livemode') is s.live and session.get('status')=='expired' and session.get('payment_status')!='paid','No se ha podido invalidar el enlace de pago anterior.')
   c.execute("UPDATE payments SET state='expired',url=NULL WHERE id=?",(p['id'],))
  terms=json.loads(o['terms']);terms['agreed_offer']=r['id'];terms['price_agreed_at']=s.clock();terms['shipping_net']=value['shipping_net'];terms['shipping_vat']=value['shipping_vat']
  if terms.get('manual'):terms['manual_items']=value['items']
  if 'taxes' in value:eq.put(terms,value)
  c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,shipping=?,total=?,deposit=?,terms=? WHERE id=?',(json.dumps(value['items']),value['net'],value['vat'],value['goods'],value['shipping'],value['total'],value['deposit'],json.dumps(terms),o['id']))
  c.execute('UPDATE order_offers SET applied=? WHERE id=?',(s.clock(),r['id']))
  s.audit(c,a['id'],'order_offer_applied',o['id'],dict(offer_id=r['id'],reason=r['reason'],before=dict(o),after=value,invalidated_payments=[p['id'] for p in pending]))
  s.message(c,o,'offer-'+r['id'],'Se ha aplicado el precio acordado. Consulta el desglose y el saldo actualizado antes de pagar.')
  return s.export_order(c,s.order(c,o['id']))

def document(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);schema(c);r=c.execute('SELECT * FROM order_offers WHERE id=?',(d.get('offer_id'),)).fetchone();require(r is not None,'Oferta no encontrada.');o=s.order(c,r['order_id']);u=c.execute('SELECT name FROM users WHERE id=?',(o['user_id'],)).fetchone();v=json.loads(r['payload'])
  esc=lambda x:html.escape(str(x));money=lambda n:f'{n/100:,.2f}'.replace(',','X').replace('.',',').replace('X','.')+' €'
  rows=''.join('<tr><td>'+esc(i['code'])+'</td><td>'+esc(i['name'])+'</td><td>'+money(i['price'])+'</td></tr>' for i in v['items'])
  totals=[('Mercancía sin IVA',v['net']),('IVA mercancía',v['vat'])]
  if o['delivery']=='shipping':totals += [('Transporte sin IVA',v['shipping_net']),('IVA transporte',v['shipping_vat'])]
  if v.get('taxes',{}).get('surcharge'):totals.append(('Recargo de equivalencia',v['taxes']['surcharge']))
  totals += [('Total',v['total']),('Ya abonado al preparar la oferta',v['paid']),('Saldo previsto',v['balance'])]
  name=json.loads(o['terms']).get('fiscal_snapshot',{}).get('name') or u['name']
  expiry=datetime.fromtimestamp(r['expires'],ZoneInfo('Europe/Madrid')).strftime('%d/%m/%Y %H:%M')
  status='Aplicada al pedido' if r['applied'] is not None else 'Oferta caducada' if r['expires']<=s.clock() else 'Oferta desactualizada: el pedido ha cambiado' if r['version']!=version(o) else 'Propuesta; pendiente de aplicar al pedido'
  body=f'<h1>BestCash · Oferta {esc(r["id"])}</h1><p>Pedido {esc(o["id"])} · {esc(name)}</p><p>{status} · Vigencia hasta {expiry}</p><table><thead><tr><th>Pallet</th><th>Descripción</th><th>Precio sin IVA</th></tr></thead><tbody>{rows}</tbody></table>'+''.join('<p>'+esc(k)+': <strong>'+money(n)+'</strong></p>' for k,n in totals)+f'<p>{esc(r["reason"])}</p><p>Esta oferta no es una factura ni amplía el plazo de la reserva. Los cobros posteriores pueden modificar el saldo.</p>'
  return {'html':'<!doctype html><html lang="es"><meta charset="utf-8"><title>Oferta '+esc(r['id'])+'</title><style>body{font:16px system-ui;max-width:900px;margin:40px auto;padding:20px;color:#17334c}table{width:100%;border-collapse:collapse}td,th{padding:12px;text-align:left;border-bottom:1px solid #ccc}h1{font-size:24px}</style>'+body+'</html>'}
