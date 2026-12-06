"""Equivalence surcharge: immutable order tax snapshots and explicit repricing."""
import json,hashlib
from decimal import Decimal,ROUND_HALF_UP

def require(ok,message):
 if not ok:
  from commerce import RuleError
  raise RuleError(message)
def portion(value,rate):return int((Decimal(value)*Decimal(str(rate))/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def status(profile):
 value=profile.get('equivalence','pending')
 require(value in ('pending','yes','no'),'Selecciona si el cliente está sujeto a recargo de equivalencia.')
 return value

def profile(c,uid):
 r=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(uid,)).fetchone()
 return json.loads(r[0]) if r else {}
def stamp(c,uid,value,actor,now):
 old=profile(c,uid);value['equivalence']=status(value)
 if status(old)!=value['equivalence']:value['equivalence_confirmed_by']=actor;value['equivalence_confirmed_at']=now
 else:
  for key in ('equivalence_confirmed_by','equivalence_confirmed_at'):
   if key in old:value[key]=old[key]
 return value

def rate_for(vat,subject):
 if subject!='yes':return 0
 rates={'21':5.2,'10':1.4,'4':0.5,'0':0}
 key=str(Decimal(str(vat)).normalize())
 if Decimal(str(vat))==10:key='10'
 if Decimal(str(vat))==0:key='0'
 require(key in rates,'Tipo de IVA sin recargo configurado.')
 return rates[key]
def terms(profile,vat):return {'equivalence':status(profile),'equivalence_percent':rate_for(vat,status(profile))}

def shipping_net(o):
 t=json.loads(o['terms']) if isinstance(o['terms'],str) else o['terms']
 if t.get('taxes') is not None:return t['taxes']['shipping_net']
 return int((Decimal(o['shipping'])/(1+Decimal(str(t['vat_percent']))/100)).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def calculate(net,shipnet,t,shipping_vat=None,goods_vat=None):
 vat=portion(net,t['vat_percent']) if goods_vat is None else goods_vat;shipvat=portion(shipnet,t['vat_percent']) if shipping_vat is None else shipping_vat;rate=t.get('equivalence_percent',0)
 recargo=portion(net,rate);shiprecargo=portion(shipnet,rate)
 goods=net+vat+recargo;shipping=shipnet+shipvat+shiprecargo
 tax={'shipping_net':shipnet,'shipping_vat':shipvat,'goods_surcharge':recargo,'shipping_surcharge':shiprecargo,'surcharge':recargo+shiprecargo,'surcharge_percent':rate,'full_net':net+shipnet,'full_vat':vat+shipvat}
 return dict(net=net,vat=vat,goods=goods,shipping=shipping,total=goods+shipping,deposit=portion(goods,t['deposit_percent']),taxes=tax)
def put(t,v):t['taxes']=v['taxes'];return t

def breakdown(o):
 t=json.loads(o['terms']) if isinstance(o['terms'],str) else o['terms']
 if 'taxes' in t:return t['taxes']
 n=shipping_net(o)
 return {'shipping_net':n,'shipping_vat':o['shipping']-n,'goods_surcharge':0,'shipping_surcharge':0,'surcharge':0,'surcharge_percent':0,'full_net':o['net']+n,'full_vat':o['total']-o['net']-n}
def document_guard(c,o):
 t=json.loads(o['terms']);current=status(profile(c,o['user_id']))
 require(current=='pending' or (current=='yes')==(t.get('equivalence')=='yes'),'El recargo de la ficha del cliente no coincide con el pedido. Revisa y actualiza el recargo del pedido antes de facturar.')

def fingerprint(o,p):return hashlib.sha256(json.dumps([dict(o),p],sort_keys=True).encode()).hexdigest()
def prepare(s,c,d):
 o=s.order(c,d.get('order_id'));t=json.loads(o['terms']);p=profile(c,o['user_id'])
 require(o['state'] in ('quoted','reserved','awaiting_payment','paid','fulfilled'),'La operación está cerrada.')
 require(status(p)!='pending','Confirma primero el recargo en la ficha del cliente.')
 require(not t.get('external_invoice') and not c.execute("SELECT 1 FROM invoices WHERE order_id=? AND state='issued'",(o['id'],)).fetchone(),'La operación ya tiene factura emitida; no se puede recalcular desde aquí.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open')",(o['id'],)).fetchone(),'Hay un pago en curso. Resuélvelo antes de cambiar el total.')
 updated=dict(t,**terms(p,t['vat_percent']));v=calculate(o['net'],shipping_net(o),updated,breakdown(o)['shipping_vat'],o['vat'])
 require(v['total']>=o['paid'],'El nuevo total es inferior a lo cobrado; requiere resolver el reembolso.')
 return o,p,updated,dict(v,previous_total=o['total'],paid=o['paid'],balance=v['total']-o['paid'],version=fingerprint(o,p))
def preview(s,token,d):
 with s.tx() as c:s.user(c,token,True);return prepare(s,c,d)[3]
def apply(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);o,p,t,v=prepare(s,c,d)
  require(d.get('version')==v['version'],'El pedido o la ficha ha cambiado. Revisa el total de nuevo.')
  put(t,v)
  if t.get('fiscal_snapshot'):t['fiscal_snapshot']=dict(t['fiscal_snapshot'],equivalence=status(p))
  state=o['state']
  if state=='fulfilled' and v['balance']>0:t['equivalence_balance']=True
  if state=='paid' and v['balance']>0:state='reserved';t['stock_sold_before_tax_update']=True
  if v['balance']==0 and o['paid']>0 and state in ('reserved','awaiting_payment'):
   state='paid';c.execute("UPDATE stock SET state='sold' WHERE order_id=?",(o['id'],));c.execute('UPDATE orders SET deadline=NULL,pickup_deadline=? WHERE id=?',(s.clock()+t['pickup_days']*86400 if o['delivery']!='shipping' else None,o['id']))
  c.execute('UPDATE orders SET vat=?,goods=?,shipping=?,total=?,deposit=?,terms=?,state=? WHERE id=?',(v['vat'],v['goods'],v['shipping'],v['total'],v['deposit'],json.dumps(t),state,o['id']))
  s.audit(c,a['id'],'equivalence_updated',o['id'],{'before':dict(o),'after':v,'profile_status':status(p)})
  return s.export_order(c,s.order(c,o['id']))
