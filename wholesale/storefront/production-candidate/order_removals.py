"""Admin-only removal of uncollected, unpaid and uninvoiced order lines."""
import json,hashlib
import equivalence as eq
from commerce import require,RuleError
from order_additions import eligible,version

def can_remove(s,c,o):
 try:
  eligible(s,c,o)
  items=json.loads(o['items'])
  if not items:return False
  return any(c.execute("SELECT 1 FROM stock WHERE code=? AND order_id=? AND state IN ('reserved','checkout')",(i['code'],o['id'])).fetchone() for i in items)
 except RuleError:return False

def read(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);o=s.order(c,d.get('order_id'));blocked=''
  try:eligible(s,c,o)
  except RuleError as e:blocked=str(e).replace('ampliar','modificar').replace('ampliación','modificación').replace('amplían','modifican')
  return dict(order=s.export_order(c,o),version=version(o),blocked=blocked,shipping_net=eq.shipping_net(o))

def quote(s,c,d):
 o=s.order(c,d.get('order_id'));eligible(s,c,o)
 require(d.get('version')==version(o),'El pedido ha cambiado. Vuelve a abrir el editor.')
 codes=d.get('codes');old=json.loads(o['items'])
 require(isinstance(codes,list) and codes and all(isinstance(x,str) for x in codes) and len(codes)==len(set(codes)),'Selecciona pallets distintos.')
 require(set(codes)<{i['code'] for i in old},'Conserva al menos un pallet. Para quitar todos utiliza Eliminar pedido.')
 for code in codes:
  r=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone()
  require(r and r['order_id']==o['id'] and r['state'] in ('reserved','checkout'),'La disponibilidad de '+code+' ha cambiado.')
 shipping=d.get('shipping_net')
 require(type(shipping)==int and 0<=shipping<=100000000,'Revisa el transporte sin IVA.')
 require(o['delivery']=='shipping' or shipping==0,'Esta operación no tiene transporte contratado.')
 terms=json.loads(o['terms']);items=[i for i in old if i['code'] not in codes]
 totals=eq.calculate(sum(i['price'] for i in items),shipping,terms)
 return o,dict(totals,items=items,removed=[i for i in old if i['code'] in codes],previous_total=o['total'])

def preview(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);return quote(s,c,d)[1]

def apply(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True)
  c.execute('CREATE TABLE IF NOT EXISTS order_removals(actor TEXT,request_key TEXT, fingerprint TEXT,order_id TEXT,PRIMARY KEY(actor,request_key))')
  key=d.get('request_key');require(isinstance(key,str) and 12<=len(key)<=100,'Solicitud no válida.')
  fingerprint=hashlib.sha256(json.dumps(d,sort_keys=True).encode()).hexdigest()
  prior=c.execute('SELECT * FROM order_removals WHERE actor=? AND request_key=?',(a['id'],key)).fetchone()
  if prior:
   require(prior['fingerprint']==fingerprint,'La solicitud ya se usó para otro cambio.')
   return {'order':s.export_order(c,s.order(c,prior['order_id'])),'duplicate':True}
  o,v=quote(s,c,d);require(d.get('expected')==v,'El importe ha cambiado. Revisa de nuevo el total.')
  terms=json.loads(o['terms']);terms['last_removal_at']=s.clock()
  if terms.get('manual'):terms['manual_items']=v['items']
  eq.put(terms,v)
  c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,shipping=?,total=?,deposit=?,terms=? WHERE id=?',(json.dumps(v['items']),v['net'],v['vat'],v['goods'],v['shipping'],v['total'],v['deposit'],json.dumps(terms),o['id']))
  for i in v['removed']:c.execute("UPDATE stock SET state='available',order_id=NULL WHERE code=? AND order_id=?",(i['code'],o['id']))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='order_offers'").fetchone():c.execute('UPDATE order_offers SET expires=MIN(expires,?) WHERE order_id=? AND applied IS NULL',(s.clock(),o['id']))
  c.execute('INSERT INTO order_removals VALUES (?,?,?,?)',(a['id'],key,fingerprint,o['id']))
  s.audit(c,a['id'],'order_pallets_removed',o['id'],{'administrator':a['name'],'before_items':json.loads(o['items']),'after':v,'request_key':key})
  return {'order':s.export_order(c,s.order(c,o['id'])),'duplicate':False}
