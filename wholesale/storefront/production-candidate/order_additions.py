import pallet_visibility
"""Customer-owned and administrative additions to unpaid, uninvoiced orders."""
import equivalence as eq
import hashlib,json
from commerce import require,portion,RuleError

def schema(c):
 c.execute('CREATE TABLE IF NOT EXISTS order_additions(actor TEXT NOT NULL,request_key TEXT NOT NULL,order_id TEXT NOT NULL,fingerprint TEXT NOT NULL,payload TEXT NOT NULL,created INTEGER NOT NULL,PRIMARY KEY(actor,request_key))')
def version(o):return hashlib.sha256(json.dumps(dict(o),sort_keys=True).encode()).hexdigest()
def eligible(s,c,o):
 require(not json.loads(o['terms']).get('warehouse_departures'),'El pedido tiene salidas de almacén registradas; no admite esta modificación.')
 require(o['state'] in ('reserved','awaiting_payment') and o['mode'] in ('purchase','deposit','vip'),'Solo se pueden ampliar pedidos o reservas abiertos.')
 require(o['paid']==0 and not c.execute('SELECT 1 FROM receipts WHERE order_id=?',(o['id'],)).fetchone(),'Este pedido tiene cobros. Inicialmente solo se amplían pedidos sin cobros ni facturas.')
 require(not c.execute('SELECT 1 FROM invoices WHERE order_id=?',(o['id'],)).fetchone() and not json.loads(o['terms']).get('external_invoice'),'El pedido tiene facturas; no admite ampliación.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open','paid')",(o['id'],)).fetchone(),'Hay un pago en curso o confirmado. Espera a que se resuelva antes de ampliar el pedido.')
 require(o['deadline'] is None or o['deadline']>s.clock(),'La reserva ha vencido.')
 require(json.loads(o['terms']).get('prices_include_vat') is False,'Este pedido requiere revisión de precios por administración.')
 owner=c.execute('SELECT * FROM users WHERE id=?',(o['user_id'],)).fetchone()
 require(o['mode']!='vip' or owner['vip'],'El cliente ya no tiene autorización VIP. Revisa su ficha.')
 return owner

def options(s,token,d):
 with s.tx() as c:
  s.sweep(c);s.abandon_unstarted(c);u=s.user(c,token);uid=d.get('client_id') or u['id'];require(u['role']=='admin' or uid==u['id'],'No puedes consultar pedidos de otro cliente.')
  rows=[]
  for o in c.execute('SELECT * FROM orders WHERE user_id=? ORDER BY created DESC',(uid,)).fetchall():
   blocked=''
   try:eligible(s,c,o)
   except RuleError as error:blocked=str(error)
   rows.append(dict(id=o['id'],total=o['total'],state=o['state'],count=len(json.loads(o['items'])),blocked=blocked))
  return {'orders':rows}
def read(s,token,d):
 with s.tx() as c:
  s.sweep(c);s.abandon_unstarted(c);u=s.user(c,token);o=s.order(c,d.get('order_id'),u);blocked=''
  try:eligible(s,c,o)
  except RuleError as error:blocked=str(error)
  stock=[] if blocked else [dict(r) for r in c.execute("SELECT code,name,price FROM stock WHERE state='available' AND order_id IS NULL AND price>0 ORDER BY code")]
  return dict(order=s.export_order(c,o),version=version(o),blocked=blocked,stock=stock if u['role']=='admin' else [r for r in stock if r['code'] not in pallet_visibility.hidden(c)],admin=u['role']=='admin')
def quote(s,c,u,d):
 o=s.order(c,d.get('order_id'),u);owner=eligible(s,c,o);require(d.get('version')==version(o),'El pedido ha cambiado. Cierra el editor y vuelve a abrirlo.')
 codes=d.get('codes');require(isinstance(codes,list) and 1<=len(codes)<=1000 and all(isinstance(x,str) for x in codes) and len(codes)==len(set(codes)),'Selecciona pallets distintos.')
 old=json.loads(o['items']);require(not set(codes)&{i['code'] for i in old},'Uno de los pallets ya pertenece al pedido.');require(len(old)+len(codes)<=1000,'Demasiados pallets para un pedido.')
 terms=json.loads(o['terms']);cfg=s.settings(c)
 # The public reservation cap does not limit an authenticated administrator.
 if u['role']!='admin' and o['mode']=='deposit' and not owner['vip']:
  used=sum(len(json.loads(r['items'])) for r in c.execute("SELECT items FROM orders WHERE user_id=? AND mode='deposit' AND state IN ('reserved','awaiting_payment')",(owner['id'],)))
  require(used+len(codes)<=cfg['normal_pallet_limit'],'Superas el máximo de pallets reservados para este cliente.')
 units={r['code']:r['units'] for r in c.execute('SELECT * FROM inventory_units')} if s.inventory else {r['code']:r.get('total_units') for r in json.loads(s.catalog.read_text())}
 added=[]
 for code in codes:
  require(u['role']=='admin' or code not in pallet_visibility.hidden(c),'El pallet '+code+' no está disponible en la tienda.')
  stock=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone();require(stock and stock['state']=='available' and not stock['order_id'],'El pallet '+code+' ya no está disponible.');require(stock['price']>0,'El precio del pallet requiere revisión.')
  item=dict(code=code,name=stock['name'],price=stock['price'],units=units.get(code))
  if terms.get('manual'):item.update(catalog_price=stock['price'],agreed_price=stock['price'],discount=0,reservation_owner='')
  added.append(item)
 items=old+added;net=sum(i['price'] for i in items);vat=portion(net,terms['vat_percent']);goods=net+vat
 shipping_delta=s.tariff(c,o['postcode'],len(added),terms) if o['delivery']=='shipping' else 0
 shipping=o['shipping']+shipping_delta;total=goods+shipping
 extra_net=eq.shipping_net({'shipping':shipping_delta,'terms':dict(vat_percent=terms['vat_percent'])})
 v=eq.calculate(net,eq.shipping_net(o)+extra_net,terms,eq.breakdown(o)['shipping_vat']+shipping_delta-extra_net)
 return o,dict(v,added=added,items=items,shipping_delta=v['shipping']-o['shipping'],previous_total=o['total'],paid=0,balance=v['total'])
def preview(s,token,d):
 with s.tx() as c:
  s.sweep(c);s.abandon_unstarted(c);u=s.user(c,token);_,result=quote(s,c,u,d);return result

def add(s,token,d):
 with s.tx() as c:
  s.sweep(c);s.abandon_unstarted(c);u=s.user(c,token);schema(c);key=d.get('request_key');require(isinstance(key,str) and 12<=len(key)<=100,'Identificador de operación no válido.')
  fingerprint=hashlib.sha256(json.dumps({k:d.get(k) for k in ('order_id','version','codes','expected')},sort_keys=True).encode()).hexdigest()
  prior=c.execute('SELECT * FROM order_additions WHERE actor=? AND request_key=?',(u['id'],key)).fetchone()
  if prior:
   require(prior['fingerprint']==fingerprint,'La solicitud ya se utilizó para otra ampliación.');return {'order':s.export_order(c,s.order(c,prior['order_id'],u)),'duplicate':True}
  o,result=quote(s,c,u,d);require(d.get('expected')==result,'El precio o el transporte han cambiado. Vuelve a revisar el total antes de confirmar.')
  reason=d.get('reason','');require(isinstance(reason,str) and 3<=len(reason.strip())<=500,'Indica el motivo de la ampliación.');terms=json.loads(o['terms'])
  if terms.get('manual'):terms['manual_items']=result['items']
  if o['state']=='awaiting_payment':terms['price_agreed_at']=s.clock()
  terms['last_addition_at']=s.clock();eq.put(terms,result)
  c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,shipping=?,total=?,deposit=?,terms=? WHERE id=?',(json.dumps(result['items']),result['net'],result['vat'],result['goods'],result['shipping'],result['total'],result['deposit'],json.dumps(terms),o['id']))
  for item in result['added']:c.execute('UPDATE stock SET state=?,order_id=? WHERE code=?',('reserved' if o['state']=='reserved' else 'checkout',o['id'],item['code']))
  c.execute('INSERT INTO order_additions VALUES (?,?,?,?,?,?)',(u['id'],key,o['id'],fingerprint,json.dumps(result),s.clock()))
  s.audit(c,u['id'],'order_pallets_added',o['id'],dict(reason=reason,request_key=key,before_items=json.loads(o['items']),previous_total=o['total'],after=result,source='admin' if u['role']=='admin' else 'customer'))
  return {'order':s.export_order(c,s.order(c,o['id'])),'duplicate':False}
