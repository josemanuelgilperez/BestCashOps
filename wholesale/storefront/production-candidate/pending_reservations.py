"""Administrative reservations awaiting commercial details, not zero-value sales."""
import json
from commerce import require

def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS pending_reservations(id TEXT PRIMARY KEY,user_id TEXT NOT NULL REFERENCES users(id),codes TEXT NOT NULL,created INTEGER NOT NULL,author TEXT NOT NULL,notes TEXT NOT NULL,order_id TEXT)')

 c.execute('CREATE TABLE IF NOT EXISTS pending_reservation_context(reservation_id TEXT PRIMARY KEY REFERENCES pending_reservations(id),payload TEXT NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS pending_reservation_splits(reservation_id TEXT NOT NULL REFERENCES pending_reservations(id),order_id TEXT PRIMARY KEY REFERENCES orders(id),codes TEXT NOT NULL,created INTEGER NOT NULL,actor TEXT NOT NULL)')

def context(c,identity):
 row=c.execute('SELECT payload FROM pending_reservation_context WHERE reservation_id=?',(identity,)).fetchone()
 return json.loads(row[0]) if row else {}

def collection(c,identity,codes):
 saved=context(c,identity)
 if saved.get('historical_collection'):return saved['historical_collection']
 received=saved.get('collected_codes',{})
 matched=[code for code in codes if code in received]
 require(not matched or len(matched)==len(codes),'Separa los pallets ya recogidos de los pendientes de entregar para conservar correctamente cada estado.')
 if matched:return {'collected':True,'collected_at':None,'payment_status':'unverified','pallets':{code:received[code] for code in matched}}
 return None

def listing(s,c):
 from distributors import client_dist
 inventory={r['code']:r for r in s.inventory.snapshot()} if s.inventory else {}
 result=[]
 for r in c.execute('SELECT p.*,u.name FROM pending_reservations p JOIN users u ON u.id=p.user_id WHERE p.order_id IS NULL ORDER BY p.created DESC,p.id'):
  codes=json.loads(r['codes']);items=[];issues=[];saved=context(c,r['id'])
  profile=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(r['user_id'],)).fetchone();fiscal_name=json.loads(profile[0]).get('name','') if profile else '';label=r['name']+(' · '+fiscal_name if fiscal_name and fiscal_name!=r['name'] else '')
  for code in codes:
   stock=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone();external=inventory.get(code)
   collected=collection(c,r['id'],[code])
   if not stock or stock['order_id'] or stock['state'] not in (('external_reserved','external_sold') if collected else ('external_reserved',)):issues.append(code)
   items.append({'collected':bool(collected),'code':code,'name':stock['name'] if stock else code,'price':saved.get('agreed_prices',{}).get(code),'catalog_price':stock['price'] if stock else None,'reservation_owner':external.get('reservado_para','') if external else ''})
  result.append({'id':r['id'],'user_id':r['user_id'],'client_name':label,'state':'reserved','mode':'deposit','delivery':'pending','created':r['created'],'deadline':None,'items':items,'net':None,'vat':None,'goods':None,'shipping':None,'total':None,'paid':0,'balance':None,'terms':{'manual':True,'incomplete_reservation':True,'notes':r['notes'],'max_order_total':saved.get('max_order_total'),'historical_collection':context(c,r['id']).get('historical_collection')},'manual_creator':{'name':r['author'],'created_at':r['created']},'distributor':client_dist(c,r['user_id']),'availability_issues':issues,'split_orders':[dict(x,codes=json.loads(x['codes'])) for x in c.execute('SELECT order_id,codes,created,actor FROM pending_reservation_splits WHERE reservation_id=? ORDER BY created,order_id',(r['id'],))]})
 return result

def validate(c,d):
 identity=d.get('pending_reservation_id')
 if not identity:return None
 r=c.execute('SELECT * FROM pending_reservations WHERE id=?',(identity,)).fetchone()
 require(r and not r['order_id'],'La reserva ya se ha completado o no existe.')
 require(r['user_id']==d.get('client_id'),'La reserva pertenece a otro cliente.')
 require(d.get('mode')=='deposit','Completa esta operación como Reserva Manual.')
 items=d.get('items');require(isinstance(items,list) and items and all(isinstance(i,dict) and isinstance(i.get('code'),str) for i in items),'Selecciona los pallets de la reserva.')
 codes=[i['code'] for i in items]
 require(len(codes)==len(set(codes)) and set(codes)<=set(json.loads(r['codes'])),'Algún pallet ya se ha separado o no pertenece a esta reserva. Actualiza y revisa la selección.')
 if collection(c,identity,codes):
  require(d.get('delivery')=='pickup','Esta mercancía ya fue recogida; no admite otro envío.')
 require(not d.get('external_invoice'),'No asocies una factura anterior al nuevo grupo de pallets.')
 return identity

def bind(c,identity,order_id):
 if not identity:return
 order=c.execute('SELECT * FROM orders WHERE id=?',(order_id,)).fetchone()
 require(order,'Pedido no encontrado.')
 selected=[i['code'] for i in json.loads(order['items'])]
 row=c.execute('SELECT * FROM pending_reservations WHERE id=?',(identity,)).fetchone()
 require(row and not row['order_id'] and row['user_id']==order['user_id'],'La reserva ha cambiado.')
 codes=json.loads(row['codes']);require(set(selected)<=set(codes),'Los pallets ya se han separado de esta reserva.')
 remaining=[code for code in codes if code not in selected]
 terms=json.loads(order['terms'])
 c.execute('INSERT INTO pending_reservation_splits VALUES (?,?,?,?,?)',(identity,order_id,json.dumps(selected),terms['split_at'],terms['created_by']))
 c.execute('UPDATE pending_reservations SET codes=?,order_id=? WHERE id=?',(json.dumps(remaining),None if remaining else order_id,identity))


def check_total(c,identity,total):
 if not identity:return
 limit=context(c,identity).get('max_order_total')
 if limit is not None:
  require(type(total)==int and total<=limit,'Este grupo no puede superar '+format(limit/100,'.2f')+' € con impuestos y transporte. Ajusta los precios o selecciona menos pallets.')
