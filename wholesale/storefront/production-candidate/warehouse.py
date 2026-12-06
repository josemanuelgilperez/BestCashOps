"""Physical departure and collection maturity, independent of receipts."""
import json
from datetime import date, datetime, time
from zoneinfo import ZoneInfo

def terms(o):
 return json.loads(o['terms']) if isinstance(o['terms'],str) else o['terms']
def departed(o):return terms(o).get('warehouse_departures',{})
def complete(o):
 items=json.loads(o['items']) if isinstance(o['items'],str) else o['items']
 return bool(items) and {i['code'] for i in items} <= set(departed(o))
def due_date(value):
 from commerce import require
 try:
  day=date.fromisoformat(value)
  return int(datetime.combine(day,time(23,59,59),ZoneInfo('Europe/Madrid')).timestamp())
 except (ValueError,TypeError):require(False,'Indica una fecha válida de vencimiento del cobro.')
def record(s,c,a,o,d):
 from commerce import require
 require(o['mode']!='quote' and o['state'] in ('awaiting_payment','reserved','paid','fulfilled'),'Este pedido no admite salidas.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open')",(o['id'],)).fetchone(),'Resuelve el pago de Stripe en curso antes de registrar la salida.')
 t=terms(o);items=json.loads(o['items']);allcodes={i['code'] for i in items};old=dict(departed(o));codes=d.get('codes')
 require(isinstance(codes,list) and bool(codes) and all(isinstance(code,str) for code in codes) and len(codes)==len(set(codes)) and set(codes)<=allcodes,'Selecciona los pallets que salen del almacén.')
 when=d.get('departed_at',s.clock());require(type(when)==int and o['created']<=when<=s.clock(),'La salida debe estar entre la creación del pedido y ahora.')
 due=t.get('payment_due_at')
 if o['paid']<o['total']:
  due=due_date(d['payment_due_date']) if d.get('payment_due_date') else due
  require(due is not None and due>=when,'Indica el vencimiento del cobro, igual o posterior a la salida.')
 for code in codes:
  stock=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone()
  require(stock is not None and stock['order_id']==o['id'] and stock['state'] in ('reserved','checkout','sold'),'El pallet '+code+' no está vinculado a este pedido; revisa el inventario.')
  if code not in old:old[code]={'departed_at':when,'actor':a['id'],'delivery':o['delivery']}
  c.execute("UPDATE stock SET state='sold' WHERE code=? AND order_id=?",(code,o['id']))
 t['warehouse_departures']=old
 if due is not None:t['payment_due_at']=due
 full=allcodes<=set(old)
 c.execute('UPDATE orders SET terms=?,state=?,deadline=NULL,pickup_deadline=NULL WHERE id=?',(json.dumps(t),'fulfilled' if full else 'paid' if o['paid']==o['total'] else 'reserved',o['id']))
 s.audit(c,a['id'],'warehouse_departure',o['id'],{'codes':codes,'departed_at':when,'payment_due_at':due,'previous':departed(o)})
def set_due(s,c,a,o,d):
 from commerce import require
 require(bool(departed(o)) or o['state']=='fulfilled','Registra primero la salida del almacén.')
 require(o['paid']<o['total'],'El pedido ya está pagado.')
 t=terms(o);due=due_date(d.get('payment_due_date'));t['payment_due_at']=due
 c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(t),o['id']))
def preserve(c,o):
 """Keep physical departure after any receipt without marking unpaid items paid."""
 codes=departed(o)
 if not codes:return
 for code in codes:c.execute("UPDATE stock SET state='sold' WHERE code=? AND order_id=?",(code,o['id']))
 c.execute('UPDATE orders SET deadline=NULL,pickup_deadline=NULL WHERE id=?',(o['id'],))
 if complete(o):c.execute("UPDATE orders SET state='fulfilled' WHERE id=?",(o['id'],))
