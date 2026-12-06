"""Shared pallet inventory. Durable claims plus a SQLite outbox, fail closed.
A claim may outlive a rolled-back local order; it must never auto-expire.
Reconciliation must investigate orphan claims before explicitly releasing them.
"""
import json
from decimal import Decimal, ROUND_HALF_UP
from contextlib import contextmanager

class InventoryError(ValueError): pass

def cents(value):
 return int((Decimal(str(value))*100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))

class Inventory:
 def __init__(self,connect,namespace):
  if not namespace or len(namespace)>64:raise ValueError('Invalid inventory namespace')
  self.connect,self.namespace=connect,namespace
 @contextmanager
 def tx(self):
  c=self.connect();q=c.cursor(dictionary=True)
  try:
   c.start_transaction();yield q;c.commit()
  except Exception:c.rollback();raise
  finally:q.close();c.close()
 def snapshot(self):
  with self.tx() as q:
   q.execute('SELECT b.code,b.name,p.packets,b.precio_final,b.status,b.units,b.show_pallet,b.finalized,b.reservado_para,b.fecha_reserva,h.namespace,h.owner,h.state AS claim_state FROM boxes b LEFT JOIN storefront_claims h ON h.code=b.code LEFT JOIN box_envelope_data p ON p.code=b.code')
   return q.fetchall()
 def acquire(self,items):
  """All-or-none purchase gate. Price and availability checked under row lock."""
  with self.tx() as q:
   for item in sorted(items,key=lambda r:r['code']):
    q.execute('SELECT * FROM boxes WHERE code=%s FOR UPDATE',(item['code'],));b=q.fetchone()
    if not b:raise InventoryError('Pallet inexistente: '+item['code'])
    q.execute('SELECT * FROM storefront_claims WHERE code=%s',(item['code'],));h=q.fetchone()
    if h:
     if h['namespace']==self.namespace and h['owner']==item['owner']:continue
     raise InventoryError('El pallet ya está reservado: '+item['code'])
    external=item.get('reservation_owner')
    allowed=b['status'] in (('Reservado','Vendido') if item.get('collected_reservation') else ('Reservado',)) and b['reservado_para']==external if external else b['status']=='Disponible'
    if not allowed or (not b['show_pallet'] and not (external and item.get('collected_reservation'))) or b['finalized'] or not b['units']:
     raise InventoryError('El pallet ya no está disponible: '+item['code'])
    if b['precio_final'] is None or cents(b['precio_final'])!=item['price']:
     raise InventoryError('Ha cambiado el precio del pallet. Revisa el pedido: '+item['code'])
    q.execute("INSERT INTO storefront_claims(code,namespace,owner,state) VALUES (%s,%s,%s,'reserved')",(item['code'],self.namespace,item['owner']))
    q.execute("UPDATE boxes SET status='Reservado',reservado_para=%s,reservado_por='Tienda online',fecha_reserva=COALESCE(fecha_reserva,CURRENT_DATE) WHERE code=%s",(item['owner'],item['code']))
 def apply(self,actions):
  with self.tx() as q:
   for a in sorted(actions,key=lambda r:r['code']):
    if a['state']=='retire':
     from pallet_admin import move_tx
     move_tx(self,q,a['admin'],a['request'],a['stamp'],release_owner=a['owner']);continue
    q.execute('SELECT * FROM boxes WHERE code=%s FOR UPDATE',(a['code'],));b=q.fetchone()
    if not b:raise InventoryError('Falta pallet al conciliar: '+a['code'])
    q.execute('SELECT * FROM storefront_claims WHERE code=%s',(a['code'],));h=q.fetchone()
    if not h:
     if a['state']=='release':continue # Retried release never changes a later manual sale.
     raise InventoryError('Falta bloqueo del pedido: '+a['code'])
    if h['namespace']!=self.namespace or h['owner']!=a['owner']:
     if a['state']=='release':continue # Replay must not release a subsequent owner's claim.
     raise InventoryError('El bloqueo pertenece a otro pedido: '+a['code'])
    if a['state']=='release':
     if h['state']=='sold':raise InventoryError('No se libera una venta confirmada.')
     q.execute('DELETE FROM storefront_claims WHERE code=%s',(a['code'],))
     q.execute("UPDATE boxes SET status='Disponible',reservado_para=NULL,reservado_por=NULL,fecha_reserva=NULL WHERE code=%s",(a['code'],))
    elif a['state']=='sold':
     q.execute("UPDATE storefront_claims SET state='sold' WHERE code=%s",(a['code'],))
     q.execute("UPDATE boxes SET status='Vendido',fecha_venta=COALESCE(fecha_venta,CURRENT_DATE) WHERE code=%s",(a['code'],))
    elif a['state']!='reserved':raise InventoryError('Estado de inventario no válido.')
 def sync(self,c):
  snapshot=self.snapshot()
  c.execute('CREATE TABLE IF NOT EXISTS inventory_envelopes(code TEXT PRIMARY KEY,name TEXT,packets INTEGER)')
  c.execute('DELETE FROM inventory_envelopes')
  c.executemany('INSERT INTO inventory_envelopes VALUES (?,?,?)',[(b['code'],b['name'],b.get('packets')) for b in snapshot])
  c.execute('CREATE TABLE IF NOT EXISTS inventory_units(code TEXT PRIMARY KEY,units INTEGER)')
  c.execute('DELETE FROM inventory_units')
  c.executemany('INSERT INTO inventory_units VALUES (?,?)',[(b['code'],b['units']) for b in snapshot])
  c.execute("UPDATE stock SET state='external_reserved' WHERE order_id IS NULL")
  for b in snapshot:
   local=c.execute('SELECT * FROM stock WHERE code=?',(b['code'],)).fetchone()
   # Local ownership is only valid while backed by the exact shared claim.
   if local and local['order_id']:
    if b['namespace']!=self.namespace or b['owner']!=local['order_id']:
     raise InventoryError('Pedido e inventario requieren conciliación: '+b['code'])
    continue
   available=b['status']=='Disponible' and not b['owner'] and b['show_pallet'] and not b['finalized'] and b['units'] and b['precio_final'] is not None
   state='available' if available else 'external_sold' if b['status']=='Vendido' else 'external_reserved'
   c.execute('INSERT INTO stock(code,name,price,source_status,state,order_id) VALUES (?,?,?,?,?,NULL) ON CONFLICT(code) DO UPDATE SET name=excluded.name,price=excluded.price,source_status=excluded.source_status,state=excluded.state', (b['code'],b['name'],cents(b['precio_final'] or 0),b['status'],state))
 def drain(self,c):
  for row in c.execute('SELECT id,payload FROM inventory_outbox ORDER BY id').fetchall():
   self.apply(json.loads(row['payload']))
   c.execute('DELETE FROM inventory_outbox WHERE id=?',(row['id'],))
 def stage(self,c,before):
  acquire=[];actions=[]
  for r in c.execute('SELECT * FROM stock'):
   old=before.get(r['code']);old_owner=old['order_id'] if old else None
   owner=r['order_id']
   if r['state']=='external_sold' and old and old['state']=='available':
    raise InventoryError('Registra la venta manual en el inventario compartido.')
   if owner and owner!=old_owner:
    item={'code':r['code'],'owner':owner,'price':r['price']}
    order=c.execute('SELECT terms FROM orders WHERE id=?',(owner,)).fetchone();terms=json.loads(order['terms'])
    if terms.get('manual'):
     original=next(x for x in terms['manual_items'] if x['code']==r['code'])
     item.update(price=original['catalog_price'],reservation_owner=original['reservation_owner'])
    if terms.get('source_reservation') and terms.get('historical_collection'):
     # Permission is derived from stored reservation metadata, never client input.
     from pending_reservations import collection
     link=c.execute('SELECT codes FROM pending_reservation_splits WHERE reservation_id=? AND order_id=?',(terms['source_reservation'],owner)).fetchone()
     saved=collection(c,terms['source_reservation'],json.loads(link[0])) if link else None
     item['collected_reservation']=bool(saved and saved==terms['historical_collection'] and link and r['code'] in json.loads(link[0]))
    acquire.append(item)
   if owner and (not old or r['state']!=old['state'] or owner!=old_owner):
    actions.append({'code':r['code'],'owner':owner,'state':'sold' if r['state']=='sold' else 'reserved'})
   if old_owner and not owner:
    intent=None
    if c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='stock_retirement_intents'").fetchone():intent=c.execute('SELECT payload FROM stock_retirement_intents WHERE code=?',(r['code'],)).fetchone()
    if intent:
     action=json.loads(intent['payload'])
     if action['owner']!=old_owner or r['state']!='external_sold':raise InventoryError('Retirada de inventario incoherente.')
     actions.append(action);c.execute('DELETE FROM stock_retirement_intents WHERE code=?',(r['code'],))
    else:actions.append({'code':r['code'],'owner':old_owner,'state':'release'})
  if acquire:self.acquire(acquire)
  if actions:c.execute('INSERT INTO inventory_outbox(payload) VALUES (?)',(json.dumps(actions),))
