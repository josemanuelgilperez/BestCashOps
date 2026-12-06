"""Admin-only saved packet proposals; immutable prices, dynamic availability."""
import json,secrets,hashlib,sqlite3,threading,re
from decimal import Decimal
from commerce import require,cents,portion
import packet_store,envelope_optimizer,envelope_costs
CALC_LOCK=threading.Lock()
def envelope_type(item):
 match=re.search(r'\bTIPO\s*([AB])\b',str(item.get('name','')),re.I)
 return match.group(1).upper() if match else None
def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS envelope_proposals(id TEXT PRIMARY KEY,created INTEGER NOT NULL,actor TEXT NOT NULL,author TEXT NOT NULL,payload TEXT NOT NULL,client_id TEXT,chosen INTEGER,draft_id TEXT UNIQUE,order_id TEXT)')
 c.execute('CREATE TABLE IF NOT EXISTS envelope_archives(id TEXT PRIMARY KEY,action TEXT NOT NULL,actor TEXT NOT NULL,created INTEGER NOT NULL,replacement TEXT)')
def is_available(r,local):
 return bool(r['status']=='Disponible' and not r['owner'] and r['show_pallet'] and not r['finalized'] and r['units'] and r['precio_final'] is not None and local and local['state']=='available' and not local['order_id'])

def available_table(s,token):
 """Current admin inventory, including available pallets with incomplete metrics."""
 with s.tx() as c:
  s.user(c,token,True)
  require(s.inventory is not None,'La tabla requiere conexión al inventario.')
  items=[]
  for r in packet_store.snapshot(s.inventory):
   local=c.execute('SELECT state,order_id FROM stock WHERE code=?',(r['code'],)).fetchone()
   if not is_available(r,local):continue
   issues=[]
   if not r['packets']:issues.append('Falta número de sobres')
   if r['cost'] is None or r['cost']<=0:issues.append('Falta coste de origen verificado')
   items.append({'code':r['code'],'name':r['name'],'packets':r['packets'],
    'units':r['units'],'cost':None if r['cost'] is None else cents(r['cost']),
    'pvp':None if r['pvp_total'] is None else cents(r['pvp_total']),
    'catalog_price':cents(r['precio_final']),'source':r['source'] or '',
    'updated_at':str(r['updated_at']) if r['updated_at'] else None,
    'calculable':not issues,'issues':issues})
  return {'items':items,'checked_at':s.clock()}

def stock(s,c):
 require(s.inventory is not None,'El cálculo requiere conexión al inventario.')
 rows=packet_store.snapshot(s.inventory);valid=[];missing=[]
 for r in rows:
  local=c.execute('SELECT state,order_id FROM stock WHERE code=?',(r['code'],)).fetchone()
  available=is_available(r,local)
  if not r['packets']:
   missing.append({'code':r['code'],'status':r['status'],'available':available});continue
  if not available:continue
  if r['cost'] is None or r['cost']<=0:missing.append({'code':r['code'],'status':'Falta coste de origen verificado','available':True});continue
  item={'code':r['code'],'name':r['name'],'packets':r['packets'],'cost':cents(r['cost']),'pvp':cents(r['pvp_total'] or 0),'catalog_price':cents(r['precio_final']),'source':r['source'],'source_hash':r['source_hash'],'updated_at':str(r['updated_at']),'cost_source':r.get('cost_source'),'cost_source_hash':r.get('cost_source_hash')}
  item['fingerprint']=hashlib.sha256(json.dumps(item,sort_keys=True).encode()).hexdigest();valid.append(item)
 return valid,missing

def presented(c,row):
 # Keep each saved version and its actual operator untouched; display its original creator.
 result=dict(row);origin=result;seen=set()
 while True:
  require(origin['id'] not in seen,'Historial de cálculo incoherente.');seen.add(origin['id'])
  parent=json.loads(origin['payload']).get('recalculated_from')
  if not parent:break
  previous=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(parent,)).fetchone()
  require(previous,'Falta el cálculo original en el historial.');origin=dict(previous)
 result.update(author=origin['author'],original_created=origin['created'],original_actor=origin['actor'],original_id=origin['id'])
 if origin['id']!=row['id']:result['recalculated_by']=row['author']
 return result

RETENTION_SECONDS=7*86400

def sold_alternatives(c,row):
 sold={r['code'] for r in c.execute("SELECT code FROM stock WHERE state IN ('sold','external_sold')")}
 return [p['index'] for p in json.loads(row['payload'])['proposals'] if any(i['code'] in sold for i in p['items'])]

def cleanup(s,c,actor):
 """Archive unused calculations, never orders; keep immutable payloads for audit."""
 for row in c.execute('SELECT * FROM envelope_proposals WHERE id NOT IN (SELECT id FROM envelope_archives)').fetchall():
  if row['order_id']:continue
  if row['draft_id']:
   draft=c.execute('SELECT order_id FROM manual_drafts WHERE id=?',(row['draft_id'],)).fetchone()
   if draft and draft['order_id']:continue
  expired=s.clock()>=presented(c,row)['original_created']+RETENTION_SECONDS
  invalid=sold_alternatives(c,row)
  all_sold=bool(invalid) and len(invalid)==len(json.loads(row['payload'])['proposals'])
  if not expired and not all_sold:continue
  action='expired_unused' if expired else 'sold_pallets'
  if row['draft_id']:c.execute('DELETE FROM manual_drafts WHERE id=? AND order_id IS NULL',(row['draft_id'],))
  c.execute('INSERT INTO envelope_archives VALUES (?,?,?,?,NULL)',(row['id'],action,actor,s.clock()))
  s.audit(c,actor,'envelope_auto_archived',row['id'],{'reason':action,'invalid_alternatives':invalid,'original_created':presented(c,row)['original_created']})

def snapshot(s,token):
 with s.tx() as c:
  a=s.user(c,token,True);init(c);cleanup(s,c,a['id']);items,missing=stock(s,c)
  rows=[]
  for r in c.execute('SELECT * FROM envelope_proposals WHERE id NOT IN (SELECT id FROM envelope_archives) ORDER BY created DESC LIMIT 100').fetchall():
   shown=presented(c,r);rows.append(dict({k:shown[k] for k in ('id','created','author','original_created','client_id','chosen','draft_id','order_id')},envelope_type=json.loads(r['payload']).get('envelope_type')))
  return {'by_type':{kind:sum(envelope_type(i)==kind for i in items) for kind in ('A','B')},'unclassified':sum(envelope_type(i) is None for i in items),'available':len(items),'packets':sum(i['packets'] for i in items),'missing':missing,'saved':rows}
def calculate(s,token,d):
 with s.tx() as c:
  a=dict(s.user(c,token,True));init(c);source=None
  if d.get('recalculate_id'):
   old=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(d['recalculate_id'],)).fetchone();require(old,'Cálculo no encontrado.')
   archived=c.execute('SELECT * FROM envelope_archives WHERE id=?',(old['id'],)).fetchone()
   if archived:
    require(archived['replacement'],'El cálculo está borrado.')
    previous=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(archived['replacement'],)).fetchone();return dict(presented(c,previous),payload=json.loads(previous['payload']))
   source=dict(old);original=json.loads(source['payload']);d=dict(d,quantity=original['quantity'],unit_price=original['unit_price'],envelope_type=original.get('envelope_type'))
  kind=d.get('envelope_type')
  require(kind in ('A','B') or (source is not None and kind is None),'Selecciona Tipo A (sobres grandes) o Tipo B (sobres pequeños).')
  items,missing=stock(s,c)
  if kind:
   items=[i for i in items if envelope_type(i)==kind]
   require(items,'No hay pallets disponibles con datos completos del tipo '+kind+'.')
 require(CALC_LOCK.acquire(blocking=False),'Hay otro cálculo en curso. Reintenta en unos segundos.')
 try:
  try:proposals=envelope_optimizer.optimize(items,d.get('quantity'),d.get('unit_price'))
  except (ValueError,ArithmeticError) as e:require(False,str(e))
 finally:CALC_LOCK.release()
 require(proposals,'No hay combinaciones con beneficio positivo dentro del margen del ±10 % de sobres. Revisa cantidad o precio, o completa los sobres pendientes.')
 payload={'envelope_type':kind,'quantity':d['quantity'],'unit_price':str(d['unit_price']),'proposals':proposals,'missing':missing,'algorithm':'profit-total-quantity10-fixed-unit-k4-v3','quantity_tolerance_percent':10,'ranking':'gross_profit_total','pricing':'fixed_unit','cost_source':envelope_costs.SOURCE_VERSION,'value_source':'boxes.pvp_total'}
 with s.tx() as c:
  a=s.user(c,token,True);init(c);pid='SOB-'+secrets.token_hex(6).upper()
  if source:
   fresh=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(source['id'],)).fetchone()
   require(fresh and dict(fresh)==source and not c.execute('SELECT 1 FROM envelope_archives WHERE id=?',(source['id'],)).fetchone(),'El cálculo ha cambiado. Vuelve a abrirlo antes de recalcular.')
   payload['recalculated_from']=source['id']
   c.execute('INSERT INTO envelope_archives VALUES (?,?,?,?,?)',(source['id'],'recalculated',a['id'],s.clock(),pid))
   if source['draft_id'] and not source['order_id']:c.execute('DELETE FROM manual_drafts WHERE id=? AND order_id IS NULL',(source['draft_id'],))
   s.audit(c,a['id'],'envelope_recalculated',source['id'],{'replacement':pid,'previous_order_id':source['order_id']})
  c.execute('INSERT INTO envelope_proposals(id,created,actor,author,payload) VALUES (?,?,?,?,?)',(pid,s.clock(),a['id'],a['name'],json.dumps(payload)))
  s.audit(c,a['id'],'envelope_proposals_saved',pid,{'envelope_type':kind,'count':len(proposals),'quantity':d['quantity'],'unit_price':str(d['unit_price'])})
 return read(s,token,{'id':pid})
def read(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);init(c);cleanup(s,c,a['id']);r=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(d.get('id'),)).fetchone();require(r,'Propuesta no encontrada.')
  return dict(presented(c,r),invalid_alternatives=sold_alternatives(c,r) if not r['order_id'] else [],payload=json.loads(r['payload']),needs_cost_recalculation=json.loads(r['payload']).get('cost_source')!=envelope_costs.SOURCE_VERSION,archived=bool(c.execute('SELECT 1 FROM envelope_archives WHERE id=?',(r['id'],)).fetchone()))
def recalculate(s,token,d):
 return calculate(s,token,{'recalculate_id':d.get('id')})
def delete(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);init(c);cleanup(s,c,a['id']);r=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(d.get('id'),)).fetchone();require(r,'Cálculo no encontrado.')
  require(not r['order_id'],'El cálculo está vinculado a una reserva. No se puede borrar.')
  if c.execute('SELECT 1 FROM envelope_archives WHERE id=?',(r['id'],)).fetchone():return {'id':r['id'],'deleted':True}
  if r['draft_id']:
   draft=c.execute('SELECT order_id FROM manual_drafts WHERE id=?',(r['draft_id'],)).fetchone();require(not draft or not draft['order_id'],'El borrador ya tiene un pedido.')
   c.execute('DELETE FROM manual_drafts WHERE id=? AND order_id IS NULL',(r['draft_id'],))
  c.execute('INSERT INTO envelope_archives VALUES (?,?,?,?,NULL)',(r['id'],'deleted',a['id'],s.clock()))
  s.audit(c,a['id'],'envelope_deleted',r['id'],{'draft_id':r['draft_id']})
  return {'id':r['id'],'deleted':True}
def active(c,pid):
 require(not c.execute('SELECT 1 FROM envelope_archives WHERE id=?',(pid,)).fetchone(),'Este cálculo se ha borrado o sustituido. Abre el cálculo actual.')
def check(s,c,p):
 current,_=stock(s,c);bycode={r['code']:r for r in current}
 for item in p['items']:
  require(item['code'] in bycode,'Ya no está disponible: '+item['code'])
  require(bycode[item['code']]['fingerprint']==item['fingerprint'],'Han cambiado sobres, coste o precio de catálogo de '+item['code']+'. Recalcula las propuestas.')
def select(s,token,d):
 """Select without reserving; the existing manual form supplies client/delivery data."""
 with s.tx() as c:
  a=s.user(c,token,True);init(c);cleanup(s,c,a['id']);r=c.execute('SELECT * FROM envelope_proposals WHERE id=?',(d.get('id'),)).fetchone();require(r,'Propuesta no encontrada.');require(not r['order_id'],'Esta propuesta ya se ha reservado.')
  active(c,r['id'])
  ix=d.get('index');p=json.loads(r['payload']);require(type(ix)==int and 0<=ix<len(p['proposals']),'Selecciona una alternativa.');require(s.clock()<presented(c,r)['original_created']+RETENTION_SECONDS,'La propuesta supera 7 días. Crea un nuevo cálculo.')
  check(s,c,p['proposals'][ix])
  # One immutable choice per saved calculation, so simultaneous tabs cannot reserve two alternatives.
  require(r['chosen'] is None or r['chosen']==ix,'Ya hay otra alternativa seleccionada. Abre ese borrador o calcula nuevas propuestas.')
  c.execute('UPDATE envelope_proposals SET chosen=?,draft_id=COALESCE(draft_id,?) WHERE id=?',(ix,'D-SOB-'+secrets.token_hex(8),r['id']))
  s.audit(c,a['id'],'envelope_proposal_selected',r['id'],{'index':ix})
 return read(s,token,d)
def draft_guard(s,c,d):
 """Called inside manual save, never trust prices/pallets supplied by browser."""
 init(c)
 r=c.execute('SELECT * FROM envelope_proposals WHERE draft_id=?',(d.get('id'),)).fetchone()
 if not r:
  require(not str(d.get('id','')).startswith('D-SOB-'),'Borrador de sobres no encontrado.');return
 active(c,r['id'])
 require(not r['order_id'],'Propuesta ya reservada.');require(s.clock()<presented(c,r)['original_created']+RETENTION_SECONDS,'La propuesta ha vencido. Crea un nuevo cálculo.')
 p=json.loads(r['payload'])['proposals'][r['chosen']];check(s,c,p)
 require(d.get('mode')=='deposit' and not d.get('external_invoice'),'La selección se confirma como reserva sin factura externa.')
 expected={i['code']:i['price'] for i in p['items']};actual={i['code']:i.get('price') for i in d.get('items',[])}
 require(len(actual)==len(d.get('items',[])) and actual==expected and not any(i.get('discount',0) or i.get('reservation_owner') for i in d.get('items',[])),'Conserva los pallets y los precios de la propuesta; para cambiarlos, recalcula.')
 require(not r['client_id'] or r['client_id']==d.get('client_id'),'La propuesta ya está asociada a otro cliente.')
 c.execute('UPDATE envelope_proposals SET client_id=? WHERE id=?',(d.get('client_id'),r['id']))
def confirmation_guard(s,c,draft,p):
 init(c);r=c.execute('SELECT * FROM envelope_proposals WHERE draft_id=?',(draft['id'],)).fetchone()
 if r:
  active(c,r['id'])
  require(not r['order_id'] and r['client_id']==p['client_id'],'Propuesta ya reservada o cliente modificado.')
  require(s.clock()<presented(c,r)['original_created']+RETENTION_SECONDS,'La propuesta ha vencido. Crea un nuevo cálculo.')
  check(s,c,json.loads(r['payload'])['proposals'][r['chosen']])
def bind(c,draft_id,order_id):
 c.execute('UPDATE envelope_proposals SET order_id=? WHERE draft_id=?',(order_id,draft_id))
