import pallet_visibility
"""Manual stock movements. MySQL inventory and its audit commit atomically."""
import json,hashlib,re
import pallet_retirements
from commerce import require
SCHEMA='''CREATE TABLE IF NOT EXISTS storefront_pallet_movements (
 id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
 request_key VARCHAR(100) NOT NULL UNIQUE, request_hash CHAR(64) NOT NULL,
 code VARCHAR(50) NOT NULL, actor_id VARCHAR(100) NOT NULL, actor_name VARCHAR(160) NOT NULL,
 created BIGINT NOT NULL, action VARCHAR(32) NOT NULL, reason VARCHAR(500) NOT NULL,
 destination VARCHAR(150) NOT NULL, before_data LONGTEXT NOT NULL, after_data LONGTEXT NOT NULL,
 INDEX pallet_history(code,id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci'''
FIELDS='b.code,b.name,b.category,b.status,b.show_pallet,b.finalized,b.units,b.precio_final,b.reservado_para,b.reservado_por,b.fecha_reserva,b.fecha_venta,h.owner,h.namespace,h.state AS claim_state'
def plain(r):return json.loads(json.dumps(r,default=str))
def version(r):return hashlib.sha256(json.dumps(plain(r),sort_keys=True).encode()).hexdigest()
def clean(v,label,limit,required=True):
 require(isinstance(v,str) and len(v.strip())<=limit and (not required or len(v.strip())>=2),'Completa '+label+'.');return v.strip()
def view(r):
 r=plain(r);r['version']=version(r);r['blocked']=('Gestionar desde el pedido '+r['owner']) if r['owner'] else 'Ya está vendido o retirado.' if r['status']=='Vendido' else 'Pallet finalizado.' if r['finalized'] else ''
 return r

def snapshot(s,token):
 with s.tx() as c:
  s.user(c,token,True);require(s.inventory,'Inventario compartido no disponible.')
  with s.inventory.tx() as q:
   q.execute('SELECT '+FIELDS+',m.action AS last_action,m.actor_name AS last_actor,m.created AS last_created,m.destination AS last_destination FROM boxes b LEFT JOIN storefront_claims h ON h.code=b.code LEFT JOIN storefront_pallet_movements m ON m.id=(SELECT MAX(x.id) FROM storefront_pallet_movements x WHERE x.code=b.code) ORDER BY b.code')
   return {'pallets':[dict(pallet_retirements.decorate(s,c,view(r)),**pallet_visibility.info(c,r['code'])) for r in q.fetchall()]}
def fetch(q,code,lock=False):
 # Lock boxes first, same order as the checkout inventory gate.
 q.execute('SELECT code FROM boxes WHERE code=%s'+(' FOR UPDATE' if lock else ''),(code,));require(q.fetchone(),'Pallet no encontrado.')
 q.execute('SELECT '+FIELDS+' FROM boxes b LEFT JOIN storefront_claims h ON h.code=b.code WHERE b.code=%s',(code,));r=q.fetchone()
 q.execute('SELECT MAX(id) AS last_movement FROM storefront_pallet_movements WHERE code=%s',(code,));r['last_movement']=q.fetchone()['last_movement']
 return r

def read(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);require(s.inventory,'Inventario compartido no disponible.')
  with s.inventory.tx() as q:
   r=fetch(q,d.get('code'));q.execute('SELECT id,actor_name,created,action,reason,destination,before_data,after_data FROM storefront_pallet_movements WHERE code=%s ORDER BY id DESC LIMIT 30',(r['code'],))
   return {'pallet':dict(pallet_retirements.decorate(s,c,view(r)),**pallet_visibility.info(c,r['code'])),'visibility_history':[dict(x,detail=json.loads(x['detail'])) for x in c.execute("SELECT actor,created,detail FROM audit WHERE action='pallet_visibility' AND target=? ORDER BY id DESC LIMIT 30",(r['code'],))],'clients':[dict(u) for u in c.execute("SELECT u.id,u.name FROM users u LEFT JOIN manual_clients m ON m.user_id=u.id WHERE u.role='customer' AND m.linked_to IS NULL ORDER BY u.name COLLATE NOCASE")],'history':[dict(x,before_data=json.loads(x['before_data']),after_data=json.loads(x['after_data'])) for x in q.fetchall()]}
def move(inv,a,d,stamp):
 with inv.tx() as q:return move_tx(inv,q,a,d,stamp)

def move_tx(inv,q,a,d,stamp,release_owner=None):
 code=d.get('code');require(isinstance(code,str) and re.fullmatch(r'[A-Za-z0-9_-]{1,50}',code),'Código de pallet no válido.')
 action=d.get('action');require(action in ('reserve','sold','transfer'),'Selecciona la acción.')
 reason=clean(d.get('reason',''),'el motivo',500,action=='transfer')
 destination=clean(d.get('destination',''),'el cliente o tienda de destino',150,action!='sold')
 key=d.get('request_key');require(isinstance(key,str) and re.fullmatch(r'[A-Za-z0-9_-]{16,100}',key),'Solicitud no válida.')
 expected=d.get('version');require(isinstance(expected,str) and len(expected)==64,'Vuelve a abrir la ficha del pallet.')
 fingerprint=version({'code':code,'action':action,'reason':reason,'destination':destination,'version':expected,'actor':a['id'],**({'client_id':d['client_id']} if action=='reserve' and d.get('client_id') else {})})
 row=fetch(q,code,True)
 q.execute('SELECT * FROM storefront_pallet_movements WHERE request_key=%s',(key,));previous=q.fetchone()
 if previous:
  require(previous['request_hash']==fingerprint,'Esta solicitud ya se utilizó para otro cambio.')
  return {'movement_id':previous['id'],'code':code,'action':previous['action'],'before':json.loads(previous['before_data']),'after':json.loads(previous['after_data']),'duplicate':True,'created':previous['created'],'actor_name':previous['actor_name'],'reason':previous['reason'],'destination':previous['destination']}
 require(version(row)==expected,'El pallet ha cambiado desde que abriste la ficha. Recárgala y revisa el estado.')
 if release_owner:
  require(action in ('sold','transfer') and row['owner']==release_owner and row['namespace']==inv.namespace and row['claim_state']=='reserved','El bloqueo del pedido ha cambiado. Se requiere conciliación.')
  q.execute('DELETE FROM storefront_claims WHERE code=%s AND namespace=%s AND owner=%s',(code,inv.namespace,release_owner))
 else:require(not row['owner'],'Este pallet pertenece a un pedido. Gestiona su reserva o venta desde Pedidos y reservas.')
 require(row['status'] in ('Disponible','Reservado') and not row['finalized'],'El pallet ya está vendido, retirado o finalizado.')
 if action=='reserve':
  require(row['status']!='Reservado' or destination!=row['reservado_para'],'Ya está reservado para ese destinatario.')
  q.execute("UPDATE boxes SET status='Reservado',reservado_para=%s,reservado_por=%s,fecha_reserva=CURRENT_DATE,fecha_venta=NULL WHERE code=%s",(destination,a['name'][:100],code))
 else:
  # Transfers use Vendido to exclude the pallet under the existing inventory enum.
  # They are separately classified, have no sale date and generate no accounting event.
  q.execute("UPDATE boxes SET status='Vendido',reservado_para=NULL,reservado_por=NULL,fecha_reserva=NULL,fecha_venta="+('NULL' if action=='transfer' else 'CURRENT_DATE')+" WHERE code=%s",(code,))
 after=fetch(q,code)
 if action=='reserve':after['reserved_client_id']=d.get('client_id')
 if action=='sold':after['previous_reserved_for']=destination
 q.execute('INSERT INTO storefront_pallet_movements(request_key,request_hash,code,actor_id,actor_name,created,action,reason,destination,before_data,after_data) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',(key,fingerprint,code,a['id'],a['name'],stamp,action,reason,destination,json.dumps(plain(row)),json.dumps(plain(after))))
 return {'movement_id':q.lastrowid,'code':code,'action':action,'before':plain(row),'after':plain(after),'duplicate':False,'created':stamp,'actor_name':a['name'],'reason':reason,'destination':destination}

def apply(s,token,d):
 with s.tx() as c:
  a=dict(s.user(c,token,True));require(s.inventory,'Inventario compartido no disponible.')
  d=dict(d)
  require(d.get('action')!='reserve','Crea una Reserva Manual desde Crear operación para registrar cliente, importes y pedido.')
  if d.get('action')=='reserve':
   u=c.execute("SELECT u.id,u.name FROM users u LEFT JOIN manual_clients m ON m.user_id=u.id WHERE u.id=? AND u.role='customer' AND m.linked_to IS NULL",(d.get('client_id'),)).fetchone()
   require(u,'Selecciona un cliente de la lista.');d['destination']=u['name'];d['reason']=''
  elif d.get('action')=='sold':
   d['reason']=''
   with s.inventory.tx() as q:
    row=fetch(q,d.get('code'));q.execute('SELECT destination FROM storefront_pallet_movements WHERE request_key=%s',(d.get('request_key'),));previous=q.fetchone()
   if previous:d['destination']=previous['destination']
   elif row['owner']:
    u=c.execute('SELECT u.name FROM users u JOIN orders o ON o.user_id=u.id WHERE o.id=?',(row['owner'],)).fetchone();d['destination']=u['name'] if u else row['reservado_para'] or ''
   else:d['destination']=row['reservado_para'] or ''
  retired=pallet_retirements.apply_tx(s,c,a,d)
  if retired:return retired
  result=move(s.inventory,a,d,s.clock())
  # Primary audit above survives even if a later SQLite commit fails. Retry mirrors once.
  existing=c.execute("SELECT 1 FROM audit WHERE action='pallet_manual_movement' AND target=? AND json_extract(detail,'$.movement_id')=?",(result['code'],result['movement_id'])).fetchone()
  if not existing:s.audit(c,a['id'],'pallet_manual_movement',result['code'],result)
  return result

def visibility(s,token,d):return pallet_visibility.change(s,token,d)
