"""Private distributor directory and audited order attribution, administrators only."""
import json,re,secrets
from commerce import require
from decimal import Decimal,InvalidOperation,ROUND_HALF_UP

def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS distributors(id TEXT PRIMARY KEY,version INTEGER NOT NULL,name TEXT NOT NULL,active INTEGER NOT NULL,profile TEXT NOT NULL,updated INTEGER NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS order_distributors(order_id TEXT PRIMARY KEY REFERENCES orders(id),distributor_id TEXT NOT NULL REFERENCES distributors(id),snapshot TEXT NOT NULL,updated INTEGER NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS client_distributors(user_id TEXT PRIMARY KEY REFERENCES users(id),distributor_id TEXT NOT NULL REFERENCES distributors(id),updated INTEGER NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS distributor_access(distributor_id TEXT PRIMARY KEY REFERENCES distributors(id),user_id TEXT UNIQUE NOT NULL REFERENCES users(id))')
 # Existing attribution is migrated only when each customer has a single distributor.
 require(not c.execute('SELECT o.user_id FROM orders o JOIN order_distributors d ON d.order_id=o.id GROUP BY o.user_id HAVING count(DISTINCT d.distributor_id)>1').fetchone(),'Conflicto de distribuidores en el historial: revisar antes de migrar.')
 c.execute('INSERT OR IGNORE INTO client_distributors SELECT o.user_id,d.distributor_id,MIN(d.updated) FROM orders o JOIN order_distributors d ON d.order_id=o.id GROUP BY o.user_id,d.distributor_id')
 c.execute('INSERT OR IGNORE INTO order_distributors SELECT o.id,a.distributor_id,(SELECT snapshot FROM order_distributors WHERE distributor_id=a.distributor_id ORDER BY updated DESC LIMIT 1),a.updated FROM orders o JOIN client_distributors a ON a.user_id=o.user_id')


def client_map(c):return {r['user_id']:r['distributor_id'] for r in c.execute('SELECT * FROM client_distributors')}
def client_dist(c,uid):
 row=c.execute('SELECT d.* FROM distributors d JOIN client_distributors a ON a.distributor_id=d.id WHERE a.user_id=?',(uid,)).fetchone()
 return read(row) if row else None

def assign_client_tx(s,c,actor,uid,dist,reason):
 user=c.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone();require(user and user['role']=='customer','Selecciona un cliente.')
 require(not c.execute('SELECT 1 FROM manual_clients WHERE user_id=? AND linked_to IS NOT NULL',(uid,)).fetchone(),'Utiliza la cuenta vinculada de este cliente.')
 current=client_dist(c,uid);require(not current or current['id']==dist['id'],'Este cliente ya pertenece a otro distribuidor. No puede comprar directamente ni mediante otro distribuidor.')
 require(not c.execute('SELECT 1 FROM order_distributors d JOIN orders o ON o.id=d.order_id WHERE o.user_id=? AND d.distributor_id!=?',(uid,dist['id'])).fetchone(),'Hay compras asociadas a otro distribuidor. Revisa el historial antes de asignar el cliente.')
 c.execute('INSERT OR IGNORE INTO client_distributors VALUES (?,?,?)',(uid,dist['id'],s.clock()))
 for order in c.execute('SELECT id FROM orders WHERE user_id=?',(uid,)).fetchall():
  if not c.execute('SELECT 1 FROM order_distributors WHERE order_id=?',(order['id'],)).fetchone():attach(s,c,actor,order['id'],dist,reason)
 s.audit(c,actor,'client_distributor_assigned',uid,{'distributor_id':dist['id'],'reason':reason})

def assign_client(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);dist=selected(c,d.get('distributor_id'));reason=d.get('reason','')
  require(isinstance(reason,str) and 3<=len(reason.strip())<=500,'Indica el motivo de la asignación.')
  assign_client_tx(s,c,a['id'],d.get('client_id'),dist,reason.strip());return {'ok':True}

def inherit(s,c,uid,oid):
 dist=client_dist(c,uid)
 if dist:
  require(dist['active'],'El distribuidor asignado está inactivo. Contacta con BestCash para tramitar el pedido.')
  attach(s,c,uid,oid,dist,'Asignación automática por cliente')

def merge_clients(s,c,actor,source,target):
 a=client_dist(c,source);b=client_dist(c,target)
 require(not (a and b) or a['id']==b['id'],'Las cuentas pertenecen a distribuidores diferentes; no se pueden vincular.')
 dist=a or b
 if dist:
  assign_client_tx(s,c,actor,target,dist,'Vinculación de ficha manual con cuenta registrada')
  assign_client_tx(s,c,actor,source,dist,'Vinculación de ficha manual con cuenta registrada')

def access(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);dist=selected(c,d.get('distributor_id'));email=d.get('email','');require(isinstance(email,str),'Correo no válido.')
  old=c.execute('SELECT user_id FROM distributor_access WHERE distributor_id=?',(dist['id'],)).fetchone()
  require((old['user_id'] if old else None)==d.get('previous_user_id'),'El acceso ha cambiado. Recarga la ficha.')
  if not email.strip():
   c.execute('DELETE FROM distributor_access WHERE distributor_id=?',(dist['id'],));uid=None
  else:
   u=c.execute('SELECT * FROM users WHERE email=?',(email.strip().lower(),)).fetchone()
   require(u and u['role']=='customer' and not u['email'].endswith('@clientes.invalid'),'El distribuidor debe crear primero una cuenta de cliente con ese correo.')
   require(not c.execute('SELECT 1 FROM manual_clients WHERE user_id=?',(u['id'],)).fetchone(),'Utiliza una cuenta registrada por el distribuidor, no una ficha manual.')
   require(not c.execute('SELECT 1 FROM distributor_access WHERE user_id=? AND distributor_id!=?',(u['id'],dist['id'])).fetchone(),'Esta cuenta ya accede a otro distribuidor.')
   uid=u['id'];c.execute('INSERT INTO distributor_access VALUES (?,?) ON CONFLICT(distributor_id) DO UPDATE SET user_id=excluded.user_id',(dist['id'],uid))
  s.audit(c,a['id'],'distributor_access_changed',dist['id'],{'user_id':uid});return {'ok':True}

def portal_identity(c,uid):
 row=c.execute('SELECT d.id,d.name FROM distributors d JOIN distributor_access a ON a.distributor_id=d.id WHERE a.user_id=? AND d.active=1',(uid,)).fetchone()
 return dict(row) if row else None

def portal(s,token):
 with s.tx() as c:
  u=s.user(c,token);dist=portal_identity(c,u['id']);require(dist,'No tienes acceso al área de distribuidores.')
  clients=[dict(r) for r in c.execute('SELECT u.id,u.name FROM users u JOIN client_distributors a ON a.user_id=u.id WHERE a.distributor_id=? AND NOT EXISTS(SELECT 1 FROM manual_clients m WHERE m.user_id=u.id AND m.linked_to IS NOT NULL) ORDER BY u.name',(dist['id'],))]
  rows=c.execute('SELECT o.*,u.name AS client,d.snapshot FROM orders o JOIN users u ON u.id=o.user_id JOIN client_distributors a ON a.user_id=o.user_id JOIN order_distributors d ON d.order_id=o.id AND d.distributor_id=a.distributor_id WHERE a.distributor_id=? AND json_extract(o.terms,"$.deletion") IS NULL ORDER BY o.created DESC',(dist['id'],)).fetchall()
  orders=[]
  for r in rows:
   row={k:r[k] for k in ('id','created','state','mode','delivery','net','vat','goods','shipping','total','deposit','paid','deadline','pickup_deadline','client','user_id')}
   row['items']=[{k:i.get(k) for k in ('code','name','price')} for i in json.loads(r['items'])]
   row['commission']=commission(r,json.loads(r['snapshot']));orders.append(row)
  return {'distributor':dist,'clients':clients,'orders':orders}

def commission(order,dist):
 rate=dist['profile'].get('commission_bps');base=order['net']
 if rate is None:return {'base_cents':base,'percent':None,'estimated_cents':None,'earned_cents':0,'status':'rate_pending'}
 estimated=int((Decimal(base)*Decimal(rate)/10000).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
 eligible=order['state'] in ('paid','fulfilled') and order['total']>0 and order['paid']>=order['total']
 status='earned' if eligible else 'not_eligible' if order['state'] in ('cancelled','expired','payment_expired','converted','quoted') else 'awaiting_payment'
 return {'base_cents':base,'percent':rate/100,'estimated_cents':estimated,'earned_cents':estimated if eligible else 0,'status':status}

def percentage(value):
 if value is None or value=='':return None
 try:
  require(type(value) in (str,int,float),'Porcentaje no válido.');n=Decimal(str(value).replace(',','.'))
  require(n.is_finite() and 0<=n<=100 and n*100==(n*100).to_integral_value(),'Indica un porcentaje de 0 a 100 con hasta dos decimales.')
  return int(n*100)
 except InvalidOperation:require(False,'Porcentaje no válido.')

def read(row):return dict(row,active=bool(row['active']),profile=json.loads(row['profile']))
def directory(c):return [read(r) for r in c.execute('SELECT * FROM distributors ORDER BY name COLLATE NOCASE')]
def selected(c,identity):
 row=c.execute('SELECT * FROM distributors WHERE id=?',(identity,)).fetchone();require(row and row['active'],'Selecciona un distribuidor activo.');return read(row)
def attach(s,c,actor,order_id,dist,reason):
 old=c.execute('SELECT * FROM order_distributors WHERE order_id=?',(order_id,)).fetchone()
 if old:
  old_dist=json.loads(old['snapshot']);order=s.order(c,order_id)
  require(commission(order,old_dist)['status']!='earned','La comisión ya está devengada. No se puede cambiar su distribuidor ni su porcentaje desde esta acción.')
 c.execute('INSERT OR REPLACE INTO order_distributors VALUES (?,?,?,?)',(order_id,dist['id'],json.dumps(dist),s.clock()))
 s.audit(c,actor,'distributor_assigned',order_id,{'before':old['distributor_id'] if old else None,'distributor_id':dist['id'],'reason':reason})
def mapping(c):return {r['order_id']:json.loads(r['snapshot']) for r in c.execute('SELECT * FROM order_distributors')}
def snapshot(s,token):
 with s.tx() as c:
  s.user(c,token,True)
  rows=c.execute('SELECT o.id,o.created,o.state,o.total,o.net,o.paid,u.name AS client,d.distributor_id,d.snapshot FROM order_distributors d JOIN orders o ON o.id=d.order_id JOIN users u ON u.id=o.user_id ORDER BY o.created DESC').fetchall()
  orders=[]
  for r in rows:
   row=dict(r);dist=json.loads(row.pop('snapshot'));row['commission']=commission(row,dist);orders.append(row)
  return {'distributors':directory(c),'orders':orders,'clients':[dict(s.public_user(u),distributor_id=client_map(c).get(u['id'])) for u in c.execute("SELECT * FROM users WHERE role='customer' AND id NOT IN (SELECT user_id FROM manual_clients WHERE linked_to IS NOT NULL)")],'access':[dict(r) for r in c.execute('SELECT a.*,u.email FROM distributor_access a JOIN users u ON u.id=a.user_id')]}
def save(s,token,d):
 def field(name,limit,required=False):
  v=d.get(name,'');require(isinstance(v,str) and len(v.strip())<=limit and (not required or len(v.strip())>=2),'Revisa '+name+'.');return v.strip()
 with s.tx() as c:
  a=s.user(c,token,True);name=field('name',160,True);profile={k:field(k,n) for k,n in [('tax_id',40),('email',254),('phone',50),('address',800),('notes',2000)]}
  profile['commission_bps']=percentage(d.get('commission_percent'))
  require(not profile['email'] or re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',profile['email']),'Correo no válido.')
  active=d.get('active',True);require(type(active)==bool,'Estado no válido.');identity=d.get('id');old=c.execute('SELECT * FROM distributors WHERE id=?',(identity,)).fetchone() if identity else None
  if identity:require(old and old['version']==d.get('version'),'La ficha ha cambiado. Vuelve a cargarla.')
  if old and 'commission_percent' not in d:profile['commission_bps']=json.loads(old['profile']).get('commission_bps')
  for r in c.execute('SELECT * FROM distributors WHERE id!=?',(identity or '',)):
   p=json.loads(r['profile']);require(not profile['tax_id'] or p.get('tax_id','').replace(' ','').upper()!=profile['tax_id'].replace(' ','').upper(),'Ya existe un distribuidor con ese NIF.')
  identity=identity or 'DIST-'+secrets.token_hex(8);version=(old['version'] if old else 0)+1
  c.execute('INSERT INTO distributors VALUES (?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET version=excluded.version,name=excluded.name,active=excluded.active,profile=excluded.profile,updated=excluded.updated',(identity,version,name,int(active),json.dumps(profile),s.clock()))
  s.audit(c,a['id'],'distributor_saved',identity,{'version':version,'name':name,'active':active,'commission_bps':profile['commission_bps']});return {'id':identity,'version':version}
def assign(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);s.order(c,d.get('order_id'));dist=selected(c,d.get('distributor_id'));reason=d.get('reason','');require(isinstance(reason,str) and 3<=len(reason.strip())<=500,'Indica el motivo de la asociación.')
  current=c.execute('SELECT distributor_id FROM order_distributors WHERE order_id=?',(d['order_id'],)).fetchone()
  require((current['distributor_id'] if current else None)==d.get('previous_id'),'La asociación ha cambiado. Recarga el pedido.')
  require(not current,'La asignación se gestiona por cliente y conserva las condiciones de sus pedidos.');order=s.order(c,d['order_id']);assign_client_tx(s,c,a['id'],order['user_id'],dist,reason.strip());return {'ok':True}
