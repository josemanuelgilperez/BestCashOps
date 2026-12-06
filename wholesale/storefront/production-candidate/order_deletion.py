"""Auditable removal of unpaid, uninvoiced administrative mistakes."""
import hashlib,json
from commerce import require,RuleError,digest

def eligible(c,o):
 require(not json.loads(o['terms']).get('warehouse_departures'),'El pedido tiene salidas de almacén registradas; no admite esta modificación.')
 terms=json.loads(o['terms'])
 require(not terms.get('deletion'),'El pedido ya está eliminado.')
 require(o['state'] not in ('paid','fulfilled'),'No se puede eliminar un pedido pagado o entregado.')
 require(o['paid']==0 and o['forfeited']==0 and not c.execute('SELECT 1 FROM receipts WHERE order_id=?',(o['id'],)).fetchone(),'Tiene cobros: resuélvelos antes de eliminar el pedido.')
 require(not terms.get('external_invoice') and not c.execute('SELECT 1 FROM invoices WHERE order_id=?',(o['id'],)).fetchone(),'Tiene facturas o borradores: no se puede eliminar.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open','paid')",(o['id'],)).fetchone(),'Tiene un pago en curso o confirmado: resuélvelo antes de eliminar.')

def preview(c,o):
 held=[dict(r) for r in c.execute('SELECT code,state FROM stock WHERE order_id=? ORDER BY code',(o['id'],))]
 require(all(r['state'] in ('reserved','checkout') for r in held),'Hay mercancía vendida asociada al pedido: requiere revisión.')
 version=hashlib.sha256(json.dumps([dict(o),held],sort_keys=True).encode()).hexdigest()
 return {'version':version,'release_codes':[r['code'] for r in held]}

def read(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);o=s.order(c,d.get('order_id'));blocked='';v={}
  try:eligible(c,o);v=preview(c,o)
  except RuleError as e:blocked=str(e)
  replacements=[{'id':r['id'],'total':r['total']} for r in c.execute("SELECT * FROM orders WHERE user_id=? AND id<>? AND state NOT IN ('cancelled','expired','payment_expired','converted') ORDER BY created DESC",(o['user_id'],o['id'])) if not json.loads(r['terms']).get('deletion')]
  return dict(v,blocked=blocked,replacements=replacements)

def apply(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);o=s.order(c,d.get('order_id'));terms=json.loads(o['terms'])
  if terms.get('deletion'):return {'ok':True,'duplicate':True}
  eligible(c,o);v=preview(c,o);require(d.get('version')==v['version'],'El pedido o sus pallets han cambiado. Revisa de nuevo la eliminación.')
  reason=d.get('reason','');require(isinstance(reason,str) and 3<=len(reason.strip())<=500,'Indica el motivo de eliminación.')
  kind=d.get('kind');require(kind in ('duplicate','replaced','mistake'),'Selecciona el motivo de eliminación.')
  replacement=d.get('replacement') or None
  if kind=='replaced':require(replacement,'Selecciona el pedido que lo sustituye.')
  if replacement:
   r=s.order(c,replacement);require(r['id']!=o['id'] and r['user_id']==o['user_id'] and r['state'] not in ('cancelled','expired','payment_expired','converted') and not json.loads(r['terms']).get('deletion'),'El sustituto debe ser otro pedido vigente del mismo cliente.')
  info=dict(actor=a['id'],name=a['name'],created=s.clock(),reason=reason.strip(),kind=kind,replacement=replacement,released=v['release_codes'],previous_state=o['state'])
  terms['deletion']=info
  s.release(c,o)
  c.execute("UPDATE orders SET state='cancelled',terms=?,deadline=NULL,pickup_deadline=NULL WHERE id=?",(json.dumps(terms),o['id']))
  for message in c.execute('SELECT kind FROM messages WHERE order_id=?',(o['id'],)).fetchall():
   c.execute("UPDATE mail_queue SET state='cancelled' WHERE id=? AND state='pending'",(digest(o['id']+':'+message['kind']),))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='customer_mail_jobs'").fetchone():
   c.execute("UPDATE mail_queue SET state='cancelled' WHERE state='pending' AND id IN (SELECT id FROM customer_mail_jobs WHERE target=?)",(o['id'],))
   if c.execute("SELECT 1 FROM sqlite_master WHERE name='proformas'").fetchone():
    c.execute("UPDATE mail_queue SET state='cancelled' WHERE state='pending' AND id IN (SELECT id FROM customer_mail_jobs WHERE kind='proforma' AND target IN (SELECT id FROM proformas WHERE order_id=?))",(o['id'],))
  if c.execute("SELECT 1 FROM sqlite_master WHERE name='order_offers'").fetchone():c.execute('UPDATE order_offers SET expires=MIN(expires,?) WHERE order_id=? AND applied IS NULL',(s.clock(),o['id']))
  s.audit(c,a['id'],'order_deleted',o['id'],info)
  return {'ok':True,'released':v['release_codes']}
