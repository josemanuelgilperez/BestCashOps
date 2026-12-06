"""Live opt-in alerts. Confirmation is delivered only by email."""
import json,secrets,hashlib,re
from mail_delivery import enqueue
from urllib.parse import quote
class Subscriptions:
 def __init__(self,shop):
  self.shop=shop
  with shop.tx() as c:c.execute('CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY,email TEXT NOT NULL,categories TEXT NOT NULL,state TEXT NOT NULL,manage_key TEXT UNIQUE NOT NULL,confirm_key TEXT UNIQUE,unsubscribe_key TEXT UNIQUE NOT NULL,created INTEGER NOT NULL,seen TEXT NOT NULL)')
 def hash(self,t):return hashlib.sha256(t.encode()).hexdigest()
 def lots(self):return json.loads(self.shop.catalog.read_text())
 def result(self,r):return {'state':r['state'],'email':r['email'],'categories':json.loads(r['categories']),'messages':[]}
 def action(self,action,data):
  s=self.shop
  if not s.live:raise ValueError('Servicio de avisos exclusivo del entorno real.')
  with s.tx() as c:
   if action=='subscribe':
    email=data.get('email','');cats=data.get('categories',[])
    if not isinstance(email,str) or len(email)>254 or not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email.strip()) or data.get('consent') is not True:raise ValueError('Revisa el correo y acepta la suscripción.')
    lots=self.lots();valid={r['category_slug'] for r in lots}|{'lote:'+r['code'] for r in lots}
    if not isinstance(cats,list) or len(cats)>50 or any(not isinstance(x,str) or x not in valid for x in cats):raise ValueError('Categorías no válidas.')
    email=email.strip().lower()
    if c.execute('SELECT 1 FROM subscriptions WHERE email=? AND created>?',(email,s.clock()-300)).fetchone():return {'state':'pending','messages':[]}
    manage,confirm,unsub=[secrets.token_urlsafe(32) for _ in range(3)];sid=secrets.token_hex(16)
    c.execute('INSERT INTO subscriptions VALUES (?,?,?,?,?,?,?,?,?)',(sid,email,json.dumps(sorted(set(cats))),'pending',self.hash(manage),self.hash(confirm),unsub,s.clock(),json.dumps([r['code'] for r in lots if 'lote:'+r['code'] not in cats])))
    enqueue(c,'subscribe-'+sid,email,'BestCash · Confirma tus avisos','Confirma que deseas recibir los avisos de lotes seleccionados:\nhttps://ventadelotes.bestcash.es/avisos/#confirmar='+confirm+'\n\nSi no lo has solicitado, ignora este mensaje. El enlace caduca en 24 horas.')
    return {'state':'pending','messages':[],'token':manage}
   if action=='confirm':
    token=data.get('confirmation','')
    if not isinstance(token,str) or len(token)>100:raise ValueError('Enlace no válido.')
    r=c.execute('SELECT * FROM subscriptions WHERE confirm_key=? AND created>?',(self.hash(token),s.clock()-86400)).fetchone()
    if not r:raise ValueError('El enlace ha caducado o ya se ha utilizado.')
    # One active subscription per email, but never disable it before proving control.
    c.execute("DELETE FROM mail_queue WHERE recipient=? AND subject='BestCash · Nuevos lotes' AND state='pending'",(r['email'],))
    c.execute('DELETE FROM subscriptions WHERE email=? AND id!=?',(r['email'],r['id']))
    manage=secrets.token_urlsafe(32)
    c.execute("UPDATE subscriptions SET state='active',confirm_key=NULL,manage_key=? WHERE id=?",(self.hash(manage),r['id']))
    return dict(self.result(dict(r,state='active')),token=manage)
   if action=='unsubscribe' and data.get('unsubscribe_token'):
    target=c.execute('SELECT email FROM subscriptions WHERE unsubscribe_key=?',(data['unsubscribe_token'],)).fetchone()
    if target:
     from newsletters import suppress
     suppress(c,target['email'],s.clock())
    if target:c.execute("DELETE FROM mail_queue WHERE recipient=? AND subject='BestCash · Nuevos lotes' AND state='pending'",(target['email'],))
    c.execute('DELETE FROM subscriptions WHERE unsubscribe_key=?',(data['unsubscribe_token'],));return {'state':None,'messages':[]}
   token=data.get('token','')
   if not isinstance(token,str) or not 20<=len(token)<=100:raise ValueError('Suscripción no encontrada.')
   r=c.execute('SELECT * FROM subscriptions WHERE manage_key=?',(self.hash(token),)).fetchone()
   if not r:return {'state':None,'messages':[]}
   if action=='unsubscribe':
    from newsletters import suppress
    suppress(c,r['email'],s.clock())
    c.execute("DELETE FROM mail_queue WHERE recipient=? AND subject='BestCash · Nuevos lotes' AND state='pending'",(r['email'],))
    c.execute('DELETE FROM subscriptions WHERE id=?',(r['id'],));return {'state':None,'messages':[]}
   if action=='status':return self.result(r)
   raise ValueError('Acción no válida.')
 def sync(self):
  s=self.shop;lots=self.lots();all_codes={r['code'] for r in lots}
  with s.tx() as c:
   c.execute("DELETE FROM mail_queue WHERE id IN (SELECT 'subscribe-' || id FROM subscriptions WHERE state='pending' AND created<?)",(s.clock()-86400,))
   c.execute("DELETE FROM subscriptions WHERE state='pending' AND created<?",(s.clock()-86400,))
   for r in c.execute("SELECT * FROM subscriptions WHERE state='active'").fetchall():
    old=set(json.loads(r['seen']));cats=json.loads(r['categories']);watched={x[5:] for x in cats if x.startswith('lote:')}
    fresh=[x for x in lots if x['code'] not in old and (not cats or x['category_slug'] in cats or x['code'] in watched) and c.execute("SELECT 1 FROM stock WHERE code=? AND state='available'",(x['code'],)).fetchone()]
    if fresh:
     key=self.hash(r['id']+':'+','.join(sorted(x['code'] for x in fresh)))
     body='Lotes disponibles de tu interés:\n\n'+'\n'.join(x['code']+' · '+x['name']+'\nhttps://ventadelotes.bestcash.es/lotes/'+quote(x['code'],safe='')+'.html' for x in fresh[:12])
     body+='\n\nLa disponibilidad se comprueba al comprar.\nDarse de baja: https://ventadelotes.bestcash.es/avisos/#baja='+r['unsubscribe_key']
     enqueue(c,key,r['email'],'BestCash · Nuevos lotes',body)
    c.execute('UPDATE subscriptions SET seen=? WHERE id=?',(json.dumps(sorted(old|(all_codes-watched)|{x['code'] for x in fresh})),r['id']))
