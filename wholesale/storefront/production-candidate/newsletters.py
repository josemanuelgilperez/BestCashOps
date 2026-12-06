"""Publication previews and test-only sending. General delivery is deliberately absent."""
import json,re,secrets,hashlib
import pallet_visibility
from newsletter_template import render
TEST_TO='comercial@bestcash.es'
def schema(c):
 for sql in [
  'CREATE TABLE IF NOT EXISTS newsletter_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)',
  'CREATE TABLE IF NOT EXISTS newsletter_seen(code TEXT PRIMARY KEY)',
  'CREATE TABLE IF NOT EXISTS newsletter_publications(id TEXT PRIMARY KEY,created INTEGER NOT NULL,codes TEXT NOT NULL)',
  'CREATE TABLE IF NOT EXISTS newsletter_suppressed(email TEXT PRIMARY KEY,created INTEGER NOT NULL,source TEXT NOT NULL)',
  'CREATE TABLE IF NOT EXISTS newsletter_tests(id TEXT PRIMARY KEY,actor TEXT NOT NULL,created INTEGER NOT NULL,publication_id TEXT NOT NULL,codes TEXT NOT NULL)',
  'CREATE TABLE IF NOT EXISTS mail_html(id TEXT PRIMARY KEY,html TEXT NOT NULL)']:c.execute(sql)
def catalog(s):return json.loads(s.catalog.read_text())
def sync(s):
 rows=catalog(s);codes={r['code'] for r in rows}
 with s.tx() as c:
  schema(c)
  first=not c.execute("SELECT 1 FROM newsletter_meta WHERE key='baseline'").fetchone()
  old={r[0] for r in c.execute('SELECT code FROM newsletter_seen')};new=sorted(codes-old)
  if first:c.execute("INSERT INTO newsletter_meta VALUES ('baseline',?)",(str(s.clock()),))
  elif new:
   key=hashlib.sha256('|'.join(new).encode()).hexdigest()[:24]
   c.execute('INSERT OR IGNORE INTO newsletter_publications VALUES (?,?,?)',(key,s.clock(),json.dumps(new)))
  c.executemany('INSERT OR IGNORE INTO newsletter_seen VALUES (?)',[(x,) for x in new])
 # No mail is queued here, including on new publications.
def selection(s,c,publication_id):
 rows=catalog(s)
 if publication_id=='sample':codes={r['code'] for r in rows if r.get('is_new')}
 else:
  r=c.execute('SELECT codes FROM newsletter_publications WHERE id=?',(publication_id,)).fetchone()
  from commerce import require
  require(r is not None,'Publicación no encontrada.');codes=set(json.loads(r['codes']))
 hidden=pallet_visibility.hidden(c);available={r[0] for r in c.execute("SELECT code FROM stock WHERE state='available'")}
 return [r for r in rows if r['code'] in codes and r['code'] in available and r['code'] not in hidden and r['category_slug']!='iluminacion']
def text(rows):
 groups={}
 for r in rows:groups.setdefault((r['category_name'],r['category_slug']),[]).append(r)
 lines=['PRUEBA · BestCash · Nuevos pallets','']
 for (name,slug),items in sorted(groups.items()):
  lines += [name,'https://ventadelotes.bestcash.es/categorias/'+slug+'.html']
  for r in items:lines += [r['code']+' · '+r['name']+' · '+str(round(r['precio_final']*1.21,2))+' € IVA incluido','https://ventadelotes.bestcash.es/lotes/'+r['code']+'.html']
  lines.append('')
 return '\n'.join(lines+['Prueba interna. La baja de esta muestra es demostrativa. No se ha enviado a clientes.'])
def preview(s,token,d):
 from commerce import require
 with s.tx() as c:
  s.user(c,token,True);schema(c);pid=d.get('publication_id','sample');rows=selection(s,c,pid)
  signature=hashlib.sha256(json.dumps(rows,sort_keys=True).encode()).hexdigest()
  return {'html':render(rows),'count':len(rows),'codes':[r['code'] for r in rows],'version':signature,'publication_id':pid,'recipient':TEST_TO}
def test(s,token,d):
 from commerce import require
 from mail_delivery import enqueue
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);pid=d.get('publication_id','sample');rows=selection(s,c,pid)
  require(bool(rows),'No hay pallets nuevos disponibles para esta prueba.')
  require(d.get('version')==hashlib.sha256(json.dumps(rows,sort_keys=True).encode()).hexdigest(),'Ha cambiado la selección. Revisa de nuevo la vista previa.')
  key=d.get('request_key');require(isinstance(key,str) and re.fullmatch(r'[a-zA-Z0-9_-]{16,100}',key),'Solicitud no válida.')
  mid='newsletter-test-'+key
  old=c.execute('SELECT * FROM newsletter_tests WHERE id=?',(mid,)).fetchone()
  if old:
   require(old['actor']==a['id'] and old['publication_id']==pid,'La solicitud ya se utilizó.');return {'id':mid,'recipient':TEST_TO}
  enqueue(c,mid,TEST_TO,'[PRUEBA] BestCash · Nuevos pallets para tu negocio',text(rows))
  c.execute('INSERT INTO mail_html VALUES (?,?)',(mid,render(rows)))
  c.execute('INSERT INTO newsletter_tests VALUES (?,?,?,?,?)',(mid,a['id'],s.clock(),pid,json.dumps([r['code'] for r in rows])))
  s.audit(c,a['id'],'newsletter_test',mid,{'recipient':TEST_TO,'count':len(rows),'publication_id':pid})
  return {'id':mid,'recipient':TEST_TO}
def prepare_delivery(s,c,row):
 """Last stock check before SMTP. Only test messages may enter this route."""
 schema(c);test=c.execute('SELECT * FROM newsletter_tests WHERE id=?',(row['id'],)).fetchone()
 if not test:return True
 from commerce import require
 require(row['recipient']==TEST_TO,'Destinatario de prueba no permitido.')
 allowed=set(json.loads(test['codes']));rows=[r for r in selection(s,c,test['publication_id']) if r['code'] in allowed]
 if not rows:
  c.execute("UPDATE mail_queue SET state='cancelled' WHERE id=?",(row['id'],));return False
 row['body']=text(rows);c.execute('UPDATE mail_html SET html=? WHERE id=?',(render(rows),row['id']))
 return True
def suppress(c,email,stamp,source='unsubscribe'):
 schema(c);c.execute('INSERT OR REPLACE INTO newsletter_suppressed VALUES (?,?,?)',(email.strip().lower(),stamp,source))
def read(s,token,d=None):
 with s.tx() as c:
  s.user(c,token,True);schema(c);people={}
  def add(email,name,source):
   email=email.strip().lower()
   if not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email) or email.endswith('@clientes.invalid'):return
   if email not in people:people[email]={'email':email,'name':name,'source':source,'preferences':[],'status':'Previsto · envío desactivado'}
  for u in c.execute("SELECT id,name,email FROM users WHERE role='customer' AND id NOT IN (SELECT user_id FROM manual_clients WHERE linked_to IS NOT NULL)"):
   add(u['email'],u['name'],'Cliente')
  for r in c.execute("SELECT * FROM subscriptions"):
   if r['state']=='active':add(r['email'],'','Suscriptor confirmado')
   if r['email'] in people:
    people[r['email']]['preferences']=json.loads(r['categories'])
    if r['state']=='active':people[r['email']]['status']='Suscripción activa · avisos automáticos'
  for r in c.execute('SELECT * FROM newsletter_suppressed'):
   add(r['email'],'','Baja');people[r['email']]['status']='Baja';people[r['email']]['unsubscribed_at']=r['created']
  pubs=[]
  for r in c.execute('SELECT * FROM newsletter_publications ORDER BY created DESC LIMIT 100'):
   pubs.append(dict(r,codes=json.loads(r['codes']),eligible=len(selection(s,c,r['id'])),status='Registrada · avisos automáticos por preferencias'))
  history=[dict(r) for r in c.execute("SELECT m.id,m.recipient,m.subject,m.state,m.sent_at,m.attempts,t.created,t.publication_id,u.name AS actor FROM mail_queue m LEFT JOIN newsletter_tests t ON t.id=m.id LEFT JOIN users u ON u.id=t.actor WHERE t.id IS NOT NULL OR m.subject='BestCash · Nuevos lotes' ORDER BY COALESCE(t.created,m.sent_at) DESC LIMIT 200")]
  return {'enabled':False,'subscription_alerts_enabled':True,'test_recipient':TEST_TO,'recipients':sorted(people.values(),key=lambda x:(x['name'].casefold(),x['email'])),'publications':pubs,'history':history,'sample_count':len(selection(s,c,'sample')),'exclusions':['Iluminación','Ocultos','Vendidos','Reservados'],'legacy_paused':True}
