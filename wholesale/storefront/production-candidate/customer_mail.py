from invoice_contact import enrich as invoice_contact
import warehouse
"""Explicit administrator-triggered tracking and issued-invoice emails."""
import hashlib,json,re,secrets
from urllib.parse import urlsplit
from commerce import require
from mail_delivery import enqueue

def schema(c):
 c.execute('CREATE TABLE IF NOT EXISTS order_tracking(order_id TEXT PRIMARY KEY,version INTEGER NOT NULL,carrier TEXT NOT NULL,code TEXT NOT NULL,url TEXT NOT NULL,updated INTEGER NOT NULL,actor TEXT NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS customer_mail_jobs(id TEXT PRIMARY KEY,kind TEXT NOT NULL,target TEXT NOT NULL,version TEXT NOT NULL,created INTEGER NOT NULL,actor TEXT NOT NULL)')
def clean(v,label,maxlen=200):
 require(isinstance(v,str) and len(v)<=maxlen and not any(x in v for x in ('\r','\n','\x00')),label+': valor no válido.');return v.strip()
def tracking(c,oid):
 r=c.execute('SELECT * FROM order_tracking WHERE order_id=?',(oid,)).fetchone();return dict(r) if r else dict(order_id=oid,version=0,carrier='',code='',url='')
def shipping(o):require(o['delivery'] in ('shipping','own-carrier') and o['state'] in ('paid','fulfilled') and (o['paid']==o['total'] or warehouse.complete(o)),'Registra primero la salida del almacén y el vencimiento del cobro para añadir el seguimiento.')
def save_tracking(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);o=s.order(c,d.get('order_id'));shipping(o);old=tracking(c,o['id']);require(d.get('version')==old['version'],'El seguimiento ha cambiado. Recarga los datos.')
  carrier=clean(d.get('carrier',''),'Transportista');code=clean(d.get('code',''),'Tracking');url=clean(d.get('url',''),'Enlace',1500)
  require(carrier and code,'Indica el transportista y el código de seguimiento.')
  if carrier.casefold()=='palletways' and not url:url='https://track2.palletways.com'
  if url:
   parsed=urlsplit(url);require(parsed.scheme=='https' and parsed.hostname and not parsed.username and not parsed.password,'El enlace de seguimiento debe ser una URL https válida.')
  c.execute('INSERT INTO order_tracking VALUES (?,?,?,?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET version=excluded.version,carrier=excluded.carrier,code=excluded.code,url=excluded.url,updated=excluded.updated,actor=excluded.actor',(o['id'],old['version']+1,carrier,code,url,s.clock(),a['id']))
  c.execute("UPDATE mail_queue SET state='cancelled',body='' WHERE state='pending' AND id IN (SELECT id FROM customer_mail_jobs WHERE kind='tracking' AND target=?)",(o['id'],))
  if o['state']=='paid':
   warehouse.record(s,c,a,o,{'codes':[i['code'] for i in json.loads(o['items'])]})
   s.audit(c,a['id'],'fulfill',o['id'],{'reason':'Expedición registrada al guardar el tracking','tracking_code':code})
  s.audit(c,a['id'],'tracking_saved',o['id'],{'before':old,'after':tracking(c,o['id'])});return {'ok':True}
def context(s,c,d):
 kind=d.get('kind');require(kind in ('tracking','invoice','proforma'),'Tipo de correo no válido.');payload=None
 if kind=='proforma':
  from documents import schema as init_documents
  init_documents(c);inv=c.execute('SELECT * FROM proformas WHERE id=?',(d.get('proforma_id'),)).fetchone();require(inv is not None,'Proforma no encontrada.');o=s.order(c,inv['order_id']);payload=invoice_contact(c,json.loads(inv['payload']));target=inv['id']
 elif kind=='invoice':
  inv=c.execute('SELECT * FROM invoices WHERE id=?',(d.get('invoice_id'),)).fetchone();require(inv is not None and inv['state']=='issued','Solo se pueden enviar facturas emitidas.');o=s.order(c,inv['order_id']);payload=invoice_contact(c,json.loads(inv['payload']));target=inv['id']
 else:o=s.order(c,d.get('order_id'));target=o['id']
 u=c.execute('SELECT * FROM users WHERE id=?',(o['user_id'],)).fetchone();email=u['email'];terms=json.loads(o['terms'])
 if email.endswith('@clientes.invalid'):email=(terms.get('contact_snapshot') or {}).get('email','')
 email=clean(email,'Email',254);valid=bool(re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email)) and not email.endswith('@clientes.invalid')
 blocked='' if valid else 'Falta el email del cliente. Complétalo en Clientes antes de enviar.'
 t=tracking(c,o['id'])
 if kind=='tracking':
  try:shipping(o)
  except ValueError as e:blocked=str(e)
  if not t['carrier'] or not t['code']:blocked='Guarda el transportista y el tracking antes de enviar.'
  subject='BestCash · Seguimiento del pedido '+o['id'];body='Hola:\n\nEstos son los datos de seguimiento de tu pedido '+o['id']+':\n\nTransportista: '+t['carrier']+'\nCódigo de seguimiento: '+t['code']
  if t['url']:body+='\nConsultar seguimiento: '+t['url']
  body+='\n\nPallets: '+', '.join(i['code'] for i in json.loads(o['items']))
  source={'tracking':t,'state':o['state'],'delivery':o['delivery']}
  filename=None
 else:
  subject='BestCash · Factura '+inv['number']+' · '+o['id'];body='Hola:\n\nAdjuntamos la factura '+inv['number']+' correspondiente a tu pedido '+o['id']+'.\n\nPuedes conservar el PDF adjunto como justificante de tu compra.'
  if kind=='proforma':
   subject='BestCash · Proforma '+inv['number']+' · '+o['id'];body='Hola:\n\nAdjuntamos la proforma '+inv['number']+' con el detalle de mercancía, transporte e IVA. No reserva mercancía ni acredita el pago. Consulta la vigencia en el documento.'
   if o['state'] in ('cancelled','expired','payment_expired') or terms.get('deletion'):blocked='La operación está cerrada; no se puede enviar esta proforma.'
   if inv['expires'] is not None and inv['expires']<=s.clock():blocked='La proforma ha caducado. Genera una nueva versión.'
   if c.execute('SELECT MAX(version) FROM proformas WHERE order_id=?',(o['id'],)).fetchone()[0]!=inv['version']:blocked='Existe una versión más reciente de esta proforma.'
  source=payload;filename=('Proforma-' if kind=='proforma' else 'Factura-')+inv['number'].replace('/','-')+'.pdf'
 body+='\n\nPara cualquier consulta, responde a este correo.\n\nEquipo BestCash\ncomercial@bestcash.es\nTeléfono / WhatsApp: 654 130 603'
 version=hashlib.sha256(json.dumps([kind,target,source,email,subject,body],sort_keys=True).encode()).hexdigest()
 history=[dict(r) for r in c.execute('SELECT j.id,j.version,j.created,q.recipient,q.state,q.attempts,q.sent_at FROM customer_mail_jobs j JOIN mail_queue q ON q.id=j.id WHERE j.kind=? AND j.target=? ORDER BY j.created DESC,j.rowid DESC',(kind,target))]
 for h in history:
  if h['state']=='pending' and h['attempts']>=5:h['state']='failed'
 return dict(kind=kind,target=target,order_id=o['id'],recipient=email if valid else '',blocked=blocked,subject=subject,body=body,version=version,tracking=t,history=history,filename=filename),payload

def read(s,token,d):
 with s.tx() as c:s.user(c,token,True);schema(c);return context(s,c,d)[0]
def send(s,token,d):
 # Snapshot first; PDF rendering happens outside the DB transaction. Revalidate below.
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);v,payload=context(s,c,d)
  require(not v['blocked'],v['blocked']);require(d.get('version')==v['version'] and d.get('recipient')==v['recipient'],'Han cambiado los datos o el destinatario. Revisa el correo antes de enviarlo.')
  suffix=''
  if d.get('resend'):
   suffix=clean(d.get('request_key',''),'Identificador',100);require(re.fullmatch(r'[a-zA-Z0-9_-]{16,100}',suffix),'Identificador de reenvío no válido.')
   require(any(h['version']==v['version'] and h['state'] in ('sent','failed') for h in v['history']),'Solo se puede reenviar un correo ya enviado o con error.')
  key='customer-'+hashlib.sha256((v['kind']+v['target']+v['version']+suffix).encode()).hexdigest()
  if c.execute('SELECT 1 FROM mail_queue WHERE id=?',(key,)).fetchone():return {'mail_id':key,'duplicate':True}
  require(not any(h['version']==v['version'] and h['state']=='pending' for h in v['history']),'Ya hay un envío pendiente de estos datos.')
 pdf=None
 if payload:
  from invoice_pdf import render_pdf
  pdf=render_pdf(payload);require(pdf.startswith(b'%PDF-'),'No se ha podido generar la factura PDF.')
 with s.tx() as c:
  a=s.user(c,token,True);latest,_=context(s,c,d);require(latest['version']==v['version'] and not latest['blocked'],'Los datos han cambiado; vuelve a revisar antes de enviar.')
  if c.execute('SELECT 1 FROM mail_queue WHERE id=?',(key,)).fetchone():return {'mail_id':key,'duplicate':True}
  require(not any(h['version']==v['version'] and h['state']=='pending' for h in latest['history']),'Ya hay un envío pendiente de estos datos.')
  enqueue(c,key,v['recipient'],v['subject'],v['body'])
  if pdf:c.execute('INSERT INTO mail_attachments VALUES (?,?,?,?,?)',(key,v['filename'],'application','pdf',pdf))
  c.execute('INSERT INTO customer_mail_jobs VALUES (?,?,?,?,?,?)',(key,v['kind'],v['target'],v['version'],s.clock(),a['id']))
  s.audit(c,a['id'],'customer_'+v['kind']+'_email_queued',v['order_id'],{'recipient':v['recipient'],'mail_id':key,'target':v['target'],'resend':bool(suffix)})
  return {'mail_id':key,'duplicate':False}
