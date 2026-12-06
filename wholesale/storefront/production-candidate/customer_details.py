"""Customer contact details, delivery snapshots and verified email changes."""
import json,re,secrets,hashlib,hmac
import equivalence as eq
import customer_names as names
from commerce import require,password_hash,digest
from mail_delivery import enqueue
PROVINCES={'01':'Álava','02':'Albacete','03':'Alicante','04':'Almería','05':'Ávila','06':'Badajoz','07':'Illes Balears','08':'Barcelona','09':'Burgos','10':'Cáceres','11':'Cádiz','12':'Castellón','13':'Ciudad Real','14':'Córdoba','15':'A Coruña','16':'Cuenca','17':'Girona','18':'Granada','19':'Guadalajara','20':'Gipuzkoa','21':'Huelva','22':'Huesca','23':'Jaén','24':'León','25':'Lleida','26':'La Rioja','27':'Lugo','28':'Madrid','29':'Málaga','30':'Murcia','31':'Navarra','32':'Ourense','33':'Asturias','34':'Palencia','35':'Las Palmas','36':'Pontevedra','37':'Salamanca','38':'Santa Cruz de Tenerife','39':'Cantabria','40':'Segovia','41':'Sevilla','42':'Soria','43':'Tarragona','44':'Teruel','45':'Toledo','46':'Valencia','47':'Valladolid','48':'Bizkaia','49':'Zamora','50':'Zaragoza','51':'Ceuta','52':'Melilla'}
def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS customer_contacts(user_id TEXT PRIMARY KEY REFERENCES users(id),payload TEXT NOT NULL)')
 c.execute('CREATE TABLE IF NOT EXISTS email_changes(token TEXT PRIMARY KEY,user_id TEXT UNIQUE NOT NULL REFERENCES users(id),old_email TEXT NOT NULL,new_email TEXT NOT NULL,expires INTEGER NOT NULL,created INTEGER NOT NULL)')
def text(d,k,label,limit=160,required=True):
 v=d.get(k,'');require(isinstance(v,str) and len(v.strip())<=limit and (not required or len(v.strip())>=2),'Completa '+label+'.');return v.strip()
def phone(v):
 require(isinstance(v,str) and len(v)<=40,'Revisa el teléfono.');v=re.sub(r'[\s().-]','',v)
 require(re.fullmatch(r'\+?[0-9]{7,15}',v),'Indica un teléfono válido, con prefijo si es internacional.');return v

def contact(c,u):
 row=c.execute('SELECT payload FROM customer_contacts WHERE user_id=?',(u['id'],)).fetchone();v=json.loads(row[0]) if row else {'name':u['name'],'phone':''}
 return dict(v,email='' if u['email'].endswith('@clientes.invalid') else u['email'])
def clean_contact(v,phone_required=True):
 require(isinstance(v,dict),'Completa los datos de contacto.');raw=v.get('phone','')
 require(isinstance(raw,str),'Revisa el teléfono.')
 return {'name':names.title(text(v,'name','la persona de contacto')),'phone':phone(raw) if phone_required or raw.strip() else ''}
def address(v,recipient=True,phone_required=True):
 require(isinstance(v,dict),'Completa los datos de dirección.');r={k:text(v,k,label,limit) for k,label,limit in [('address','la dirección',800),('city','la localidad',120),('province','la provincia',80),('postcode','el código postal',5)]}
 require(re.fullmatch(r'[0-9]{5}',r['postcode']) and PROVINCES.get(r['postcode'][:2])==r['province'],'La provincia no coincide con el código postal.')
 r=names.normalize_profile(r)
 if recipient:r.update(recipient=names.title(text(v,'recipient','el destinatario')),phone=phone(v.get('phone')) if phone_required or v.get('phone') else '',notes=text(v,'notes','las observaciones',1000,False))
 return r
def target(s,c,token,data):
 a=s.user(c,token);uid=data.get('owner',a['id']);require(uid==a['id'] or a['role']=='admin','No puedes acceder a esta ficha.');u=c.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone();require(u,'Cliente no encontrado.');return a,u

def read(s,token,data):
 with s.tx() as c:
  a,u=target(s,c,token,data)
  def get(table):
   r=c.execute('SELECT payload FROM '+table+' WHERE owner=?',(u['id'],)).fetchone();return json.loads(r[0]) if r else {}
  return {'identity':names.read(c,u),'contact':contact(c,u),'fiscal':get('billing_profiles'),'shipping':get('shipping_profiles'),'provinces':PROVINCES}
def save(s,token,data):
 with s.tx() as c:
  a,u=target(s,c,token,data);v=clean_contact(data.get('contact'));old=contact(c,u)
  if 'first_name' in data:
   identity=names.clean(data['first_name'],data.get('surname',''));previous=names.read(c,u);names.write(c,u['id'],identity);s.audit(c,a['id'],'customer_identity_updated',u['id'],{'before':previous,'after':identity})
  c.execute('INSERT INTO customer_contacts VALUES (?,?) ON CONFLICT(user_id) DO UPDATE SET payload=excluded.payload',(u['id'],json.dumps(v)));s.audit(c,a['id'],'customer_contact_updated',u['id'],{'before':old,'after':v});return {'ok':True}
def order_snapshot(s,c,u,data,fiscal=None,phone_required=True):
 current=contact(c,u);clean_contact(current,phone_required=phone_required)
 require(not phone_required or re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',current['email']),'Completa el correo de la cuenta.')
 if fiscal is None:
  r=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(u['id'],)).fetchone();fiscal=json.loads(r[0]) if r else {}
 address(fiscal,False)
 result={'contact_snapshot':current,'fiscal_snapshot':fiscal,'details_version':1}
 if data.get('delivery')=='shipping':
  v=address(data.get('delivery_details'),phone_required=phone_required);require(v['address']==names.title(data.get('address','')) and v['postcode']==data.get('postcode'),'Revisa la dirección de entrega del pedido.');result['delivery_snapshot']=v
 return result

def correct_order(s,token,data):
 with s.tx() as c:
  a=s.user(c,token,True);o=s.order(c,data.get('order_id'));require(o['state'] in ('paid','reserved','awaiting_payment','quoted'),'Solo puedes corregir pedidos pendientes de expedición o recogida.')
  terms=json.loads(o['terms']);before={'contact':terms.get('contact_snapshot'),'shipping':terms.get('delivery_snapshot'),'address':o['address'],'postcode':o['postcode']}
  require(data.get('previous')==before,'El pedido ha cambiado. Vuelve a cargarlo.');reason=text(data,'reason','el motivo de la corrección',500)
  v=clean_contact(data.get('contact'));email=text(data['contact'],'email','el correo',254,False);require(not email or re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email),'Correo no válido.');terms['contact_snapshot']=dict(v,email=email)
  shipping=address(data.get('shipping')) if o['delivery']=='shipping' else None
  if shipping:
   require(shipping['postcode']==o['postcode'],'Cambiar el código postal requiere revisar expresamente el porte. Esta corrección conserva el importe cobrado.')
   terms['delivery_snapshot']=shipping
  c.execute('UPDATE orders SET terms=?,address=? WHERE id=?',(json.dumps(terms),shipping['address'] if shipping else o['address'],o['id']))
  s.audit(c,a['id'],'order_delivery_corrected',o['id'],{'before':before,'after':{'contact':terms['contact_snapshot'],'shipping':shipping},'reason':reason});return {'ok':True}
def email_request(s,token,data):
 with s.tx() as c:
  a,u=target(s,c,token,data);email=text(data,'email','el nuevo correo',254).lower()
  require(re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email) and not email.endswith('@clientes.invalid'),'Correo no válido.')
  require(u['role']!='admin' or email.endswith('@bestcash.es'),'Un administrador debe utilizar @bestcash.es.')
  if a['role']!='admin':
   password=data.get('password','');require(isinstance(password,str) and len(password)<=200 and hmac.compare_digest(password_hash(password,a['salt']),a['password']),'La contraseña actual no es correcta.')
  require(email!=u['email'] and not c.execute('SELECT 1 FROM users WHERE email=?',(email,)).fetchone(),'Ese correo ya está en uso.')
  prior=c.execute('SELECT created FROM email_changes WHERE user_id=?',(u['id'],)).fetchone();require(not prior or s.clock()-prior[0]>=60,'Espera un minuto antes de solicitar otro cambio.')
  raw=secrets.token_urlsafe(32);hashed=hashlib.sha256(raw.encode()).hexdigest();c.execute('DELETE FROM email_changes WHERE user_id=?',(u['id'],));c.execute('INSERT INTO email_changes VALUES (?,?,?,?,?,?)',(hashed,u['id'],u['email'],email,s.clock()+1800,s.clock()))
  enqueue(c,'email-'+hashed,email,'BestCash · Confirma tu nuevo correo','Para confirmar el cambio de correo de tu cuenta BestCash, abre el enlace y confirma. Caduca en 30 minutos. Si no has solicitado este cambio, ignora este mensaje.\n\nhttps://ventadelotes.bestcash.es/mi-cuenta/#confirmar-correo='+raw)
  s.audit(c,a['id'],'email_change_requested',u['id'],{'new_email':email});return {'ok':True,'message':'Hemos preparado un enlace de confirmación para el nuevo correo. El correo actual sigue activo hasta confirmar.'}
def email_confirm(s,token,data):
 raw=data.get('token');require(isinstance(raw,str) and len(raw)<=200,'Enlace no válido.')
 with s.tx() as c:
  r=c.execute('SELECT * FROM email_changes WHERE token=? AND expires>?',(hashlib.sha256(raw.encode()).hexdigest(),s.clock())).fetchone();require(r,'El enlace ha caducado o ya se ha utilizado.')
  u=c.execute('SELECT * FROM users WHERE id=?',(r['user_id'],)).fetchone();require(u['email']==r['old_email'] and not c.execute('SELECT 1 FROM users WHERE email=?',(r['new_email'],)).fetchone(),'La cuenta ha cambiado; solicita de nuevo el cambio.')
  require(u['role']!='admin' or r['new_email'].endswith('@bestcash.es'),'Correo de administrador no válido.')
  c.execute('UPDATE users SET email=? WHERE id=?',(r['new_email'],u['id']));c.execute('DELETE FROM email_changes WHERE user_id=?',(u['id'],));c.execute('DELETE FROM sessions WHERE user_id=?',(u['id'],));c.execute('DELETE FROM password_resets WHERE user_id=?',(u['id'],))
  if not r['old_email'].endswith('@clientes.invalid'):enqueue(c,'email-notice-'+r['token'],r['old_email'],'BestCash · Correo de cuenta actualizado','Se ha confirmado el cambio de correo de tu cuenta. Si no lo has solicitado, contacta con comercial@bestcash.es.')
  s.audit(c,u['id'],'email_change_confirmed',u['id'],{'old_email':r['old_email'],'new_email':r['new_email']});return {'ok':True}


def admin_record(c,u):
 def profile(table):
  r=c.execute('SELECT payload FROM '+table+' WHERE owner=?',(u['id'],)).fetchone();return json.loads(r[0]) if r else {}
 manual=c.execute('SELECT linked_to FROM manual_clients WHERE user_id=?',(u['id'],)).fetchone()
 result={'owner':u['id'],'identity':names.read(c,u),'name':u['name'],'contact':contact(c,u),'fiscal':profile('billing_profiles'),'shipping':profile('shipping_profiles'),'manual':bool(manual),'can_set_email':bool(manual and not manual['linked_to'] and u['email'].endswith('@clientes.invalid'))}
 result['version']=hashlib.sha256(json.dumps(result,sort_keys=True,ensure_ascii=False).encode()).hexdigest()
 return result

def admin_read(s,token,data):
 with s.tx() as c:
  s.user(c,token,True);u=c.execute("SELECT * FROM users WHERE id=? AND role='customer'",(data.get('owner'),)).fetchone();require(u,'Cliente no encontrado.')
  return admin_record(c,u)

def correct_customer_email(s,c,u,email,actor,resend):
 old=u['email']
 c.execute('DELETE FROM email_changes WHERE user_id=?',(u['id'],))
 c.execute('DELETE FROM password_resets WHERE user_id=?',(u['id'],))
 c.execute('DELETE FROM sessions WHERE user_id=?',(u['id'],))
 for order in c.execute("SELECT * FROM orders WHERE user_id=? AND state IN ('reserved','awaiting_payment','quoted','paid')",(u['id'],)).fetchall():
  terms=json.loads(order['terms'])
  contact=terms.get('contact_snapshot') or {}
  if contact.get('email','').lower()==old.lower():
   contact['email']=email
   c.execute('UPDATE orders SET terms=? WHERE id=?',(json.dumps(terms,ensure_ascii=False),order['id']))
  for msg in c.execute('SELECT kind,text FROM messages WHERE order_id=? ORDER BY id',(order['id'],)).fetchall():
   key=digest(order['id']+':'+msg['kind'])
   previous=c.execute('SELECT id,state,subject FROM mail_queue WHERE id IN (?,?) AND lower(recipient)=? ORDER BY rowid DESC LIMIT 1',(key,'order-resend-'+digest(key+':'+old.lower()),old.lower())).fetchone()
   if not previous:continue
   if previous['state']=='pending':
    c.execute("UPDATE mail_queue SET recipient=?,attempts=0,retry_at=0 WHERE id=?",(email,previous['id']))
   elif resend and previous['state']=='sent':
    enqueue(c,'order-resend-'+digest(key+':'+email),email,previous['subject'],msg['text']+'\n\nConsulta tu pedido: https://ventadelotes.bestcash.es/mi-cuenta/')
 s.audit(c,actor,'admin_email_corrected',u['id'],{'previous':old,'email':email,'resend_order_notices':resend})

def admin_save(s,token,data):
 with s.tx() as c:
  a=s.user(c,token,True);uid=data.get('owner');u=c.execute("SELECT * FROM users WHERE id=? AND role='customer'",(uid,)).fetchone();require(u,'Cliente no encontrado.')
  old=admin_record(c,u);require(data.get('version')==old['version'],'La ficha ha cambiado. Vuelve a abrirla antes de guardar.')
  identity=names.clean(data['first_name'],data.get('surname','')) if 'first_name' in data else (old['identity'] if data.get('name')==old['name'] else names.clean(text(data,'name','el nombre del cliente',160)))
  name=' '.join(v for v in identity.values() if v)
  v=data.get('contact');require(isinstance(v,dict),'Revisa los datos de contacto.')
  cv={'name':names.title(text(v,'name','la persona de contacto',160,False)),'phone':phone(v['phone']) if v.get('phone') else ''}
  email=text(v,'email','el correo',254,False).lower()
  require(not email or re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email) and not email.endswith('@clientes.invalid'),'Correo no válido.')
  if email!=old['contact']['email']:
   require(email and (old['can_set_email'] or (data.get('previous_email')==u['email'] and not c.execute('SELECT 1 FROM manual_clients WHERE user_id=? AND linked_to IS NOT NULL',(uid,)).fetchone())),'Confirma el cambio de correo en la ficha activa del cliente.')
   require(not c.execute('SELECT 1 FROM users WHERE email=? AND id!=?',(email,uid)).fetchone(),'Ese correo ya tiene cuenta; revisa la vinculación del cliente.')
  def partial(value,shipping=False):
   require(isinstance(value,dict),'Revisa los datos de dirección.');limits={'address':800,'postcode':5,'city':120,'province':80}
   limits.update({'recipient':160,'notes':1000} if shipping else {'name':160,'tax_id':40})
   result={k:text(value,k,k,limit,False) for k,limit in limits.items()}
   cp=result['postcode'];prov=result['province']
   require(not cp or re.fullmatch(r'[0-9]{5}',cp),'El código postal debe tener cinco dígitos.')
   require(not prov or prov in PROVINCES.values(),'Provincia no válida.')
   require(not(cp and prov) or PROVINCES.get(cp[:2])==prov,'La provincia no coincide con el código postal.')
   if shipping:result['phone']=phone(value['phone']) if value.get('phone') else ''
   return names.normalize_profile(result)
  fiscal=partial(data.get('fiscal'));fiscal['equivalence']=eq.status(data['fiscal']);eq.stamp(c,uid,fiscal,a['id'],s.clock());shipping=partial(data.get('shipping'),True)
  if 'iban' in old['fiscal']:fiscal['iban']=old['fiscal']['iban']
  if email!=old['contact']['email'] and not old['can_set_email']:
   correct_customer_email(s,c,u,email,a['id'],data.get('resend_order_notices') is True)
  names.write(c,uid,identity)
  c.execute('UPDATE users SET email=? WHERE id=?',(email or u['email'],uid))
  c.execute('INSERT INTO customer_contacts VALUES (?,?) ON CONFLICT(user_id) DO UPDATE SET payload=excluded.payload',(uid,json.dumps(cv)))
  for table,payload in [('billing_profiles',fiscal),('shipping_profiles',shipping)]:c.execute('INSERT INTO '+table+' VALUES (?,?) ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload',(uid,json.dumps(payload)))
  after=admin_record(c,c.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone())
  s.audit(c,a['id'],'customer_file_updated',uid,{'before':old,'after':after})
  return after
