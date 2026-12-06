"""Administrator-entered orders: drafts do not hold stock or imply a payment."""
import json,re,secrets
import equivalence as eq
import customer_names as names
import distributors,customer_details
from billing import fiscal
from commerce import require,portion,password_hash,DEFAULTS

def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS manual_clients(user_id TEXT PRIMARY KEY,linked_to TEXT)')
 c.execute('CREATE TABLE IF NOT EXISTS manual_drafts(id TEXT PRIMARY KEY,version INTEGER NOT NULL,payload TEXT NOT NULL,actor TEXT NOT NULL,updated INTEGER NOT NULL,order_id TEXT)')
 c.execute('CREATE TABLE IF NOT EXISTS external_invoice_refs(reference TEXT PRIMARY KEY,order_id TEXT UNIQUE NOT NULL)')

def text(v,label,limit=500,required=False):
 require(isinstance(v,str) and len(v.strip())<=limit and (not required or len(v.strip())>=2),'Revisa '+label+'.');return v.strip()
def amount(v,label):
 require(type(v)==int and 0<=v<=100000000,'Revisa '+label+'.');return v

def snapshot(s,token):
 with s.tx() as c:
  s.user(c,token,True)
  profiles={r['owner']:json.loads(r['payload']) for r in c.execute('SELECT * FROM billing_profiles')}
  clients=[]
  for r in c.execute("SELECT u.*,m.user_id AS offline,m.linked_to FROM users u LEFT JOIN manual_clients m ON m.user_id=u.id WHERE m.linked_to IS NULL"):
   clients.append({'id':r['id'],'name':r['name'],'email':'' if r['email'].endswith('@clientes.invalid') else r['email'],'offline':bool(r['offline']),'contact':customer_details.contact(c,r),'shipping':json.loads((c.execute('SELECT payload FROM shipping_profiles WHERE owner=?',(r['id'],)).fetchone() or ['{}'])[0]),'profile':profiles.get(r['id'],{})})
  inventory=s.inventory.snapshot() if s.inventory else []
  if not s.inventory:inventory=[{'code':r['code'],'name':r['name'],'precio_final':r['price']/100,'status':'Disponible' if r['state']=='available' else 'Reservado','owner':r['order_id'],'reservado_para':'','show_pallet':True,'finalized':False} for r in c.execute('SELECT * FROM stock')]
  stock=[{'code':r['code'],'name':r['name'],'net':round(float(r['precio_final'] or 0)*100),'status':r['status'],'reserved_for':r.get('reservado_para') or ''} for r in inventory if not r.get('owner') and r['status'] in ('Disponible','Reservado') and r['show_pallet'] and not r['finalized']]
  import pending_reservations
  return {'pending_reservations':pending_reservations.listing(s,c),'distributors':distributors.directory(c),'clients':clients,'stock':stock,'drafts':[dict(r, payload=json.loads(r['payload'])) for r in c.execute('SELECT * FROM manual_drafts WHERE order_id IS NULL ORDER BY updated DESC')]}

def client(s,token,d):
 with s.tx() as c:
  admin=s.user(c,token,True);identity=names.clean(text(d.get('name',''),'nombre',160,True),d.get('surname',''));name=' '.join(v for v in identity.values() if v);email=text(d.get('email',''),'correo',254).lower();profile=fiscal(d.get('profile'))
  require(not email or re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email),'Correo no válido.')
  if email:require(not c.execute('SELECT 1 FROM users WHERE email=?',(email,)).fetchone(),'El correo ya tiene ficha. Selecciona el cliente existente.')
  for r in c.execute("SELECT payload FROM billing_profiles WHERE owner!='issuer'"):
   require(json.loads(r[0]).get('tax_id','').replace(' ','').upper()!=profile['tax_id'].replace(' ','').upper(),'Ese identificador fiscal ya tiene ficha. Selecciona el cliente existente.')
  uid=secrets.token_urlsafe(18);salt=secrets.token_hex(16)
  eq.stamp(c,uid,profile,admin['id'],s.clock())
  c.execute('INSERT INTO users VALUES (?,?,?,?,?,?,0,?)',(uid,email or uid+'@clientes.invalid',name,salt,password_hash(secrets.token_urlsafe(64),salt),'customer',s.clock()))
  names.write(c,uid,identity)
  c.execute('INSERT INTO manual_clients(user_id) VALUES (?)',(uid,));c.execute('INSERT INTO billing_profiles VALUES (?,?)',(uid,json.dumps(profile)))
  if d.get('contact'):
   contact=customer_details.clean_contact(d['contact'],phone_required=False);c.execute('INSERT INTO customer_contacts VALUES (?,?)',(uid,json.dumps(contact)))
  s.audit(c,admin['id'],'manual_client_created',uid,{'name':name,'email':email});return {'id':uid}

def add_email(s,token,d):
 """Complete an offline customer placeholder; never change a registered account email."""
 with s.tx() as c:
  a=s.user(c,token,True);uid=d.get('client_id');email=text(d.get('email',''),'correo',254,True).lower();reason=text(d.get('reason',''),'origen del dato',500,True)
  require(re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email) and not email.endswith('@clientes.invalid'),'Correo no válido.')
  u=c.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone();m=c.execute('SELECT * FROM manual_clients WHERE user_id=?',(uid,)).fetchone()
  require(u and u['role']=='customer' and m and not m['linked_to'],'Solo permite completar una ficha manual no vinculada.')
  if u['email']==email:return {'ok':True,'duplicate':True}
  require(u['email'].endswith('@clientes.invalid'),'La ficha ya tiene correo. Utiliza el cambio verificado de correo.')
  require(not c.execute('SELECT 1 FROM users WHERE email=?',(email,)).fetchone(),'Ese correo ya tiene cuenta; revisa la vinculación del cliente.')
  c.execute('UPDATE users SET email=? WHERE id=?',(email,uid))
  s.audit(c,a['id'],'manual_client_email_added',uid,{'before':u['email'],'email':email,'reason':reason})
  return {'ok':True,'duplicate':False}

def link(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);source=d.get('source');target=d.get('target');reason=text(d.get('reason',''),'comprobación de identidad',500,True)
  require(d.get('identity_verified') is True and source!=target,'Confirma la identidad del cliente.')
  row=c.execute('SELECT * FROM manual_clients WHERE user_id=?',(source,)).fetchone();require(row and not row['linked_to'],'Ficha manual no disponible.')
  u=c.execute('SELECT * FROM users WHERE id=?',(target,)).fetchone();require(u and not u['email'].endswith('@clientes.invalid'),'Selecciona una cuenta registrada con correo real.')
  require(not c.execute('SELECT 1 FROM manual_clients WHERE user_id=?',(target,)).fetchone(),'La cuenta de destino debe estar registrada por el cliente.')
  require(not c.execute('SELECT 1 FROM manual_drafts WHERE order_id IS NULL AND json_extract(payload,\'$.client_id\')=?',(source,)).fetchone(),'Confirma o elimina primero los borradores de esa ficha.')
  distributors.merge_clients(s,c,a['id'],source,target)
  c.execute('INSERT OR IGNORE INTO customer_contacts SELECT ?,payload FROM customer_contacts WHERE user_id=?',(target,source))
  c.execute('INSERT OR IGNORE INTO shipping_profiles SELECT ?,payload FROM shipping_profiles WHERE owner=?',(target,source))
  c.execute('UPDATE orders SET user_id=? WHERE user_id=?',(target,source));c.execute('UPDATE messages SET user_id=? WHERE user_id=?',(target,source));c.execute('UPDATE manual_clients SET linked_to=? WHERE user_id=?',(target,source));c.execute('DELETE FROM sessions WHERE user_id=?',(source,))
  s.audit(c,a['id'],'manual_client_linked',target,{'source':source,'identity_check':reason});return {'ok':True}

def pickup_contact_exception(delivery,contact,reason):
 require(delivery=='pickup' and contact.get('phone','')=='','La excepción de teléfono solo admite recogida en almacén sin teléfono disponible.')
 text(contact.get('name',''),'persona de contacto',160,True)
 return text(reason,'motivo de ausencia de teléfono',500,True)

def save(s,token,d):
 with s.tx() as c:
  s.user(c,token,True)
  import envelopes
  envelopes.draft_guard(s,c,d)
  import pending_reservations
  pending_id=pending_reservations.validate(c,d)
  collected=pending_reservations.collection(c,pending_id,[i['code'] for i in d.get('items',[])]) if pending_id else None
  a=s.user(c,token,True);uid=d.get('client_id');u=c.execute('SELECT * FROM users WHERE id=?',(uid,)).fetchone();require(u,'Selecciona un cliente.')
  require(not c.execute('SELECT 1 FROM manual_clients WHERE user_id=? AND linked_to IS NOT NULL',(uid,)).fetchone(),'La ficha se ha vinculado a otra cuenta.')
  row=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(uid,)).fetchone();profile=fiscal(d.get('profile') or (json.loads(row[0]) if row else None))
  origin=d.get('origin');require(origin in ('WhatsApp','Teléfono','Almacén','Otro','Distribuidor'),'Selecciona el origen.')
  bound=distributors.client_dist(c,uid)
  require(not bound or not d.get('distributor_id') or bound['id']==d['distributor_id'],'El cliente pertenece a otro distribuidor.')
  dist=distributors.selected(c,bound['id']) if bound else distributors.selected(c,d.get('distributor_id')) if origin=='Distribuidor' else None
  if dist:origin='Distribuidor'
  mode=d.get('mode');require(mode in ('purchase','deposit','quote'),'Selecciona compra, reserva o proforma.')
  delivery=d.get('delivery');require(delivery in ('pickup','shipping','own-carrier'),'Selecciona entrega.')
  address=names.title(text(d.get('address',''),'dirección',800));postcode=text(d.get('postcode',''),'código postal',5)
  if delivery=='shipping':require(len(address)>=10 and re.fullmatch(r'[0-9]{5}',postcode),'Completa dirección y código postal de envío.')
  stamp=d.get('operation_at');require(type(stamp)==int and 946684800<=stamp<=s.clock(),'La fecha de operación no puede ser futura.')
  deadline=d.get('deadline');require(deadline is None or type(deadline)==int and deadline>s.clock(),'La fecha límite debe ser futura.')
  items=d.get('items');require(isinstance(items,list) and 1<=len(items)<=1000,'Añade pallets.')
  require(all(isinstance(i,dict) and isinstance(i.get('code'),str) for i in items),'Revisa los pallets.');require(len({i['code'] for i in items})==len(items),'Hay pallets duplicados.')
  reservations={r['code']:r for r in s.inventory.snapshot()} if s.inventory else {}
  cleaned=[]
  for i in items:
   r=c.execute('SELECT * FROM stock WHERE code=?',(i['code'],)).fetchone();require(r and not r['order_id'] and r['state'] in (('available','external_reserved','external_sold') if collected else ('available','external_reserved')),'Pallet no disponible: '+i['code'])
   owner=''
   if r['state'] in ('external_reserved','external_sold'):
    external=reservations.get(i['code'],{});owner=text(i.get('reservation_owner',''),'titular de reserva',150,True)
    require(d.get('same_reservation_client') is True and external.get('status') in (('Reservado','Vendido') if collected else ('Reservado',)) and not external.get('owner') and owner==external.get('reservado_para'),'Comprueba el titular de la reserva de '+i['code'])
   price=amount(i.get('price'),'precio');discount=amount(i.get('discount',0),'descuento');require(discount<=price,'El descuento supera el precio.')
   cleaned.append({'code':i['code'],'name':r['name'],'price':price-discount,'agreed_price':price,'discount':discount,'catalog_price':r['price'],'reservation_owner':owner,'units':reservations.get(i['code'],{}).get('units')})
  net=sum(i['price'] for i in cleaned);require(net>0,'La mercancía debe tener un importe positivo.');vat=portion(net,21);shipping_net=amount(d.get('shipping_net',0),'transporte') if delivery=='shipping' else 0;shipping=shipping_net+portion(shipping_net,21)
  if mode=='quote':
   require(not d.get('external_invoice'),'Una proforma no admite factura externa.');require(all(not i['reservation_owner'] for i in cleaned),'La proforma requiere pallets disponibles.')
   deadline=None if u['vip'] else s.clock()+14*86400
  ext=text(d.get('external_invoice',''),'factura externa',100);notes=text(d.get('notes',''),'observaciones',2000)
  details={}
  if s.require_customer_details:
   if d.get('contact'):
    contact=customer_details.clean_contact(d['contact'],phone_required=False);c.execute('INSERT INTO customer_contacts VALUES (?,?) ON CONFLICT(user_id) DO UPDATE SET payload=excluded.payload',(uid,json.dumps(contact)))
   reason=d.get('missing_phone_reason')
   if reason:
    current=customer_details.contact(c,u)
    reason=pickup_contact_exception(delivery,current,reason);customer_details.address(profile,False)
    details={'contact_snapshot':current,'fiscal_snapshot':profile,'details_version':1,'missing_phone_reason':reason}
   else:details=customer_details.order_snapshot(s,c,u,dict(d,manual=True),profile,phone_required=False)
  tax_terms=dict(vat_percent=21,deposit_percent=s.settings(c)['deposit_percent'],**eq.terms(profile,21));totals=eq.calculate(net,shipping_net,tax_terms);eq.stamp(c,uid,profile,a['id'],s.clock())
  payload={'historical_collection':collected,'pending_reservation_id':pending_id,'details':details,'distributor':dist,'client_id':uid,'client_name':u['name'],'fiscal':profile,'origin':origin,'mode':mode,'delivery':delivery,'address':address,'postcode':postcode,'operation_at':stamp,'deadline':deadline,'items':cleaned,'net':net,'vat':vat,'goods':net+vat,'shipping_net':shipping_net,'shipping':shipping,'total':net+vat+shipping,'external_invoice':ext,'notes':notes}
  pending_reservations.check_total(c,pending_id,totals['total'])
  payload.update({k:totals[k] for k in ('net','vat','goods','shipping','total','taxes')});payload['equivalence_percent']=tax_terms['equivalence_percent']
  did=d.get('id') or 'D-'+secrets.token_hex(8);old=c.execute('SELECT * FROM manual_drafts WHERE id=?',(did,)).fetchone()
  if old:require(not old['order_id'] and d.get('version')==old['version'],'El borrador ha cambiado. Vuelve a abrirlo.')
  version=old['version']+1 if old else 1
  c.execute('INSERT INTO manual_drafts VALUES (?,?,?,?,?,NULL) ON CONFLICT(id) DO UPDATE SET version=excluded.version,payload=excluded.payload,updated=excluded.updated',(did,version,json.dumps(payload),a['id'],s.clock()))
  c.execute('INSERT INTO billing_profiles VALUES (?,?) ON CONFLICT(owner) DO UPDATE SET payload=excluded.payload',(uid,json.dumps(profile)))
  s.audit(c,a['id'],'manual_draft_saved',did,{'version':version});return {'id':did,'version':version,'payload':payload}

def confirm(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);draft=c.execute('SELECT * FROM manual_drafts WHERE id=?',(d.get('id'),)).fetchone();require(draft,'Borrador no encontrado.')
  if draft['order_id']:return s.export_order(c,s.order(c,draft['order_id']))
  require(d.get('version')==draft['version'],'El borrador ha cambiado. Revísalo antes de confirmar.');p=json.loads(draft['payload']);
  import pending_reservations
  pending_reservations.validate(c,p)
  pending_reservations.check_total(c,p.get('pending_reservation_id'),p['total'])
  collected=pending_reservations.collection(c,p.get('pending_reservation_id'),[i['code'] for i in p['items']]) if p.get('pending_reservation_id') else None
  require(collected==p.get('historical_collection'),'La situación de entrega ha cambiado; guarda y revisa de nuevo el borrador.')
  require(p['deadline'] is None or p['deadline']>s.clock(),'Revisa la fecha límite.')
  import envelopes
  envelopes.confirmation_guard(s,c,draft,p)
  dist=p.get('distributor');bound=distributors.client_dist(c,p['client_id'])
  require(not bound or (dist and bound['id']==dist['id']),'La asignación del cliente ha cambiado. Guarda y revisa el borrador.')
  if p['origin']=='Distribuidor':
   require(dist,'Selecciona un distribuidor.');latest=distributors.selected(c,dist['id']);require(latest['version']==dist['version'],'El distribuidor ha cambiado. Guarda y revisa el borrador de nuevo.')
  for i in p['items']:
   stock=c.execute('SELECT * FROM stock WHERE code=?',(i['code'],)).fetchone();require(stock and not stock['order_id'] and stock['state'] in (('external_reserved','external_sold') if collected and i['reservation_owner'] else ('external_reserved',) if i['reservation_owner'] else ('available',)),'Disponibilidad modificada: '+i['code']);require(stock['price']==i['catalog_price'],'Precio de catálogo modificado; vuelve a guardar el borrador.')
  oid='BC-'+secrets.token_hex(6).upper();ext=p['external_invoice']
  if ext:
   require(not c.execute('SELECT 1 FROM invoices WHERE number=? UNION SELECT 1 FROM external_invoice_refs WHERE reference=?',(ext,ext)).fetchone(),'Esa factura ya está registrada.')
   m=re.fullmatch(r'(\d{4})/S(\d+)',ext)
   if m:
    counter=c.execute('SELECT last_number FROM invoice_counters WHERE year=?',(int(m[1]),)).fetchone();require(counter and int(m[2])<=counter[0],'La factura externa supera el último número reservado de la serie; revisa la numeración antes de incorporarla.')
   c.execute('INSERT INTO external_invoice_refs VALUES (?,?)',(ext,oid))
  if s.require_customer_details:
   require(p.get('details'),'Completa los datos de contacto y entrega del borrador antes de confirmar.')
   if p['details'].get('missing_phone_reason'):pickup_contact_exception(p['delivery'],p['details']['contact_snapshot'],p['details']['missing_phone_reason'])
   else:customer_details.clean_contact(p['details']['contact_snapshot'],phone_required=False)
   customer_details.address(p['fiscal'],False)
   if p['delivery']=='shipping':customer_details.address(p['details'].get('delivery_snapshot'),phone_required=False)
  cfg=s.settings(c);terms={k:cfg[k] for k in DEFAULTS};terms.update(vat_percent=21,prices_include_vat=False,buyer_type='business',manual=True,origin=p['origin'],created_by=a['id'],fiscal_snapshot=p['fiscal'],external_invoice=ext,notes=p['notes'],manual_items=p['items'])
  terms.update(p.get('details',{}))
  terms.update(eq.terms(p['fiscal'],21))
  if p.get('taxes'):terms['taxes']=p['taxes']
  else:require(not terms['equivalence_percent'],'Guarda y revisa el borrador con recargo antes de confirmarlo.')
  if p.get('pending_reservation_id'):
   terms.update(source_reservation=p['pending_reservation_id'],split_at=s.clock())
  if collected:
   terms['historical_collection']=collected
   p['mode']='purchase';p['deadline']=None
  c.execute('INSERT INTO orders(id,user_id,mode,state,delivery,postcode,address,items,net,vat,goods,shipping,total,deposit,created,deadline,terms,request_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(oid,p['client_id'],p['mode'],'fulfilled' if collected else 'quoted' if p['mode']=='quote' else 'reserved',p['delivery'],p['postcode'],p['address'],json.dumps(p['items']),p['net'],p['vat'],p['goods'],p['shipping'],p['total'],portion(p['goods'],cfg['deposit_percent']),p['operation_at'],p['deadline'],json.dumps(terms),draft['id']))
  if dist:distributors.assign_client_tx(s,c,a['id'],p['client_id'],dist,'Alta manual con origen distribuidor')
  if p['mode']!='quote':
   for i in p['items']:c.execute("UPDATE stock SET state=?,order_id=? WHERE code=?",('sold' if collected else 'reserved',oid,i['code']))
  envelopes.bind(c,draft['id'],oid)
  pending_reservations.bind(c,p.get('pending_reservation_id'),oid)
  if p.get('pending_reservation_id'):s.audit(c,a['id'],'pending_reservation_split',p['pending_reservation_id'],{'order_id':oid,'codes':[i['code'] for i in p['items']],'historical_collection':collected})
  c.execute('UPDATE manual_drafts SET order_id=? WHERE id=?',(oid,draft['id']));s.audit(c,a['id'],'manual_order_confirmed',oid,{'draft':draft['id'],'origin':p['origin'],'client':p['client_name'],'administrator':{k:a[k] for k in ('id','name','email')}});return s.export_order(c,s.order(c,oid))

def delete(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);r=c.execute('SELECT * FROM manual_drafts WHERE id=?',(d.get('id'),)).fetchone();require(r and not r['order_id'] and d.get('version')==r['version'],'Borrador no disponible.')
  c.execute('DELETE FROM manual_drafts WHERE id=?',(r['id'],));s.audit(c,a['id'],'manual_draft_deleted',r['id'],{});return {'ok':True}


def adjust_unpaid(s,token,d):
 """Audit a manual order correction before any payment or invoice exists."""
 with s.tx() as c:
  a=s.user(c,token,True);o=s.order(c,d.get('order_id'));terms=json.loads(o['terms'])
  require(not terms.get('warehouse_departures'),'Hay salidas de almacén registradas; no admite esta corrección.')
  require(terms.get('manual') and o['state']=='reserved' and o['paid']==0,'Solo admite pedidos manuales reservados sin cobros.')
  require(not c.execute('SELECT 1 FROM receipts WHERE order_id=? UNION SELECT 1 FROM invoices WHERE order_id=? UNION SELECT 1 FROM payments WHERE order_id=?',(o['id'],o['id'],o['id'])).fetchone(),'El pedido ya tiene cobros, facturas o pagos; requiere otro proceso.')
  require(not c.execute('SELECT 1 FROM order_distributors WHERE order_id=?',(o['id'],)).fetchone(),'El pedido tiene comisión; requiere revisión específica.')
  require(d.get('previous_total')==o['total'] and d.get('previous_created')==o['created'],'El pedido ha cambiado. Revisa sus datos.')
  reason=text(d.get('reason',''),'motivo de corrección',1000,True)
  stamp=d.get('operation_at');require(type(stamp)==int and 946684800<=stamp<=o['created'] and stamp<=s.clock(),'Fecha de operación no válida.')
  discounts=d.get('discounts');require(isinstance(discounts,dict) and discounts,'Indica el descuento por pallet.')
  items=json.loads(o['items']);require(set(discounts)<=set(i['code'] for i in items),'Pallet ajeno al pedido.')
  old_items=json.loads(o['items'])
  for i in items:
   reduction=amount(discounts.get(i['code'],0),'descuento adicional');require(reduction<i['price'],'El descuento debe ser inferior al precio del pallet.')
   i['price']-=reduction;i['discount']=i.get('discount',0)+reduction
  net=sum(i['price'] for i in items);v=eq.calculate(net,eq.shipping_net(o),terms,eq.breakdown(o)['shipping_vat']);eq.put(terms,v);vat=v['vat'];goods=v['goods'];total=v['total']
  require(total==d.get('expected_total') and total<o['total'],'El total resultante no coincide con el importe acordado.')
  correction={'previous_total':o['total'],'total':total,'previous_created':o['created'],'operation_at':stamp,'discounts':discounts,'reason':reason}
  terms['manual_adjustment']=correction;terms['manual_items']=items
  terms['notes']=(terms.get('notes','')+'\nCorrección: '+reason).strip()
  c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,total=?,deposit=?,created=?,terms=? WHERE id=?',(json.dumps(items),net,vat,goods,total,portion(goods,terms['deposit_percent']),stamp,json.dumps(terms),o['id']))
  s.audit(c,a['id'],'manual_order_adjusted',o['id'],dict(correction,before_items=old_items,after_items=items))
  return s.export_order(c,s.order(c,o['id']))


def creator(c,order):
 """Administrative view only. Confirmation author, not the draft's last editor."""
 if not order['terms'].get('manual'):return None
 event=c.execute("SELECT actor,detail,created FROM audit WHERE target=? AND action='manual_order_confirmed' ORDER BY id LIMIT 1",(order['id'],)).fetchone()
 uid=event['actor'] if event else order['terms'].get('created_by')
 if not uid:return None
 snapshot=json.loads(event['detail']).get('administrator') if event else None
 if snapshot and snapshot.get('id')==uid:
  result={k:snapshot.get(k,'') for k in ('id','name','email')}
 else:
  user=c.execute('SELECT id,name,email FROM users WHERE id=?',(uid,)).fetchone()
  result=dict(user) if user else dict(id=uid,name='Cuenta no disponible',email='')
 result['created_at']=event['created'] if event else None
 return result
