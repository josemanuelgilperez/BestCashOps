import pallet_visibility
import warehouse
import equivalence as eq
import customer_names as names
"""Transactional, test-only pallet commerce. All amounts are integer EUR cents."""
import hashlib, hmac, json, os, re, secrets, sqlite3, time
from billing import init_schema, receipt
from mail_delivery import init as init_mail, enqueue
from contextlib import contextmanager
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

DAY=86400
DEFAULTS={'deposit_percent':20,'reservation_days':14,'quote_days':14,'pickup_days':14,'normal_pallet_limit':5,'vat_percent':21,'prices_include_vat':False,'reminder_days':2,'checkout_minutes':60}
class RuleError(ValueError):pass

def require(condition,message):
    if not condition:raise RuleError(message)
RESALE_DECLARATION='Compro estos productos para su reventa en el marco de mi actividad comercial o profesional.'
def require_resale(data):
    require(data.get('resale_confirmed') is True,'Confirma que compras para reventa en el marco de tu actividad comercial o profesional. Recarga la página si no aparece esta opción.')
    require(data.get('buyer_type')=='business','La tienda admite compras para reventa. Recarga la página para actualizar el formulario.')
    return data
def cents(value):return int((Decimal(str(value))*100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def portion(value,percent):return int((Decimal(value)*Decimal(str(percent))/100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def digest(value):return hashlib.sha256(value.encode()).hexdigest()
def password_hash(value,salt):return hashlib.pbkdf2_hmac('sha256',value.encode(),bytes.fromhex(salt),300000).hex()
def now():return int(time.time())

class Commerce:
 def __init__(self,db,catalog,rates,clock=now,inventory=None,live=False):
    self.live=live
    self.require_customer_details=True
    if inventory and inventory.namespace=='bestcash-live' and not live:raise RuleError('El inventario real requiere modo real explícito.')
    self.inventory=None
    self.db=str(db);self.catalog=Path(catalog);self.rates=Path(rates);self.clock=clock
    Path(db).parent.mkdir(parents=True,exist_ok=True)
    with self.tx() as c:
      c.executescript('''
      CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY,email TEXT UNIQUE NOT NULL,name TEXT NOT NULL,salt TEXT NOT NULL,password TEXT NOT NULL,role TEXT NOT NULL DEFAULT 'customer',vip INTEGER NOT NULL DEFAULT 0,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY,user_id TEXT NOT NULL,expires INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS stock(code TEXT PRIMARY KEY,name TEXT NOT NULL,price INTEGER NOT NULL,source_status TEXT NOT NULL,state TEXT NOT NULL,order_id TEXT);
      CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY,user_id TEXT NOT NULL,mode TEXT NOT NULL,state TEXT NOT NULL,delivery TEXT NOT NULL,postcode TEXT NOT NULL,address TEXT NOT NULL,items TEXT NOT NULL,net INTEGER NOT NULL,vat INTEGER NOT NULL,goods INTEGER NOT NULL,shipping INTEGER NOT NULL,total INTEGER NOT NULL,deposit INTEGER NOT NULL,paid INTEGER NOT NULL DEFAULT 0,forfeited INTEGER NOT NULL DEFAULT 0,created INTEGER NOT NULL,deadline INTEGER,pickup_deadline INTEGER,terms TEXT NOT NULL,quote_id TEXT,request_key TEXT NOT NULL,UNIQUE(user_id,request_key));
      CREATE TABLE IF NOT EXISTS payments(id TEXT PRIMARY KEY,order_id TEXT NOT NULL,kind TEXT NOT NULL,amount INTEGER NOT NULL,state TEXT NOT NULL,session_id TEXT UNIQUE,url TEXT,expires INTEGER NOT NULL,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY,actor TEXT NOT NULL,action TEXT NOT NULL,target TEXT NOT NULL,detail TEXT NOT NULL,created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY,user_id TEXT NOT NULL,order_id TEXT NOT NULL,kind TEXT NOT NULL,text TEXT NOT NULL,created INTEGER NOT NULL,UNIQUE(order_id,kind));
      ''')
      from manual_orders import init as init_manual
      init_manual(c)
      import pending_reservations
      pending_reservations.init(c)
      from distributors import init as init_distributors
      init_distributors(c)
      import customer_details
      customer_details.init(c)
      names.init(c)
      init_schema(c)
      init_mail(c)
      for k,v in DEFAULTS.items():c.execute('INSERT OR IGNORE INTO settings VALUES (?,?)',(k,json.dumps(v)))
      for r in json.loads(self.catalog.read_text()):
        c.execute('INSERT OR IGNORE INTO stock VALUES (?,?,?,?,?,NULL)',(r['code'],r['name'],cents(r['precio_final']),r['status'],'available' if r['status']=='Disponible' else 'external_reserved'))
    Path(db).chmod(0o600)
    self.inventory=inventory
 @contextmanager
 def tx(self):
    c=sqlite3.connect(self.db,timeout=15,isolation_level=None);c.row_factory=sqlite3.Row
    try:
      c.execute('PRAGMA foreign_keys=ON');c.execute('BEGIN IMMEDIATE')
      if self.inventory:
        c.execute('CREATE TABLE IF NOT EXISTS inventory_outbox(id INTEGER PRIMARY KEY,payload TEXT NOT NULL)')
        binding=c.execute("SELECT value FROM settings WHERE key='inventory_namespace'").fetchone()
        require(binding is None or json.loads(binding['value'])==self.inventory.namespace,'La base de pedidos pertenece a otro inventario.')
        c.execute("INSERT OR IGNORE INTO settings VALUES ('inventory_namespace',?)",(json.dumps(self.inventory.namespace),))
        self.inventory.drain(c)
        self.inventory.sync(c)
        before={r['code']:dict(r) for r in c.execute('SELECT * FROM stock')}
      yield c
      if self.inventory:self.inventory.stage(c,before)
      c.commit()
      if self.inventory:
        # Commit local payment and outbox before publishing sold/released state.
        # Retry before the next operation if the remote commit is interrupted.
        c.execute('BEGIN IMMEDIATE');self.inventory.drain(c);c.commit()
    except Exception:c.rollback();raise
    finally:c.close()
 def settings(self,c):return {r['key']:json.loads(r['value']) for r in c.execute('SELECT * FROM settings')}
 def audit(self,c,actor,action,target,detail):c.execute('INSERT INTO audit(actor,action,target,detail,created) VALUES (?,?,?,?,?)',(actor,action,target,json.dumps(detail,ensure_ascii=False),self.clock()))
 def message(self,c,o,kind,text):
    c.execute('INSERT OR IGNORE INTO messages(user_id,order_id,kind,text,created) VALUES (?,?,?,?,?)',(o['user_id'],o['id'],kind,text,self.clock()))
    if self.live and not json.loads(o['terms']).get('manual'):
      user=c.execute('SELECT email FROM users WHERE id=?',(o['user_id'],)).fetchone()
      enqueue(c,digest(o['id']+':'+kind),user['email'],'BestCash · '+o['id'],text+'\n\nConsulta tu pedido: https://ventadelotes.bestcash.es/mi-cuenta/')
 def request_reset(self,email):
    require(isinstance(email,str) and len(email)<=254,'Correo no válido.')
    with self.tx() as c:
      c.execute('DELETE FROM password_resets WHERE expires<=?',(self.clock(),))
      u=c.execute('SELECT * FROM users WHERE email=?',(email.strip().lower(),)).fetchone()
      if u and self.live:
        recent=c.execute('SELECT 1 FROM password_resets WHERE user_id=? AND expires>?',(u['id'],self.clock()+12*60)).fetchone()
        if not recent:
          token=secrets.token_urlsafe(32);hashed=digest(token)
          c.execute('INSERT INTO password_resets VALUES (?,?,?)',(hashed,u['id'],self.clock()+15*60))
          enqueue(c,'reset-'+hashed,u['email'],'BestCash · Restablecer contraseña','Abre este enlace para elegir una nueva contraseña. Caduca en 15 minutos y solo puede usarse una vez. Si no lo solicitaste, ignora este mensaje.\n\nhttps://ventadelotes.bestcash.es/mi-cuenta/#restablecer='+token)
    return {'ok':True,'message':'Si existe una cuenta con ese correo, recibirás las instrucciones.'}
 def reset_password(self,token,password):
    require(isinstance(token,str) and 20<=len(token)<=100,'Enlace no válido.')
    require(isinstance(password,str) and 12<=len(password)<=200,'La contraseña debe tener entre 12 y 200 caracteres.')
    with self.tx() as c:
      r=c.execute('SELECT * FROM password_resets WHERE token=? AND expires>?',(digest(token),self.clock())).fetchone();require(r is not None,'El enlace ha caducado o ya se ha utilizado.')
      salt=secrets.token_hex(16);c.execute('UPDATE users SET salt=?,password=? WHERE id=?',(salt,password_hash(password,salt),r['user_id']))
      c.execute('DELETE FROM sessions WHERE user_id=?',(r['user_id'],));c.execute('DELETE FROM password_resets WHERE user_id=?',(r['user_id'],))
      self.audit(c,r['user_id'],'password_reset',r['user_id'],{})
    return {'ok':True}

 def public_user(self,u):return {k:('' if k=='email' and u[k].endswith('@clientes.invalid') else u[k]) for k in ('id','email','name','role','vip')}
 def create_user(self,email,password,name,role='customer',surname='',contact_phone=None,followup_opt_in=False):
    identity=names.clean(name,surname)
    require(isinstance(email,str) and len(email)<=254 and re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email.strip()),'Introduce un correo válido.')
    require(isinstance(password,str) and 12<=len(password)<=200,'La contraseña debe tener entre 12 y 200 caracteres.')
    require(role in ('customer','admin'),'Rol no válido.')
    require(role!='admin' or email.strip().lower().endswith('@bestcash.es'),'Los administradores deben utilizar un correo @bestcash.es.')
    require(isinstance(name,str) and 2<=len(name.strip())<=100,'Indica tu nombre (2–100 caracteres).')
    salt=secrets.token_hex(16);uid=secrets.token_urlsafe(18)
    try:
      with self.tx() as c:
        c.execute('INSERT INTO users VALUES (?,?,?,?,?,?,0,?)',(uid,email.strip().lower(),name.strip(),salt,password_hash(password,salt),role,self.clock()))
        names.write(c,uid,identity)
        if followup_opt_in and role=='customer':
          c.execute('INSERT INTO assistance_clients(client,consent_at) VALUES(?,?)',(uid,self.clock()))
        if contact_phone is not None:
          c.execute('INSERT INTO customer_contacts(user_id,payload) VALUES (?,?)',(uid,json.dumps({'name':name.strip(),'phone':contact_phone})))
        self.audit(c,uid,'account_created',uid,{'role':role})
    except sqlite3.IntegrityError:raise RuleError('No se puede crear esa cuenta. Prueba a iniciar sesión.')
    return uid
 def login(self,email,password):
    require(isinstance(email,str) and isinstance(password,str) and len(password)<=200,'Credenciales no válidas.')
    with self.tx() as c:
      u=c.execute('SELECT * FROM users WHERE email=?',(email.strip().lower(),)).fetchone()
      check=password_hash(password,u['salt'] if u else '0'*32)
      require(u is not None and hmac.compare_digest(check,u['password']),'Correo o contraseña incorrectos.')
      require(u['role']!='admin' or u['email'].lower().endswith('@bestcash.es'),'Los administradores deben utilizar un correo @bestcash.es.')
      token=secrets.token_urlsafe(32);c.execute('DELETE FROM sessions WHERE expires<?',(self.clock(),));c.execute('INSERT INTO sessions VALUES (?,?,?)',(digest(token),u['id'],self.clock()+DAY))
      return token,self.public_user(u)
 def user(self,c,token,admin=False):
    u=c.execute('SELECT u.* FROM users u JOIN sessions s ON s.user_id=u.id WHERE s.token=? AND s.expires>?',(digest(token),self.clock())).fetchone()
    require(u is not None,'Debes iniciar sesión.')
    require(u['role']!='admin' or u['email'].lower().endswith('@bestcash.es'),'Los administradores deben utilizar un correo @bestcash.es.')
    if admin:require(u['role']=='admin','Solo administración puede realizar esta acción.')
    return u
 def logout(self,token):
    with self.tx() as c:c.execute('DELETE FROM sessions WHERE token=?',(digest(token),))
 def set_settings(self,token,values):
    with self.tx() as c:
      u=self.user(c,token,True);require(isinstance(values,dict) and set(values)<=set(DEFAULTS),'Configuración no válida.')
      for k,v in values.items():
        if k=='prices_include_vat':require(v is None or type(v)==bool,'Indica si el precio incluye IVA.')
        elif k in ('vat_percent','deposit_percent'):
          require((v is None and k=='vat_percent') or (type(v) in (int,float) and 0<=v<=100 and (k!='deposit_percent' or v>0)),'Porcentaje no válido.')
        else:require((v is None and k=='normal_pallet_limit') or (type(v)==int and 1<=v<=3650),'Plazo o límite no válido.')
        if k=='checkout_minutes':require(v>=31 and v<=1440,'La sesión de pago debe durar entre 31 y 1440 minutos.')
        c.execute('UPDATE settings SET value=? WHERE key=?',(json.dumps(v),k))
      self.audit(c,u['id'],'settings_changed','settings',values)
      return self.settings(c)
 def save_rates(self,token,config):
    require(isinstance(config,dict) and type(config.get('enabled'))==bool and isinstance(config.get('rates'),list),'Tabla de transporte no válida.')
    require(len(config['rates'])<=10000,'Demasiadas tarifas.')
    for r in config['rates']:
      require(isinstance(r,dict) and isinstance(r.get('prefix'),str) and re.fullmatch(r'\d{0,5}',r['prefix']) is not None and type(r.get('amount_cents'))==int and 0<=r['amount_cents']<=10000000 and type(r.get('tax_included'))==bool and isinstance(r.get('zone'),str) and len(r['zone'])<=100,'Revisa cada tarifa: prefix, amount_cents, tax_included y zone.')
    prefixes=[r['prefix'] for r in config['rates']];require(len(prefixes)==len(set(prefixes)),'Hay prefijos duplicados.')
    with self.tx() as c:
      u=self.user(c,token,True);c.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',('shipping_rates',json.dumps(config)));self.audit(c,u['id'],'rates_changed','rates',config)
 def tariff(self,c,postcode,count,settings):
    require(re.fullmatch(r'(0[1-9]|[1-4]\d|5[0-2])\d{3}',postcode) is not None,'Código postal no válido.')
    config=self.settings(c).get('shipping_rates') or json.loads(self.rates.read_text())
    require(config.get('enabled'),'La tarifa de transporte está pendiente. Elige recogida o agencia propia, o consulta con BestCash.')
    matches=[r for r in config['rates'] if postcode.startswith(r['prefix'])]
    require(matches,'No hay tarifa disponible para ese código postal.')
    rank=max(len(r['prefix']) for r in matches);matches=[r for r in matches if len(r['prefix'])==rank];require(len(matches)==1,'La tarifa requiere revisión.')
    r=matches[0];amount=r['amount_cents']*count
    return amount if r['tax_included'] else amount+portion(amount,settings['vat_percent'])
 def order(self,c,oid,u=None):
    o=c.execute('SELECT * FROM orders WHERE id=?',(oid,)).fetchone();require(o is not None,'Pedido no encontrado.')
    if u is not None:require(o['user_id']==u['id'] or u['role']=='admin','Pedido no encontrado.')
    return o
 def export_order(self,c,o):
    from content_quantity import enrich_items
    from order_removals import can_remove
    d=dict(o);d['items']=enrich_items(c,json.loads(d['items']));d['terms']=json.loads(d['terms'])
    # Enrich both views consistently without rewriting the stored agreement.
    if 'manual_items' in d['terms']:
      d['terms']['manual_items']=enrich_items(c,d['terms']['manual_items'])
    d['taxes']=eq.breakdown(o);d['balance']=max(0,d['total']-d['paid']) if d['state'] not in ('cancelled','expired','payment_expired','converted') else 0;d['payments']=[{k:r[k] for k in ('id','kind','amount','state','expires')} for r in c.execute('SELECT * FROM payments WHERE order_id=? ORDER BY created',(o['id'],))];d['can_remove_pallets']=can_remove(self,c,o);return d
 def has_final_invoice(self,c,oid):return bool(c.execute("SELECT 1 FROM invoices WHERE order_id=? AND state='issued' AND json_extract(payload,'$.kind')='final'",(oid,)).fetchone())
 def release(self,c,o):
    require(not warehouse.departed(o),"Hay pallets que ya han salido del almacén; no se pueden liberar.");c.execute("UPDATE stock SET state='available',order_id=NULL WHERE order_id=?",(o['id'],))
 def sweep(self,c):
    for o in c.execute("SELECT * FROM orders WHERE state IN ('reserved','quoted') AND deadline<=?",(self.clock(),)).fetchall():
      pending=c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open')",(o['id'],)).fetchone()
      if c.execute("SELECT 1 FROM invoices WHERE order_id=? AND state='issued' AND json_extract(payload,'$.kind')='final'",(o['id'],)).fetchone():continue
      if pending or warehouse.departed(o):continue # Reconcile the Stripe session before releasing a pallet.
      self.release(c,o);c.execute("UPDATE orders SET state='expired',forfeited=? WHERE id=?",(o['paid'] if o['state']=='reserved' and json.loads(o['terms']).get('buyer_type')=='business' else 0,o['id']))
      self.audit(c,'system','expired',o['id'],{'forfeited':o['paid'] if json.loads(o['terms']).get('buyer_type')=='business' else 0});self.message(c,o,'expired','Ha vencido el plazo y la mercancía se ha liberado. Consulta con BestCash el tratamiento de la señal conforme a las condiciones y tus derechos aplicables.')
    for o in c.execute("SELECT * FROM orders WHERE state='reserved' AND deadline IS NOT NULL").fetchall():
      terms=json.loads(o['terms'])
      if self.clock()<o['deadline']<=self.clock()+terms['reminder_days']*DAY:self.message(c,o,'reminder-'+str(o['deadline']),'Tu reserva vence próximamente. Consulta la fecha límite y el saldo en tu pedido.')
 def estimate(self,c,u,codes,delivery,postcode,address,mode,buyer_type='consumer',equivalence_status=None):
    cfg=self.settings(c)
    if equivalence_status is not None:require(equivalence_status in ('yes','no'),'Indica si estás sujeto a recargo de equivalencia en tus datos fiscales.')
    require(buyer_type in ('consumer','business'),'Selecciona el tipo de comprador.')
    require(cfg['vat_percent'] is not None and cfg['prices_include_vat'] is not None,'Falta confirmar el IVA de los precios en administración.')
    require(mode in ('purchase','deposit','vip','quote'),'Modalidad no válida.')
    require(mode!='vip' or u['vip'],'La reserva sin señal requiere autorización VIP.')
    require(isinstance(codes,list) and 1<=len(codes)<=1000 and all(isinstance(x,str) for x in codes) and len(codes)==len(set(codes)),'Selecciona pallets distintos.')
    require(delivery in ('pickup','shipping','own-carrier'),'Entrega no válida.')
    require(isinstance(postcode,str) and len(postcode)<=5 and isinstance(address,str) and len(address)<=800,'Dirección no válida.')
    if delivery=='shipping':require(len(address.strip())>=10,'Indica la dirección completa de entrega.')
    content_units={r['code']:r.get('total_units') for r in json.loads(self.catalog.read_text())}
    if self.inventory:content_units={r['code']:r['units'] for r in c.execute('SELECT * FROM inventory_units')}
    items=[]
    for code in sorted(codes):
      require(code not in pallet_visibility.hidden(c),'El pallet '+code+' no está disponible en la tienda.')
      stock=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone();require(stock is not None and stock['state']=='available',f'El pallet {code} ya no está disponible.')
      items.append({'code':code,'name':stock['name'],'price':stock['price'],'units':content_units.get(code)})
    if mode=='deposit' and not u['vip']:
      require(cfg['normal_pallet_limit'] is not None,'Falta fijar el límite de pallets para reservas normales.')
      used=sum(len(json.loads(r['items'])) for r in c.execute("SELECT items FROM orders WHERE user_id=? AND mode='deposit' AND state IN ('awaiting_payment','reserved')",(u['id'],)))
      require(used+len(items)<=cfg['normal_pallet_limit'],'Superas el límite de pallets reservados para tu cuenta.')
    subtotal=sum(r['price'] for r in items)
    if cfg['prices_include_vat']:
      gross=subtotal;net=int((Decimal(gross)/(1+Decimal(str(cfg['vat_percent']))/100)).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
    else:net=subtotal;gross=net+portion(net,cfg['vat_percent'])
    shipping=self.tariff(c,postcode,len(items),cfg) if delivery=='shipping' else 0
    t=dict({k:cfg[k] for k in DEFAULTS},buyer_type=buyer_type);t.update(eq.terms({'equivalence':equivalence_status} if equivalence_status is not None else eq.profile(c,u['id']),cfg['vat_percent']))
    shipnet=eq.shipping_net({'shipping':shipping,'terms':dict(vat_percent=cfg['vat_percent'])});v=eq.calculate(net,shipnet,t,shipping-shipnet,gross-net);eq.put(t,v)
    return dict(v,items=items,terms=t)
 def preview_guest(self,data):
    with self.tx() as c:
      return self.estimate(c,{'id':'','vip':False},data.get('codes'),data.get('delivery'),data.get('postcode',''),data.get('address',''),data.get('mode'),'business')
 def preview(self,token,data):
    with self.tx() as c:
      self.sweep(c);u=self.user(c,token);return self.estimate(c,u,data.get('codes'),data.get('delivery'),data.get('postcode',''),data.get('address',''),data.get('mode'),data.get('buyer_type','consumer'),data.get('equivalence'))
 def create(self,token,data):
    request_key=data.get('request_key');require(isinstance(request_key,str) and 12<=len(request_key)<=100,'Identificador de solicitud no válido.')
    with self.tx() as c:
      self.sweep(c);u=self.user(c,token)
      existing=c.execute('SELECT * FROM orders WHERE user_id=? AND request_key=?',(u['id'],request_key)).fetchone()
      if existing:
        require(existing['mode']==data.get('mode') and existing['delivery']==data.get('delivery') and {i['code'] for i in json.loads(existing['items'])}==set(data.get('codes',[])),'La solicitud ya existe con otra selección.')
        return self.export_order(c,existing)
      if data.get('equivalence') is not None:require(data['equivalence']==eq.status(eq.profile(c,u['id'])),'Los datos fiscales han cambiado. Revisa el recargo y el total.')
      mode=data.get('mode');delivery=data.get('delivery');postcode=data.get('postcode','');address=names.title(data.get('address',''));quote_id=data.get('quote_id')
      totals=self.estimate(c,u,data.get('codes'),'pickup' if quote_id else delivery,postcode,address,mode,data.get('buyer_type','consumer'))
      if quote_id:
        q=self.order(c,quote_id,u);require(q['state']=='quoted' and (q['deadline'] is None or q['deadline']>self.clock()),'El presupuesto ya no está vigente.')
        require(set(data['codes'])=={r['code'] for r in json.loads(q['items'])} and delivery==q['delivery'] and postcode==q['postcode'] and address==q['address'],'No puedes modificar un presupuesto al confirmarlo.')
        require(data.get('buyer_type','consumer')==json.loads(q['terms']).get('buyer_type','consumer'),'El tipo de comprador debe coincidir con el presupuesto.')
        require(mode in ('purchase','deposit','vip'),'Selecciona compra o reserva.')
        totals={k:q[k] for k in ('net','vat','goods','shipping','total','deposit')};totals['items']=json.loads(q['items']);totals['terms']=json.loads(q['terms']);totals['terms']['manual']=False
      if data.get('resale_confirmed') is True:
        totals['terms']=dict(totals['terms'],resale_declaration=RESALE_DECLARATION,resale_confirmed_at=self.clock(),terms_version='resale-2026-09-23')
      if self.require_customer_details:
       import customer_details
       source=dict(data)
       if quote_id:source['delivery_details']=json.loads(q['terms']).get('delivery_snapshot')
       totals['terms'].update(customer_details.order_snapshot(self,c,u,source))
      oid='BC-'+secrets.token_hex(6).upper();state='quoted' if mode=='quote' else 'reserved' if mode=='vip' else 'awaiting_payment';deadline=self.clock()+totals['terms']['quote_days']*DAY if mode=='quote' and not u['vip'] else None
      c.execute('INSERT INTO orders(id,user_id,mode,state,delivery,postcode,address,items,net,vat,goods,shipping,total,deposit,created,deadline,terms,quote_id,request_key) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(oid,u['id'],mode,state,delivery,postcode,address,json.dumps(totals['items']),totals['net'],totals['vat'],totals['goods'],totals['shipping'],totals['total'],totals['deposit'],self.clock(),deadline,json.dumps(totals['terms']),quote_id,request_key))
      from distributors import inherit
      inherit(self,c,u['id'],oid)
      if mode!='quote':
        for item in totals['items']:c.execute("UPDATE stock SET state=?,order_id=? WHERE code=?",('reserved' if mode=='vip' else 'checkout',oid,item['code']))
      if quote_id:c.execute("UPDATE orders SET state='converted' WHERE id=?",(quote_id,))
      self.audit(c,u['id'],'order_created',oid,{'mode':mode,'quote_id':quote_id});return self.export_order(c,self.order(c,oid))
 def prepare_payment(self,token,oid):
    with self.tx() as c:
      self.sweep(c);u=self.user(c,token);o=self.order(c,oid,u)
      require(o['state'] in ('awaiting_payment','reserved') or (o['state']=='fulfilled' and warehouse.complete(o)),'Este pedido no admite pagos.')
      require(o['deadline'] is None or self.clock()<o['deadline'],'La reserva ha vencido.')
      current=c.execute("SELECT * FROM payments WHERE order_id=? AND state IN ('creating','open')",(oid,)).fetchone()
      if current:return dict(current)
      amount=o['deposit'] if o['state']=='awaiting_payment' and o['mode']=='deposit' else o['total']-o['paid']
      require(amount>=50,'El importe mínimo de pago es 0,50 €.')
      pid=secrets.token_urlsafe(18);terms=json.loads(o['terms']);expiry=self.clock()+terms['checkout_minutes']*60
      if o['deadline'] is not None:require(o['deadline']-self.clock()>=1860,'Queda menos de 31 minutos: contacta para ampliar el plazo o pagar al recoger.');expiry=min(expiry,o['deadline'])
      c.execute("INSERT INTO payments VALUES (?,?,?,?,'creating',NULL,NULL,?,?)",(pid,oid,'deposit' if o['state']=='awaiting_payment' and o['mode']=='deposit' else 'balance',amount,expiry,self.clock()))
      return dict(c.execute('SELECT * FROM payments WHERE id=?',(pid,)).fetchone())
 def attach_session(self,pid,session):
    with self.tx() as c:
      p=c.execute('SELECT * FROM payments WHERE id=?',(pid,)).fetchone();require(p is not None,'Pago no encontrado.')
      require(session.get('livemode') is self.live and session.get('amount_total')==p['amount'] and session.get('currency')=='eur','La sesión Stripe no corresponde al entorno o al importe.')
      require(session.get('client_reference_id')==pid,'Referencia de pago incorrecta.')
      c.execute("UPDATE payments SET session_id=?,url=?,state=CASE WHEN state='creating' THEN 'open' ELSE state END WHERE id=?",(session['id'],session.get('url'),pid))
 def settle(self,event_id,session,confirmed_at=None):
    require(session.get('livemode') is self.live,'El modo del pago no corresponde al entorno.')
    pid=session.get('client_reference_id')
    with self.tx() as c:
      if c.execute('SELECT 1 FROM events WHERE id=?',(event_id,)).fetchone():return
      p=c.execute('SELECT * FROM payments WHERE id=?',(pid,)).fetchone();require(p is not None,'Pago desconocido.')
      require(p['session_id'] in (None,session.get('id')) and session.get('amount_total')==p['amount'] and session.get('currency')=='eur','Importe, moneda o sesión incorrectos.')
      if session.get('payment_status')!='paid':return
      c.execute('INSERT INTO events VALUES (?,?)',(event_id,self.clock()))
      if p['state']=='paid':return
      require(p['state'] in ('open','creating'),'Este pago ya no está pendiente.')
      o=self.order(c,p['order_id']);require(o['state'] in ('awaiting_payment','reserved') or (o['state']=='fulfilled' and warehouse.complete(o)),'El pedido requiere revisión antes de aplicar este pago.')
      require(o['paid']+p['amount']<=o['total'],'El pago supera el saldo.')
      c.execute("UPDATE payments SET state='paid',session_id=?,url=NULL WHERE id=?",(session['id'],pid))
      paid=o['paid']+p['amount'];terms=json.loads(o['terms']);full=paid==o['total'];confirmed_at=max(p['created'],min(self.clock(),confirmed_at or self.clock()));deadline=None if full or o['mode']=='vip' else o['deadline'] if terms.get('manual') else confirmed_at+terms['reservation_days']*DAY
      if self.has_final_invoice(c,o['id']):deadline=None
      pickup=confirmed_at+terms['pickup_days']*DAY if full and o['delivery']!='shipping' else None
      c.execute('UPDATE orders SET paid=?,state=?,deadline=?,pickup_deadline=? WHERE id=?',(paid,'paid' if full else 'reserved',deadline,pickup,o['id']))
      c.execute('UPDATE stock SET state=? WHERE order_id=?',('sold' if full or terms.get('stock_sold_before_tax_update') else 'reserved',o['id']))
      warehouse.preserve(c,o)
      receipt(c,pid,o['id'],'simulation' if session['id'].startswith('sim_') else 'stripe',session['id'],p['amount'],confirmed_at,self.clock(),'stripe')
      self.audit(c,'stripe','payment_confirmed',o['id'],{'payment':pid,'amount':p['amount'],'test':not self.live});self.message(c,o,'payment-'+pid,('Pago confirmado. Consulta el saldo y los plazos actualizados en tu pedido.' if self.live else 'Pago de prueba confirmado. Consulta el saldo y los plazos actualizados en tu pedido.'))
 def failed_creation(self,pid):
    # Called only after a complete Stripe search, under the payment-operation lock.
    with self.tx() as c:
      p=c.execute('SELECT * FROM payments WHERE id=?',(pid,)).fetchone()
      if not p or p['state']!='creating' or p['session_id']:return
      require(self.clock()>p['expires']+60,'Todavía se está comprobando el pago.')
      c.execute("UPDATE payments SET state='failed' WHERE id=?",(pid,))
      o=self.order(c,p['order_id'])
      if o['state']=='awaiting_payment' and not self.has_final_invoice(c,o['id']):
        self.release(c,o);c.execute("UPDATE orders SET state='payment_expired' WHERE id=?",(o['id'],))
      self.audit(c,'system','payment_creation_failed',o['id'],{'payment':pid,'stripe_search_complete':True})
      self.message(c,o,'failed-'+pid,'No se inició el pago. Puedes volver a comprar o pagar el saldo desde tu pedido si la reserva sigue vigente.')
      self.sweep(c)
 def expire_session(self,pid,session):
    with self.tx() as c:
      p=c.execute('SELECT * FROM payments WHERE id=?',(pid,)).fetchone()
      if not p or p['state'] not in ('open','creating'):return
      require(session.get('livemode') is self.live and session.get('status')=='expired' and session.get('payment_status')!='paid' and session.get('client_reference_id')==pid and p['session_id'] in (None,session.get('id')),'No se ha confirmado la caducidad del pago.')
      c.execute("UPDATE payments SET state='expired',url=NULL WHERE id=?",(pid,));o=self.order(c,p['order_id'])
      if o['state']=='awaiting_payment' and not self.has_final_invoice(c,o['id']):self.release(c,o);c.execute("UPDATE orders SET state='payment_expired' WHERE id=?",(o['id'],))
      self.sweep(c)
 def abandon_unstarted(self,c):
    for o in c.execute("SELECT * FROM orders WHERE state='awaiting_payment'").fetchall():
      if self.has_final_invoice(c,o['id']):continue
      terms=json.loads(o['terms']);repriced=terms.get('price_agreed_at')
      pending=c.execute("SELECT 1 FROM payments WHERE order_id=?"+(" AND state IN ('creating','open')" if repriced else ''),(o['id'],)).fetchone()
      if self.clock()-(repriced or o['created'])>terms['checkout_minutes']*60 and not pending:
        self.release(c,o);c.execute("UPDATE orders SET state='payment_expired' WHERE id=?",(o['id'],));self.audit(c,'system','checkout_abandoned',o['id'],{})
 def snapshot(self,token):
    with self.tx() as c:
      self.sweep(c);self.abandon_unstarted(c);u=self.user(c,token)
      from distributors import portal_identity
      return {'distributor_portal':portal_identity(c,u['id']),'user':self.public_user(u),'orders':[self.export_order(c,r) for r in c.execute("SELECT * FROM orders WHERE user_id=? AND json_extract(terms,'$.deletion') IS NULL ORDER BY created DESC",(u['id'],))],'messages':[dict(r) for r in c.execute('SELECT * FROM messages WHERE user_id=? ORDER BY id DESC LIMIT 30',(u['id'],))],'settings':self.settings(c)}
 def availability(self):
    with self.tx() as c:
      self.sweep(c);self.abandon_unstarted(c);hidden=pallet_visibility.hidden(c);return {r['code']:('hidden' if r['code'] in hidden else r['state']) for r in c.execute('SELECT code,state FROM stock')}
 def admin_snapshot(self,token):
    with self.tx() as c:
      self.sweep(c);self.abandon_unstarted(c);self.user(c,token,True)
      from distributors import directory,mapping,commission
      from manual_orders import creator
      attributed=mapping(c);orders=[self.export_order(c,o) for o in c.execute('SELECT * FROM orders ORDER BY created DESC LIMIT 500')]
      for o in orders:
       o['manual_creator']=creator(c,o)
       o['distributor']=attributed.get(o['id'])
       if o['distributor']:o['commission']=commission(o,o['distributor'])
      import pending_reservations
      orders.extend(pending_reservations.listing(self,c))
      return {'distributors':directory(c),'settings':self.settings(c),'rates':self.settings(c).get('shipping_rates') or json.loads(self.rates.read_text()),'users':[self.public_user(u) for u in c.execute('SELECT * FROM users ORDER BY created DESC')],'orders':orders,'audit':[dict(r) for r in c.execute('SELECT * FROM audit ORDER BY id DESC LIMIT 100')]}
 def admin_action(self,token,data):
    with self.tx() as c:
      self.sweep(c);u=self.user(c,token,True);action=data.get('action');reason=data.get('reason','');require(isinstance(reason,str) and 3<=len(reason)<=500,'Escribe el motivo para el registro de cambios.')
      if action=='vip':
        require(type(data.get('vip'))==bool,'Valor VIP no válido.');target=data.get('user_id');require(c.execute('SELECT 1 FROM users WHERE id=?',(target,)).fetchone(),'Cliente no encontrado.');c.execute('UPDATE users SET vip=? WHERE id=?',(int(data['vip']),target))
      elif action=='external_sale':
        code=data.get('code');r=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone();require(r is not None and r['state']=='available','El pallet no está disponible.');target=code;c.execute("UPDATE stock SET state='external_sold' WHERE code=?",(code,))
      else:
        o=self.order(c,data.get('order_id'));target=o['id'];pending=c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open')",(target,)).fetchone();require(not pending,'Hay una sesión de pago en curso. Debe resolverse antes de intervenir.')
        if action=='warehouse_departure':warehouse.record(self,c,u,o,data)
        elif action=='payment_due':warehouse.set_due(self,c,u,o,data)
        elif action=='add_pallet':
          terms=json.loads(o['terms']);items=json.loads(o['items']);code=data.get('code')
          require(o['state']=='reserved' and o['mode']=='vip' and o['delivery'] in ('pickup','own-carrier') and o['paid']==0 and not terms.get('manual'),'Añadir pallets requiere una reserva VIP online sin cobros y sin transporte contratado.')
          require(terms.get('prices_include_vat') is False and not terms.get('external_invoice'),'Revisa las condiciones de facturación de la reserva.')
          require(o['user_id']==data.get('user_id'),'El cliente no coincide con la reserva.')
          if code in {i['code'] for i in items}:
            require(c.execute("SELECT 1 FROM audit WHERE action='order_pallet_added' AND target=? AND json_extract(detail,'$.code')=? AND json_extract(detail,'$.request_key')=?",(target,code,data.get('request_key'))).fetchone(),'El pallet ya pertenece al pedido.');return
          require(isinstance(data.get('request_key'),str) and 12<=len(data['request_key'])<=100,'Identificador de solicitud no válido.')
          require(data.get('previous_total')==o['total'] and data.get('previous_codes')==[i['code'] for i in items],'La reserva ha cambiado. Revisa sus datos antes de añadir el pallet.')
          require(not c.execute('SELECT 1 FROM payments WHERE order_id=? UNION SELECT 1 FROM receipts WHERE order_id=? UNION SELECT 1 FROM invoices WHERE order_id=?',(target,target,target)).fetchone(),'Hay cobros, intentos de pago o facturas: se requiere revisión antes de ampliar la reserva.')
          stock=c.execute('SELECT * FROM stock WHERE code=?',(code,)).fetchone();require(stock is not None and stock['state']=='available' and stock['order_id'] is None,'El pallet no está disponible.')
          require(stock['price']>0 and stock['price']==data.get('expected_price'),'Ha cambiado el precio del pallet. Revisa la operación.')
          if self.inventory:
            row=c.execute('SELECT units FROM inventory_units WHERE code=?',(code,)).fetchone();units=row['units'] if row else None
          else:units=next((r.get('total_units') for r in json.loads(self.catalog.read_text()) if r['code']==code),None)
          added={'code':code,'name':stock['name'],'price':stock['price'],'units':units};updated=items+[added];net=sum(i['price'] for i in updated);v=eq.calculate(net,eq.shipping_net(o),terms,eq.breakdown(o)['shipping_vat']);eq.put(terms,v);vat=v['vat'];goods=v['goods'];total=v['total']
          require(data.get('expected_total')==total,'El total calculado no coincide con el revisado.')
          c.execute('UPDATE orders SET items=?,net=?,vat=?,goods=?,total=?,deposit=?,terms=? WHERE id=?',(json.dumps(updated),net,vat,goods,total,portion(goods,terms['deposit_percent']),json.dumps(terms),target))
          c.execute("UPDATE stock SET state='reserved',order_id=? WHERE code=?",(target,code))
          self.audit(c,u['id'],'order_pallet_added',target,{'code':code,'request_key':data['request_key'],'reason':reason,'before_items':items,'after_items':updated,'previous_total':o['total'],'total':total})
        elif action=='extend':
          require(not warehouse.departed(o),'La mercancía ya ha salido: modifica el vencimiento del cobro, no la reserva.')
          date=data.get('deadline');require(type(date)==int and date>self.clock(),'La nueva fecha debe ser futura.')
          require(o['state'] in ('reserved','quoted','paid'),'Este pedido no admite ampliación.')
          if o['state']=='paid':require(o['delivery']!='shipping','El envío no tiene plazo de recogida.');require(date>(o['pickup_deadline'] or 0),'La ampliación debe alargar el plazo.');c.execute('UPDATE orders SET pickup_deadline=? WHERE id=?',(date,target))
          else:require(o['mode']!='vip','Las reservas VIP no tienen vencimiento.');require(date>(o['deadline'] or 0),'La ampliación debe alargar el plazo.');c.execute('UPDATE orders SET deadline=? WHERE id=?',(date,target))
        elif action=='cash':
          require(o['state']=='reserved' and o['delivery']=='pickup','El saldo al contado se registra para recogidas en almacén.');amount=o['total']-o['paid'];c.execute("UPDATE orders SET paid=total,state='paid',deadline=NULL,pickup_deadline=? WHERE id=?",(self.clock()+json.loads(o['terms'])['pickup_days']*DAY,target));c.execute("UPDATE stock SET state='sold' WHERE order_id=?",(target,));rid=secrets.token_urlsafe(18);receipt(c,rid,target,'cash','cash-'+rid,amount,self.clock(),self.clock(),u['id']);warehouse.preserve(c,o);self.audit(c,u['id'],'cash_received',target,{'amount':amount,'reason':reason,'receipt_id':rid})
        elif action=='cancel':
          require(o['state'] in ('awaiting_payment','reserved','quoted'),'Este pedido requiere otro proceso de revisión.');require(not c.execute("SELECT 1 FROM invoices WHERE order_id=? AND state='issued'",(o['id'],)).fetchone(),'El pedido tiene facturas emitidas; requiere rectificación antes de cancelar.');self.release(c,o);c.execute("UPDATE orders SET state='cancelled',forfeited=0 WHERE id=?",(target,));self.message(c,o,'cancelled','Administración ha resuelto la solicitud de cancelación. Consulta con el equipo cualquier revisión de importes.')
        elif action=='confirm_delivery':
          require(o['delivery'] in ('shipping','own-carrier'),'Esta confirmación es para pedidos con transporte.')
          require(o['state'] in ('paid','fulfilled') and (o['paid']==o['total'] or warehouse.complete(o)),'Registra la salida de todos los pallets antes de confirmar la entrega.')
          terms=json.loads(o['terms'])
          if not terms.get('delivery_confirmed_at'):
            terms.update(delivery_confirmed_at=self.clock(),delivery_confirmed_by=u['id'])
            c.execute("UPDATE orders SET state='fulfilled',terms=? WHERE id=?",(json.dumps(terms),target))
        elif action=='fulfill':
          require(o['state']=='paid','Solo pueden entregarse pedidos pagados por completo.');c.execute("UPDATE orders SET state='fulfilled' WHERE id=?",(target,))
        else:raise RuleError('Acción no válida.')
      self.audit(c,u['id'],action,target,{k:v for k,v in data.items() if k!='action'})
