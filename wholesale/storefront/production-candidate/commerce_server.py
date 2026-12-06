from invoice_contact import enrich as invoice_contact
#!/usr/bin/env python3
import order_deletion,pallet_admin,envelopes,manual_orders,distributors,customer_details,order_offers,customer_mail,order_additions
"""HTTP boundary for isolated staging orders. No production databases or email delivery."""
import argparse,json,os,threading,time,shutil
from collections import defaultdict,deque
from http import cookies
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from commerce import Commerce,RuleError,require,require_resale
from stripe_test import StripeTest
from runtime_config import RuntimeConfig
from inventory_config import configured_inventory
from inventory import InventoryError
from mail_delivery import deliver
from subscriptions import Subscriptions
import newsletters
import followup_schedule
from catalog_refresh import CatalogRefresh
from billing import Billing,BillingError
from urllib.parse import urlsplit,parse_qs
PREFIX='/pruebas-lotes/api/commerce/'
PAYMENT_LOCK=threading.RLock()

class Handler(BaseHTTPRequestHandler):
 def log_message(self,*args):pass
 def reply(self,status,data,cookie=None):
  raw=json.dumps(data,ensure_ascii=False).encode();self.send_response(status)
  for k,v in [('Content-Type','application/json; charset=utf-8'),('Cache-Control','no-store'),('X-Content-Type-Options','nosniff'),('Content-Length',str(len(raw)))]:self.send_header(k,v)
  self.cors()
  if cookie:self.send_header('Set-Cookie',cookie)
  self.end_headers();self.wfile.write(raw)
 def cors(self):
  if self.headers.get('Origin')==self.server.origin:
   self.send_header('Access-Control-Allow-Origin',self.server.origin)
   self.send_header('Access-Control-Allow-Credentials','true')
   self.send_header('Vary','Origin')
 def do_OPTIONS(self):
  if not self.path.startswith(PREFIX) or self.headers.get('Origin')!=self.server.origin:
   self.send_response(403);self.end_headers();return
  self.send_response(204);self.cors();self.send_header('Access-Control-Allow-Methods','GET, POST, OPTIONS');self.send_header('Access-Control-Allow-Headers','Content-Type');self.end_headers()
 def token(self):
  try:c=cookies.SimpleCookie(self.headers.get('Cookie',''));return c[self.server.config.cookie_name].value if self.server.config.cookie_name in c else ''
  except cookies.CookieError:return ''
 def cookie(self,token):return f"{self.server.config.cookie_name}={token}; Path={self.server.config.prefix}; HttpOnly; SameSite=Strict; Max-Age={86400 if token else 0}"+('' if self.server.origin.startswith('http://127.0.0.1') else '; Secure')
 def throttle(self,action):
  ip=self.headers.get('X-Real-IP',self.client_address[0]);group='auth' if action in ('register','login','password/request','password/reset','customer/email_request','customer/email_confirm') else 'general';key=(ip,group);stamp=time.time()
  with self.server.rate_lock:
   for old in list(self.server.rates):
    q=self.server.rates[old]
    while q and q[0]<stamp-900:q.popleft()
    if not q:del self.server.rates[old]
   q=self.server.rates[key];require(len(q)<(30 if group=='auth' else 600),'Demasiadas solicitudes. Espera unos minutos.');q.append(stamp)
 def do_GET(self):
  try:
   if self.path==PREFIX+'distributor':return self.reply(200,distributors.portal(self.server.shop,self.token()))
   if self.path==PREFIX+'admin/distributors':return self.reply(200,distributors.snapshot(self.server.shop,self.token()))
   if self.path==PREFIX+'admin/pallets':return self.reply(200,pallet_admin.snapshot(self.server.shop,self.token()))
   if self.path==PREFIX+'admin/envelopes/available':return self.reply(200,envelopes.available_table(self.server.shop,self.token()))
   if self.path==PREFIX+'admin/envelopes':return self.reply(200,envelopes.snapshot(self.server.shop,self.token()))
   if self.path==PREFIX+'admin/manual':return self.reply(200,manual_orders.snapshot(self.server.shop,self.token()))
   if self.path==PREFIX+'billing':return self.reply(200,self.server.billing.snapshot(self.token()))
   if urlsplit(self.path).path in (PREFIX+'proforma',PREFIX+'document-pdf'):
    import documents
    query=parse_qs(urlsplit(self.path).query);iid=query.get('id',[''])[0]
    if urlsplit(self.path).path==PREFIX+'proforma':return self.reply(200,{'html':documents.render(documents.read_proforma(self.server.billing,self.token(),iid))})
    if query.get('kind',['invoice'])[0]=='proforma':p=documents.read_proforma(self.server.billing,self.token(),iid)
    else:
     self.server.billing.document(self.token(),iid)
     with self.server.shop.tx() as c:p=invoice_contact(c,json.loads(c.execute('SELECT payload FROM invoices WHERE id=?',(iid,)).fetchone()[0]))
    from invoice_pdf import render_pdf
    content=render_pdf(p);self.send_response(200);self.cors();self.send_header('Content-Type','application/pdf');self.send_header('Cache-Control','no-store');self.send_header('Content-Disposition','attachment; filename="'+p['number'].replace('/','-')+'.pdf"');self.end_headers();self.wfile.write(content);return
   if urlsplit(self.path).path==PREFIX+'invoice':
    data=self.server.billing.document(self.token(),parse_qs(urlsplit(self.path).query).get('id',[''])[0]).encode();self.send_response(200)
    for k,v in [('Content-Type','text/html; charset=utf-8'),('Cache-Control','no-store'),('X-Content-Type-Options','nosniff'),('Content-Length',str(len(data)))]:self.send_header(k,v)
    self.end_headers();self.wfile.write(data);return
   if self.path==PREFIX+'public':return self.reply(200,{'availability':self.server.shop.availability(),'stripe_ready':self.server.stripe.ready(),'test_only':not self.server.config.live,'orders_enabled':self.server.orders_enabled})
   if self.path==PREFIX+'rates':
    with self.server.shop.tx() as c:config=self.server.shop.settings(c).get('shipping_rates') or json.loads(self.server.shop.rates.read_text())
    return self.reply(200,config)
   if self.path==PREFIX+'account':return self.reply(200,self.server.shop.snapshot(self.token()))
   if self.path==PREFIX+'admin':return self.reply(200,self.server.shop.admin_snapshot(self.token()))
   self.reply(404,{'error':'No encontrado.'})
  except (RuleError,BillingError,InventoryError) as error:self.reply(401,{'error':str(error)})
  except Exception:self.reply(503,{'error':'Servicio temporalmente no disponible.'})
 def do_POST(self):
  try:
   require(self.path.startswith(PREFIX),'Ruta no válida.');action=self.path[len(PREFIX):];self.throttle(action)
   length=int(self.headers.get('Content-Length','0'));require(0<length<=131072,'Solicitud demasiado grande o vacía.');raw=self.rfile.read(length)
   if action=='webhook':
    event=self.server.stripe.event(raw,self.headers.get('Stripe-Signature',''));session=event.get('data',{}).get('object',{})
    with PAYMENT_LOCK:
     if event['type']=='checkout.session.completed':self.server.shop.settle(event['id'],session,event.get('created'))
     elif event['type']=='checkout.session.expired':self.server.shop.expire_session(session.get('client_reference_id'),session)
    return self.reply(200,{'received':True})
   require(self.headers.get('Origin')==self.server.origin,'Origen no permitido.')
   require(self.headers.get('Content-Type','').split(';')[0]=='application/json','Formato no válido.')
   data=json.loads(raw);require(isinstance(data,dict),'Solicitud no válida.');token=self.token();shop=self.server.shop
   if action.startswith('admin/scan-pallets/'):
    import scan_pallets
    method=action.rsplit('/',1)[1]
    require(method in ('listing','read','lookup','create','save','quantity','add_group','publish','retry','discard'),'Acción no válida.')
    return self.reply(200,getattr(scan_pallets,method)(shop,token,data))
   if action in ('admin/orders/deletion/read','admin/orders/deletion/apply'):
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    from mail_delivery import LOCK as MAIL_LOCK
    with MAIL_LOCK:
     with PAYMENT_LOCK:result=getattr(order_deletion,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action=='assistance/cart':
    return self.reply(200,followup_schedule.track(shop,token,data))
   if action in ('admin/followup/approve','admin/followup/close','admin/followup/enable'):
    return self.reply(200,followup_schedule.act(shop,token,data,action.rsplit('/',1)[1]))
   if action in ('admin/followup/read','admin/followup/send'):
    import followup
    result=followup.handle(shop,token,data,action.rsplit('/',1)[1])
    return self.reply(200,result)
   if action in ('admin/newsletters/read','admin/newsletters/preview','admin/newsletters/test'):
    with PAYMENT_LOCK:result=getattr(newsletters,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/pallets/read','admin/pallets/apply','admin/pallets/visibility'):
    require(self.server.orders_enabled,'La gestión de inventario está cerrada.')
    from mail_delivery import LOCK as MAIL_LOCK
    with MAIL_LOCK:
     with PAYMENT_LOCK:result=getattr(pallet_admin,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/envelopes/calculate','admin/envelopes/read','admin/envelopes/select','admin/envelopes/delete','admin/envelopes/recalculate'):
    result=getattr(envelopes,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/equivalence/preview','admin/equivalence/apply'):
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    import equivalence
    with PAYMENT_LOCK:result=getattr(equivalence,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/orders/removals/read','admin/orders/removals/preview','admin/orders/removals/apply'):
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    import order_removals
    with PAYMENT_LOCK:result=getattr(order_removals,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('orders/additions/options','orders/additions/read','orders/additions/preview','orders/additions/add'):
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    with PAYMENT_LOCK:result=getattr(order_additions,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/customer_mail/read','admin/customer_mail/save_tracking','admin/customer_mail/send'):
    from mail_delivery import LOCK as MAIL_LOCK
    with MAIL_LOCK:result=getattr(customer_mail,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/offers/read','admin/offers/preview','admin/offers/save','admin/offers/apply','admin/offers/document'):
    with PAYMENT_LOCK:
     method=action.rsplit('/',1)[1]
     result=order_offers.apply(shop,token,data,self.server.stripe) if method=='apply' else getattr(order_offers,method)(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/delivery/preview','admin/delivery/apply'):
    import delivery_changes
    with PAYMENT_LOCK:result=getattr(delivery_changes,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('admin/distributors/save','admin/distributors/assign','admin/distributors/assign_client','admin/distributors/access'):
    with PAYMENT_LOCK:result=getattr(distributors,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action.startswith('alerts/'):
    require(self.server.orders_enabled,'Los avisos se activarán con la apertura de la tienda.');return self.reply(200,self.server.subscriptions.action(action.split('/')[-1],data))
   if action in ('admin/manual/client','admin/manual/add_email','admin/manual/adjust_unpaid','admin/manual/save','admin/manual/confirm','admin/manual/delete','admin/manual/link'):
    require(self.server.orders_enabled,'La creación de pedidos está cerrada.')
    with PAYMENT_LOCK:result=getattr(manual_orders,action.rsplit('/',1)[1])(shop,token,data)
    return self.reply(200,result)
   if action in ('customer/admin_read','customer/admin_save','customer/read','customer/save','customer/email_request','customer/email_confirm','customer/correct_order'):
    with PAYMENT_LOCK:result=getattr(customer_details,action.split('/')[-1])(shop,token,data)
    return self.reply(200,result)
   if action=='account/shipping':return self.reply(200,self.server.billing.save_shipping(token,data))
   if action=='billing/profile':return self.reply(200,self.server.billing.save_profile(token,data))
   if action in ('billing/credit/preview','billing/credit/issue'):
    import credit_notes
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    with PAYMENT_LOCK:result=getattr(credit_notes,action.rsplit('/',1)[1])(self.server.billing,token,data)
    return self.reply(200,result)
   if action=='billing/receipt':
    with PAYMENT_LOCK:result=self.server.billing.offline(token,data)
    return self.reply(200,result)
   if action in ('billing/preview','billing/issue'):
    with PAYMENT_LOCK:result=getattr(self.server.billing,action.split('/')[-1])(token,data)
    return self.reply(200,result)
   if action in ('billing/proforma','billing/convert'):
    import documents
    require(self.server.orders_enabled,'La gestión de pedidos está cerrada.')
    with PAYMENT_LOCK:result=getattr(documents,action.split('/')[-1])(self.server.billing,token,data)
    return self.reply(200,result)
   if action=='register':
    require(data.get('consent') is True,'Acepta las condiciones y la política de privacidad.');shop.create_user(data.get('email'),data.get('password'),data.get('name'),surname=data.get('surname',''),contact_phone=customer_details.phone(data.get('phone','')),followup_opt_in=data.get('followup_opt_in') is True);token,u=shop.login(data['email'],data['password']);return self.reply(200,{'user':u},self.cookie(token))
   if action=='password/request':return self.reply(200,shop.request_reset(data.get('email')))
   if action=='password/reset':return self.reply(200,shop.reset_password(data.get('token'),data.get('password')))
   if action=='login':token,u=shop.login(data.get('email'),data.get('password'));return self.reply(200,{'user':u},self.cookie(token))
   if action=='logout':shop.logout(token);return self.reply(200,{'ok':True},self.cookie(''))
   if action=='estimate/guest':return self.reply(200,shop.preview_guest(data))
   if action=='estimate':return self.reply(200,shop.preview(token,data))
   if action=='orders':
    require(self.server.orders_enabled,'Estamos preparando la apertura de pedidos. Contacta con BestCash.');require(data.get('consent') is True,'Acepta las condiciones de compra y reserva.');return self.reply(200,shop.create(token,require_resale(data)))
   if action=='pay':
    require(self.server.stripe.ready(),'Los pagos online no están disponibles en este momento.')
    with PAYMENT_LOCK:
     p=shop.prepare_payment(token,data.get('order_id'));s=resolve_payment(shop,self.server.stripe,p)
    require(s is not None,'No se inició el pago. Revisa tu pedido para volver a intentarlo.')
    if s.get('payment_status')=='paid':return self.reply(200,{'paid':True})
    require(s.get('status')=='open' and isinstance(s.get('url'),str) and s['url'].startswith('https://checkout.stripe.com/'),'El pago ya no está abierto. Revisa tu pedido.');return self.reply(200,{'url':s['url']})
   if action=='admin/settings':return self.reply(200,shop.set_settings(token,data))
   if action=='admin/rates':shop.save_rates(token,data);return self.reply(200,{'ok':True})
   if action=='admin/action':shop.admin_action(token,data);return self.reply(200,{'ok':True})
   if action=='admin/simulate':
    require(not self.server.config.live and not self.server.stripe.ready(),'La simulación interna se desactiva cuando Stripe está configurado.')
    with shop.tx() as c:shop.user(c,token,True)
    p=shop.prepare_payment(token,data.get('order_id'))
    session={'id':'sim_'+p['id'],'client_reference_id':p['id'],'livemode':False,'amount_total':p['amount'],'currency':'eur','payment_status':'paid'}
    shop.settle('sim-'+p['id'],session)
    with shop.tx() as c:shop.audit(c,shop.user(c,token,True)['id'],'simulated_payment',p['order_id'],{'payment_id':p['id'],'no_money':True})
    return self.reply(200,{'ok':True})
   raise RuleError('Acción no válida.')
  except (RuleError,BillingError,InventoryError) as error:self.reply(400,{'error':str(error)})
  except (TypeError,KeyError,ValueError):self.reply(400,{'error':'Revisa los datos de la solicitud.'})
  except Exception:self.reply(503,{'error':'No se ha confirmado la operación. Consulta tu cuenta antes de reintentar.'})

def resolve_payment(shop,stripe,p):
 if p['session_id']:s=stripe.retrieve(p['session_id'])
 elif p['expires']-shop.clock()<1860 or shop.clock()-p['created']>23*3600:
  # Never reuse a possibly pruned idempotency key or send an invalid expiry.
  s=stripe.recover_session(p)
  if s is None:
   if shop.clock()>p['expires']+60:shop.failed_creation(p['id']);return None
   raise RuleError('Estamos comprobando un intento de pago. Consulta tu pedido en unos minutos.')
  shop.attach_session(p['id'],s)
 else:
  s=stripe.checkout(p);shop.attach_session(p['id'],s)
 if s.get('payment_status')=='paid':
  event=stripe.confirmation(s,p);shop.settle(event['id'],event['data']['object'],event['created'])
 elif s.get('status')=='expired':shop.expire_session(p['id'],s)
 return s

def reconcile(shop,stripe):
 with PAYMENT_LOCK:
  with shop.tx() as c:payments=[dict(p) for p in c.execute("SELECT * FROM payments WHERE state IN ('creating','open')")]
  if stripe.ready():
   for p in payments:
    try:resolve_payment(shop,stripe,p)
    except Exception:print('Pending test payment requires reconciliation.',flush=True)
  with shop.tx() as c:shop.sweep(c);shop.abandon_unstarted(c)

def main():
 global PREFIX
 runtime=RuntimeConfig.from_env();PREFIX=runtime.prefix
 p=argparse.ArgumentParser();p.add_argument('--db',required=True);p.add_argument('--catalog',required=True);p.add_argument('--rates',required=True);p.add_argument('--port',type=int,default=9097);p.add_argument('--bootstrap',required=True);a=p.parse_args()
 catalog_path=Path(a.catalog);refresh=None
 if runtime.live and os.environ.get('COMMERCE_CATALOG_REFRESH')=='true':
  cached=Path(a.db).with_name('published-catalog.json')
  if not cached.exists():shutil.copyfile(catalog_path,cached)
  catalog_path=cached;refresh=CatalogRefresh(catalog_path)
 shop=Commerce(a.db,catalog_path,a.rates,inventory=configured_inventory(runtime.mode),live=runtime.live);stripe=StripeTest(runtime);config=json.loads(Path(a.bootstrap).read_text())
 with shop.tx() as c:exists=c.execute("SELECT 1 FROM users WHERE role='admin'").fetchone()
 if not exists:shop.create_user(config['email'],config['password'],'Administración' if runtime.live else 'Administración de pruebas','admin')
 with shop.tx() as c:followup_schedule.init(c,shop.clock())
 server=ThreadingHTTPServer(('127.0.0.1',a.port),Handler);server.shop=shop;server.subscriptions=Subscriptions(shop);server.billing=Billing(shop,live_numbering=(int(os.environ['BILLING_YEAR']),int(os.environ['BILLING_LAST_NUMBER'])) if runtime.live and os.environ.get('BILLING_CUTOVER_CONFIRMED')=='true' else None);server.stripe=stripe;server.config=runtime;server.orders_enabled=not runtime.live or os.environ.get('COMMERCE_ORDERS_ENABLED')=='true';server.origin=runtime.origin;server.rates=defaultdict(deque);server.rate_lock=threading.Lock()
 def worker():
  while True:
   if refresh:
    try:refresh.sync()
    except Exception:print('Catalog refresh deferred; previous verified catalog retained.',flush=True)
   for maintenance in (lambda:reconcile(shop,stripe),lambda:newsletters.sync(shop),lambda:server.subscriptions.sync(),lambda:followup_schedule.tick(shop),lambda:deliver(shop)):
    try:maintenance()
    except Exception:print('Commerce maintenance will retry.',flush=True)
   time.sleep(30)
 threading.Thread(target=worker,daemon=True).start();server.serve_forever()
if __name__=='__main__':main()
