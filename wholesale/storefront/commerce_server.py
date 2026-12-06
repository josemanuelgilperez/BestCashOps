#!/usr/bin/env python3
"""HTTP boundary for isolated staging orders. No production databases or email delivery."""
import argparse,json,os,threading,time
from collections import defaultdict,deque
from http import cookies
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from commerce import Commerce,RuleError,require
from stripe_test import StripeTest
from billing import Billing,BillingError
from urllib.parse import urlsplit,parse_qs
PREFIX='/pruebas-lotes/api/commerce/'
PAYMENT_LOCK=threading.RLock()

class Handler(BaseHTTPRequestHandler):
 def log_message(self,*args):pass
 def reply(self,status,data,cookie=None):
  raw=json.dumps(data,ensure_ascii=False).encode();self.send_response(status)
  for k,v in [('Content-Type','application/json; charset=utf-8'),('Cache-Control','no-store'),('X-Content-Type-Options','nosniff'),('Content-Length',str(len(raw)))]:self.send_header(k,v)
  if cookie:self.send_header('Set-Cookie',cookie)
  self.end_headers();self.wfile.write(raw)
 def token(self):
  try:c=cookies.SimpleCookie(self.headers.get('Cookie',''));return c['bc_preview_session'].value if 'bc_preview_session' in c else ''
  except cookies.CookieError:return ''
 def cookie(self,token):return f"bc_preview_session={token}; Path=/pruebas-lotes/; HttpOnly; SameSite=Strict; Max-Age={86400 if token else 0}"+('' if self.server.origin.startswith('http://127.0.0.1') else '; Secure')
 def throttle(self,action):
  ip=self.headers.get('X-Real-IP',self.client_address[0]);group='auth' if action in ('register','login') else 'general';key=(ip,group);stamp=time.time()
  with self.server.rate_lock:
   for old in list(self.server.rates):
    q=self.server.rates[old]
    while q and q[0]<stamp-900:q.popleft()
    if not q:del self.server.rates[old]
   q=self.server.rates[key];require(len(q)<(30 if group=='auth' else 600),'Demasiadas solicitudes. Espera unos minutos.');q.append(stamp)
 def do_GET(self):
  try:
   if self.path==PREFIX+'billing':return self.reply(200,self.server.billing.snapshot(self.token()))
   if urlsplit(self.path).path==PREFIX+'invoice':
    data=self.server.billing.document(self.token(),parse_qs(urlsplit(self.path).query).get('id',[''])[0]).encode();self.send_response(200)
    for k,v in [('Content-Type','text/html; charset=utf-8'),('Cache-Control','no-store'),('X-Content-Type-Options','nosniff'),('Content-Length',str(len(data)))]:self.send_header(k,v)
    self.end_headers();self.wfile.write(data);return
   if self.path==PREFIX+'public':return self.reply(200,{'availability':self.server.shop.availability(),'stripe_ready':self.server.stripe.ready(),'test_only':True})
   if self.path==PREFIX+'rates':
    with self.server.shop.tx() as c:config=self.server.shop.settings(c).get('shipping_rates') or json.loads(self.server.shop.rates.read_text())
    return self.reply(200,config)
   if self.path==PREFIX+'account':return self.reply(200,self.server.shop.snapshot(self.token()))
   if self.path==PREFIX+'admin':return self.reply(200,self.server.shop.admin_snapshot(self.token()))
   self.reply(404,{'error':'No encontrado.'})
  except (RuleError,BillingError) as error:self.reply(401,{'error':str(error)})
  except Exception:self.reply(503,{'error':'Servicio temporalmente no disponible.'})
 def do_POST(self):
  try:
   require(self.path.startswith(PREFIX),'Ruta no válida.');action=self.path[len(PREFIX):];self.throttle(action)
   length=int(self.headers.get('Content-Length','0'));require(0<length<=131072,'Solicitud demasiado grande o vacía.');raw=self.rfile.read(length)
   if action=='webhook':
    event=self.server.stripe.event(raw,self.headers.get('Stripe-Signature',''));session=event.get('data',{}).get('object',{})
    if event['type']=='checkout.session.completed':self.server.shop.settle(event['id'],session,event.get('created'))
    elif event['type']=='checkout.session.expired':self.server.shop.expire_session(session.get('client_reference_id'),session)
    return self.reply(200,{'received':True})
   require(self.headers.get('Origin')==self.server.origin,'Origen no permitido.')
   require(self.headers.get('Content-Type','').split(';')[0]=='application/json','Formato no válido.')
   data=json.loads(raw);require(isinstance(data,dict),'Solicitud no válida.');token=self.token();shop=self.server.shop
   if action=='billing/profile':return self.reply(200,self.server.billing.save_profile(token,data))
   if action=='billing/receipt':
    with PAYMENT_LOCK:result=self.server.billing.offline(token,data)
    return self.reply(200,result)
   if action=='billing/issue':return self.reply(200,self.server.billing.issue(token,data))
   if action=='register':
    require(data.get('consent') is True,'Acepta las condiciones del entorno de pruebas.');shop.create_user(data.get('email'),data.get('password'),data.get('name'));token,u=shop.login(data['email'],data['password']);return self.reply(200,{'user':u},self.cookie(token))
   if action=='login':token,u=shop.login(data.get('email'),data.get('password'));return self.reply(200,{'user':u},self.cookie(token))
   if action=='logout':shop.logout(token);return self.reply(200,{'ok':True},self.cookie(''))
   if action=='estimate':return self.reply(200,shop.preview(token,data))
   if action=='orders':
    require(data.get('consent') is True,'Acepta las condiciones de compra y reserva.');return self.reply(200,shop.create(token,data))
   if action=='pay':
    require(self.server.stripe.ready(),'Stripe no está configurado. El pedido queda sin cobro; administración puede simular el pago en pruebas.')
    with PAYMENT_LOCK:
     p=shop.prepare_payment(token,data.get('order_id'));s=resolve_payment(shop,self.server.stripe,p)
    require(s is not None,'No se inició el pago. Revisa tu pedido para volver a intentarlo.')
    if s.get('payment_status')=='paid':return self.reply(200,{'paid':True})
    require(s.get('status')=='open' and isinstance(s.get('url'),str) and s['url'].startswith('https://checkout.stripe.com/'),'El pago ya no está abierto. Revisa tu pedido.');return self.reply(200,{'url':s['url']})
   if action=='admin/settings':return self.reply(200,shop.set_settings(token,data))
   if action=='admin/rates':shop.save_rates(token,data);return self.reply(200,{'ok':True})
   if action=='admin/action':shop.admin_action(token,data);return self.reply(200,{'ok':True})
   if action=='admin/simulate':
    require(not self.server.stripe.ready(),'La simulación interna se desactiva cuando Stripe está configurado.')
    with shop.tx() as c:shop.user(c,token,True)
    p=shop.prepare_payment(token,data.get('order_id'))
    session={'id':'sim_'+p['id'],'client_reference_id':p['id'],'livemode':False,'amount_total':p['amount'],'currency':'eur','payment_status':'paid'}
    shop.settle('sim-'+p['id'],session)
    with shop.tx() as c:shop.audit(c,shop.user(c,token,True)['id'],'simulated_payment',p['order_id'],{'payment_id':p['id'],'no_money':True})
    return self.reply(200,{'ok':True})
   raise RuleError('Acción no válida.')
  except (RuleError,BillingError) as error:self.reply(400,{'error':str(error)})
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
 p=argparse.ArgumentParser();p.add_argument('--db',required=True);p.add_argument('--catalog',required=True);p.add_argument('--rates',required=True);p.add_argument('--port',type=int,default=9097);p.add_argument('--bootstrap',required=True);a=p.parse_args()
 shop=Commerce(a.db,a.catalog,a.rates);stripe=StripeTest();config=json.loads(Path(a.bootstrap).read_text())
 with shop.tx() as c:exists=c.execute("SELECT 1 FROM users WHERE role='admin'").fetchone()
 if not exists:shop.create_user(config['email'],config['password'],'Administración de pruebas','admin')
 server=ThreadingHTTPServer(('127.0.0.1',a.port),Handler);server.shop=shop;server.billing=Billing(shop);server.stripe=stripe;server.origin=os.environ.get('COMMERCE_ORIGIN','https://recepcion.bestcash.es');server.rates=defaultdict(deque);server.rate_lock=threading.Lock()
 def worker():
  while True:
   try:reconcile(shop,stripe)
   except Exception:print('Commerce maintenance will retry.',flush=True)
   time.sleep(30)
 threading.Thread(target=worker,daemon=True).start();server.serve_forever()
if __name__=='__main__':main()
