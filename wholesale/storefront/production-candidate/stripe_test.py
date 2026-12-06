"""Stripe Checkout adapter, deliberately rejects all live keys/events."""
import hashlib,hmac,json,os,time,urllib.parse,urllib.request,urllib.error
from commerce import RuleError,require
from runtime_config import RuntimeConfig

class StripeTest:
 def __init__(self,config=None):
  self.config=config or RuntimeConfig.from_env();self.live=self.config.live
  prefix='STRIPE_LIVE_' if self.live else 'STRIPE_TEST_'
  self.key=os.environ.get(prefix+'SECRET_KEY','');self.secret=os.environ.get(prefix+'WEBHOOK_SECRET','');self.origin=self.config.origin
  require(not self.key or self.key.startswith(('sk_live_','rk_live_') if self.live else ('sk_test_','rk_test_')),'La clave Stripe no corresponde al entorno configurado.')
 def ready(self):return bool(self.key and self.secret and self.config.payments_enabled)
 def request(self,path,data=None,idempotency=None):
  require(self.ready(),'Stripe todavía no está configurado. No se ha realizado ningún cobro.')
  headers={'Authorization':'Bearer '+self.key,'Stripe-Version':'2025-02-24.acacia'}
  if idempotency:headers['Idempotency-Key']=idempotency
  req=urllib.request.Request('https://api.stripe.com/v1/'+path,data=urllib.parse.urlencode(data).encode() if data is not None else None,headers=headers)
  try:
   with urllib.request.urlopen(req,timeout=20) as response:result=json.load(response)
  except Exception:raise RuleError('No se ha confirmado la respuesta de Stripe. Puedes reintentar; no se creará un pago duplicado.')
  require(all(x.get('livemode') is self.live for x in result.get('data',[])) if result.get('object')=='list' else result.get('livemode') is self.live,'Respuesta Stripe ajena al entorno configurado.');return result
 def checkout(self,payment):
  return self.request('checkout/sessions',{'mode':'payment','payment_method_types[0]':'card','client_reference_id':payment['id'],'metadata[payment_id]':payment['id'],'line_items[0][price_data][currency]':'eur','line_items[0][price_data][unit_amount]':payment['amount'],'line_items[0][price_data][product_data][name]':f"BestCash{' PRUEBAS' if not self.live else ''} · {payment['order_id']} · {'Señal' if payment['kind']=='deposit' else 'Pago'}",'line_items[0][quantity]':1,'success_url':self.config.url('mi-cuenta/?pago=pendiente'),'cancel_url':self.config.url('mi-cuenta/?pago=interrumpido'),'expires_at':payment['expires']},('bc-live-' if self.live else 'bc-preview-')+payment['id'])
 def pages(self,path,params):
  params=dict(params,limit=100)
  while True:
   page=self.request(path+'?'+urllib.parse.urlencode(params))
   yield from page['data']
   if not page.get('has_more'):break
   require(bool(page['data']),'Respuesta paginada incompleta.')
   params['starting_after']=page['data'][-1]['id']
 def recover_session(self,payment):
  matches=[s for s in self.pages('checkout/sessions',{'created[gte]':payment['created']-60}) if s.get('client_reference_id')==payment['id']]
  require(len(matches)<=1,'Varias sesiones requieren revisión de administración.')
  return matches[0] if matches else None
 def confirmation(self,session,payment):
  for event in self.pages('events',{'type':'checkout.session.completed','created[gte]':payment['created']-60}):
   obj=event.get('data',{}).get('object',{})
   if obj.get('id')==session['id'] and obj.get('payment_status')=='paid':return event
  raise RuleError('El pago está pendiente de su confirmación fechada por Stripe. Revisa tu cuenta en unos instantes.')
 def retrieve(self,sid):
  require(isinstance(sid,str) and sid.startswith('cs_live_' if self.live else 'cs_test_'),'Sesión Stripe ajena al entorno.');return self.request('checkout/sessions/'+urllib.parse.quote(sid,safe=''))
 def expire(self,sid):return self.request('checkout/sessions/'+urllib.parse.quote(sid,safe='')+'/expire',{},'expire-'+sid)
 def event(self,raw,signature):
  require(self.ready(),'Webhook no configurado.')
  try:
   pairs=[x.split('=',1) for x in signature.split(',')];stamp=next(v for k,v in pairs if k=='t');sigs=[v for k,v in pairs if k=='v1'];require(abs(time.time()-int(stamp))<=300,'Firma caducada.');expected=hmac.new(self.secret.encode(),stamp.encode()+b'.'+raw,hashlib.sha256).hexdigest();require(any(hmac.compare_digest(expected,s) for s in sigs),'Firma no válida.');event=json.loads(raw)
  except (ValueError,StopIteration):raise RuleError('Firma de Stripe no válida.')
  require(event.get('livemode') is self.live,'Evento Stripe ajeno al entorno.');return event
