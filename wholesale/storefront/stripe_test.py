"""Stripe Checkout adapter, deliberately rejects all live keys/events."""
import hashlib,hmac,json,os,time,urllib.parse,urllib.request,urllib.error
from commerce import RuleError,require

class StripeTest:
 def __init__(self):
  self.key=os.environ.get('STRIPE_TEST_SECRET_KEY','');self.secret=os.environ.get('STRIPE_TEST_WEBHOOK_SECRET','');self.origin=os.environ.get('COMMERCE_ORIGIN','https://recepcion.bestcash.es')
  require(not self.key or self.key.startswith(('sk_test_','rk_test_')),'Solo se admiten claves Stripe de prueba.')
 def ready(self):return bool(self.key and self.secret)
 def request(self,path,data=None,idempotency=None):
  require(self.ready(),'Stripe todavía no está configurado. No se ha realizado ningún cobro.')
  headers={'Authorization':'Bearer '+self.key,'Stripe-Version':'2025-02-24.acacia'}
  if idempotency:headers['Idempotency-Key']=idempotency
  req=urllib.request.Request('https://api.stripe.com/v1/'+path,data=urllib.parse.urlencode(data).encode() if data is not None else None,headers=headers)
  try:
   with urllib.request.urlopen(req,timeout=20) as response:result=json.load(response)
  except Exception:raise RuleError('No se ha confirmado la respuesta de Stripe. Puedes reintentar; no se creará un pago duplicado.')
  require(all(x.get('livemode') is False for x in result.get('data',[])) if result.get('object')=='list' else result.get('livemode') is False,'Respuesta Stripe ajena al modo de pruebas.');return result
 def checkout(self,payment):
  return self.request('checkout/sessions',{'mode':'payment','payment_method_types[0]':'card','client_reference_id':payment['id'],'metadata[payment_id]':payment['id'],'line_items[0][price_data][currency]':'eur','line_items[0][price_data][unit_amount]':payment['amount'],'line_items[0][price_data][product_data][name]':f"BestCash PRUEBAS · {payment['order_id']} · {'Señal' if payment['kind']=='deposit' else 'Pago'}",'line_items[0][quantity]':1,'success_url':self.origin+'/pruebas-lotes/mi-cuenta/?pago=pendiente','cancel_url':self.origin+'/pruebas-lotes/mi-cuenta/?pago=interrumpido','expires_at':payment['expires']},'bc-preview-'+payment['id'])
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
  require(isinstance(sid,str) and sid.startswith('cs_test_'),'Sesión de prueba no válida.');return self.request('checkout/sessions/'+urllib.parse.quote(sid,safe=''))
 def expire(self,sid):return self.request('checkout/sessions/'+urllib.parse.quote(sid,safe='')+'/expire',{},'expire-'+sid)
 def event(self,raw,signature):
  require(self.ready(),'Webhook no configurado.')
  try:
   pairs=[x.split('=',1) for x in signature.split(',')];stamp=next(v for k,v in pairs if k=='t');sigs=[v for k,v in pairs if k=='v1'];require(abs(time.time()-int(stamp))<=300,'Firma caducada.');expected=hmac.new(self.secret.encode(),stamp.encode()+b'.'+raw,hashlib.sha256).hexdigest();require(any(hmac.compare_digest(expected,s) for s in sigs),'Firma no válida.');event=json.loads(raw)
  except (ValueError,StopIteration):raise RuleError('Firma de Stripe no válida.')
  require(event.get('livemode') is False,'Evento real rechazado.');return event
