#!/usr/bin/env python3
"""Read-only launch audit. Never prints credentials or changes account/stock."""
import argparse,json,urllib.request,urllib.error
from pathlib import Path
from runtime_config import RuntimeConfig

def read_env(path):
 result={}
 for line in Path(path).read_text().splitlines():
  if line.strip() and not line.lstrip().startswith('#') and '=' in line:
   k,v=line.split('=',1);result[k.strip()]=v.strip().strip('\"').strip("'")
 return result

def check(path):
 env=read_env(path);config=RuntimeConfig.from_env(dict(env,COMMERCE_MODE='live'));issues=[]
 mode=Path(path).stat().st_mode & 0o777
 if mode & 0o077:issues.append('El archivo de credenciales permite acceso a otros usuarios.')
 key=env.get('STRIPE_LIVE_SECRET_KEY','');public=env.get('STRIPE_LIVE_PUBLISHABLE_KEY','')
 if not key.startswith(('sk_live_','rk_live_')):issues.append('Falta una clave secreta real válida.')
 if not public.startswith('pk_live_'):issues.append('Falta la clave publicable real.')
 account={}
 if not issues:
  req=urllib.request.Request('https://api.stripe.com/v1/account',headers={'Authorization':'Bearer '+key,'Stripe-Version':'2025-02-24.acacia'})
  try:
   with urllib.request.urlopen(req,timeout=20) as response:a=json.load(response)
   account={'matches':a.get('id')==config.account_id,'charges_enabled':a.get('charges_enabled'),'payouts_enabled':a.get('payouts_enabled'),'requirements_due':len(a.get('requirements',{}).get('currently_due',[]))}
   if not account['matches'] or not account['charges_enabled']:issues.append('Cuenta incorrecta o pagos no habilitados.')
  except urllib.error.HTTPError as e:issues.append('Stripe rechazó la consulta de cuenta: HTTP '+str(e.code))
 if not env.get('STRIPE_LIVE_WEBHOOK_SECRET','').startswith('whsec_'):issues.append('Pendiente endpoint real y secreto de firma del webhook.')
 # These gates must be established by deployment validation, never inferred from API credentials.
 for name,label in [('LIVE_STOCK_VERIFIED','Stock común transaccional'),('LIVE_BILLING_VERIFIED','Facturación real y transición de serie'),('LIVE_DELIVERY_VERIFIED','Modalidades de entrega aprobadas'),('LIVE_DOMAIN_VERIFIED','HTTPS y conexión web/API de producción')]:
  if env.get(name)!='true':issues.append(label+': pendiente de validación.')
 return {'origin':config.origin,'webhook_url':config.api_url('webhook'),'account':account,'payments_enabled':config.payments_enabled,'ready_to_launch':not issues,'pending':issues}
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--env',required=True);a=p.parse_args()
 try:print(json.dumps(check(a.env),ensure_ascii=False,indent=2))
 except Exception as e:print(json.dumps({'ready_to_launch':False,'error_type':type(e).__name__}));raise SystemExit(1)
