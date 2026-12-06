"""Explicit isolation of staging and production. Never infer mode from a key."""
from dataclasses import dataclass
from urllib.parse import urlsplit
import os

@dataclass(frozen=True)
class RuntimeConfig:
 mode: str
 origin: str
 base: str
 account_id: str
 payments_enabled: bool
 api_origin: str
 api_base: str
 @property
 def live(self):return self.mode=='live'
 @property
 def prefix(self):return self.api_base
 @property
 def cookie_name(self):return 'bc_live_session' if self.live else 'bc_preview_session'
 def api_url(self,path):return self.api_origin+self.api_base+path.lstrip('/')
 def url(self,path):return self.origin+self.base+path.lstrip('/')
 @classmethod
 def from_env(cls,env=None):
  env=os.environ if env is None else env
  mode=env.get('COMMERCE_MODE','test')
  if mode not in ('test','live'):raise ValueError('COMMERCE_MODE debe ser test o live.')
  live=mode=='live';origin=env.get('COMMERCE_ORIGIN','https://ventadelotes.bestcash.es' if live else 'https://recepcion.bestcash.es').rstrip('/')
  base=env.get('COMMERCE_BASE_PATH','/' if live else '/pruebas-lotes/')
  parsed=urlsplit(origin)
  if parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path:raise ValueError('Origen no válido.')
  if live and (origin!='https://ventadelotes.bestcash.es' or base!='/'):raise ValueError('El modo real solo admite el dominio público y ruta raíz.')
  if not live and origin=='https://ventadelotes.bestcash.es':raise ValueError('El entorno de pruebas no usa el dominio público.')
  if not live and not (origin=='https://recepcion.bestcash.es' or (parsed.scheme=='http' and parsed.hostname=='127.0.0.1')):raise ValueError('Origen de pruebas no permitido.')
  if not base.startswith('/') or not base.endswith('/') or '..' in base or '?' in base or '#' in base:raise ValueError('Ruta base no válida.')
  account=env.get('STRIPE_LIVE_ACCOUNT_ID','') if live else env.get('STRIPE_TEST_ACCOUNT_ID','acct_1UIkijCvcKBh8ucy')
  if live and account!='acct_1UIkiYCseqjgTv6Y':raise ValueError('Falta la cuenta real de BestCash confirmada.')
  enabled=env.get('PAYMENTS_ENABLED','false' if live else 'true')=='true'
  api_origin=env.get('COMMERCE_API_ORIGIN','https://recepcion.bestcash.es' if live else origin).rstrip('/')
  api_base=env.get('COMMERCE_API_BASE_PATH','/api/lotes/' if live else base+'api/commerce/')
  if live and (api_origin!='https://recepcion.bestcash.es' or api_base!='/api/lotes/'):raise ValueError('La API real requiere el destino aislado de producción.')
  if not live and (api_origin!=origin or api_base!=base+'api/commerce/'):raise ValueError('La API de pruebas debe permanecer en su entorno.')
  return cls(mode,origin,base,account,enabled,api_origin,api_base)
