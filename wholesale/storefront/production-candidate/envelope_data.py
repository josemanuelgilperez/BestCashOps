"""Source data for the envelope calculator; no stock reservations or price changes."""
import hashlib,json,re,sqlite3,time,urllib.request
from decimal import Decimal,InvalidOperation,ROUND_HALF_UP

CATEGORIES=('Sobre Sorpresa','Sobres Sorpresa')
SOURCE='https://bestcash.artifyteam.com/api/pallets/'
class SourceError(ValueError):pass

def schema(c):
 c.execute('''CREATE TABLE IF NOT EXISTS pallet_packet_metrics(
 code TEXT PRIMARY KEY, packets INTEGER NOT NULL, units INTEGER NOT NULL,
 recovery_cents INTEGER NOT NULL, source_value_cents INTEGER NOT NULL,
 item_rows INTEGER NOT NULL, source_url TEXT NOT NULL, source_hash TEXT NOT NULL,
 fetched_at INTEGER NOT NULL, checked_at INTEGER NOT NULL,
 quality TEXT NOT NULL, error TEXT NOT NULL DEFAULT '', payload TEXT NOT NULL)''')

def amount(value):
 try:v=Decimal(str(value))
 except (InvalidOperation,ValueError):raise SourceError('Importe ausente o no válido en la fuente.')
 if not v.is_finite() or v<0:raise SourceError('Importe negativo o no válido en la fuente.')
 return v

def normalize(code,data):
 if not re.fullmatch(r'MP\d+',code):raise SourceError('Código de pallet no válido.')
 if not isinstance(data,dict) or data.get('pallet_number')!=code:raise SourceError('La ficha no corresponde al pallet solicitado.')
 items=data.get('items')
 if not isinstance(items,list) or not items:raise SourceError('La ficha no contiene artículos.')
 bols=set();pkgs=set();ids=set();units=0;recovery=Decimal(0);value=Decimal(0)
 for item in items:
  if not isinstance(item,dict):raise SourceError('Artículo no válido.')
  bol=str(item.get('BOL') or '').strip();pkg=str(item.get('PkgID') or '').strip();uid=item.get('id')
  if not bol:raise SourceError('Hay artículos sin identificador BOL; no se pueden contar sus sobres.')
  if uid is None or str(uid) in ids:raise SourceError('Identificadores de artículo ausentes o duplicados.')
  ids.add(str(uid));bols.add(bol)
  if pkg:pkgs.add(pkg)
  n=amount(item.get('Units'))
  if n!=n.to_integral_value():raise SourceError('Número de unidades no entero.')
  units+=int(n);recovery+=amount(item.get('TotalRecovery'));value+=amount(item.get('TotalCost'))
 if pkgs and len(pkgs)!=len(bols):raise SourceError('BOL y PkgID no coinciden en el número de paquetes; requiere revisión.')
 cents=lambda v:int((v*100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
 return dict(code=code,packets=len(bols),units=units,recovery_cents=cents(recovery),source_value_cents=cents(value),item_rows=len(items),source_url=SOURCE+code+'/',source_hash=hashlib.sha256(json.dumps(data,sort_keys=True,separators=(',',':')).encode()).hexdigest())

def fetch(code,opener=urllib.request.urlopen):
 if not re.fullmatch(r'MP\d+',code):raise SourceError('Código de pallet no válido.')
 with opener(SOURCE+code+'/',timeout=25) as response:
  raw=response.read(20_000_001)
  if len(raw)>20_000_000:raise SourceError('Ficha demasiado grande; requiere revisión.')
  try:data=json.loads(raw)
  except (ValueError,UnicodeError):raise SourceError('La fuente no ha devuelto una ficha válida.')
 return normalize(code,data)

def save(c,metric,db_units,stamp=None):
 """Persist counts independently of sales. A mismatch needs review before use."""
 schema(c);stamp=int(time.time()) if stamp is None else stamp
 quality='ok' if db_units is not None and metric['units']==db_units else 'review'
 payload=dict(metric,inventory_units=db_units)
 c.execute('''INSERT INTO pallet_packet_metrics VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT(code) DO UPDATE SET packets=excluded.packets,units=excluded.units,
 recovery_cents=excluded.recovery_cents,source_value_cents=excluded.source_value_cents,
 item_rows=excluded.item_rows,source_url=excluded.source_url,source_hash=excluded.source_hash,
 fetched_at=excluded.fetched_at,checked_at=excluded.checked_at,quality=excluded.quality,error='',payload=excluded.payload''',
 (metric['code'],metric['packets'],metric['units'],metric['recovery_cents'],metric['source_value_cents'],metric['item_rows'],metric['source_url'],metric['source_hash'],stamp,stamp,quality,'',json.dumps(payload)))
 return dict(payload,quality=quality,fetched_at=stamp)

def mark_error(c,code,message,stamp=None):
 schema(c)
 c.execute("UPDATE pallet_packet_metrics SET quality='error',error=?,checked_at=? WHERE code=?",(str(message)[:500],int(time.time()) if stamp is None else stamp,code))
