"""Refresh only complete, checksum-verified catalog releases from the public site."""
import hashlib,json,math,os,re,time,urllib.request
from pathlib import Path
ORIGIN='https://ventadelotes.bestcash.es/'
class CatalogRefresh:
 def __init__(self,path,clock=time.time,fetch=None):
  self.path=Path(path);self.clock=clock;self.fetch=fetch or self.download;self.next_run=0
 @staticmethod
 def download(name,limit):
  with urllib.request.urlopen(urllib.request.Request(ORIGIN+name,headers={'Cache-Control':'no-cache','User-Agent':'BestCash-Catalog-Sync/1'}),timeout=10) as response:
   if not response.url.startswith(ORIGIN):raise ValueError('Catalog redirect outside storefront')
   value=response.read(limit+1)
  if len(value)>limit:raise ValueError('Catalog response too large')
  return value
 @staticmethod
 def validate(raw):
  rows=json.loads(raw)
  if not isinstance(rows,list) or not rows or len(rows)>20000:raise ValueError('Invalid catalog size')
  codes=set()
  for row in rows:
   if not isinstance(row,dict):raise ValueError('Invalid catalog row')
   code=row.get('code')
   if not isinstance(code,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,50}',code) or code in codes:raise ValueError('Invalid/duplicate code')
   codes.add(code)
   for field in ('name','category_name','category_slug'):
    if not isinstance(row.get(field),str) or len(row[field])>500:raise ValueError('Invalid catalog text')
   for field in ('precio_final','pvp_total'):
    value=row.get(field)
    if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or value<0:raise ValueError('Invalid price')
   if type(row.get('total_units')) is not int or row['total_units']<0:raise ValueError('Invalid units')
   if row.get('status') not in ('Disponible','Reservado','Vendido'):raise ValueError('Invalid status')
   if not isinstance(row.get('images'),list) or any(not isinstance(v,str) or not v.startswith('https://') for v in row['images']):raise ValueError('Invalid image')
  return rows
 def sync(self):
  if self.clock()<self.next_run:return False
  self.next_run=self.clock()+300
  release=json.loads(self.fetch('storefront-release.json',2_000_000))
  if release.get('version')!=1 or release.get('template')!='bestcash-storefront-v1':raise ValueError('Unknown catalog release')
  expected=release.get('catalog_sha256','')
  if not re.fullmatch('[0-9a-f]{64}',expected):raise ValueError('Invalid checksum')
  if self.path.exists() and hashlib.sha256(self.path.read_bytes()).hexdigest()==expected:return False
  raw=self.fetch('assets/catalog.json',10_000_000)
  if hashlib.sha256(raw).hexdigest()!=expected:raise ValueError('Publication incomplete; retain prior catalog')
  self.validate(raw)
  temporary=self.path.with_suffix('.json.refresh')
  try:
   with temporary.open('wb') as stream:stream.write(raw);stream.flush();os.fsync(stream.fileno())
   os.replace(temporary,self.path)
  finally:temporary.unlink(missing_ok=True)
  return True
