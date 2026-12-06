"""Admin-only scanned pallet drafts. Source prices are immutable delivery snapshots."""
import json,secrets,re,hashlib,time
from decimal import Decimal,ROUND_HALF_UP
from commerce import require
SCHEMA=["""CREATE TABLE IF NOT EXISTS storefront_scan_drafts (
 id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, code VARCHAR(10) UNIQUE,
 version INT NOT NULL DEFAULT 1, state VARCHAR(20) NOT NULL DEFAULT 'draft',
 name VARCHAR(150) NOT NULL DEFAULT '', category VARCHAR(100) NOT NULL DEFAULT '',
 price_cents BIGINT NULL, actor_id VARCHAR(100) NOT NULL, actor_name VARCHAR(160) NOT NULL,
 created BIGINT NOT NULL, updated BIGINT NOT NULL, published BIGINT NULL,
 error TEXT, request_key VARCHAR(100) NOT NULL UNIQUE
) DEFAULT CHARSET=utf8mb4""",
"""CREATE TABLE IF NOT EXISTS storefront_scan_lines (
 draft_id BIGINT UNSIGNED NOT NULL, item_id VARCHAR(150) NOT NULL,
 quantity INT NOT NULL, payload LONGTEXT NOT NULL,
 PRIMARY KEY(draft_id,item_id), INDEX scan_source(item_id)
) DEFAULT CHARSET=utf8mb4""",
"""CREATE TABLE IF NOT EXISTS storefront_scan_events (
 id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,draft_id BIGINT UNSIGNED NOT NULL,
 actor VARCHAR(160) NOT NULL,created BIGINT NOT NULL,action VARCHAR(32) NOT NULL,
 detail LONGTEXT NOT NULL,request_key VARCHAR(100) UNIQUE
) DEFAULT CHARSET=utf8mb4"""]
COLUMNS='BOL,PkgID,ItemId,Asin,ItemDesc,Units,CurrencyCode,UnitRecovery,TotalRecovery,UnitCost,AmazonPrice,ItemPkgWeight,ItemPkgWeightUOM,RemovalReason,manifest_date,manifest_country,source_file,LPN,FNSku'
SCHEMA.append("CREATE TABLE IF NOT EXISTS storefront_scan_sources (item_id VARCHAR(150) PRIMARY KEY) DEFAULT CHARSET=utf8mb4")
def install(q):
 for sql in SCHEMA:q.execute(sql)
def cents(v):
 if v is None or str(v).strip()=='':return None
 try:
  n=Decimal(str(v));require(n.is_finite() and n>=0,'Importe de origen no válido.');return int((n*100).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
 except Exception:raise ValueError('Importe de origen no válido.')
def source(row):
 units=int(row['Units'] or 0);require(units>0,'La entrada de origen no tiene unidades válidas.')
 # Preserve recovery cost precision; round only total cost at the pallet level.
 recovery=row['UnitRecovery']
 if recovery is None and row['TotalRecovery'] is not None:recovery=Decimal(str(row['TotalRecovery']))/units
 return {'bol':str(row.get('BOL') or ''),'package_id':str(row.get('PkgID') or ''),'item_id':str(row['ItemId']),'asin':str(row['Asin'] or ''),'description':str(row['ItemDesc'] or ''),'source_units':units,
 'unit_recovery':str(recovery) if recovery is not None and row.get('CurrencyCode') in (None,'','EUR') else None,'unit_cost':str(row['UnitCost']) if row['UnitCost'] is not None else None,
 'reference_price':str(row['AmazonPrice'] if row['AmazonPrice'] is not None else row['UnitCost']) if row['AmazonPrice'] is not None or row['UnitCost'] is not None else None,
 'reference_source':'AmazonPrice' if row['AmazonPrice'] is not None else 'UnitCost',
 'weight':str(row['ItemPkgWeight'] or 0),'weight_unit':str(row['ItemPkgWeightUOM'] or ''),'reason':row['RemovalReason'],
 'manifest_date':str(row['manifest_date'] or ''),'country':row['manifest_country'],'source_file':row['source_file'],'lpn':row['LPN'],'fnsku':row['FNSku']}
def totals(lines):
 qty=sum(i['quantity'] for i in lines);missing=[i['asin'] for i in lines if i['unit_recovery'] is None]
 cost=None if missing else cents(sum(Decimal(i['unit_recovery'])*i['quantity'] for i in lines))
 reference=cents(sum(Decimal(i['reference_price'] or '0')*i['quantity'] for i in lines))
 return {'units':qty,'cost_cents':cost,'reference_cents':reference,'missing_cost':missing}
def event(q,row,a,action,detail,key=None):
 q.execute('INSERT INTO storefront_scan_events(draft_id,actor,created,action,detail,request_key) VALUES(%s,%s,%s,%s,%s,%s)',(row['id'],a['name'],int(time.time()),action,json.dumps(detail,default=str),key))
def get(q,identity,lock=False):
 require(type(identity)==int and identity>0,'Borrador no válido.')
 q.execute('SELECT * FROM storefront_scan_drafts WHERE id=%s'+(' FOR UPDATE' if lock else ''),(identity,));row=q.fetchone();require(row,'Borrador no encontrado.');return row
def full(q,row):
 q.execute('SELECT item_id,quantity,payload FROM storefront_scan_lines WHERE draft_id=%s ORDER BY item_id',(row['id'],));lines=[dict(json.loads(x['payload']),quantity=x['quantity']) for x in q.fetchall()]
 q.execute("SELECT id,action,detail FROM storefront_scan_events WHERE draft_id=%s AND action IN ('group_added','quantity') ORDER BY id DESC",(row['id'],))
 groups=[]
 for entry in q.fetchall():
  detail=json.loads(entry['detail'])
  if entry['action']=='group_added':groups.append({'label':('BOL ' if detail.get('kind')=='bol' else 'PackID ')+detail['barcode'],'item_ids':[i['item_id'] for i in detail['items']]})
  elif detail.get('after',0)>detail.get('before',0):groups.append({'label':'Producto '+detail['item_id'],'item_ids':[detail['item_id']]})
 return dict(row,lines=lines,totals=totals(lines),scan_groups=groups)
def auth(s,token):
 with s.tx() as c:a=dict(s.user(c,token,True))
 require(s.inventory,'Inventario no disponible.');return a
def barcode(value):
 require(isinstance(value,str),'Escanea un código válido.')
 value=value.strip();require(re.fullmatch(r'[A-Za-z0-9._/:-]{3,150}',value),'Escanea un código válido.');return value

def matched(q,code):
 for column,kind in [('PkgID','package'),('BOL','bol')]:
  q.execute('SELECT '+COLUMNS+' FROM amazon_delivery WHERE '+column+'=%s ORDER BY ItemId LIMIT 1001',(code,));rows=q.fetchall()
  if rows:return rows,kind
 q.execute('SELECT '+COLUMNS+' FROM amazon_delivery WHERE ItemId=%s OR LPN=%s LIMIT 51',(code,code));rows=q.fetchall()
 if not rows:
  q.execute('SELECT '+COLUMNS+' FROM amazon_delivery WHERE Asin=%s OR EAN=%s OR UPC=%s OR FNSku=%s OR FCSku=%s ORDER BY manifest_date DESC,ItemId LIMIT 51',(code,code,code,code,code));rows=q.fetchall()
 return rows,'product'

def group_view(q,rows,kind,code,lock=False):
 limit=50 if kind=='product' else 1000;results=[]
 for r in rows[:limit]:
  item=source(r)
  q.execute("SELECT l.quantity FROM storefront_scan_lines l JOIN storefront_scan_drafts d ON d.id=l.draft_id WHERE l.item_id=%s AND d.state<>'discarded'"+(' FOR UPDATE' if lock else ''),(item['item_id'],))
  used=sum(x['quantity'] for x in q.fetchall());item['assigned_units']=used;item['remaining_units']=max(0,item['source_units']-used);results.append(item)
 signature=hashlib.sha256(json.dumps(results,sort_keys=True,default=str).encode()).hexdigest()
 return {'matches':results,'truncated':len(rows)>limit,'kind':kind,'barcode':code,'version':signature,'packages':sorted({x['package_id'] for x in results if x['package_id']}),'units':sum(x['source_units'] for x in results),'remaining_units':sum(x['remaining_units'] for x in results)}

def lookup(s,token,d):
 auth(s,token);code=barcode(d.get('barcode'))
 with s.inventory.tx() as q:
  rows,kind=matched(q,code);return group_view(q,rows,kind,code)

def add_group(s,token,d):
 a=auth(s,token);code=barcode(d.get('barcode'))
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True);mutable(row,d)
  rows,kind=matched(q,code);require(kind in ('package','bol') and rows,'No se encontró la caja o BOL.')
  require(len(rows)<=1000,'Este BOL contiene demasiadas entradas. Escanea cada PackID por separado.')
  for itemid in sorted(str(r['ItemId']) for r in rows):
   q.execute('INSERT IGNORE INTO storefront_scan_sources VALUES(%s)',(itemid,));q.execute('SELECT item_id FROM storefront_scan_sources WHERE item_id=%s FOR UPDATE',(itemid,));q.fetchone()
  view=group_view(q,rows,kind,code,True)
  require(d.get('group_version')==view['version'],'El contenido o las unidades asignadas han cambiado. Escanea de nuevo y revisa antes de añadir.')
  require(kind!='bol' or len(view['packages'])==1,'El BOL contiene varias cajas. Escanea el PackID de cada caja.')
  require(view['remaining_units']==view['units'],'Hay unidades ya asignadas. Revisa la caja y escanea las unidades pendientes por ItemId o LPN.')
  require(view['remaining_units']>0,'Todo el contenido ya está asignado. No se ha añadido nada.')
  added=[]
  for i in view['matches']:
   qty=i['remaining_units']
   if not qty:continue
   q.execute('SELECT quantity FROM storefront_scan_lines WHERE draft_id=%s AND item_id=%s FOR UPDATE',(row['id'],i['item_id']));old=q.fetchone();total=(old['quantity'] if old else 0)+qty
   payload={k:v for k,v in i.items() if k not in ('assigned_units','remaining_units')}
   q.execute('INSERT INTO storefront_scan_lines VALUES(%s,%s,%s,%s) ON DUPLICATE KEY UPDATE quantity=VALUES(quantity),payload=VALUES(payload)',(row['id'],i['item_id'],total,json.dumps(payload)));added.append({'item_id':i['item_id'],'quantity':qty})
  q.execute('UPDATE storefront_scan_drafts SET version=version+1,updated=%s WHERE id=%s',(int(time.time()),row['id']));event(q,row,a,'group_added',{'barcode':code,'kind':kind,'items':added});return full(q,get(q,row['id']))

def listing(s,token,d):
 auth(s,token)
 with s.inventory.tx() as q:
  q.execute("SELECT * FROM storefront_scan_drafts WHERE state<>'discarded' ORDER BY id DESC LIMIT 100");rows=q.fetchall()
  q.execute("SELECT DISTINCT category FROM boxes WHERE category IS NOT NULL AND category<>'' ORDER BY category");cats=[x['category'] for x in q.fetchall()]
  return {'drafts':rows,'categories':cats}
def read(s,token,d):
 auth(s,token)
 with s.inventory.tx() as q:return full(q,get(q,d.get('id')))
def create(s,token,d):
 a=auth(s,token);key=d.get('request_key');require(isinstance(key,str) and re.fullmatch('[A-Za-z0-9_-]{16,100}',key),'Solicitud no válida.')
 with s.inventory.tx() as q:
  q.execute('SELECT * FROM storefront_scan_drafts WHERE request_key=%s',(key,));old=q.fetchone()
  if old:return full(q,old)
  now=int(time.time());q.execute('INSERT INTO storefront_scan_drafts(actor_id,actor_name,created,updated,request_key) VALUES(%s,%s,%s,%s,%s)',(a['id'],a['name'],now,now,key));identity=q.lastrowid;code='BCP'+str(identity).zfill(6);require(len(code)<=10,'Serie de pallets agotada.')
  q.execute('SELECT code FROM boxes WHERE code=%s',(code,));require(not q.fetchone(),'Código ya utilizado: contacta con administración.')
  q.execute('UPDATE storefront_scan_drafts SET code=%s WHERE id=%s',(code,identity));row=get(q,identity);event(q,row,a,'created',{});return full(q,row)
def mutable(row,d):
 require(row['state']=='draft','El pallet está en publicación o publicado. No admite cambios de contenido.')
 require(d.get('version')==row['version'],'El borrador ha cambiado. Recárgalo antes de editar.')
def save(s,token,d):
 a=auth(s,token)
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True);mutable(row,d)
  name=d.get('name','').strip();category=d.get('category','').strip();price=d.get('price_cents')
  require(len(name)<=150 and len(category)<=100,'Nombre o categoría demasiado largos.');require(price is None or type(price)==int and 0<=price<=100000000,'Precio no válido.')
  q.execute('UPDATE storefront_scan_drafts SET name=%s,category=%s,price_cents=%s,version=version+1,updated=%s WHERE id=%s',(name,category,price,int(time.time()),row['id']));event(q,row,a,'details_saved',{'name':name,'category':category,'price_cents':price});return full(q,get(q,row['id']))
def quantity(s,token,d):
 a=auth(s,token);itemid=d.get('item_id');amount=d.get('quantity');require(isinstance(itemid,str) and len(itemid)<=150 and type(amount)==int and 0<=amount<=100000,'Cantidad no válida.')
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True);mutable(row,d)
  # Serialize allocations in our own table; amazon_delivery remains read-only.
  q.execute('INSERT IGNORE INTO storefront_scan_sources VALUES(%s)',(itemid,))
  q.execute('SELECT item_id FROM storefront_scan_sources WHERE item_id=%s FOR UPDATE',(itemid,));q.fetchone()
  q.execute('SELECT '+COLUMNS+' FROM amazon_delivery WHERE ItemId=%s',(itemid,));origin=q.fetchone();require(origin,'Artículo de origen no encontrado.');item=source(origin)
  q.execute("SELECT COALESCE(SUM(l.quantity),0) n FROM storefront_scan_lines l JOIN storefront_scan_drafts d ON d.id=l.draft_id WHERE l.item_id=%s AND l.draft_id<>%s AND d.state<>'discarded'",(itemid,row['id']));used=int(q.fetchone()['n']);require(used+amount<=item['source_units'],'No quedan tantas unidades de esta entrada. Revisa la coincidencia o el otro borrador.')
  q.execute('SELECT quantity FROM storefront_scan_lines WHERE draft_id=%s AND item_id=%s',(row['id'],itemid));old=q.fetchone()
  if amount:q.execute('INSERT INTO storefront_scan_lines VALUES(%s,%s,%s,%s) ON DUPLICATE KEY UPDATE quantity=VALUES(quantity),payload=VALUES(payload)',(row['id'],itemid,amount,json.dumps(item)))
  else:q.execute('DELETE FROM storefront_scan_lines WHERE draft_id=%s AND item_id=%s',(row['id'],itemid))
  q.execute('UPDATE storefront_scan_drafts SET version=version+1,updated=%s WHERE id=%s',(int(time.time()),row['id']));event(q,row,a,'quantity',{'item_id':itemid,'before':old['quantity'] if old else 0,'after':amount});return full(q,get(q,row['id']))
def publish(s,token,d):
 a=auth(s,token)
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True)
  if row['state'] in ('queued','publishing','published'):return full(q,row)
  mutable(row,d);v=full(q,row);t=v['totals']
  require(row['name'] and row['category'] and t['units']>0,'Completa nombre, categoría y contenido.')
  require(t['cost_cents'] is not None,'Falta el coste de origen de algún artículo. No se puede publicar.')
  require(type(row['price_cents'])==int and row['price_cents']>t['cost_cents'],'El precio sin IVA debe superar el coste del pallet.')
  require(d.get('removed_from_origin') is True,'Confirma que estos productos se han retirado de Artify y de los pallets originales.')
  q.execute("UPDATE storefront_scan_drafts SET state='queued',version=version+1,error=NULL,updated=%s WHERE id=%s",(int(time.time()),row['id']));event(q,row,a,'publication_requested',{'total':t,'price_cents':row['price_cents'],'removed_from_origin':True});return full(q,get(q,row['id']))
def retry(s,token,d):
 a=auth(s,token)
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True);require(row['state']=='failed','No hay una publicación fallida.');q.execute("UPDATE storefront_scan_drafts SET state='queued',error=NULL,updated=%s WHERE id=%s",(int(time.time()),row['id']));event(q,row,a,'publication_retry',{});return full(q,get(q,row['id']))
def discard(s,token,d):
 a=auth(s,token)
 with s.inventory.tx() as q:
  row=get(q,d.get('id'),True);mutable(row,d);q.execute("UPDATE storefront_scan_drafts SET state='discarded',version=version+1 WHERE id=%s",(row['id'],));event(q,row,a,'discarded',{});return {'ok':True}
