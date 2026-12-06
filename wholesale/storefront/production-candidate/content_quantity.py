"""Commercial content quantity: verified envelopes, never article counts as fallback."""
import re
def enrich_items(c,items,strict=False):
 from commerce import require
 exists=c.execute("SELECT 1 FROM sqlite_master WHERE name='inventory_envelopes'").fetchone()
 result=[]
 for original in items:
  i=dict(original);row=c.execute('SELECT name,packets FROM inventory_envelopes WHERE code=?',(i['code'],)).fetchone() if exists else None
  typed=bool(re.search(r'\bTIPO\s*[AB]\b',str(i.get('name','')),re.I) or row and re.search(r'\bTIPO\s*[AB]\b',row['name'],re.I))
  if typed:
   n=i.get('content_quantity') if i.get('content_unit')=='sobres' else row['packets'] if row else None
   if strict:require(type(n)==int and n>0,'Falta el número de sobres registrado del pallet '+i['code']+'. Completa ese dato antes de facturar o generar presupuesto.')
   i.update(content_quantity=n,content_unit='sobres')
  else:i.update(content_quantity=i.get('units'),content_unit='artículos')
  result.append(i)
 return result
def enrich(c,p,strict=False):
 p=dict(p)
 for key in ('items','lines'):
  if key in p:p[key]=enrich_items(c,p[key],strict)
 return p
