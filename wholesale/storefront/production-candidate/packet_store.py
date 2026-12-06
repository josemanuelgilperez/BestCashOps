"""Packet counts supplied at publication; never inferred from product units."""
import hashlib,json,re
from datetime import datetime,timezone
SCHEMA='''CREATE TABLE IF NOT EXISTS box_envelope_data (
 code VARCHAR(50) PRIMARY KEY, packets INT NOT NULL, source VARCHAR(255) NOT NULL,
 source_hash CHAR(64) NOT NULL, actor VARCHAR(160) NOT NULL,
 updated_at DATETIME NOT NULL, source_units INT NULL,
 history LONGTEXT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci'''
def init(conn):
 q=conn.cursor();q.execute(SCHEMA);q.close()
def upsert(conn,rows,source,actor,source_hash,overwrite=False):
 """Caller's transaction; validates whole batch before any write. History retained."""
 q=conn.cursor(dictionary=True);prepared=[];seen=set();skipped=[]
 try:
  for r in rows:
   code=r['code'];n=r['packets']
   if not re.fullmatch(r'M[PL]\d+',code) or code in seen or type(n)!=int or not 0<n<=1000000:raise ValueError('Dato de sobres inválido o duplicado: '+code)
   seen.add(code)
   q.execute('SELECT category FROM boxes WHERE code=%s FOR UPDATE',(code,));box=q.fetchone()
   if not box or box['category'].strip().lower() not in ('sobre sorpresa','sobres sorpresa'):raise ValueError('Pallet inexistente o categoría distinta: '+code)
   q.execute('SELECT * FROM box_envelope_data WHERE code=%s FOR UPDATE',(code,));old=q.fetchone()
   if old and not overwrite:skipped.append(code);continue
   history=json.loads(old['history']) if old else []
   if old and old['packets']==n and old['source_hash']==source_hash and old['source_units']==r.get('source_units'):skipped.append(code);continue
   stamp=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
   history.append({'packets':n,'source':source,'source_hash':source_hash,'actor':actor,'updated_at':stamp,'source_units':r.get('source_units')})
   prepared.append((code,n,source,source_hash,actor,stamp,r.get('source_units'),json.dumps(history,ensure_ascii=False)))
  for p in prepared:q.execute('INSERT INTO box_envelope_data VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE packets=VALUES(packets),source=VALUES(source),source_hash=VALUES(source_hash),actor=VALUES(actor),updated_at=VALUES(updated_at),source_units=VALUES(source_units),history=VALUES(history)',p)
  return {'written':len(prepared),'skipped':skipped}
 finally:q.close()
def snapshot(inventory):
 with inventory.tx() as q:
  q.execute("SELECT b.code,b.name,b.category,b.status,v.total_recovery AS cost,v.source AS cost_source,v.source_hash AS cost_source_hash,v.updated_at AS cost_updated_at,v.source_units AS cost_source_units,b.pvp_total,b.precio_final,b.units,b.show_pallet,b.finalized,h.owner,p.packets,p.source,p.source_hash,p.updated_at,p.source_units FROM boxes b LEFT JOIN storefront_claims h ON h.code=b.code LEFT JOIN box_envelope_data p ON p.code=b.code LEFT JOIN box_envelope_costs v ON v.code=b.code WHERE LOWER(TRIM(b.category)) IN ('sobre sorpresa','sobres sorpresa') ORDER BY b.code")
  return q.fetchall()
