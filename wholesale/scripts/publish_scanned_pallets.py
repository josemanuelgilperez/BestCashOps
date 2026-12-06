#!/usr/bin/env python3
"""Durable publication worker; drafts are queued only by explicit admin confirmation."""
import sys,json,time,fcntl
from pathlib import Path
from decimal import Decimal
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT),str(ROOT/'wholesale'),str(ROOT/'wholesale/storefront/production-candidate')]
from db import get_pool
from scan_pallets import full,cents,event
from scripts.update_status_and_deploy import build_incremental
from scripts.publish_storefront import run as publish_site
from contextlib import contextmanager
@contextmanager
def tx():
 c=get_pool().get_connection();q=c.cursor(dictionary=True)
 try:c.start_transaction();yield q;c.commit()
 except Exception:c.rollback();raise
 finally:q.close();c.close()
def materialize(q,row):
 v=full(q,row);t=v['totals'];code=row['code']
 if not v['lines'] or t['cost_cents'] is None or row['price_cents']<=t['cost_cents']:raise ValueError('Contenido o precio no publicable')
 q.execute('SELECT code,status FROM boxes WHERE code=%s FOR UPDATE',(code,));existing=q.fetchone()
 if existing:
  q.execute("SELECT id FROM storefront_scan_events WHERE draft_id=%s AND action='materialized' LIMIT 1",(row['id'],))
  if not q.fetchone():raise ValueError('Código existente ajeno a esta publicación')
  if existing['status']!='Disponible':raise ValueError('El pallet ya tiene movimientos; revisar publicación')
  q.execute('UPDATE boxes SET show_pallet=1 WHERE code=%s',(code,));return
 weight=Decimal(0)
 for i in v['lines']:
  w=Decimal(i['weight']);u=i['weight_unit'].lower()
  if u in ('g','gram','grams'):w/=1000
  elif u in ('lb','lbs','pounds'):w*=Decimal('0.45359237')
  elif u in ('oz','ounces'):w*=Decimal('0.028349523125')
  elif u not in ('kg','kilograms','kilogram',''):w=Decimal(0)
  weight+=w*i['quantity']
 cost=Decimal(t['cost_cents'])/100;price=Decimal(row['price_cents'])/100;reference=Decimal(t['reference_cents'])/100
 q.execute("INSERT INTO boxes(code,name,category,show_pallet,status,units,weight,cost,pvp_total,base_price,precio_final,rate,discount,finalized) VALUES(%s,%s,%s,1,'Disponible',%s,%s,%s,%s,%s,%s,0,0,0)",(code,row['name'],row['category'],t['units'],str(weight),str(cost),str(reference),str(price),str(price)))
 for i in v['lines']:
  q.execute('INSERT IGNORE INTO amazon_scraped_products(asin,titulo_amazon,titulo_breve,descripcion_tecnica,precio_amazon,precio_coste) VALUES(%s,%s,%s,%s,%s,%s)',(i['asin'],i['description'],i['description'][:50],i['description'],i['reference_price'],i['unit_recovery']))
  q.execute('INSERT INTO box_items(box_code,asin,quantity,size,color,pvp_ud,precio_lote_ud) VALUES(%s,%s,%s,%s,%s,%s,%s)',(code,i['asin'],i['quantity'],'','',i['reference_price'],str(price/t['units'])))
 event(q,row,{'name':'Publicador'},'materialized',{'units':t['units'],'cost_cents':t['cost_cents'],'price_cents':row['price_cents']})
def run():
 with open('/tmp/bestcash-scan-publication.lock','w') as lock:
  try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  except BlockingIOError:return
  with tx() as q:
   # A previous process may have stopped mid-upload. Retrying is idempotent.
   q.execute("SELECT * FROM storefront_scan_drafts WHERE state IN ('queued','publishing') ORDER BY id LIMIT 1 FOR UPDATE");row=q.fetchone()
   if not row:return
   q.execute("UPDATE storefront_scan_drafts SET state='publishing',updated=%s,error=NULL WHERE id=%s",(int(time.time()),row['id']))
  try:
   with tx() as q:materialize(q,row)
   build_incremental({row['code']});publish_site()
   with tx() as q:
    q.execute("UPDATE storefront_scan_drafts SET state='published',published=%s,updated=%s,error=NULL WHERE id=%s",(int(time.time()),int(time.time()),row['id']));event(q,row,{'name':'Publicador'},'published',{'code':row['code']})
  except Exception as exc:
   with tx() as q:
    q.execute("UPDATE storefront_scan_drafts SET state='failed',error=%s,updated=%s WHERE id=%s",('No se completó la publicación. Reintenta o contacta con administración.',int(time.time()),row['id']))
    q.execute("SELECT id FROM storefront_scan_events WHERE draft_id=%s AND action='materialized' LIMIT 1",(row['id'],))
    if q.fetchone():q.execute('UPDATE boxes SET show_pallet=0 WHERE code=%s',(row['code'],))
    event(q,row,{'name':'Publicador'},'publication_failed',{'error':str(exc)[:1000]})
   raise
if __name__=='__main__':run()
