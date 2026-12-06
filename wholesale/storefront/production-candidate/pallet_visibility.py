"""Public visibility only: no inventory, reservation or payment mutation."""
import json

def schema(c):
 c.execute('CREATE TABLE IF NOT EXISTS pallet_visibility(code TEXT PRIMARY KEY,hidden INTEGER NOT NULL DEFAULT 0,version INTEGER NOT NULL DEFAULT 0,actor TEXT NOT NULL,updated INTEGER NOT NULL)')
def hidden(c):
 schema(c);return {r['code'] for r in c.execute('SELECT code FROM pallet_visibility WHERE hidden=1')}
def info(c,code):
 schema(c);r=c.execute('SELECT * FROM pallet_visibility WHERE code=?',(code,)).fetchone()
 return {'web_hidden':bool(r['hidden']) if r else False,'visibility_version':r['version'] if r else 0}
def change(s,token,d):
 from commerce import require
 with s.tx() as c:
  a=s.user(c,token,True);schema(c);code=d.get('code');value=d.get('hidden');expected=d.get('visibility_version')
  require(isinstance(code,str) and c.execute('SELECT 1 FROM stock WHERE code=?',(code,)).fetchone(),'Pallet no encontrado.')
  require(type(value)==bool and type(expected)==int,'Cambio de visibilidad no válido.')
  old=info(c,code);require(old['visibility_version']==expected,'La visibilidad ha cambiado. Vuelve a abrir la ficha.')
  if old['web_hidden']==value:return dict(code=code,**old)
  c.execute('INSERT INTO pallet_visibility VALUES (?,?,?,?,?) ON CONFLICT(code) DO UPDATE SET hidden=excluded.hidden,version=excluded.version,actor=excluded.actor,updated=excluded.updated',(code,int(value),expected+1,a['id'],s.clock()))
  s.audit(c,a['id'],'pallet_visibility',code,{'hidden':value,'previous_hidden':old['web_hidden'],'administrator':a['name']})
  return dict(code=code,**info(c,code))
