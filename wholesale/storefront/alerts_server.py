#!/usr/bin/env python3
"""Isolated preview subscription service. Never sends email or contacts production lists."""
import argparse, hashlib, json, re, secrets, sqlite3, threading, time
from collections import defaultdict, deque
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

class Store:
    def __init__(self, db, catalog):
        self.db, self.catalog = str(db), Path(catalog)
        Path(db).parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as c:
            c.executescript('''CREATE TABLE IF NOT EXISTS subscribers (token TEXT PRIMARY KEY,email TEXT NOT NULL,categories TEXT NOT NULL,state TEXT NOT NULL,consented REAL NOT NULL,updated REAL NOT NULL,seen TEXT NOT NULL); CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY,token TEXT NOT NULL,payload TEXT NOT NULL);''')
        Path(db).chmod(0o600)
    @contextmanager
    def connect(self):
        c=sqlite3.connect(self.db,timeout=10)
        try:
            with c:yield c
        finally:c.close()
    def lots(self):
        data=json.loads(self.catalog.read_text())
        if not isinstance(data,list):raise ValueError('Catálogo no disponible')
        return data
    def key(self,token):return hashlib.sha256(token.encode()).hexdigest()
    def message(self,c,key,title,text,lots=(),demo=False):
        payload={'title':title,'text':text,'lots':[{'code':r['code'],'name':r['name']} for r in lots[:6]],'demo':demo}
        c.execute('INSERT INTO messages(token,payload) VALUES (?,?)',(key,json.dumps(payload,ensure_ascii=False)))
        c.execute('DELETE FROM messages WHERE token=? AND id NOT IN (SELECT id FROM messages WHERE token=? ORDER BY id DESC LIMIT 12)',(key,key))
    def state(self,c,key):
        row=c.execute('SELECT email,categories,state FROM subscribers WHERE token=?',(key,)).fetchone()
        if not row:return {'state':None,'messages':[]}
        return {'email':row[0],'categories':json.loads(row[1]),'state':row[2],'messages':[json.loads(r[0]) for r in c.execute('SELECT payload FROM messages WHERE token=? ORDER BY id DESC',(key,))]}
    def sync(self):
        lots=self.lots();now=time.time();all_codes=[r['code'] for r in lots]
        with self.connect() as c:
            c.execute('DELETE FROM subscribers WHERE updated<?',(now-30*86400,))
            c.execute('DELETE FROM messages WHERE token NOT IN (SELECT token FROM subscribers)')
            for key,categories,seen in c.execute("SELECT token,categories,seen FROM subscribers WHERE state='active'").fetchall():
                cats=json.loads(categories);old=set(json.loads(seen));fresh=[r for r in lots if r['code'] not in old and r['status']=='Disponible' and (not cats or r['category_slug'] in cats)]
                if fresh:self.message(c,key,'Nuevos lotes en tus categorías',f'Se han incorporado {len(fresh)} lotes disponibles que coinciden con tus preferencias. Consulta su disponibilidad en la ficha.',fresh)
                c.execute('UPDATE subscribers SET seen=? WHERE token=?',(json.dumps(sorted(old|set(all_codes))),key))
    def action(self,action,data):
        token=data.get('token','')
        if not isinstance(token,str) or len(token)>200:raise ValueError('Solicitud no válida')
        key=self.key(token)
        with self.connect() as c:
            if action=='subscribe':
                email=data.get('email','');cats=data.get('categories',[])
                if not isinstance(email,str) or len(email)>254 or not re.fullmatch(r'[^\s@]+@[^\s@]+\.[^\s@]+',email.strip()):raise ValueError('Introduce un correo válido.')
                if data.get('consent') is not True:raise ValueError('Debes aceptar la suscripción.')
                lots=self.lots();valid={r['category_slug'] for r in lots}
                if not isinstance(cats,list) or len(cats)>50 or any(not isinstance(x,str) or x not in valid for x in cats):raise ValueError('Selecciona categorías válidas.')
                if not token or not c.execute('SELECT 1 FROM subscribers WHERE token=?',(key,)).fetchone():token=secrets.token_urlsafe(32);key=self.key(token)
                now=time.time()
                c.execute('INSERT OR REPLACE INTO subscribers VALUES (?,?,?,?,?,?,?)',(key,email.strip().lower(),json.dumps(sorted(set(cats))),'pending',now,now,json.dumps([r['code'] for r in lots])))
                c.execute('DELETE FROM messages WHERE token=?',(key,))
                self.message(c,key,'Confirma tus avisos de nuevos lotes','Has solicitado recibir novedades. Pulsa «Confirmar suscripción de prueba» para activar las categorías elegidas. Esta confirmación se muestra aquí y no se envía por correo.',demo=True)
                return dict(self.state(c,key),token=token)
            if not token or not c.execute('SELECT 1 FROM subscribers WHERE token=?',(key,)).fetchone():raise ValueError('Suscripción no encontrada. Vuelve a probar el alta.')
            if action=='unsubscribe':
                c.execute('DELETE FROM messages WHERE token=?',(key,));c.execute('DELETE FROM subscribers WHERE token=?',(key,));return {'state':None,'messages':[]}
            if action=='confirm':
                state=c.execute('SELECT state FROM subscribers WHERE token=?',(key,)).fetchone()[0]
                if state!='active':
                    c.execute("UPDATE subscribers SET state='active',updated=?,seen=? WHERE token=?",(time.time(),json.dumps([r['code'] for r in self.lots()]),key))
                    self.message(c,key,'Tus avisos están activos en pruebas','Cuando la copia del catálogo incorpore lotes nuevos de tus categorías, aparecerán aquí. Puedes generar un ejemplo o darte de baja en cualquier momento.',demo=True)
            elif action=='sample':
                state=self.state(c,key)
                if state['state']!='active':raise ValueError('Confirma primero la suscripción.')
                lots=[r for r in self.lots() if r['status']=='Disponible' and (not state['categories'] or r['category_slug'] in state['categories'])]
                self.message(c,key,'Ejemplo de aviso de novedades','Estos lotes del catálogo ilustran el formato del aviso; no se presentan como nuevas incorporaciones reales.' if lots else 'No hay lotes disponibles de estas categorías en la copia actual. Tus preferencias se mantienen.',lots,demo=True)
            elif action!='status':raise ValueError('Acción no válida')
            return self.state(c,key)

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def respond(self,status,payload):
        raw=json.dumps(payload,ensure_ascii=False).encode();self.send_response(status);self.send_header('Content-Type','application/json; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
    def do_POST(self):
        if self.headers.get('Origin') not in self.server.origins and self.headers.get('Origin') is not None:return self.respond(403,{'error':'Origen no permitido.'})
        if self.headers.get('Content-Type','').split(';')[0]!='application/json':return self.respond(415,{'error':'Formato no válido.'})
        ip=self.headers.get('X-Real-IP',self.client_address[0]);now=time.time()
        with self.server.rate_lock:
            for old in list(self.server.rates):
                q=self.server.rates[old]
                while q and q[0]<now-3600:q.popleft()
                if not q:del self.server.rates[old]
            q=self.server.rates[ip]
            if len(q)>=150:return self.respond(429,{'error':'Demasiadas pruebas. Inténtalo más tarde.'})
            q.append(now)
        try:
            length=int(self.headers.get('Content-Length','0'))
            if not 0<length<=8192:raise ValueError('Solicitud demasiado grande o vacía.')
            data=json.loads(self.rfile.read(length))
            if not isinstance(data,dict):raise ValueError('Solicitud no válida.')
            if not self.path.startswith('/pruebas-lotes/api/alerts/'):return self.respond(404,{'error':'No encontrado.'})
            result=self.server.store.action(self.path.rsplit('/',1)[-1],data)
            self.respond(200,result)
        except (ValueError,TypeError):self.respond(400,{'error':'Revisa el correo, las categorías y el consentimiento. Si la suscripción ha caducado, vuelve a probar el alta.'})
        except Exception:self.respond(503,{'error':'El servicio de avisos no está disponible. Inténtalo más tarde.'})
    def do_GET(self):self.respond(405,{'error':'Método no permitido.'})

def run():
    p=argparse.ArgumentParser();p.add_argument('--db',required=True);p.add_argument('--catalog',required=True);p.add_argument('--port',type=int,default=9096);p.add_argument('--origin',default='https://recepcion.bestcash.es');a=p.parse_args()
    server=ThreadingHTTPServer(('127.0.0.1',a.port),Handler);server.store=Store(a.db,a.catalog);server.origins={a.origin};server.rates=defaultdict(deque);server.rate_lock=threading.Lock()
    def poll():
        while True:
            try:server.store.sync()
            except Exception:print('Preview catalog scan unavailable; retrying.',flush=True)
            time.sleep(60)
    threading.Thread(target=poll,daemon=True).start();server.serve_forever()
if __name__=='__main__':run()
