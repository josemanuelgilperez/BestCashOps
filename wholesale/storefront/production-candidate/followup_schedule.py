"""First-purchase assistance. Enrollment is explicit at public registration."""
import hashlib
import json
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from commerce import require
from followup import SIGNATURE
from mail_delivery import enqueue

MADRID=ZoneInfo('Europe/Madrid')
DAY=86400
def window(ts):
    dt=datetime.fromtimestamp(ts,MADRID)
    if dt.hour>=18:
        dt=(dt+timedelta(days=1)).replace(hour=10,minute=0,second=0,microsecond=0)
    if dt.hour<10:
        dt=dt.replace(hour=10,minute=0,second=0,microsecond=0)
    while dt.weekday()>=5:
        dt=(dt+timedelta(days=1)).replace(hour=10,minute=0,second=0,microsecond=0)
    return int(dt.timestamp())

def business_days(ts,n):
    dt=datetime.fromtimestamp(ts,MADRID)
    for _ in range(n):
        dt+=timedelta(days=1)
        while dt.weekday()>=5:dt+=timedelta(days=1)
    return window(int(dt.timestamp()))

def init(c,now):
    c.execute('CREATE TABLE IF NOT EXISTS assistance_config(id INTEGER PRIMARY KEY, started INTEGER, automatic INTEGER)')
    c.execute('INSERT OR IGNORE INTO assistance_config VALUES(1,?,0)',(now,))
    c.execute("CREATE TABLE IF NOT EXISTS assistance_clients(client TEXT PRIMARY KEY, consent_at INTEGER, codes TEXT DEFAULT '[]', activity INTEGER DEFAULT 0, closed INTEGER DEFAULT 0)")
    c.execute('CREATE TABLE IF NOT EXISTS assistance_messages(id TEXT PRIMARY KEY,client TEXT,version TEXT)')
    c.execute('CREATE TABLE IF NOT EXISTS followup_mail(id TEXT PRIMARY KEY,client TEXT NOT NULL,actor TEXT NOT NULL,created INTEGER NOT NULL)')

def track(shop,token,data):
    with shop.tx() as c:
        u=shop.user(c,token)
        codes=data.get('codes')
        require(isinstance(codes,list) and len(codes)<=100 and all(isinstance(x,str) and len(x)<=32 for x in codes),'Selección no válida.')
        c.execute('UPDATE assistance_clients SET codes=?,activity=? WHERE client=? AND closed=0',(json.dumps(sorted(set(codes))),shop.clock(),u['id']))
        return {'ok':True}

def candidate(c,uid,now,ignore=''):
    u=c.execute("""SELECT a.*,u.name,u.email FROM assistance_clients a JOIN users u ON u.id=a.client
        WHERE client=? AND closed=0 AND NOT EXISTS(SELECT 1 FROM newsletter_suppressed WHERE lower(email)=lower(u.email))""",(uid,)).fetchone()
    if not u:return
    orders=list(c.execute("""SELECT * FROM orders WHERE user_id=? OR user_id IN
        (SELECT user_id FROM manual_clients WHERE linked_to=?) ORDER BY created DESC,id""",(uid,uid)))
    if any(o['paid'] or o['state'] in ('fulfilled','reserved','paid','cancelled','awaiting_payment') for o in orders):return
    public=[o for o in orders if not json.loads(o['terms']).get('manual')]
    payments=[o for o in public if o['state']=='payment_expired']
    quotes=[o for o in public if o['state']=='quoted' and (not o['deadline'] or o['deadline']>now)]
    expiry=None
    if payments:
        o=payments[0]
        stamp=c.execute('SELECT max(expires) FROM payments WHERE order_id=?',(o['id'],)).fetchone()[0]
        abandon=c.execute("SELECT max(created) FROM audit WHERE target=? AND action='checkout_abandoned'",(o['id'],)).fetchone()[0]
        due=max(stamp or 0,abandon or 0,o['created']+60*json.loads(o['terms']).get('checkout_minutes',60))+3600
        reason='Pago caducado';codes=[i['code'] for i in json.loads(o['items'])]
    elif quotes:
        reason='Presupuesto';due=business_days(quotes[0]['created'],1)
        expiry=min((o['deadline'] for o in quotes if o['deadline']),default=None)
        codes=[i['code'] for o in quotes for i in json.loads(o['items'])]
    elif not orders:
        reason='Carrito';due=u['activity']+7200;codes=json.loads(u['codes'])
    else:return
    if not codes:return
    history=c.execute("""SELECT m.state,m.sent_at FROM followup_mail f JOIN mail_queue m ON m.id=f.id
        WHERE f.client=? AND f.id!=? AND m.state!='cancelled' ORDER BY f.created""",(uid,ignore)).fetchall()
    if len(history)>=2 or any(h['state']!='sent' for h in history):return
    if history:
        last=history[0]['sent_at']
        if reason=='Presupuesto':
            due=max(expiry-2*DAY,last+DAY) if expiry else business_days(last,5)
        else:due=max(due,last+(3 if reason=='Carrito' else 2)*DAY)
    available=[]
    for code in dict.fromkeys(codes):
        if c.execute("""SELECT 1 FROM stock LEFT JOIN pallet_visibility USING(code)
            WHERE code=? AND state='available' AND coalesce(hidden,0)=0""",(code,)).fetchone():available.append(code)
    if expiry and history and window(due)>=expiry:
        dt=datetime.fromtimestamp(expiry-2*DAY,MADRID)
        while dt.weekday()>=5:dt-=timedelta(days=1)
        due=max(last+DAY,int(dt.replace(hour=17,minute=0,second=0).timestamp()))
    due=window(due)
    if expiry and due>=expiry:return
    topic=('el lote de liquidación ' if len(available)==1 else 'los lotes de liquidación ')+', '.join(available)
    intro={'Carrito':'He visto que seleccionaste','Presupuesto':'Te escribo por el presupuesto que solicitaste para','Pago caducado':'Quedó pendiente el pago de tu pedido de'}[reason]
    if history:intro='Quería preguntarte si sigues interesado en'
    body=f"Hola {u['name'].split()[0]},\n\n{intro} {topic}. Si quieres revisar el contenido, consultar el transporte o completar la compra, responde a este correo o llámame al 654 130 603 y te ayudo. También puedes escribirme por WhatsApp al mismo número."
    p=dict(client=uid,name=u['name'],email=u['email'],reason=reason,codes=codes,available=available,due=due,step=len(history)+1,
        subject='BestCash · '+('Recordatorio sobre ' if history else 'Tu consulta sobre ')+(topic if len(topic)<140 else 'tus lotes'),body=body)
    p['version']=hashlib.sha256(json.dumps(p,sort_keys=True).encode()).hexdigest()
    return p

def queue(c,p,actor,now,subject,body):
    require(0<len(subject)<=200 and '\n' not in subject and '\r' not in subject and 0<len(body)<=8000,'Revisa el texto.')
    import uuid
    key='followup-scheduled-'+uuid.uuid4().hex
    enqueue(c,key,p['email'],subject,body+'\n\n'+SIGNATURE)
    c.execute('INSERT INTO followup_mail VALUES(?,?,?,?)',(key,p['client'],actor,now))
    c.execute('INSERT INTO assistance_messages VALUES(?,?,?)',(key,p['client'],p['version']))

def dashboard(c,now):
    config=c.execute('SELECT * FROM assistance_config').fetchone()
    rows=[candidate(c,r[0],now) for r in c.execute('SELECT client FROM assistance_clients WHERE closed=0')]
    return dict(started=config['started'],automatic=bool(config['automatic']),rows=sorted((p for p in rows if p),key=lambda p:p['due']))

def tick(shop):
    with shop.tx() as c:
        now=shop.clock()
        cfg=c.execute('SELECT * FROM assistance_config').fetchone()
        if not cfg['automatic'] or now<cfg['started']+7*DAY or window(now)!=now:return
        for p in dashboard(c,now)['rows']:
            if p['step']==1 and len(p['available'])==len(set(p['codes'])) and cfg['started']+7*DAY<=p['due']<=now:
                queue(c,p,'system',now,p['subject'],p['body'])

def act(shop,token,d,action):
    with shop.tx() as c:
        actor=shop.user(c,token,True);now=shop.clock()
        if action=='enable':
            require(now>=c.execute('SELECT started FROM assistance_config').fetchone()[0]+7*DAY,'La primera semana requiere aprobación individual.')
            c.execute('UPDATE assistance_config SET automatic=1');return {'ok':True}
        if action=='close':
            c.execute('UPDATE assistance_clients SET closed=1 WHERE client=?',(d['client'],));return {'ok':True}
        p=candidate(c,d['client'],now)
        require(p and p['version']==d.get('version') and p['available'],'El seguimiento ha cambiado. Actualiza la lista.')
        require(now>=p['due'],'Todavía no ha llegado la fecha prevista.')
        queue(c,p,actor['id'],now,d['subject'].strip(),d['body'].strip())
        return {'queued':True}

def before_send(c,row,now):
    msg=c.execute('SELECT * FROM assistance_messages WHERE id=?',(row['id'],)).fetchone()
    p=candidate(c,msg['client'],now,row['id'])
    if not p or p['version']!=msg['version'] or not p['available']:
        c.execute("UPDATE mail_queue SET state='cancelled',body='' WHERE id=?",(row['id'],));return False
    if window(now)!=now:
        c.execute('UPDATE mail_queue SET retry_at=? WHERE id=?',(window(now),row['id']));return False
    return True
