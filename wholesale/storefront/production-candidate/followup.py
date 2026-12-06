"""Individual, administrator-initiated assistance with a first web purchase."""
import hashlib
import json
from datetime import datetime
from zoneinfo import ZoneInfo
from commerce import require
from mail_delivery import enqueue

SENDER = 'José Manuel BestCash de Lotes <comercial@bestcash.es>'
SIGNATURE = 'José Manuel\nComercial · BestCash\ncomercial@bestcash.es\nTel. 654 130 603\nhttps://ventadelotes.bestcash.es\nCalle Lanzarote 12 - San Sebastián de los Reyes - Madrid'
STATES = {'payment_expired':'Pago caducado','quoted':'Presupuesto vigente','expired':'Presupuesto caducado'}
STOCK = {'available':'Disponible','reserved':'Reservado','external_reserved':'Reservado','external_sold':'Vendido','sold':'Vendido'}

def local_date(ts):
    return datetime.fromtimestamp(ts, ZoneInfo('Europe/Madrid')).strftime('%d/%m/%Y')

def cases(c, now):
    rows = c.execute("""SELECT u.id AS client,u.name,u.email,o.id AS ref,o.state,o.items,o.created,o.deadline,o.total
        FROM users u JOIN orders o ON o.user_id=u.id
        WHERE u.role='customer' AND EXISTS(SELECT 1 FROM audit a WHERE a.target=u.id AND a.action='account_created')
        AND o.state IN ('payment_expired','quoted','expired') AND o.paid=0
        AND NOT coalesce(json_extract(o.terms,'$.manual'),0)
        AND NOT EXISTS(SELECT 1 FROM newsletter_suppressed n WHERE n.email=lower(u.email))
        AND NOT EXISTS(SELECT 1 FROM orders x WHERE (x.user_id=u.id OR x.user_id IN
          (SELECT user_id FROM manual_clients WHERE linked_to=u.id)) AND (x.paid>0 OR x.state='fulfilled'))
        ORDER BY o.created DESC,o.id""")
    stock = {r['code']:STOCK.get(r['state'],'No disponible') for r in c.execute(
        'SELECT s.code,s.state FROM stock s LEFT JOIN pallet_visibility v USING(code) WHERE coalesce(v.hidden,0)=0')}
    clients = {}
    for row in rows:
        k = row['client']
        case = clients.setdefault(k,dict(client=k,name=row['name'],email=row['email'],operations=[]))
        state = 'expired' if row['state']=='quoted' and row['deadline'] and row['deadline']<=now else row['state']
        lots = {i['code']:stock.get(i['code'],'No disponible') for i in json.loads(row['items'])}
        case['operations'].append(dict(ref=row['ref'],date=local_date(row['created']),state=STATES[state],
            amount=row['total']/100, lots=lots, deadline=local_date(row['deadline']) if row['deadline'] else ''))
    for case in clients.values():
        case['version']=hashlib.sha256(json.dumps(case,sort_keys=True).encode()).hexdigest()
        codes=list(dict.fromkeys(k for op in case['operations'] for k in op['lots']))
        name=case['name'].split()[0] if case['name'].strip() else ''
        topic=('el lote de liquidación ' if len(codes)==1 else 'los lotes de liquidación ')+' y '.join(codes)
        intro = ('He visto que quedó pendiente el pago de tu compra.' if case['operations'][0]['state']=='Pago caducado'
                 else 'Te escribo por el presupuesto que consultaste en nuestra web.')
        case['subject']='BestCash · Tu consulta sobre '+(topic if len(topic)<=135 else 'tus lotes de liquidación')
        case['body']=f'Hola {name},\n\n{intro} ¿Sigues interesado en {topic}? Si tienes alguna duda sobre el lote, el transporte o cómo completar el pedido, responde a este correo o llámame al 654 130 603 y te ayudo. También puedes escribirme por WhatsApp al mismo número.'
    return clients

def history(c):
    return [dict(r) for r in c.execute("""SELECT f.id,f.client,m.recipient,m.subject,m.state,m.attempts,m.sent_at,f.created
        FROM followup_mail f JOIN mail_queue m ON m.id=f.id ORDER BY f.created DESC""")]

def handle(shop,token,data,action):
    with shop.tx() as c:
        actor=shop.user(c,token,True)
        c.execute('CREATE TABLE IF NOT EXISTS followup_mail(id TEXT PRIMARY KEY,client TEXT NOT NULL,actor TEXT NOT NULL,created INTEGER NOT NULL)')
        people=cases(c,shop.clock())
        import followup_schedule
        started=c.execute('SELECT started FROM assistance_config').fetchone()[0]
        recent={r[0] for r in c.execute('SELECT id FROM users WHERE created>=?',(started,))}
        people={k:v for k,v in people.items() if k not in recent}
        if action=='read':
            return dict(clients=list(people.values()),history=history(c),signature=SIGNATURE,sender=SENDER,schedule=followup_schedule.dashboard(c,shop.clock()))
        client=data.get('client','')
        person=people.get(client)
        require(person and person['version']==data.get('version'),'El pedido o su disponibilidad han cambiado. Actualiza el seguimiento.')
        subject=str(data.get('subject','')).strip()
        body=str(data.get('body','')).strip()
        require(0<len(subject)<=200 and '\n' not in subject and '\r' not in subject and 0<len(body)<=8000,'Revisa el asunto y el mensaje.')
        previous=c.execute('SELECT f.id,f.created,m.state FROM followup_mail f JOIN mail_queue m ON m.id=f.id WHERE client=? ORDER BY f.created DESC',(client,)).fetchall()
        last=previous[0] if previous else None
        key='followup-'+hashlib.sha256((person['version']+'|'+str(data.get('previous',''))).encode()).hexdigest()
        if c.execute('SELECT 1 FROM followup_mail WHERE id=?',(key,)).fetchone():
            return {'queued':False}
        require((last['id'] if last else '')==data.get('previous',''),'Ya hay otro seguimiento. Actualiza la página.')
        require(len(previous)<2 and (not last or (last['state']=='sent' and shop.clock()-last['created']>=172800)), 'Espera dos días desde el primer contacto. Se permite un único recordatorio.')
        enqueue(c,key,person['email'],subject,body+'\n\n'+SIGNATURE)
        c.execute('INSERT INTO followup_mail VALUES (?,?,?,?)',(key,client,actor['id'],shop.clock()))
        return {'queued':True}
