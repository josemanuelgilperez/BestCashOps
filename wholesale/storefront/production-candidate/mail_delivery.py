"""Transactional mail queue. No delivery is enabled by default."""
import json,os,smtplib,ssl,threading
from email.message import EmailMessage
from pathlib import Path
LOCK=threading.Lock()
def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS mail_queue(id TEXT PRIMARY KEY,recipient TEXT NOT NULL,subject TEXT NOT NULL,body TEXT NOT NULL,state TEXT NOT NULL DEFAULT \'pending\',attempts INTEGER NOT NULL DEFAULT 0,retry_at INTEGER NOT NULL DEFAULT 0)')
 if 'sent_at' not in {r[1] for r in c.execute('PRAGMA table_info(mail_queue)')}:c.execute('ALTER TABLE mail_queue ADD COLUMN sent_at INTEGER')
 c.execute('CREATE TABLE IF NOT EXISTS mail_attachments(mail_id TEXT NOT NULL,filename TEXT NOT NULL,maintype TEXT NOT NULL,subtype TEXT NOT NULL,data BLOB NOT NULL,PRIMARY KEY(mail_id,filename))')
 c.execute('CREATE TABLE IF NOT EXISTS password_resets(token TEXT PRIMARY KEY,user_id TEXT NOT NULL,expires INTEGER NOT NULL)')
def enqueue(c,key,to,subject,body):
 c.execute('INSERT OR IGNORE INTO mail_queue(id,recipient,subject,body) VALUES (?,?,?,?)',(key,to,subject,body))
def deliver(shop):
 if not shop.live or os.environ.get('MAIL_ENABLED')!='true':return
 path=os.environ.get('COMMERCE_MAIL_CONFIG')
 if not path:return
 with LOCK:
  from shipping_notifications import sync
  sync(shop)
  with shop.tx() as c:rows=[dict(r) for r in c.execute("SELECT * FROM mail_queue WHERE state='pending' AND retry_at<=? AND attempts<5 ORDER BY rowid LIMIT 20",(shop.clock(),))]
  if not rows:return
  cfg=json.loads(Path(path).read_text())
  for row in rows:
   try:
    if row['subject']=='BestCash · Nuevos lotes':
     with shop.tx() as c:
      active=c.execute("SELECT 1 FROM subscriptions WHERE email=? AND state='active'",(row['recipient'],)).fetchone()
      suppressed=c.execute('SELECT 1 FROM newsletter_suppressed WHERE email=?',(row['recipient'],)).fetchone()
      if not active or suppressed:
       c.execute("UPDATE mail_queue SET state='cancelled',body='' WHERE id=?",(row['id'],));continue
    if row['id'].startswith('newsletter-test-'):
     import newsletters
     with shop.tx() as c:
      if not newsletters.prepare_delivery(shop,c,row):continue
    if row['id'].startswith('followup-scheduled-'):
     import followup_schedule
     with shop.tx() as c:
      if not followup_schedule.before_send(c,row,shop.clock()):continue
    sender=cfg['sender']
    if row['id'].startswith('followup-'):
     from followup import SENDER
     sender=SENDER
    message=EmailMessage();message['From']=sender;message['To']=row['recipient'];message['Subject']=row['subject'];message['Message-ID']='<'+row['id']+'@ventadelotes.bestcash.es>';message['Reply-To']='comercial@bestcash.es';message.set_content(row['body'])
    if row['id'].startswith('newsletter-test-'):
     with shop.tx() as c:rich=c.execute('SELECT html FROM mail_html WHERE id=?',(row['id'],)).fetchone()
     if rich:message.add_alternative(rich[0],subtype='html')
    with shop.tx() as c:attachments=[dict(r) for r in c.execute('SELECT * FROM mail_attachments WHERE mail_id=?',(row['id'],))]
    for attachment in attachments:message.add_attachment(attachment['data'],maintype=attachment['maintype'],subtype=attachment['subtype'],filename=attachment['filename'])
    port=int(cfg.get('port',587));tls=ssl.create_default_context()
    conn=smtplib.SMTP_SSL(cfg['host'],port,timeout=20,context=tls) if port==465 else smtplib.SMTP(cfg['host'],port,timeout=20)
    with conn:
     if port!=465:conn.ehlo();conn.starttls(context=tls);conn.ehlo()
     conn.login(cfg['user'],cfg['password']);conn.send_message(message)
    with shop.tx() as c:c.execute("UPDATE mail_queue SET state='sent',body='',sent_at=? WHERE id=?",(shop.clock(),row['id']))
   except Exception:
    with shop.tx() as c:c.execute('UPDATE mail_queue SET attempts=attempts+1,retry_at=? WHERE id=?',(shop.clock()+min(3600,60*2**row['attempts']),row['id']))
