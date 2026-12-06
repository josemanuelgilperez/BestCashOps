"""Idempotent internal fulfilment notices, queued only for fully paid shipping orders."""
import json
from datetime import datetime
from zoneinfo import ZoneInfo
import customer_details
RECIPIENT='administracion@bestcash.es'
PREFIX='shipping-admin-'
def money(n):return f'{n/100:,.2f}'.replace(',','X').replace('.',',').replace('X','.')+' €'
def content(c,o):
 terms=json.loads(o['terms']);delivery=terms.get('delivery_snapshot') or {};contact=terms.get('contact_snapshot') or {}
 user=c.execute('SELECT * FROM users WHERE id=?',(o['user_id'],)).fetchone()
 current=customer_details.contact(c,user)
 fiscal=terms.get('fiscal_snapshot')
 if not fiscal:
  row=c.execute('SELECT payload FROM billing_profiles WHERE owner=?',(o['user_id'],)).fetchone();fiscal=json.loads(row[0]) if row else {}
 company=fiscal.get('name') or user['name'];missing=[]
 for k,label in [('recipient','persona o empresa receptora'),('phone','teléfono de recepción'),('address','dirección de entrega'),('postcode','código postal'),('city','localidad'),('province','provincia')]:
  if not delivery.get(k):missing.append(label)
 if not missing:
  try:customer_details.address(delivery)
  except ValueError:missing.append('revisar el formato de teléfono, dirección y correspondencia de provincia/código postal')
 kind='missing' if missing else 'ready'
 subject=('Datos de envío pendientes' if missing else 'Preparar envío')+' · Pedido '+o['id']+' · '+company+' · Pagado'
 items=json.loads(o['items']);lines=['Hola:','',f"El pedido {o['id']} está completamente pagado y pendiente de envío.",'','MERCANCÍA']
 for item in items:
  detail=f"- {item['code']} — {item['name']}"
  if item.get('units') is not None:detail+=f" · {item['units']} artículos"
  lines.append(detail)
 lines += [f"Número de pallets: {len(items)}",f"Total cobrado: {money(o['paid'])}",f"Transporte cobrado (IVA incluido): {money(o['shipping'])}",'','DATOS DE ENTREGA',f'Empresa / cliente: {company}']
 for key,label in [('recipient','Persona que recibe'),('address','Dirección'),('postcode','Código postal'),('city','Localidad'),('province','Provincia'),('phone','Teléfono de recepción'),('notes','Horario e indicaciones')]:lines.append(label+': '+(delivery.get(key) or 'No facilitado'))
 email=current.get('email') or contact.get('email') or 'No facilitado'
 lines += [f"Contacto del cliente: {contact.get('name') or current.get('name') or user['name']}",f"Teléfono del cliente: {contact.get('phone') or current.get('phone') or 'No facilitado'}",f'Correo del cliente: {email}','','COBROS REGISTRADOS']
 labels={'stripe':'Tarjeta (Stripe)','cash':'Efectivo','transfer':'Transferencia bancaria','bank_deposit':'Ingreso bancario','bizum':'Bizum'}
 for payment in c.execute('SELECT method,amount,paid_at FROM receipts WHERE order_id=? ORDER BY paid_at,rowid',(o['id'],)):
  date=datetime.fromtimestamp(payment['paid_at'],ZoneInfo('Europe/Madrid')).strftime('%d/%m/%Y')
  lines.append(f"- {date} · {labels.get(payment['method'],payment['method'])} · {money(payment['amount'])}")
 lines+=['','ACCIONES PENDIENTES']
 if missing:lines+=['No tramitar el envío hasta completar: '+', '.join(missing)+'.','Actualizar los datos de entrega en el pedido. El sistema enviará el aviso de preparación cuando estén completos.']
 else:lines+=['Preparar los pallets, contratar el transporte y registrar la agencia, el seguimiento y la fecha de expedición.']
 lines+=['','Consultar pedido en administración: https://ventadelotes.bestcash.es/administracion/pedidos/','Buscar pedido: '+o['id'],'','Mensaje automático · BestCash']
 return kind,subject,'\n'.join(lines)
def sync(shop):
 if not shop.live:return
 with shop.tx() as c:
  active=set()
  for o in c.execute("SELECT * FROM orders WHERE state='paid' AND delivery='shipping' AND paid=total AND total>0").fetchall():
   if json.loads(o['terms']).get('warehouse_departures'):continue
   kind,subject,body=content(c,o);key=PREFIX+kind+'-'+o['id'];active.add(key)
   if c.execute("SELECT 1 FROM mail_queue WHERE id=? AND state='sent'",(PREFIX+'ready-'+o['id'],)).fetchone():continue
   prior=c.execute('SELECT state FROM mail_queue WHERE id=?',(key,)).fetchone()
   if prior and prior['state']=='sent':continue
   c.execute("INSERT INTO mail_queue(id,recipient,subject,body) VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET subject=excluded.subject,body=excluded.body,state=CASE WHEN mail_queue.state='cancelled' THEN 'pending' ELSE mail_queue.state END",(key,RECIPIENT,subject,body))
   if not prior:shop.audit(c,'system','shipping_admin_notice_queued',o['id'],{'kind':kind,'recipient':RECIPIENT,'mail_id':key})
  for row in c.execute("SELECT id FROM mail_queue WHERE id LIKE ? AND state='pending'",(PREFIX+'%',)).fetchall():
   if row['id'] not in active:c.execute("UPDATE mail_queue SET state='cancelled',body='' WHERE id=?",(row['id'],))
