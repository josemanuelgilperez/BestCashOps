"""Non-fiscal contact header, resolved from the customer's distributor."""
import json
BESTCASH_PHONE='606 378 826'
def enrich(c,p):
 contact={'name':'BestCash','phone':BESTCASH_PHONE,'source':'bestcash'}
 row=c.execute('SELECT d.name,d.profile FROM orders o JOIN client_distributors a ON a.user_id=o.user_id JOIN distributors d ON d.id=a.distributor_id WHERE o.id=?',(p.get('order_id'),)).fetchone()
 if row:
  phone=str(json.loads(row['profile']).get('phone') or '').strip()
  if phone:contact={'name':row['name'],'phone':phone,'source':'distributor'}
 from content_quantity import enrich
 return enrich(c,dict(p,contact_header=contact))
