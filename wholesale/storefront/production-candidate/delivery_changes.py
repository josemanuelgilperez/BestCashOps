"""Audited conversion of unpaid pickup orders to BestCash shipping."""
import hashlib
import json
from decimal import Decimal, ROUND_HALF_UP

import customer_details
import equivalence as eq
from commerce import require


def version(order):
 return hashlib.sha256(json.dumps(dict(order),sort_keys=True).encode()).hexdigest()


def prepare(s,c,d):
 o=s.order(c,d.get('order_id'));terms=json.loads(o['terms'])
 require(o['delivery'] in ('pickup','own-carrier'),'El pedido ya tiene envío BestCash.')
 require(o['state'] in ('reserved','awaiting_payment','payment_expired') and o['paid']==0,'Solo se puede añadir envío a pedidos pendientes y sin cobros.')
 require(not terms.get('warehouse_departures'),'El pedido tiene salidas de almacén registradas.')
 require(not terms.get('external_invoice'),'El pedido tiene una factura externa.')
 require(not c.execute('SELECT 1 FROM receipts WHERE order_id=? UNION SELECT 1 FROM invoices WHERE order_id=?',(o['id'],o['id'])).fetchone(),'El pedido ya tiene cobros o facturas.')
 require(not c.execute("SELECT 1 FROM payments WHERE order_id=? AND state IN ('creating','open','paid')",(o['id'],)).fetchone(),'Hay un pago activo o confirmado. Resuélvelo antes de cambiar el envío.')
 require(not c.execute('SELECT 1 FROM order_distributors WHERE order_id=?',(o['id'],)).fetchone(),'El pedido tiene comisión; requiere revisión específica.')
 shipping=customer_details.address(d.get('shipping'))
 items=json.loads(o['items']);gross=s.tariff(c,shipping['postcode'],len(items),terms)
 shipping_net=int((Decimal(gross)/(1+Decimal(str(terms['vat_percent']))/100)).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
 value=eq.calculate(o['net'],shipping_net,terms,gross-shipping_net,o['vat'])
 return o,terms,shipping,dict(value,previous_total=o['total'],balance=value['total'],version=version(o),reactivates=o['state']=='payment_expired')


def preview(s,token,d):
 with s.tx() as c:
  s.user(c,token,True);return prepare(s,c,d)[3]


def apply(s,token,d):
 with s.tx() as c:
  a=s.user(c,token,True);o,terms,shipping,value=prepare(s,c,d)
  require(d.get('version')==value['version'],'El pedido ha cambiado. Revisa de nuevo el importe.')
  reason=customer_details.text(d,'reason','el motivo del cambio',500)
  items=json.loads(o['items'])
  if value['reactivates']:
   codes=[i['code'] for i in items]
   rows={r['code']:r for r in c.execute('SELECT code,state,order_id FROM stock WHERE code IN ('+','.join('?'*len(codes))+')',codes)}
   require(all(code in rows and (rows[code]['state']=='available' or rows[code]['order_id']==o['id']) for code in codes),'Algún pallet ya no está disponible; crea un pedido nuevo con los disponibles.')
   for code in codes:c.execute("UPDATE stock SET state='reserved',order_id=? WHERE code=?",(o['id'],code))
  before={'state':o['state'],'delivery':o['delivery'],'postcode':o['postcode'],'address':o['address'],'shipping':o['shipping'],'total':o['total']}
  terms['delivery_snapshot']=shipping;terms['shipping_added_at']=s.clock();terms['shipping_added_by']=a['id'];eq.put(terms,value)
  c.execute("UPDATE orders SET state='reserved',delivery='shipping',postcode=?,address=?,shipping=?,total=?,deposit=?,terms=? WHERE id=?",(shipping['postcode'],shipping['address'],value['shipping'],value['total'],value['deposit'],json.dumps(terms),o['id']))
  after={'state':'reserved','delivery':'shipping','postcode':shipping['postcode'],'address':shipping['address'],'shipping':value['shipping'],'total':value['total']}
  s.audit(c,a['id'],'order_shipping_added',o['id'],{'before':before,'after':after,'reason':reason,'reactivated':value['reactivates']})
  s.message(c,o,'shipping-added-'+str(s.clock()),'Hemos añadido el envío solicitado. Revisa el nuevo total y la dirección antes de pagar.')
  return s.export_order(c,s.order(c,o['id']))
