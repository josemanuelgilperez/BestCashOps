'use strict';
(() => {
 const base=document.body.dataset.base,api=document.body.dataset.api||base+'api/commerce/';
 const money=n=>new Intl.NumberFormat('es-ES',{style:'currency',currency:'EUR'}).format(n/100);
 const date=n=>n?new Date(n*1000).toLocaleString('es-ES',{timeZone:'Europe/Madrid'}):'Sin vencimiento';
 const node=(tag,text='',cls='')=>{const e=document.createElement(tag);e.textContent=text;if(cls)e.className=cls;return e;};
 let viewerVip=false,adminDistributors=[];
 const labels={quoted:'Presupuesto vigente',converted:'Presupuesto confirmado',awaiting_payment:'Pendiente de pago',reserved:'Reservado',paid:'Pagado · pendiente de entrega',fulfilled:'Entregado',expired:'Caducado',payment_expired:'Pago no completado',cancelled:'Cancelado'};
 const transported=o=>['shipping','own-carrier'].includes(o.delivery);
 const delivered=o=>Boolean(o.terms?.delivery_confirmed_at);
 const purchasePending=o=>o.balance>0&&((o.mode==='purchase'&&['awaiting_payment','reserved'].includes(o.state))||(['reserved','paid','fulfilled'].includes(o.state)&&Object.keys(o.terms?.warehouse_departures||{}).length>0)||o.state==='fulfilled');
 const pendingDelivery=o=>o.state==='paid'||(o.state==='fulfilled'&&transported(o)&&!delivered(o));
 const stateLabel=o=>o.terms?.deletion?'Eliminado':o.state!=='fulfilled'&&Object.keys(o.terms?.warehouse_departures||{}).length?'Salida parcial del almacén':o.state==='fulfilled'?(transported(o)?(delivered(o)?'Entregado':'Enviado · pendiente de entrega'):'Recogido'):o.state==='paid'?(transported(o)?'Pagado · pendiente de envío':'Pagado · pendiente de recogida'):(labels[o.state]||o.state);
 const modes={purchase:'Compra completa',deposit:'Reserva con señal',vip:'Reserva VIP',quote:'Presupuesto'};
 const modeLabel=o=>o.terms?.manual&&o.mode==='deposit'?'Reserva Manual':modes[o.mode];
 const deliveries={pickup:'Recogida en almacén',shipping:'Envío BestCash','own-carrier':'Agencia propia'};
 async function request(path,data){const response=await fetch(api+path,{credentials:'include',...(data===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)})});const result=await response.json();if(!response.ok){const error=Error(result.error||'No se ha completado la operación.');error.status=response.status;throw error;}return result;}
 const report=(message,target=document.querySelector('#commerce-status'))=>{if(target){target.textContent=message;target.scrollIntoView({block:'nearest',behavior:'smooth'});}};
 const button=(label,action,cls='secondary')=>{const b=node('button',label,'button '+cls);b.type='button';b.addEventListener('click',async()=>{b.disabled=true;try{await action();}catch(e){report(e.message);}finally{b.disabled=false;}});return b;};
 const publicReady=request('public');publicReady.catch(()=>{});
 publicReady.then(data=>{
  window.BestCashAvailability=data.availability;window.bestcashStripeReady=data.stripe_ready;
  const labels={available:'Disponible',checkout:'En proceso de pago',reserved:'Reservado',sold:'Vendido',external_reserved:'Reservado',external_sold:'Vendido'};
  for(const card of document.querySelectorAll('.lot-card[data-code]')){const state=data.availability[card.dataset.code];if(!state)continue;if(['sold','external_sold','hidden'].includes(state))card.hidden=true;card.dataset.status=state==='available'?'Disponible':['sold','external_sold'].includes(state)?'Vendido':'Reservado';const badge=card.querySelector('.badge');if(badge){badge.textContent=labels[state]||'No disponible';badge.classList.toggle('reserved',state!=='available');}}
  const hiddenDetail=[...document.querySelectorAll('.detail-page [data-add],.detail-page [data-notify]')].some(b=>data.availability[b.dataset.add||b.dataset.notify]==='hidden');
  if(hiddenDetail){const main=document.querySelector('main');if(main){const title=node('h1','Este lote no está disponible en la tienda'),link=node('a','Ver lotes','button primary');link.href=base+'lotes/';main.replaceChildren(title,link);}}
  document.dispatchEvent(new Event('bestcash:availability'));
  for(const b of document.querySelectorAll('[data-add]')){b.disabled=!window.bestcashCatalogReady||data.availability[b.dataset.add]!=='available';if(data.availability[b.dataset.add]!=='available'){b.disabled=true;b.textContent='No disponible';if(!b.parentElement.querySelector('.stock-notify')){const notice=node('a','Avísame si vuelve a estar disponible','button secondary stock-notify');notice.href=base+'avisos/?lote='+encodeURIComponent(b.dataset.add);b.parentElement.append(notice);}const badge=document.querySelector('.detail-info .badge');if(badge)badge.textContent=labels[data.availability[b.dataset.add]]||'No disponible';}}
 }).catch(()=>{});
 // Server-side validation is always authoritative, including between two browsers.
 const login=document.querySelector('#login-form'),register=document.querySelector('#register-form');
 const passwordRequest=document.querySelector('#password-request'),passwordReset=document.querySelector('#password-reset');
 if(passwordRequest)passwordRequest.addEventListener('submit',async e=>{e.preventDefault();const b=passwordRequest.querySelector('button');b.disabled=true;try{const r=await request('password/request',{email:passwordRequest.elements.email.value});passwordRequest.querySelector('output').textContent=r.message;}catch(error){passwordRequest.querySelector('output').textContent=error.message;}finally{b.disabled=false;}});
 let resetToken=new URLSearchParams(location.hash.slice(1)).get('restablecer');
 if(passwordReset&&resetToken){passwordReset.hidden=false;history.replaceState(null,'',location.pathname+location.search);passwordReset.addEventListener('submit',async e=>{e.preventDefault();const b=passwordReset.querySelector('button');b.disabled=true;try{await request('password/reset',{token:resetToken,password:passwordReset.elements.password.value});resetToken='';passwordReset.reset();passwordReset.querySelector('output').textContent='Contraseña actualizada. Ya puedes iniciar sesión.';}catch(error){passwordReset.querySelector('output').textContent=error.message;b.disabled=false;}});}

 for(const [form,path] of [[login,'login'],[register,'register']])if(form)form.addEventListener('submit',async e=>{e.preventDefault();const b=form.querySelector('button');b.disabled=true;try{await request(path,{email:form.elements.email.value,password:form.elements.password.value,...(path==='register'?{name:form.elements.name.value,surname:form.elements.surname.value,followup_opt_in:form.elements.followup_opt_in.checked,phone:form.elements.phone.value,consent:form.elements.consent.checked}:{})});form.reset();await loadAccount();}catch(error){report(error.message,form.querySelector('output'));}finally{b.disabled=false;}});
 function breakdown(o){
  const dl=node('dl','','commerce-breakdown'),rows=[['Mercancía sin IVA',o.net],['IVA mercancía',o.vat],['Mercancía con impuestos',o.goods]];
  const tax=o.taxes||o.terms?.taxes;if(tax?.surcharge_percent)rows.splice(2,0,['Recargo mercancía '+tax.surcharge_percent+' %',tax.goods_surcharge]);
  if(o.delivery==='shipping'){rows.push(['Transporte con impuestos',o.shipping]);if(tax?.surcharge_percent)rows.push(['Recargo incluido en transporte',tax.shipping_surcharge]);}
  rows.push(['Total',o.total]);
  if(o.mode==='deposit'&&!o.terms?.manual)rows.push(['Señal sobre mercancía con impuestos',o.deposit]);
  for(const [title,value] of rows)dl.append(node('dt',title),node('dd',money(value)));
  return dl;
 }
 async function pay(oid){const result=await request('pay',{order_id:oid});if(result.url)location.assign(result.url);else await loadAccount();}
 async function shippingEditor(card,o){
  const existing=card.querySelector('.shipping-change-editor');if(existing){existing.scrollIntoView({block:'nearest'});return;}
  const box=node('section','','commerce-panel shipping-change-editor'),f=node('form'),status=node('output'),fiscal=o.terms.fiscal_snapshot||{},contact=o.terms.contact_snapshot||{};
  box.append(node('h4','Añadir envío BestCash'),node('p',o.state==='payment_expired'?'El pago anterior caducó. Al confirmar se volverán a reservar los pallets si continúan disponibles.':'Se recalcularán el transporte, los impuestos y el total del pedido.'));
  const field=(name,label,value='',type='text')=>{const l=node('label',label),i=node('input');i.name=name;i.type=type;i.value=value||'';i.required=!['phone','notes'].includes(name);l.append(i);f.append(l);return i;};
  field('recipient','Destinatario',contact.name||fiscal.name);field('phone','Teléfono de entrega',contact.phone||'','tel');field('address','Dirección de entrega',fiscal.address);field('postcode','Código postal',fiscal.postcode);field('city','Localidad',fiscal.city);field('province','Provincia',fiscal.province);field('notes','Observaciones de entrega','');field('reason','Motivo del cambio','El cliente solicita añadir envío');
  const review=node('button','Revisar nuevo total','button secondary');review.type='button';const apply=node('button','Confirmar y añadir envío','button primary');apply.type='submit';apply.hidden=true;const actions=node('div','','button-row');actions.append(review,apply);f.append(actions,status);box.append(f);card.querySelector('.order-management-body').prepend(box);box.scrollIntoView({block:'nearest'});
  let preview=null;const payload=()=>{const d=Object.fromEntries(new FormData(f));return {order_id:o.id,shipping:{recipient:d.recipient,phone:d.phone,address:d.address,postcode:d.postcode,city:d.city,province:d.province,notes:d.notes},reason:d.reason};};
  for(const input of f.elements)if(input.tagName==='INPUT')input.addEventListener('input',()=>{preview=null;apply.hidden=true;status.textContent='';});
  review.onclick=async()=>{review.disabled=true;try{preview=await request('admin/delivery/preview',payload());status.textContent=`Porte con impuestos: ${money(preview.shipping)}. Total: ${money(preview.previous_total)} → ${money(preview.total)}.`;apply.hidden=false;}catch(e){status.textContent=e.message;}finally{review.disabled=false;}};
  f.onsubmit=async e=>{e.preventDefault();if(!f.reportValidity()||!preview)return;apply.disabled=true;try{await request('admin/delivery/apply',{...payload(),version:preview.version});await loadAdmin();}catch(error){status.textContent=error.message;apply.disabled=false;}};
 }
 function orderCard(o,adminMode=false){
  if(o.terms?.incomplete_reservation){
   const card=node('article','','commerce-panel order-card');card.id='pedido-'+o.id;
   card.append(node('p',o.id+' · Reserva Manual','eyebrow'),node('h3','Reservado · pendiente de completar'),node('p','Cliente: '+o.client_name),node('p','Selecciona los pallets para crear un pedido independiente. Los restantes continuarán reservados.'));
   if(o.terms.max_order_total)card.append(node('p','Cada nuevo pedido tendrá un máximo de '+money(o.terms.max_order_total)+' con impuestos y transporte. En el siguiente paso puedes ajustar precios y descuentos.','notice'));
   if(o.terms.historical_collection)card.append(node('p','Mercancía ya recogida. El nuevo pedido conservará este estado; no se preparará otra entrega.','notice'));
   if(o.distributor)card.append(node('p','Distribuidor: '+o.distributor.name));
   const selection=node('fieldset'),legend=node('legend','Pallets pendientes: '+o.items.length),checks=[];selection.append(legend);
   for(const i of o.items){const label=node('label'),check=document.createElement('input');check.type='checkbox';check.value=i.code;check.disabled=o.availability_issues.includes(i.code);check.style.width='auto';check.style.marginRight='10px';label.style.display='block';label.style.padding='8px';label.append(check,document.createTextNode(i.code+' · '+i.name+(i.price!=null?' · '+money(i.price)+' sin IVA':'')+(i.collected?' · Ya recogido · Pendiente de pago':'')));checks.push(check);selection.append(label);}
   const counter=node('p'),actions=node('div','','button-row'),go=node('a','Crear pedido con los pallets seleccionados','button primary');
   function update(){const picked=checks.filter(c=>c.checked).map(c=>c.value),q=new URLSearchParams({reserva:o.id});for(const code of picked)q.append('pallet',code);counter.textContent=picked.length+' seleccionados · '+(o.items.length-picked.length)+' permanecerán en esta reserva';const mixed=o.items.some(i=>picked.includes(i.code)&&i.collected)&&o.items.some(i=>picked.includes(i.code)&&!i.collected);if(mixed)counter.textContent+=' · Selecciona por separado los ya recogidos y los pendientes de entrega.';go.setAttribute('aria-disabled',String(!picked.length||mixed));if(picked.length&&!mixed)go.href=base+'administracion/nuevo-pedido/?'+q;else go.removeAttribute('href');}
   for(const check of checks)check.onchange=update;
   for(const [label,value] of [['Seleccionar todos',true],['Quitar selección',false]]){const b=node('button',label,'button secondary');b.type='button';b.onclick=()=>{for(const c of checks)if(!c.disabled)c.checked=value;update();};actions.append(b);}
   actions.append(go);update();card.append(selection,counter,actions,node('p','Registrado por: '+o.manual_creator.name+' · '+date(o.created)),node('p',o.terms.notes));
   const edit=node('a','Editar ficha del cliente','button secondary');edit.href=base+'administracion/clientes/?cliente='+encodeURIComponent(o.user_id);card.append(edit);
   if(o.split_orders?.length){const history=node('details');history.append(node('summary','Pedidos creados desde esta reserva ('+o.split_orders.length+')'));for(const split of o.split_orders){const link=node('a',split.order_id+' · '+split.codes.join(', '));link.href=base+'administracion/pedidos/#pedido-'+split.order_id;const line=node('p');line.append(link);history.append(line);}card.append(history);}
   if(o.availability_issues.length)card.append(node('p','Revisar disponibilidad: '+o.availability_issues.join(', '),'notice'));return card;
  }

  const card=node('article','','commerce-panel order-card');if(adminMode)card.id='pedido-'+o.id;card.append(node('p',`${o.id} · ${modeLabel(o)}`,'eyebrow'),node('h3',adminMode&&o.state==='reserved'&&o.mode==='purchase'?'Compra pendiente de pago':stateLabel(o)));
  if(adminMode){const facts=node('div','','admin-order-facts');const closed=['cancelled','expired','payment_expired','converted'].includes(o.state);const payment=o.mode==='quote'?'No aplica':closed?(o.paid>0?'Revisar cobros':'Sin cobros'):o.balance===0?'Pagado':o.paid>0?'Pago parcial':'Sin pagar';const delivery=o.mode==='quote'?'Sin confirmar':closed?'No procede':Object.keys(o.terms.warehouse_departures||{}).length?stateLabel(o):o.state==='fulfilled'?(transported(o)?(delivered(o)?'Entregado':'Enviado · pendiente de entrega'):'Recogido'):o.state==='paid'?(transported(o)?'Pendiente de envío':'Pendiente de recogida'):'Pendiente de pago';for(const [label,value] of [['Modalidad',modeLabel(o)],['Pago',payment],['Entrega',delivery]])facts.append(node('span',label+': '+value));card.append(facts);card.append(node('p','Origen: '+(o.terms.origin||'Web')));if(o.terms.manual){const author=o.manual_creator;card.append(node('p',author?'Registrado por: '+author.name+(author.created_at?' · '+date(author.created_at):''):'Registrado por: sin información histórica','manual-order-author'));}if(o.terms.fiscal_snapshot?.name)card.append(node('p','Cliente: '+o.terms.fiscal_snapshot.name));if(o.terms.external_invoice)card.append(node('p','Factura externa: '+o.terms.external_invoice));}
  if(adminMode&&o.terms.source_reservation)card.append(node('p','Reserva de origen: '+o.terms.source_reservation));
  for(const p of o.items){const a=node('a',`${p.code} · ${p.name}${p.content_unit==='sobres'?' · '+(p.content_quantity??'Pendiente')+' sobres':''}`);a.href=base+'lotes/'+encodeURIComponent(p.code)+'.html';card.append(a);}
  card.append(node('p',deliveries[o.delivery]+(o.postcode?' · '+o.postcode:'')+(o.address?' · '+o.address:'')));
  if(window.BestCashCustomer){window.BestCashCustomer.orderContact(card,o);if(adminMode)window.BestCashCustomer.correctOrder(card,o);}
  const summary=node('p',`Total ${money(o.total)} · Pagado ${money(o.paid)} · Saldo ${money(o.balance)}`,'order-amounts');card.append(summary);
  if(o.state==='reserved'||o.state==='quoted')card.append(node('p','Fecha límite: '+date(o.deadline),'order-deadline'));
  if(o.terms.payment_due_at)card.append(node('p',(o.balance>0&&o.terms.payment_due_at<Date.now()/1000?'Cobro vencido: ':'Vencimiento del cobro: ')+date(o.terms.payment_due_at)+(o.balance>0?' · Pendiente '+money(o.balance):' · Pagado'),'notice'));
  for(const [code,exit] of Object.entries(o.terms.warehouse_departures||{}))card.append(node('p',code+' · Salió del almacén el '+date(exit.departed_at)));
  if(o.pickup_deadline)card.append(node('p','Recoger antes de: '+date(o.pickup_deadline)));
  if(o.state==='paid'&&o.delivery==='shipping')card.append(node('p','Listo para iniciar la expedición.'));
  if(o.forfeited)card.append(node('p','Señal retenida: '+money(o.forfeited)));
  const details=document.createElement('details');details.append(node('summary','Ver desglose y condiciones del pedido'),breakdown(o),node('p',o.mode==='quote'?'Proforma · '+(o.deadline?'Vigencia hasta '+date(o.deadline):'Sin vencimiento · VIP'):o.terms.manual&&o.mode==='deposit'?'Reserva Manual · Sin señal obligatoria · '+(o.deadline?'Fecha límite acordada: '+date(o.deadline):'Sin vencimiento'):`Señal ${o.terms.deposit_percent} % · Reserva ${o.terms.reservation_days} días · Presupuesto ${o.terms.quote_days} días`));card.append(details);
  const actions=node('div','','button-row');
  if(!adminMode){
   if(o.balance>0&&(['awaiting_payment','reserved'].includes(o.state)||(o.state==='fulfilled'&&o.terms.warehouse_departures)))actions.append(button(o.state==='reserved'?'Pagar saldo con tarjeta':'Pagar con tarjeta',()=>pay(o.id),'primary'));
   if(o.state==='quoted'&&o.terms.buyer_type!=='business')actions.append(node('p','Contacta con BestCash para confirmar este presupuesto anterior conservando sus condiciones.'));
   if(o.state==='quoted'&&o.terms.buyer_type==='business'){
    const resaleLabel=node('label','','check'),resaleCheck=node('input');resaleCheck.type='checkbox';resaleLabel.append(resaleCheck,node('span','Compro estos productos para su reventa en el marco de mi actividad comercial o profesional.'));card.append(resaleLabel);
    for(const [mode,label] of [['purchase','Comprar según presupuesto'],['deposit','Reservar con señal'],...(viewerVip?[['vip','Reservar como VIP']]:[])])actions.append(button(label,async()=>{if(!resaleCheck.checked)throw Error('Confirma que compras para reventa.');await request('orders',{mode,resale_confirmed:resaleCheck.checked,buyer_type:'business',codes:o.items.map(p=>p.code),delivery:o.delivery,postcode:o.postcode,address:o.address,quote_id:o.id,request_key:crypto.randomUUID(),consent:true});await loadAccount();}));
   }
   if(['reserved','awaiting_payment','quoted'].includes(o.state)){const cancel=node('a','Solicitar cancelación por correo','button secondary');cancel.href='mailto:comercial@bestcash.es?subject='+encodeURIComponent('Solicitud de cancelación '+o.id);actions.append(cancel);}
  }else{
   if(o.commission)card.append(node('p',commissionText(o.commission),'notice'));

   const changes=node('details','','order-management');changes.append(node('summary','Modificar pedido'));const management=node('div','','order-management-body');changes.append(management);card.append(changes);
   if(!o.terms.deletion){management.append(button('Editar importes / ofertas',()=>offerEditor(card,o)));if(['pickup','own-carrier'].includes(o.delivery)&&['reserved','awaiting_payment','payment_expired'].includes(o.state)&&o.paid===0)management.append(button('Añadir envío',()=>shippingEditor(card,o)));if(o.can_remove_pallets)management.append(button('Quitar pallets',()=>removalEditor(card,o)));management.append(button('Eliminar pedido',()=>deletionEditor(card,o)));}else{const d=o.terms.deletion;management.append(node('p',`Eliminado por ${d.name} · ${date(d.created)} · ${d.reason}`));if(d.replacement){const link=node('a','Pedido sustituto: '+d.replacement);link.href=base+'administracion/pedidos/#pedido-'+d.replacement;management.append(link);}}
   const actionForm=(host,title,action,description,{deadline=false,optional=false,confirmation='',flat=false}={})=>{
    const box=node(flat?'section':'details','','order-action');box.append(node(flat?'h4':'summary',title));const form=node('form'),status=node('output');status.setAttribute('aria-live','polite');form.append(node('p',description));
    let when;if(deadline){const label=node('label','Nueva fecha límite');when=node('input');when.type='datetime-local';when.required=true;label.append(when);form.append(label);}
    const label=node('label',optional?'Observaciones (opcional)':'Motivo de esta acción'),reason=node('input');reason.maxLength=500;reason.required=!optional;if(!optional)reason.minLength=3;label.append(reason);form.append(label);
    const submit=node('button',title,'button primary');submit.type='submit';const row=node('div','','button-row');row.append(submit);form.append(row,status);box.append(form);host.append(box);
    form.onsubmit=async e=>{e.preventDefault();if(!form.reportValidity())return;if(confirmation&&!confirm(confirmation))return;submit.disabled=true;status.textContent='';try{await request('admin/action',{action,order_id:o.id,reason:reason.value.trim()||description,...(deadline?{deadline:Math.floor(new Date(when.value).getTime()/1000)}:{})});await loadAdmin();}catch(error){status.textContent=error.message;}finally{submit.disabled=false;}};
   };
   if(document.body.dataset.mode!=='live'&&!window.bestcashStripeReady&&['awaiting_payment','reserved'].includes(o.state))management.append(button('Simular pago (sin dinero)',async()=>{await request('admin/simulate',{order_id:o.id});await loadAdmin();},'primary'));
   if(['reserved','quoted','paid'].includes(o.state)&&o.mode!=='vip')actionForm(management,'Ampliar fecha','extend','Indica la nueva fecha límite y el motivo de la ampliación.',{deadline:true});
   if(['awaiting_payment','reserved','quoted'].includes(o.state))actionForm(management,'Resolver cancelación','cancel','Explica el motivo de la cancelación del pedido.',{confirmation:'¿Confirmas la cancelación de este pedido?'});
   if(['awaiting_payment','reserved','paid','fulfilled'].includes(o.state)&&o.mode!=='quote'){
    const shipping=node('section','','order-delivery');shipping.append(node('h3',transported(o)?'Envío y entrega':'Recogida en almacén'));shipping.append(node('p',Object.keys(o.terms.warehouse_departures||{}).length||o.state==='fulfilled'?stateLabel(o):(transported(o)?'Pendiente de expedición':'Pendiente de recogida'),'order-delivery-status'));
    let transport=shipping;if(transported(o)){transport=node('details','','order-transport order-action');transport.append(node('summary','Transporte y seguimiento'),node('div','','order-tracking-host'));shipping.append(transport);}
    warehouseForm(shipping,o);
    if(transported(o)&&!delivered(o)&&['paid','fulfilled'].includes(o.state))actionForm(shipping,'Confirmar entrega','confirm_delivery','Entrega al cliente comprobada con el transportista.',{optional:true,confirmation:'¿Has comprobado en Palletways o con el transportista que el cliente ha recibido la mercancía?'});
    if(delivered(o))shipping.append(node('p','Entrega confirmada el '+date(o.terms.delivery_confirmed_at)));
    card.insertBefore(shipping,changes);
   }

  }
  if(['reserved','awaiting_payment'].includes(o.state)&&o.paid===0)actions.append(button('Añadir pallets',()=>additionEditor(card,o.id,adminMode,async()=>{if(adminMode)await loadAdmin();else await loadAccount();})));
  if(adminMode){card.querySelector('.order-management-body').append(actions);}else card.append(actions);if(adminMode&&window.BestCashBilling)window.BestCashBilling.order(card,o);if(adminMode){const footer=node('footer','','order-card-footer button-row'),attribution=node('a',o.distributor?'Distribuidor: '+o.distributor.name:'Asignar distribuidor','button secondary');attribution.href=base+'administracion/distribuidores/';footer.append(attribution);card.append(footer);}return card;
 }
 function warehouseForm(host,o,dueOnly=false){
  const left=o.terms.warehouse_departures||{},remaining=dueOnly?[]:o.items.filter(i=>!left[i.code]);
  if(!dueOnly&&o.state==='fulfilled'&&!Object.keys(left).length){if(o.balance>0)warehouseForm(host,o,true);return;}
  if(!dueOnly&&remaining.length&&Object.keys(left).length&&o.balance>0)warehouseForm(host,o,true);
  const box=node('details','','order-action');box.append(node('summary',remaining.length?'Registrar salida del almacén':'Vencimiento del cobro'));
  if(!remaining.length&&o.balance===0)return;
  const f=node('form'),status=node('output'),checks=[];box.append(f);host.append(box);
  if(remaining.length){f.append(node('p','Selecciona únicamente los pallets que han salido. Desaparecerán de la tienda aunque el cobro esté pendiente.'));
   for(const item of remaining){const label=node('label'),check=node('input');check.type='checkbox';check.value=item.code;check.checked=true;check.style.width='auto';label.append(check,document.createTextNode(' '+item.code+' · '+item.name));f.append(label);checks.push(check);}
  }
  const field=(label,type,value)=>{const l=node('label',label),i=node('input');i.type=type;i.required=true;i.value=value;l.append(i);f.append(l);return i;};
  const now=new Date(),local=d=>new Date(d.getTime()-d.getTimezoneOffset()*60000).toISOString();
  const when=remaining.length?field('Fecha y hora de salida','datetime-local',local(now).slice(0,19)):null;if(when)when.step='1';
  const due=o.balance>0?field('Vencimiento del cobro','date',local(o.terms.payment_due_at?new Date(o.terms.payment_due_at*1000):new Date(now.getTime()+30*86400000)).slice(0,10)):null;
  if(due)f.append(node('p','Propuesta: 30 días. Ajusta la fecha a las condiciones acordadas con el cliente. Registrar la salida no registra ningún pago.'));
  const submit=node('button',remaining.length?'Confirmar salida':'Guardar vencimiento','button primary');submit.type='submit';const row=node('div','','button-row');row.append(submit);f.append(row,status);
  f.onsubmit=async e=>{e.preventDefault();const codes=checks.filter(i=>i.checked).map(i=>i.value);if(remaining.length&&!codes.length){status.textContent='Selecciona al menos un pallet.';return;}if(remaining.length&&!confirm('¿Confirmas que estos pallets ya han salido del almacén? '+codes.join(', ')))return;submit.disabled=true;try{await request('admin/action',{action:remaining.length?'warehouse_departure':'payment_due',order_id:o.id,codes,reason:remaining.length?'Salida de almacén confirmada por administración':'Actualización del vencimiento del cobro',...(when?{departed_at:Math.floor(new Date(when.value).getTime()/1000)}:{}),...(due?{payment_due_date:due.value}:{})});await loadAdmin();}catch(error){status.textContent=error.message;}finally{submit.disabled=false;}};
 }
 async function deletionEditor(card,o){
  card.querySelector('.order-delete-editor')?.remove();const panel=node('section','','commerce-panel order-delete-editor'),status=node('output');status.setAttribute('aria-live','polite');card.append(panel);panel.append(node('h3','Eliminar '+o.id),button('Cerrar',()=>panel.remove()),status);
  try{const data=await request('admin/orders/deletion/read',{order_id:o.id});if(data.blocked){status.textContent=data.blocked;return;}
   panel.append(node('p',data.release_codes.length?'Se liberarán: '+data.release_codes.join(', '):'No hay pallets apartados por este pedido que liberar.'),node('p','Se conservará el historial en Eliminados. Esta acción no envía correos.'));
   const form=node('form'),kind=node('select'),replacement=node('select'),reason=node('input');
   for(const [value,title] of [['duplicate','Duplicado'],['replaced','Sustituido por otro pedido'],['mistake','Creado por error']]){const opt=node('option',title);opt.value=value;kind.append(opt);}
   replacement.append(node('option','Sin pedido sustituto'));replacement.firstChild.value='';for(const r of data.replacements){const opt=node('option',r.id+' · '+money(r.total));opt.value=r.id;replacement.append(opt);}
   for(const [text,field] of [['Tipo de eliminación',kind],['Pedido sustituto (del mismo cliente)',replacement],['Motivo de eliminación',reason]]){const label=node('label',text);label.append(field);form.append(label);}reason.required=true;reason.minLength=3;reason.maxLength=500;kind.onchange=()=>{replacement.required=kind.value==='replaced';};
   const submit=node('button','Confirmar eliminación','button primary');submit.type='submit';form.append(submit);panel.append(form);
   form.onsubmit=async e=>{e.preventDefault();if(!form.reportValidity()||!confirm('¿Eliminar '+o.id+'? '+(data.release_codes.length?'Se liberarán: '+data.release_codes.join(', '):'No se liberará ningún pallet.')))return;submit.disabled=true;try{await request('admin/orders/deletion/apply',{order_id:o.id,version:data.version,kind:kind.value,replacement:replacement.value,reason:reason.value});await loadAdmin();}catch(e){status.textContent=e.message;submit.disabled=false;}};
  }catch(e){status.textContent=e.message;}finally{panel.scrollIntoView({block:'nearest'});}
 }
 async function additionEditor(host,orderId,adminMode=false,onDone=()=>{}){
  host.querySelector('.order-addition-editor')?.remove();
  const panel=node('section','','commerce-panel order-addition-editor'),status=node('output');status.setAttribute('aria-live','polite');host.append(panel);
  panel.append(node('h3','Añadir pallets al pedido '+orderId),status,button('Cerrar',()=>panel.remove()));
  const run=async fn=>{status.textContent='';try{await fn();}catch(e){status.textContent=e.message;}};
  await run(async()=>{
   const data=await request('orders/additions/read',{order_id:orderId}),o=data.order;
   if(data.blocked){status.textContent=data.blocked;return;}
   panel.prepend(node('p','Se conservan los precios de los pallets anteriores y las condiciones del pedido. Los nuevos pallets se añaden al precio actual de la web. Solo pedidos sin cobros ni facturas.','notice'));
   const current=node('details');current.append(node('summary',o.items.length+' pallets actuales · '+money(o.total)));for(const i of o.items)current.append(node('p',`${i.code} · ${i.name} · ${money(i.price)} sin IVA`));panel.insertBefore(current,status);
   const form=node('form'),searchLabel=node('label','Buscar pallet por código o descripción'),search=node('input');search.type='search';searchLabel.append(search);
   const selectLabel=node('label','Pallet disponible'),select=node('select');select.setAttribute('aria-label','Pallet disponible');selectLabel.append(select);
   const selected=new Map(),list=node('div'),result=node('div'),reasonLabel=node('label','Motivo de la ampliación'),reason=node('input');reason.maxLength=500;reason.minLength=3;reason.required=true;reason.value=adminMode?'Ampliación acordada con el cliente':'Ampliación solicitada por el cliente';reasonLabel.append(reason);
   const review=node('button','Revisar nuevo importe','button secondary'),save=node('button','Confirmar ampliación','button primary');review.type='submit';save.type='button';save.disabled=true;
   let checked=null,key=crypto.randomUUID(),busy=false;
   const normalize=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLocaleLowerCase('es');
   function options(){select.replaceChildren(node('option','Seleccionar pallet…'));select.firstChild.value='';for(const i of data.stock.filter(i=>!selected.has(i.code)&&normalize(i.code+' '+i.name).includes(normalize(search.value)))){const opt=node('option',`${i.code} · ${i.name} · ${money(i.price)} sin IVA`);opt.value=i.code;select.append(opt);}}
   function invalidate(){checked=null;save.disabled=true;result.replaceChildren();key=crypto.randomUUID();}
   function render(){list.replaceChildren();for(const i of selected.values()){const row=node('div','','manual-draft');row.append(node('span',`${i.code} · ${i.name} · ${money(i.price)} sin IVA`),button('Quitar '+i.code,()=>{if(busy)return;selected.delete(i.code);invalidate();render();}));list.append(row);}review.disabled=!selected.size;options();}
   const add=button('Añadir a la ampliación',()=>{if(busy)return;const i=data.stock.find(i=>i.code===select.value);if(!i){status.textContent='Selecciona un pallet disponible.';return;}selected.set(i.code,i);invalidate();render();});
   search.oninput=options;reason.oninput=invalidate;
   const payload=()=>({order_id:orderId,version:data.version,codes:[...selected.keys()],reason:reason.value});
   const actions=node('div','','button-row');actions.append(review,save);form.append(searchLabel,selectLabel,add,list,reasonLabel,actions,result);panel.insertBefore(form,status);render();
   form.onsubmit=async e=>{e.preventDefault();if(busy||!selected.size)return;review.disabled=true;await run(async()=>{const proposed=payload(),v=await request('orders/additions/preview',proposed);if(JSON.stringify(proposed)!==JSON.stringify(payload()))return;checked={...proposed,expected:v,request_key:key};result.replaceChildren(node('p',`Total anterior: ${money(o.total)} → Nuevo total: ${money(v.total)}`,'order-amounts'));if(o.delivery==='shipping')result.append(node('p',`Transporte anterior conservado: ${money(o.shipping)} · Transporte adicional: ${money(v.shipping_delta)} (IVA incluido)`));result.append(breakdown({...v,mode:o.mode,delivery:o.delivery}),node('p','La ampliación queda pendiente de pago. No cambia la fecha límite del pedido.'));save.disabled=false;});review.disabled=!selected.size;};
   save.onclick=async()=>{if(!checked||busy)return;busy=true;save.disabled=true;const fieldset=node('fieldset');while(form.firstChild)fieldset.append(form.firstChild);form.append(fieldset);fieldset.disabled=true;await run(async()=>{const done=await request('orders/additions/add',checked);panel.replaceChildren(node('p',`Pedido ${done.order.id} ampliado: ${done.order.items.length} pallets · ${money(done.order.total)}.`,'notice'));await onDone(done.order);});if(form.isConnected){while(fieldset.firstChild)form.insertBefore(fieldset.firstChild,fieldset);fieldset.remove();save.disabled=false;}busy=false;};
  });panel.scrollIntoView({block:'nearest'});
 }
 async function removalEditor(card,order){
  card.querySelector('.order-removal-editor')?.remove();
  const panel=node('section','','order-removal-editor commerce-panel'),status=node('output');status.setAttribute('aria-live','polite');card.append(panel);
  panel.append(node('h3','Quitar pallets del pedido'),status,button('Cerrar',()=>panel.remove()));
  try{
   const data=await request('admin/orders/removals/read',{order_id:order.id});if(data.blocked){status.textContent=data.blocked;return;}
   const form=node('form'),fields=node('fieldset'),result=node('div'),chosen=new Set();let checked=null,busy=false;
   fields.append(node('p','Selecciona los pallets que quieres quitar. Volverán a estar disponibles al confirmar. Debe quedar al menos uno en el pedido.'));
   const review=node('button','Revisar nuevo total','button secondary'),save=node('button','Confirmar retirada de pallets','button primary');review.type='submit';save.type='button';save.disabled=true;
   const invalidate=()=>{checked=null;save.disabled=true;result.replaceChildren();};
   for(const item of data.order.items){const label=node('label','','check'),check=node('input');check.type='checkbox';check.onchange=()=>{if(check.checked)chosen.add(item.code);else chosen.delete(item.code);invalidate();};label.append(check,node('span',item.code+' · '+item.name+' · '+money(item.price)+' sin IVA'));fields.append(label);}
   const port=node('input');port.type='number';port.min='0';port.step='0.01';port.value=(data.shipping_net/100).toFixed(2);port.required=true;port.oninput=invalidate;
   if(data.order.delivery==='shipping'){const label=node('label','Transporte acordado sin IVA (€)');label.append(port);fields.append(label,node('p','Se conserva el porte actual. Revísalo si la retirada cambia el transporte acordado.'));}
   const payload=()=>({order_id:order.id,version:data.version,codes:[...chosen],shipping_net:data.order.delivery==='shipping'?Math.round(Number(port.value)*100):0});
   const actions=node('div','','button-row');actions.append(review,save);fields.append(actions,result);form.append(fields);panel.append(form);
   form.onsubmit=async e=>{e.preventDefault();if(busy)return;busy=true;fields.disabled=true;status.textContent='';try{const d=payload(),v=await request('admin/orders/removals/preview',d);checked={...d,expected:v,request_key:crypto.randomUUID()};result.replaceChildren(node('p','Se liberarán: '+v.removed.map(i=>i.code).join(', ')),node('p','Total anterior: '+money(data.order.total)+' · Nuevo total: '+money(v.total)),breakdown({...v,delivery:data.order.delivery,mode:data.order.mode}));save.disabled=false;}catch(e){invalidate();status.textContent=e.message;}finally{busy=false;fields.disabled=false;}};
   save.onclick=async()=>{if(!checked||busy)return;busy=true;fields.disabled=true;try{await request('admin/orders/removals/apply',checked);await loadAdmin();}catch(e){status.textContent=e.message;fields.disabled=false;}finally{busy=false;}};
  }catch(e){status.textContent=e.message;}
  panel.scrollIntoView({block:'nearest'});
 }
 window.BestCashAdditions={open:additionEditor};

 async function offerEditor(card,o){
  card.querySelector('.order-offer-editor')?.remove();
  const panel=node('section','','commerce-panel order-offer-editor');card.append(panel);panel.append(node('p','Cargando ofertas…'));
  const data=await request('admin/offers/read',{order_id:o.id}),current=data.order;panel.replaceChildren(node('h3','Editar importes / preparar oferta'));
  panel.append(node('p','Precios sin IVA. El descuento global se reparte entre los pallets. Guardar una oferta no cambia el pedido ni amplía la reserva.','notice'));
  const status=node('output');status.setAttribute('aria-live','polite');
  const run=async fn=>{status.textContent='';try{await fn();}catch(e){status.textContent=e.message;}};
  if(data.blocked)panel.append(node('p',data.blocked,'notice'));
  else{
   const form=node('form'),grid=node('div','','commerce-grid'),inputs=new Map();
   function field(label,value){const l=node('label',label),i=node('input');i.type='number';i.min='0';i.max='1000000';i.step='0.01';i.required=true;i.value=(value/100).toFixed(2);l.append(i);grid.append(l);return i;}
   for(const item of current.items)inputs.set(item.code,field(item.code+' · '+item.name,item.price));
   const discount=field('Descuento adicional sobre la mercancía (€ sin IVA)',0);
   const shipping=current.delivery==='shipping'?field('Transporte (€ sin IVA)',current.taxes?.shipping_net??Math.round(current.shipping/(1+Number(current.terms.vat_percent)/100))):null;
   const why=node('label','Motivo / condiciones acordadas'),reason=node('textarea');reason.required=true;reason.minLength=3;reason.maxLength=1000;why.append(reason);
   const result=node('div'),actions=node('div','','button-row'),save=node('button','Guardar como oferta','button primary');save.type='button';save.disabled=true;
   const preview=node('button','Revisar importes','button secondary');preview.type='submit';actions.append(preview,save);form.append(grid,why,actions,result);panel.append(form);
   let checked=null;
   const payload=()=>({order_id:o.id,version:data.version,prices:Object.fromEntries([...inputs].map(([code,i])=>[code,Math.round(Number(i.value)*100)])),discount:Math.round(Number(discount.value)*100),shipping_net:shipping?Math.round(Number(shipping.value)*100):0,reason:reason.value});
   form.oninput=()=>{checked=null;save.disabled=true;result.replaceChildren();};
   form.onsubmit=async e=>{e.preventDefault();preview.disabled=true;await run(async()=>{const proposed=payload(),v=await request('admin/offers/preview',proposed);checked=proposed;result.replaceChildren(node('p',`Total anterior: ${money(current.total)} → Nuevo total: ${money(v.total)}`,'order-amounts'),breakdown({...v,mode:current.mode,delivery:current.delivery}),node('p',`Cobrado: ${money(v.paid)} · Pendiente: ${money(v.balance)}`));save.disabled=false;});preview.disabled=false;};
   save.onclick=async()=>{if(!checked)return;save.disabled=true;await run(async()=>{await request('admin/offers/save',checked);await offerEditor(card,o);});if(save.isConnected)save.disabled=false;};
  }
  const history=node('div');history.append(node('h4','Ofertas guardadas'));panel.append(history);
  if(!data.offers.length)history.append(node('p','Todavía no hay ofertas para este pedido.'));
  for(const offer of data.offers){const entry=node('div','','commerce-panel'),v=offer.payload,stale=offer.version!==data.version,expired=offer.expires<=Date.now()/1000;
   entry.append(node('strong',`${offer.id} · ${money(v.total)}`),node('p',offer.reason),node('p',`${offer.applied?'Aplicada el '+date(offer.applied):expired?'Caducada':stale?'El pedido ha cambiado; prepara una nueva oferta':'Pendiente de aplicar'} · Vigencia: ${date(offer.expires)}`));
   const actions=node('div','','button-row');
   actions.append(button('Ver / imprimir oferta',async()=>{const doc=await request('admin/offers/document',{offer_id:offer.id});const dialog=node('dialog','','offer-document'),frame=node('iframe');frame.title='Oferta '+offer.id;frame.setAttribute('sandbox','allow-modals allow-same-origin');frame.srcdoc=doc.html;dialog.append(button('Cerrar',()=>{dialog.close();dialog.remove();}),button('Imprimir / guardar PDF',()=>frame.contentWindow.print()),frame);document.body.append(dialog);dialog.showModal();dialog.addEventListener('close',()=>dialog.remove(),{once:true});}));
   if(!data.blocked&&!offer.applied&&!stale&&!expired)actions.append(button('Aplicar precio acordado',async()=>{
    if(!confirm(`Aplicar ${offer.id} al pedido ${o.id}\nTotal anterior: ${money(current.total)}\nNuevo total: ${money(v.total)}\nYa cobrado: ${money(current.paid)}\nSaldo nuevo: ${money(v.total-current.paid)}\nSe invalidarán los enlaces de pago anteriores. ¿Confirmas el precio acordado?`))return;
    await request('admin/offers/apply',{offer_id:offer.id});await loadAdmin();report('Precio acordado aplicado. Los cobros y la reserva se conservan.');
   },'primary'));
   entry.append(actions);history.append(entry);
  }
  panel.append(status,button('Cerrar editor',()=>panel.remove()));panel.scrollIntoView({block:'nearest'});
 }
 async function renderDistributorPortal(identity){
  let host=document.querySelector('#distributor-portal');if(!host){host=node('section','','commerce-panel');host.id='distributor-portal';document.querySelector('#account-orders').before(host);}host.replaceChildren();host.hidden=!identity;if(!identity)return;
  const data=await request('distributor');host.append(node('h2','Área de distribuidor · '+data.distributor.name),node('p','Consulta las compras de tus clientes y las comisiones. Las comisiones se devengan cuando el pedido está pagado por completo; este importe no indica que BestCash ya te las haya abonado.'));
  const earned=data.orders.reduce((n,o)=>n+o.commission.earned_cents,0),pending=data.orders.filter(o=>o.commission.status==='awaiting_payment').reduce((n,o)=>n+(o.commission.estimated_cents||0),0);host.append(node('p',`${data.clients.length} clientes · ${data.orders.length} operaciones · Comisiones devengadas: ${money(earned)} · Previstas: ${money(pending)}`,'notice'));
  const filters=node('div','','button-row'),search=node('input'),state=node('select'),client=node('select');search.type='search';search.placeholder='Buscar pedido o pallet';search.setAttribute('aria-label','Buscar pedido o pallet');state.setAttribute('aria-label','Estado del pedido');client.setAttribute('aria-label','Cliente');for(const [value,label] of [['','Todos los estados'],...Object.entries(labels)]){const op=node('option',label);op.value=value;state.append(op);}for(const c of [{id:'',name:'Todos mis clientes'},...data.clients]){const op=node('option',c.name);op.value=c.id;client.append(op);}filters.append(search,client,state);host.append(filters);const list=node('div','','order-list');host.append(list);
  function render(){const q=search.value.trim().toLocaleLowerCase('es');const orders=data.orders.filter(o=>(!client.value||o.user_id===client.value)&&(!state.value||o.state===state.value)&&(!q||[o.id,...o.items.flatMap(i=>[i.code,i.name])].join(' ').toLocaleLowerCase('es').includes(q)));list.replaceChildren();list.append(node('p',orders.length+' operaciones'));for(const o of orders){const card=node('details','','commerce-panel');card.append(node('summary',`${o.client} · ${o.id} · ${date(o.created)} · ${o.state==='reserved'&&o.mode==='purchase'?'Compra pendiente de pago':stateLabel(o)} · ${money(o.total)}`));card.append(node('p',`${modeLabel(o)} · ${deliveries[o.delivery]} · Pagado: ${money(o.paid)} · Pendiente: ${money(['cancelled','expired','payment_expired','converted','quoted'].includes(o.state)?0:Math.max(0,o.total-o.paid))}`));if(o.deadline)card.append(node('p','Fecha límite: '+date(o.deadline)));const table=node('table');table.style.width='100%';const head=node('tr');for(const t of ['Pallet','Descripción','Precio sin IVA'])head.append(node('th',t));const thead=node('thead');thead.append(head);table.append(thead);const body=node('tbody');for(const i of o.items){const row=node('tr');row.append(node('td',i.code),node('td',i.name),node('td',money(i.price)));body.append(row);}table.append(body);card.append(table,breakdown(o),node('p',commissionText(o.commission),'notice'));list.append(card);}}
  search.oninput=render;client.onchange=render;state.onchange=render;render();
 }
 async function loadAccount(){
  const result=await request('account');await renderDistributorPortal(result.distributor_portal);if(window.BestCashBilling)await window.BestCashBilling.account(result);viewerVip=Boolean(result.user.vip);document.querySelector('#account-auth').hidden=true;document.querySelector('#account-dashboard').hidden=false;document.querySelector('#account-name').textContent=result.user.name;document.querySelector('#account-kind').textContent=result.user.role==='admin'?'ADMINISTRACIÓN':result.distributor_portal?'DISTRIBUIDOR':result.user.vip?'CLIENTE VIP':'CLIENTE NORMAL';document.querySelector('#admin-link').hidden=result.user.role!=='admin';const list=document.querySelector('#account-orders');list.replaceChildren(...result.orders.map(o=>orderCard(o)));if(result.distributor_portal)list.prepend(node('h2','Mis compras propias'));if(!result.orders.length)list.append(node('p','Todavía no tienes pedidos o presupuestos.'));const messages=document.querySelector('#account-messages');messages.replaceChildren(...result.messages.map(m=>node('p',`${m.order_id} · ${m.text}`)));}
 if(login){loadAccount().catch(()=>{});document.querySelector('#account-refresh').addEventListener('click',()=>loadAccount().catch(e=>report(e.message)));document.querySelector('#account-logout').addEventListener('click',async()=>{await request('logout',{});location.reload();});}
 const checkout=document.querySelector('#checkout-form');
 if(checkout){
  let requestKey=crypto.randomUUID(),verified=null,viewer=null,authMode='login',initialDraft=null,estimateTimer=null,estimateRevision=0,submitting=false;
  const status=document.querySelector('#checkout-status'),create=document.querySelector('#checkout-create'),estimate=document.querySelector('#checkout-estimate'),access=document.querySelector('#checkout-access'),fiscal=document.querySelector('#checkout-fiscal'),authSubmit=document.querySelector('#checkout-auth-submit'),authStatus=document.querySelector('#checkout-auth-status');
  const field=name=>checkout.elements[name];
  const C=window.BestCashCustomer,contactGroup=node('fieldset');contactGroup.id='checkout-contact';contactGroup.hidden=true;contactGroup.disabled=true;contactGroup.append(node('legend','Datos de contacto'));fiscal.before(contactGroup);
  function extraInput(parent,name,label,type='text',required=true){const l=node('label',label),i=node('input');i.name=name;i.type=type;i.required=required;l.append(i);parent.append(l);return i;}
  extraInput(contactGroup,'contact_name','Persona de contacto');extraInput(contactGroup,'contact_phone','Teléfono de contacto (obligatorio)','tel');extraInput(contactGroup,'contact_email','Correo de la cuenta (obligatorio)','email',true).readOnly=true;
  C.equivalenceField(fiscal.querySelector('.commerce-grid')||fiscal,'fiscal_equivalence');field('fiscal_postcode').required=true;field('contact_phone').minLength=7;field('contact_phone').maxLength=40;
  extraInput(fiscal,'fiscal_city','Localidad fiscal');C.province(fiscal,'fiscal_province','Provincia fiscal');for(const name of ['fiscal_city','fiscal_province'])fiscal.querySelector('.commerce-grid').append(field(name).closest('label'));
  const shipGroup=node('fieldset');shipGroup.id='checkout-delivery-details';shipGroup.style.gridColumn='1 / -1';shipGroup.append(node('legend','Destinatario y datos de entrega'));field('address').closest('label').after(shipGroup);extraInput(shipGroup,'ship_recipient','Destinatario');extraInput(shipGroup,'ship_phone','Teléfono para el transportista','tel');extraInput(shipGroup,'ship_city','Localidad');C.province(shipGroup,'ship_province','Provincia');extraInput(shipGroup,'ship_notes','Observaciones de entrega','text',false);
  const sameContact=node('label','Utilizar la persona y el teléfono de contacto de mi ficha','check'),sameContactCheck=node('input');sameContactCheck.type='checkbox';sameContactCheck.checked=true;sameContact.prepend(sameContactCheck);shipGroup.prepend(sameContact);
  function copyContact(){if(sameContactCheck.checked){field('ship_recipient').value=field('contact_name').value;field('ship_phone').value=field('contact_phone').value;}field('ship_recipient').readOnly=sameContactCheck.checked;field('ship_phone').readOnly=sameContactCheck.checked;}
  sameContactCheck.onchange=()=>{copyContact();invalidate();};for(const k of ['contact_name','contact_phone'])field(k).addEventListener('input',()=>{copyContact();invalidate();});
  for(const [code,province] of [['postcode','ship_province'],['fiscal_postcode','fiscal_province']])field(code).addEventListener('input',()=>{const v=C.provinces[field(code).value.slice(0,2)];if(v)field(province).value=v;if(field('same_address').checked)copyFiscal();});

  const earlyAccess=node('button','Continuar con la compra','button primary');earlyAccess.type='button';
  const vipNotice=node('div','','notice');vipNotice.hidden=true;vipNotice.setAttribute('aria-live','polite');
  document.querySelector('#checkout-user').after(earlyAccess,vipNotice);
  const accessDialog=node('dialog','','checkout-auth-dialog');accessDialog.id='checkout-auth-dialog';accessDialog.setAttribute('aria-labelledby','checkout-auth-title');
  const closeAccess=node('button','Cerrar y revisar el carrito','button secondary');closeAccess.type='button';
  const accessTitle=node('h2','Entra o crea tu cuenta');accessTitle.id='checkout-auth-title';
  access.querySelector('legend').textContent='Identificación';
  access.querySelector('p').textContent='Identifícate para continuar con tu compra. Conservamos los lotes de tu carrito.';
  for(const control of access.querySelectorAll('input,button'))control.setAttribute('form','checkout-form');
  accessDialog.append(closeAccess,accessTitle,access);document.body.append(accessDialog);
  const options=node('section');options.id='checkout-options';
  const children=Array.from(checkout.children),start=children.findIndex(el=>el.classList.contains('commerce-grid'));
  for(const child of children.slice(start))if(child!==status)options.append(child);
  options.prepend(contactGroup,fiscal);fiscal.append(fiscal.querySelector('p'));
  checkout.append(options);options.hidden=true;earlyAccess.disabled=true;
  closeAccess.addEventListener('click',()=>accessDialog.close());
  accessDialog.addEventListener('close',()=>{if(!viewer)earlyAccess.focus();});
  accessDialog.addEventListener('click',event=>{const box=accessDialog.getBoundingClientRect();if(event.target===accessDialog&&(event.clientX<box.left||event.clientX>box.right||event.clientY<box.top||event.clientY>box.bottom))accessDialog.close();});
  function showAccess(){access.hidden=false;access.disabled=false;step('access');if(!accessDialog.open)accessDialog.showModal();field('access_email').focus();}

  function vipGate(){
   vipNotice.replaceChildren();vipNotice.hidden=field('mode').value!=='vip'||Boolean(viewer?.vip);
   if(vipNotice.hidden)return true;
   verified=null;create.disabled=true;
   if(!viewer){vipNotice.append(node('p','Identifícate para comprobar tu acceso a la reserva VIP. Crear una cuenta no concede autorización VIP.'));showAccess();}
   else{
    vipNotice.append(node('p','Tu cuenta no tiene habilitada la reserva VIP. Puedes comprar ahora o reservar con señal.'));
    const choices=node('div','','button-row');
    for(const [mode,label] of [['purchase','Comprar ahora'],['deposit','Reservar con señal']])choices.append(button(label,()=>{field('mode').value=mode;invalidate();vipGate();return calculate();}));
    vipNotice.append(choices);vipNotice.scrollIntoView({behavior:'smooth',block:'center'});
   }
   return false;
  }
  earlyAccess.addEventListener('click',showAccess);
  const draftKey='bestcash-checkout-draft-v2:'+checkout.dataset.mode;

  const step=name=>checkout.querySelectorAll('[data-step]').forEach(el=>{if(el.dataset.step===name)el.setAttribute('aria-current','step');else el.removeAttribute('aria-current');});
  if(checkout.dataset.mode==='quote')field('mode').value='quote';
  try{const d=JSON.parse(sessionStorage.getItem(draftKey)||'null');if(d){initialDraft=d;for(const k of ['mode','delivery','postcode','address'])if(typeof d[k]==='string')field(k).value=d[k];}else{const d=JSON.parse(localStorage.getItem('bestcash-live-delivery-v1')||'{}');if(['pickup','shipping','own-carrier'].includes(d.mode))field('delivery').value=d.mode;field('postcode').value=d.postcode||'';}}catch{}
  const values=()=>{let codes=[];try{codes=JSON.parse(localStorage.getItem('bestcash-storefront-live-cart-v1')||'[]');}catch{}const lot=new URLSearchParams(location.search).get('lote');if(lot&&checkout.dataset.mode==='quote')codes=[lot];return {equivalence:field('fiscal_equivalence').value,codes,mode:field('mode').value,buyer_type:'business',delivery:field('delivery').value,postcode:field('postcode').value,address:field('address').value,delivery_details:{address:field('address').value,postcode:field('postcode').value,recipient:field('ship_recipient').value,phone:field('ship_phone').value,city:field('ship_city').value,province:field('ship_province').value,notes:field('ship_notes').value}};};
  const save=()=>{try{const d=values();sessionStorage.setItem(draftKey,JSON.stringify({owner:viewer?.id||initialDraft?.owner||null,mode:d.mode,delivery:d.delivery,postcode:d.postcode,address:d.address,delivery_details:d.delivery_details}));}catch{}};
  const invalidate=(auto=true)=>{estimateRevision++;clearTimeout(estimateTimer);verified=null;create.disabled=!viewer||submitting;document.querySelector('#checkout-summary').replaceChildren();const ship=field('delivery').value==='shipping';shipGroup.hidden=!ship;shipGroup.disabled=!ship;field('postcode').required=ship;field('address').required=ship;field('postcode').closest('label').hidden=!ship;field('address').closest('label').hidden=!ship;document.querySelector('#checkout-same-address').hidden=!ship;document.querySelector('#checkout-save-address').hidden=!ship;step('delivery');save();if(auto&&viewer)estimateTimer=setTimeout(()=>calculate(true),450);};
  function copyFiscal(){if(!field('same_address').checked)return;field('address').value=field('fiscal_address').value;field('postcode').value=field('fiscal_postcode').value;field('ship_city').value=field('fiscal_city').value;field('ship_province').value=field('fiscal_province').value;invalidate();}
  field('same_address').addEventListener('change',()=>{field('address').readOnly=field('same_address').checked;field('postcode').readOnly=field('same_address').checked;field('ship_city').readOnly=field('same_address').checked;field('ship_province').disabled=field('same_address').checked;copyFiscal();});
  for(const k of ['fiscal_address','fiscal_postcode','fiscal_city','fiscal_province'])field(k).addEventListener('input',copyFiscal);
  checkout.addEventListener('input',event=>{if(['fiscal_equivalence','mode','delivery','postcode','address','ship_recipient','ship_phone','ship_city','ship_province','ship_notes'].includes(event.target.name)){invalidate();if(event.target.name==='mode')vipGate();}});invalidate();
  document.querySelectorAll('#cart-items').forEach(el=>new MutationObserver(invalidate).observe(el,{childList:true,subtree:true}));
  function guest(message='Entra o crea una cuenta para continuar. Puedes cerrar la ventana para revisar tus lotes.'){
   viewer=null;contactGroup.disabled=true;contactGroup.hidden=true;access.disabled=false;fiscal.disabled=true;fiscal.hidden=true;create.disabled=true;document.querySelector('#checkout-user').textContent=message;
   options.hidden=true;earlyAccess.disabled=false;earlyAccess.hidden=false;const option=checkout.querySelector('option[value=vip]');option.disabled=false;option.textContent='Reserva VIP sin señal';vipNotice.hidden=true;showAccess();
  }
  async function authenticated(){
   const data=await request('account');viewer=data.user;viewerVip=Boolean(viewer.vip);access.hidden=true;access.disabled=true;field('access_password').value='';
   document.querySelector('#checkout-user').textContent=`${viewer.name} · ${viewerVip?'VIP':'Cliente normal'}`;
   options.hidden=false;earlyAccess.hidden=true;if(accessDialog.open)accessDialog.close();step('delivery');const option=checkout.querySelector('option[value=vip]');option.disabled=!viewerVip;option.textContent=viewerVip?'Reserva VIP sin señal':'Reserva VIP sin señal · No autorizada para tu cuenta';vipGate();checkout.querySelector('option[value=deposit]').textContent=`Reservar con señal del ${data.settings.deposit_percent} %`;
   request('assistance/cart',{codes:values().codes}).catch(()=>{});
   const bill=await request('billing');field('fiscal_equivalence').value=bill.profile?.equivalence==='yes'?'yes':'no';for(const k of ['name','tax_id','address','postcode','city','province'])field('fiscal_'+k).value=bill.profile?.[k]|| (k==='name'?viewer.name:'');
   if(initialDraft?.owner!==viewer.id||!initialDraft?.address){field('address').value=bill.shipping?.address||'';field('postcode').value=bill.shipping?.postcode||'';}
   for(const k of ['name','phone','email'])field('contact_'+k).value=bill.contact?.[k]||'';
   const saved=initialDraft?.owner===viewer.id&&initialDraft?.delivery_details?initialDraft.delivery_details:bill.shipping||{};for(const k of ['recipient','phone','city','province','notes'])field('ship_'+k).value=saved[k]||'';sameContactCheck.checked=!saved.phone||(saved.phone===bill.contact?.phone&&saved.recipient===bill.contact?.name);copyContact();contactGroup.hidden=false;contactGroup.disabled=false;
   field('save_shipping').checked=!bill.shipping?.address;
   field('same_address').checked=false;field('address').readOnly=false;field('postcode').readOnly=false;field('ship_city').readOnly=false;field('ship_province').disabled=false;
   fiscal.hidden=false;fiscal.disabled=false;invalidate();
  }
  const ready=authenticated().catch(()=>guest());
  let activityTimer;
  checkout.addEventListener('input',()=>{
   if(!viewer)return;
   clearTimeout(activityTimer);
   activityTimer=setTimeout(()=>request('assistance/cart',{codes:values().codes}).catch(()=>{}),1200);
  });
  async function calculate(automatic=false){
   clearTimeout(estimateTimer);const revision=++estimateRevision;
   if(viewer&&field('fiscal_equivalence').value==='pending'){report('Indica en los datos fiscales si estás sujeto a recargo de equivalencia.',status);field('fiscal_equivalence').focus();return false;}
   if(field('same_address').checked&&field('delivery').value==='shipping'&&!/^[0-9]{5}$/.test(field('fiscal_postcode').value)){report('Completa el código postal fiscal para utilizar la misma dirección de entrega.',status);field('fiscal_postcode').focus();return false;}
   estimate.disabled=true;try{await ready;if(!viewer){showAccess();return false;}if(!vipGate())return false;const input=values();const result=await request(viewer?'estimate':'estimate/guest',input);if(revision!==estimateRevision||JSON.stringify(input)!==JSON.stringify(values()))return false;verified=JSON.stringify(input);
    document.querySelector('#checkout-summary').replaceChildren(breakdown({...result,mode:input.mode,delivery:input.delivery}),node('p',input.mode==='deposit'?`Señal: ${money(result.deposit)}. Resto: ${money(result.total-result.deposit)}.`:input.mode==='vip'?'Reserva sin señal y sin vencimiento.':input.mode==='quote'?'Presupuesto sin bloqueo de mercancía.':`Total: ${money(result.total)}.`));
    create.textContent=input.mode==='quote'?'Solicitar presupuesto':input.mode==='vip'?'Confirmar reserva VIP':'Confirmar pedido con obligación de pago';create.disabled=!viewer||submitting;
    if(!viewer){showAccess();}else{step('confirm');}
    status.textContent='';return true;
   }catch(error){if(revision===estimateRevision){invalidate(false);if(automatic)status.textContent=error.message;else report(error.message,status);}}finally{estimate.disabled=false;}
  }
  estimate.hidden=true;
  const help=node('p','El importe se calcula automáticamente. Completa los datos obligatorios y revisa el desglose antes de confirmar.','notice');create.before(help);create.disabled=!viewer||submitting;
  checkout.addEventListener('invalid',event=>{const label=event.target.closest('label');status.textContent='Revisa el campo: '+(label?.childNodes[0]?.textContent?.trim()||event.target.name)+'.';event.target.scrollIntoView({block:'center',behavior:'smooth'});},true);
  for(const mode of ['login','register'])document.querySelector('#checkout-'+mode+'-choice').addEventListener('click',()=>{
   authMode=mode;field('access_phone').disabled=mode!=='register';for(const id of ['checkout-assistance-label','checkout-phone-label','checkout-name-label','checkout-surname-label','checkout-register-consent','checkout-password-help'])document.getElementById(id).hidden=mode!=='register';
   for(const k of ['login','register'])document.getElementById('checkout-'+k+'-choice').setAttribute('aria-pressed',String(k===mode));
   field('access_password').autocomplete=mode==='register'?'new-password':'current-password';authSubmit.textContent=mode==='register'?'Crear cuenta y continuar':'Entrar y continuar';authStatus.textContent='';
  });
  authSubmit.addEventListener('click',async()=>{
   authSubmit.disabled=true;try{
    if(!field('access_email').value.trim()||!field('access_email').checkValidity())throw Error('Indica un correo válido.');
    if(!field('access_password').value)throw Error('Introduce tu contraseña.');
    if(authMode==='register'&&(field('access_name').value.trim().length<2||field('access_password').value.length<12||!field('access_consent').checked))throw Error('Indica tu nombre, una contraseña de al menos 12 caracteres y acepta las condiciones y privacidad.');
    await request(authMode,{email:field('access_email').value.trim(),password:field('access_password').value,...(authMode==='register'?{name:field('access_name').value.trim(),surname:field('access_surname').value.trim(),followup_opt_in:field('access_assistance').checked,phone:field('access_phone').value.trim(),consent:field('access_consent').checked}:{})});
    await authenticated();invalidate();if(vipGate())field('mode').focus();
   }catch(error){report(error.message,authStatus);}finally{authSubmit.disabled=false;}
  });
  for(const name of ['access_email','access_password','access_name','access_surname'])field(name).addEventListener('keydown',event=>{if(event.key==='Enter'){event.preventDefault();authSubmit.click();}});
  checkout.addEventListener('submit',async event=>{event.preventDefault();if(submitting)return;submitting=true;clearTimeout(estimateTimer);create.disabled=true;try{
   const data=values();if(!viewer){showAccess();throw Error('Entra o crea una cuenta para continuar.');}
   if(verified!==JSON.stringify(data)){if(await calculate())report('Revisa el importe actualizado y pulsa de nuevo para confirmar.',status);return;}
   await request('billing/profile',{profile:{equivalence:field('fiscal_equivalence').value,name:field('fiscal_name').value,tax_id:field('fiscal_tax_id').value,address:field('fiscal_address').value,postcode:field('fiscal_postcode').value,city:field('fiscal_city').value,province:field('fiscal_province').value}});
   await request('customer/save',{contact:{name:field('contact_name').value,phone:field('contact_phone').value}});
   if(data.delivery==='shipping'&&field('save_shipping').checked)await request('account/shipping',{profile:data.delivery_details});
   const result=await request('orders',{...data,resale_confirmed:field('resale_confirmed').checked,request_key:requestKey,consent:field('consent').checked});
   try{sessionStorage.removeItem(draftKey);}catch{}requestKey=crypto.randomUUID();location.assign(base+'mi-cuenta/?pedido='+encodeURIComponent(result.id));
  }catch(error){if(/sesión|acceso|autentic/i.test(error.message)){guest('Tu sesión ha caducado. Identifícate de nuevo; conservamos tu selección.');showAccess();}report(error.message,status);}finally{submitting=false;create.disabled=!viewer;}});
 }
 const admin=document.querySelector('#admin-dashboard');
 async function loadOverview(data){
  data={...data,orders:data.orders.filter(o=>!o.terms?.deletion)};
  const clients=data.users.filter(u=>u.role!=='admin'),recent=data.orders.slice().sort((a,b)=>b.created-a.created),overview=document.querySelector('#admin-overview');
  overview.replaceChildren(...[['Pedidos'+(data.orders.length>=500?' recientes':''),data.orders.length],['Clientes',clients.length],['Clientes VIP',clients.filter(u=>u.vip).length]].map(([label,value])=>{const item=node('div','','admin-metric');item.append(node('strong',String(value)),node('span',label));return item;}));
  const list=document.querySelector('#admin-task-list');list.replaceChildren();
  function task(text,path){const link=node('a',text);link.href=base+'administracion/'+path;list.append(link);}
  const now=Date.now()/1000,days=Number(data.settings.reminder_days)||2;
  const expiring=recent.filter(o=>o.state==='reserved'&&o.deadline&&o.deadline>now&&o.deadline<=now+days*86400);
  const pending=recent.filter(purchasePending);
  const deliveryPending=recent.filter(pendingDelivery);
  if(deliveryPending.length)task(`${deliveryPending.length} pedido${deliveryPending.length===1?'':'s'} pendiente${deliveryPending.length===1?'':'s'} de entrega o recogida`,'pedidos/?vista=entrega');
  if(expiring.length)task(`${expiring.length} reserva${expiring.length===1?'':'s'} vence${expiring.length===1?'':'n'} en los próximos ${days} días`,'pedidos/?vista=reservas');
  if(pending.length)task(`${pending.length} compra${pending.length===1?'':'s'} pendiente${pending.length===1?'':'s'} de pago`,'pedidos/?vista=pago');
  try{const billing=await request('billing'),drafts=billing.invoices.filter(i=>i.state==='draft');if(drafts.length)task(`${drafts.length} factura${drafts.length===1?'':'s'} pendiente${drafts.length===1?'':'s'} de emitir`,'facturacion/');}
  catch{list.append(node('p','No se han podido consultar las facturas pendientes. Revisa Facturación.'));}
  document.querySelector('#admin-tasks').hidden=!list.children.length;
  const host=document.querySelector('#admin-recent-orders');host.replaceChildren();
  if(!recent.length){host.append(node('p','Todavía no hay pedidos. Puedes crear el primero desde «Crear operación».','admin-empty'));return;}
  const table=node('table','','admin-orders-table'),head=node('thead'),header=node('tr');
  for(const title of ['Pedido','Cliente','Fecha','Estado','Importe','']){const th=node('th',title);th.scope='col';header.append(th);}head.append(header);table.append(head);
  const tbody=node('tbody');for(const o of recent.slice(0,8)){const row=node('tr'),user=data.users.find(u=>u.id===o.user_id);row.append(node('td',o.id),node('td',o.terms?.fiscal_snapshot?.name||user?.name||'Cliente'),node('td',new Date(o.created*1000).toLocaleDateString('es-ES',{timeZone:'Europe/Madrid'})));
   const state=node('td');state.append(node('span',stateLabel(o),'admin-state '+(pendingDelivery(o)?'pending':o.state==='fulfilled'?'complete':['reserved','awaiting_payment'].includes(o.state)?'pending':'')));row.append(state,node('td',o.terms?.incomplete_reservation?'Pendiente':money(o.total)));
   const cell=node('td'),link=node('a','Abrir');link.href=base+'administracion/pedidos/#pedido-'+encodeURIComponent(o.id);link.setAttribute('aria-label','Abrir pedido '+o.id);cell.append(link);row.append(cell);tbody.append(row);}
  table.append(tbody);const scroll=node('div','','admin-table-scroll');scroll.tabIndex=0;scroll.setAttribute('role','region');scroll.setAttribute('aria-label','Pedidos recientes');scroll.append(table);host.append(scroll);
 }
 function commissionText(c){
  if(c.status==='rate_pending')return 'Comisión pendiente: falta el porcentaje pactado en esta asociación.';
  return `Comisión ${c.percent.toLocaleString('es-ES')} % sobre ${money(c.base_cents)} de mercancía sin IVA ni transporte: ${money(c.estimated_cents)} · ${c.status==='earned'?'Devengada (pedido pagado por completo)':c.status==='not_eligible'?'No devengada (presupuesto, cancelación o vencimiento)':'Prevista; pendiente del pago completo'}`;
 }
 async function loadDistributors(){
  const data=await request('admin/distributors'),host=document.querySelector('#distributors-host');host.replaceChildren();
  const form=node('form','','commerce-panel'),heading=node('h2','Nuevo distribuidor');form.append(heading);let editing=null;
  for(const [name,label,type] of [['name','Nombre o razón social','text'],['tax_id','NIF (opcional)','text'],['email','Correo (opcional)','email'],['phone','Teléfono (opcional)','tel'],['address','Domicilio fiscal (opcional)','text'],['notes','Condiciones acordadas / observaciones','text'],['commission_percent','Comisión pactada (%)','number']]){const l=node('label',label),i=node('input');i.name=name;i.type=type;i.required=name==='name';if(name==='commission_percent'){i.min='0';i.max='100';i.step='0.01';}i.maxLength=name==='notes'?2000:name==='address'?800:254;l.append(i);form.append(l);}
  const activeLabel=node('label','Activo'),active=node('input');active.type='checkbox';active.name='active';active.checked=true;activeLabel.prepend(active);form.append(activeLabel,node('p','Porcentaje sobre la mercancía sin IVA ni transporte, después de descuentos. Se devenga al completar el pago del pedido. El porcentaje se conserva en cada asociación; cambiar esta ficha solo afecta a asociaciones nuevas. Dejarlo vacío indica pendiente de acordar. Devengada no significa pagada al distribuidor.','notice'));
  const submit=node('button','Guardar distribuidor','button primary');submit.type='submit';const out=node('output');out.setAttribute('aria-live','polite');form.append(submit,button('Nueva ficha',()=>{form.reset();active.checked=true;editing=null;heading.textContent='Nuevo distribuidor';}),out);
  form.onsubmit=async e=>{e.preventDefault();submit.disabled=true;try{await request('admin/distributors/save',{...Object.fromEntries(new FormData(form)),active:active.checked,id:editing?.id,version:editing?.version});await loadDistributors();}catch(error){out.textContent=error.message;}finally{submit.disabled=false;}};host.append(form);
  const list=node('section');list.append(node('h2','Distribuidores y pedidos asociados'));for(const d of data.distributors){const card=node('article','','commerce-panel');card.append(node('h3',d.name+(d.active?'':' · Inactivo')),node('p',[d.profile.tax_id,d.profile.email,d.profile.phone].filter(Boolean).join(' · ')),button('Editar ficha',()=>{editing=d;heading.textContent='Editar distribuidor';form.elements.name.value=d.name;for(const [k,v] of Object.entries(d.profile))if(form.elements[k])form.elements[k].value=v;form.elements.commission_percent.value=d.profile.commission_bps==null?'':d.profile.commission_bps/100;active.checked=d.active;form.scrollIntoView({block:'start'});}));const access=data.access.find(a=>a.distributor_id===d.id);const accessBox=node('details');accessBox.append(node('summary','Acceso privado: '+(access?.email||'Sin habilitar')));const email=node('input');email.type='email';email.value=access?.email||'';email.placeholder='Correo de la cuenta registrada';email.setAttribute('aria-label','Correo de acceso para '+d.name);accessBox.append(node('p','El distribuidor debe registrarse primero en Mi cuenta. Introduce su correo para habilitar el acceso; déjalo vacío para revocarlo.'),email,button('Guardar acceso',async()=>{await request('admin/distributors/access',{distributor_id:d.id,email:email.value,previous_user_id:access?.user_id||null});await loadDistributors();}));card.append(accessBox);
  const clients=data.clients.filter(c=>c.distributor_id===d.id);card.append(node('h4','Clientes asignados ('+clients.length+')'));for(const c of clients)card.append(node('p',c.name+(c.email?' · '+c.email:'')));const assignment=node('details');assignment.append(node('summary','Asignar un cliente y todas sus compras'));const select=node('select');select.setAttribute('aria-label','Cliente para '+d.name);const blank=node('option','Seleccionar cliente sin distribuidor…');blank.value='';select.append(blank);for(const c of data.clients.filter(c=>!c.distributor_id)){const op=node('option',c.name+(c.email?' · '+c.email:''));op.value=c.id;select.append(op);}const why=node('input');why.placeholder='Motivo de la asignación';why.setAttribute('aria-label','Motivo de asignación del cliente');assignment.append(node('p','Incluye todas las compras anteriores y futuras. Una vez asignado, el cliente no podrá comprar directamente ni mediante otro distribuidor.'),select,why,button('Asignar cliente',async()=>{await request('admin/distributors/assign_client',{distributor_id:d.id,client_id:select.value,reason:why.value});await loadDistributors();}));card.append(assignment);
  const orders=data.orders.filter(o=>o.distributor_id===d.id);card.append(node('p','Porcentaje actual: '+(d.profile.commission_bps==null?'Pendiente de acordar':(d.profile.commission_bps/100).toLocaleString('es-ES')+' %')),node('p',orders.length+' pedidos asociados'),node('p','Comisiones devengadas: '+money(orders.reduce((sum,o)=>sum+o.commission.earned_cents,0))+' · Previstas pendientes de pago: '+money(orders.filter(o=>o.commission.status==='awaiting_payment').reduce((sum,o)=>sum+o.commission.estimated_cents,0))));for(const o of orders){const link=node('a',`${o.id} · ${o.client} · ${stateLabel(o)} · ${money(o.total)}`);link.href=base+'administracion/pedidos/#pedido-'+encodeURIComponent(o.id);const p=node('p');p.append(link,node('br'),node('span',commissionText(o.commission)));card.append(p);}list.append(card);}if(!data.distributors.length)list.append(node('p','Todavía no hay distribuidores.'));host.append(list);
 }
 function renderAdminOrders(data){
  const views=[['todos','Todos',()=>true],['reservas','Reservas',o=>o.state==='reserved'&&['deposit','vip'].includes(o.mode)],['pago','Pendientes de pago',purchasePending],['entrega','Pendientes de Entrega',pendingDelivery],['envio','Pendientes de envío',o=>o.state==='paid'&&transported(o)],['enviados','Enviados',o=>o.state==='fulfilled'&&transported(o)&&!delivered(o)],['entregados','Entregados',o=>o.state==='fulfilled'&&transported(o)&&delivered(o)],['presupuestos','Presupuestos',o=>o.mode==='quote'],['finalizados','Finalizados',o=>o.balance===0&&o.state==='fulfilled'&&(!transported(o)||delivered(o))],['cancelados','Cancelados',o=>o.state==='cancelled'],['caducados','Caducados',o=>['expired','payment_expired'].includes(o.state)],['eliminados','Eliminados',o=>Boolean(o.terms?.deletion)]];
  const params=new URLSearchParams(location.search);let selected=params.get('vista')||'todos';if(!views.some(v=>v[0]===selected))selected='todos';
  if(location.hash.startsWith('#pedido-'))selected=data.orders.find(o=>'#pedido-'+o.id===location.hash)?.terms?.deletion?'eliminados':'todos';
  const nav=document.querySelector('#admin-order-views'),search=document.querySelector('#admin-order-search'),list=document.querySelector('#admin-orders');
  if(!search.dataset.initialized){search.value=params.get('q')||'';search.dataset.initialized='true';}
  function render(){
   const query=search.value.trim().toLocaleLowerCase('es'),users=new Map(data.users.map(u=>[u.id,u]));nav.replaceChildren();
   for(const [key,label,predicate] of views){const tab=node('button',`${label} (${data.orders.filter(o=>(key==='eliminados'||!o.terms?.deletion)&&predicate(o)).length})`,'admin-view-button');tab.type='button';tab.dataset.view=key;tab.setAttribute('aria-pressed',String(key===selected));if(key==='reservas')tab.title='Reservas con mercancía apartada y saldo pendiente';if(key==='pago')tab.title='Compras directas con saldo pendiente de pago; excluye reservas';tab.onclick=()=>{selected=key;const url=new URL(location.href);url.searchParams.set('vista',key);if(search.value)url.searchParams.set('q',search.value);else url.searchParams.delete('q');url.hash='';history.replaceState(null,'',url);render();const active=nav.querySelector('[aria-pressed="true"]');active.focus({preventScroll:true});active.scrollIntoView({block:'nearest',inline:'nearest'});};nav.append(tab);}

   const predicate=views.find(v=>v[0]===selected)[2];const filtered=data.orders.filter(o=>(selected==='eliminados'||!o.terms?.deletion)&&predicate(o)&&(!query||[o.id,users.get(o.user_id)?.name,users.get(o.user_id)?.email,o.client_name,o.terms?.fiscal_snapshot?.name,...o.items.map(i=>i.code+' '+i.name)].join(' ').toLocaleLowerCase('es').includes(query)));
   list.replaceChildren(...filtered.map(o=>{const card=orderCard(o,true);if(!o.terms?.fiscal_snapshot?.name)card.insertBefore(node('p','Cliente: '+(users.get(o.user_id)?.name||'Cliente')),card.children[2]||null);return card;}));
   if(!filtered.length)list.append(node('p',data.orders.length?'No hay operaciones que coincidan con esta vista y búsqueda.':'Todavía no hay operaciones.'));
   document.querySelector('#admin-order-count').textContent=`${filtered.length} ${filtered.length===1?'operación':'operaciones'} · ${views.find(v=>v[0]===selected)[1]}`+(data.orders.length>=500?' · Se consultan las 500 operaciones más recientes.':'');
  }
  search.oninput=render;render();
 }
 async function renderClients(host,data){
  const directory=await request('admin/manual');const records=directory.clients.filter(c=>data.users.some(u=>u.id===c.id&&u.role==='customer'));const roles=new Map(data.users.map(u=>[u.id,u]));host.replaceChildren();
  const listing=node('div'),label=node('label','Buscar cliente por nombre, correo, teléfono o NIF'),search=node('input');search.type='search';search.placeholder='Nombre, correo, teléfono o NIF…';label.append(search);const count=node('p'),rows=node('div');listing.append(label,count,rows);const panel=node('section');panel.hidden=true;const back=node('button','← Volver a clientes','button secondary client-back');back.type='button';const editor=node('div');panel.append(back,editor);host.append(listing,panel);
  const normalize=s=>String(s||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
  function draw(){const term=normalize(search.value).trim();const selected=records.filter(c=>normalize([c.name,c.email,c.contact?.name,c.contact?.phone,c.profile?.name,c.profile?.tax_id].join(' ')).includes(term)).sort((a,b)=>a.name.localeCompare(b.name,'es',{sensitivity:'base',numeric:true}));rows.replaceChildren();count.textContent=selected.length+' clientes';for(const c of selected){const u=roles.get(c.id),row=node('div','','admin-client-row'),actions=node('div','','admin-client-actions');row.append(node('span',c.name,'admin-client-name'));actions.append(button('Editar ficha',()=>open(c)),button(u.vip?'Retirar VIP':'Autorizar VIP',async()=>{await request('admin/action',{action:'vip',user_id:c.id,vip:!u.vip,reason:u.vip?'Revocación VIP desde administración':'Autorización VIP desde administración'});u.vip=!u.vip;draw();}));row.append(actions);rows.append(row);}if(!selected.length)rows.append(node('p','No hay clientes que coincidan con la búsqueda.'));}
  function renderClientOrders(target,owner){
   const section=node('section','','commerce-panel customer-orders');section.append(node('h2','Pedidos y pallets del cliente'));
   const orders=data.orders.filter(o=>o.user_id===owner&&!o.terms?.deletion).sort((a,b)=>b.created-a.created);
   if(data.orders.length>=500)section.append(node('p','Se muestran las operaciones del cliente incluidas en las 500 operaciones más recientes del sistema.'));
   if(!orders.length)section.append(node('p','No hay pedidos en las operaciones consultadas.'));
   for(const o of orders){
    const card=node('article','','commerce-panel');card.append(node('h3',o.id),node('p',date(o.created)+' · '+stateLabel(o)),node('p','Pallets: '+o.items.map(i=>i.code).join(', ')));
    card.append(node('p','Total: '+money(o.total)+' · Cobrado: '+money(o.paid)));
    const link=node('a','Ver pedido','button secondary');link.href=base+'administracion/pedidos/?q='+encodeURIComponent(o.id)+'#pedido-'+encodeURIComponent(o.id);card.append(link);section.append(card);
   }
   target.append(section);
  }
  async function open(c){listing.hidden=true;panel.hidden=false;editor.textContent='Cargando ficha…';const url=new URL(location.href);url.searchParams.set('cliente',c.id);history.replaceState(null,'',url);try{await window.BestCashCustomer.customerEditor(editor,c);renderClientOrders(editor,c.id);panel.scrollIntoView({block:'start'});}catch(e){editor.textContent=e.message;}}
  back.onclick=()=>{panel.hidden=true;listing.hidden=false;const url=new URL(location.href);url.searchParams.delete('cliente');history.replaceState(null,'',url);draw();};search.oninput=draw;
  host.onClientSaved=e=>{const c=records.find(c=>c.id===e.detail.owner);if(c){Object.assign(c,{name:e.detail.name,email:e.detail.contact.email,contact:e.detail.contact,profile:e.detail.fiscal,shipping:e.detail.shipping});draw();}};
  draw();const id=new URLSearchParams(location.search).get('cliente');const initial=records.find(c=>c.id===id);if(initial)await open(initial);
 }
 document.addEventListener('bestcash:client-saved',e=>document.querySelector('#admin-users')?.onClientSaved?.(e));
 async function loadAdmin(){
  const data=await request('admin');adminDistributors=data.distributors||[];if(window.BestCashBilling && ['pedidos','facturacion'].includes(admin.dataset.adminView))await window.BestCashBilling.admin(data);
  const form=document.querySelector('#settings-form');if(form)for(const [key,value] of Object.entries(data.settings))if(form.elements[key])form.elements[key].value=String(value);
  if(document.querySelector('#rates-form')){document.querySelector('#rates-form').elements.enabled.checked=data.rates.enabled;document.querySelector('#rates-form').elements.rates.value=data.rates.rates.map(r=>`${r.prefix||'*'}; ${r.zone}; ${(r.amount_cents/100).toFixed(2)}; ${r.tax_included?'sí':'no'}`).join('\n');}
  const users=document.querySelector('#admin-users');if(users)await renderClients(users,data);
  if(document.querySelector('#admin-orders'))renderAdminOrders(data);
  document.querySelector('#admin-audit')?.replaceChildren(...data.audit.map(a=>node('p',`${date(a.created)} · ${a.action} · ${a.target} · ${a.detail}`)));
  if(document.querySelector('#distributors-host'))await loadDistributors();
  if(window.BestCashManual && document.querySelector('#manual-host'))await window.BestCashManual.mount();
  if(window.BestCashNewsletters && document.querySelector('#newsletters-host'))await window.BestCashNewsletters.mount();
  if(window.BestCashPalletAdmin && document.querySelector('#pallet-admin-host'))await window.BestCashPalletAdmin.mount();
  if(window.BestCashEnvelopes && document.querySelector('#envelopes-host'))await window.BestCashEnvelopes.mount();
  if(document.querySelector('#admin-overview'))await loadOverview(data);
  document.querySelector('#admin-login').hidden=true;admin.hidden=false;document.body.classList.add('admin-ready');
  if(admin.dataset.adminView==='pedidos'&&location.hash.startsWith('#pedido-')){const target=document.getElementById(decodeURIComponent(location.hash.slice(1)));if(target){target.tabIndex=-1;target.focus({preventScroll:true});target.scrollIntoView({block:'start'});}}
 }
 if(admin){
  const access=document.querySelector('#admin-login'),output=access.querySelector('output');
  function showAdminAccess(message=''){admin.hidden=true;document.body.classList.remove('admin-ready');access.hidden=false;output.textContent=message;document.querySelector('#commerce-status').textContent='';}
  loadAdmin().catch(error=>showAdminAccess(error.status===401?'':error.message));
  access.addEventListener('submit',async e=>{e.preventDefault();const submit=access.querySelector('button');submit.disabled=true;output.textContent='';try{await request('login',{email:access.elements.email.value,password:access.elements.password.value});access.elements.password.value='';await loadAdmin();admin.querySelector('h1').setAttribute('tabindex','-1');admin.querySelector('h1').focus();}catch(error){showAdminAccess(error.message);}finally{submit.disabled=false;}});
  document.querySelector('#admin-logout').addEventListener('click',async()=>{try{await request('logout',{});access.reset();showAdminAccess();access.elements.email.focus();}catch(error){report(error.message);}});
  document.addEventListener('bestcash:admin-refresh',()=>loadAdmin().catch(error=>error.status===401?showAdminAccess('Inicia sesión con una cuenta administradora.'):report(error.message)));
  document.querySelector('#settings-form')?.addEventListener('submit',async e=>{e.preventDefault();try{const values={};for(const el of e.target.elements)if(el.name)values[el.name]=el.name==='prices_include_vat'?el.value==='true':Number(el.value);await request('admin/settings',values);await loadAdmin();report('Reglas guardadas.');}catch(error){report(error.message);}});
  document.querySelector('#rates-form')?.addEventListener('submit',async e=>{e.preventDefault();try{const rows=e.target.elements.rates.value.trim();const rates=rows?rows.split('\n').map(line=>{const p=line.split(';').map(x=>x.trim());if(p.length!==4||!p[2]||!Number.isFinite(Number(p[2].replace(',','.')))||!['sí','si','no'].includes(p[3].toLowerCase()))throw Error('Revisa el formato de la tabla.');return {prefix:p[0]==='*'?'':p[0],zone:p[1],amount_cents:Math.round(Number(p[2].replace(',','.'))*100),tax_included:p[3].toLowerCase()!=='no'};}):[];await request('admin/rates',{enabled:e.target.elements.enabled.checked,provisional:false,message:'Consulta la tarifa por código postal.',rates});await loadAdmin();report('Transporte guardado.');}catch(error){report(error.message);}});
  document.querySelector('#external-sale-form')?.addEventListener('submit',async e=>{e.preventDefault();try{await request('admin/action',{action:'external_sale',code:e.target.elements.code.value.trim(),reason:e.target.elements.reason.value});await loadAdmin();report('Venta externa registrada.');e.target.reset();}catch(error){report(error.message);}});
 }
})();
