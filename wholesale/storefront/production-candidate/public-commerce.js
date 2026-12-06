'use strict';
(() => {
 const base=document.body.dataset.base,api=document.body.dataset.api||base+'api/commerce/';
 const money=n=>new Intl.NumberFormat('es-ES',{style:'currency',currency:'EUR'}).format(n/100);
 const date=n=>n?new Date(n*1000).toLocaleString('es-ES',{timeZone:'Europe/Madrid'}):'Sin vencimiento';
 const node=(tag,text='',cls='')=>{const e=document.createElement(tag);e.textContent=text;if(cls)e.className=cls;return e;};
 let viewerVip=false;
 const labels={quoted:'Presupuesto vigente',converted:'Presupuesto confirmado',awaiting_payment:'Pendiente de pago',reserved:'Reservado',paid:'Pagado · pendiente de entrega',fulfilled:'Entregado',expired:'Caducado',payment_expired:'Pago no completado',cancelled:'Cancelado'};
 const modes={purchase:'Compra completa',deposit:'Reserva con señal',vip:'Reserva VIP',quote:'Presupuesto'};
 const deliveries={pickup:'Recogida en almacén',shipping:'Envío BestCash','own-carrier':'Agencia propia'};
 async function request(path,data){const response=await fetch(api+path,{credentials:'include',...(data===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)})});const result=await response.json();if(!response.ok)throw Error(result.error||'No se ha completado la operación.');return result;}
 const report=(message,target=document.querySelector('#commerce-status'))=>{if(target){target.textContent=message;target.scrollIntoView({block:'nearest',behavior:'smooth'});}};
 const button=(label,action,cls='secondary')=>{const b=node('button',label,'button '+cls);b.type='button';b.addEventListener('click',async()=>{b.disabled=true;try{await action();}catch(e){report(e.message);}finally{b.disabled=false;}});return b;};
 const publicReady=request('public');publicReady.catch(()=>{});
 publicReady.then(data=>{
  window.BestCashAvailability=data.availability;window.bestcashStripeReady=data.stripe_ready;
  const labels={available:'Disponible',checkout:'En proceso de pago',reserved:'Reservado',sold:'Vendido',external_reserved:'Reservado',external_sold:'Vendido'};
  for(const card of document.querySelectorAll('.lot-card[data-code]')){const state=data.availability[card.dataset.code];if(!state)continue;card.dataset.status=state==='available'?'Disponible':'Reservado';const badge=card.querySelector('.badge');if(badge){badge.textContent=labels[state]||'No disponible';badge.classList.toggle('reserved',state!=='available');}}
  for(const b of document.querySelectorAll('[data-add]')){if(data.availability[b.dataset.add]!=='available'){b.disabled=true;b.textContent='No disponible';const badge=document.querySelector('.detail-info .badge');if(badge)badge.textContent=labels[data.availability[b.dataset.add]]||'No disponible';}}
 }).catch(()=>{});
 // Server-side validation is always authoritative, including between two browsers.
 const login=document.querySelector('#login-form'),register=document.querySelector('#register-form');
 for(const [form,path] of [[login,'login'],[register,'register']])if(form)form.addEventListener('submit',async e=>{e.preventDefault();const b=form.querySelector('button');b.disabled=true;try{await request(path,{email:form.elements.email.value,password:form.elements.password.value,...(path==='register'?{name:form.elements.name.value,consent:form.elements.consent.checked}:{})});form.reset();await loadAccount();}catch(error){report(error.message,form.querySelector('output'));}finally{b.disabled=false;}});
 function breakdown(o){const dl=node('dl','','commerce-breakdown');for(const [title,value] of [['Mercancía sin IVA',o.net],['IVA mercancía',o.vat],['Mercancía con IVA',o.goods],['Transporte con IVA',o.shipping],['Total',o.total],['Señal sobre mercancía con IVA',o.deposit]]){dl.append(node('dt',title),node('dd',money(value)));}return dl;}
 async function pay(oid){const result=await request('pay',{order_id:oid});if(result.url)location.assign(result.url);else await loadAccount();}
 function orderCard(o,adminMode=false){
  const card=node('article','','commerce-panel order-card');card.append(node('p',`${o.id} · ${modes[o.mode]}`,'eyebrow'),node('h3',labels[o.state]||o.state));
  for(const p of o.items){const a=node('a',`${p.code} · ${p.name}`);a.href=base+'lotes/'+encodeURIComponent(p.code)+'.html';card.append(a);}
  card.append(node('p',deliveries[o.delivery]+(o.postcode?' · '+o.postcode:'')+(o.address?' · '+o.address:'')));
  const summary=node('p',`Total ${money(o.total)} · Pagado ${money(o.paid)} · Saldo ${money(o.balance)}`,'order-amounts');card.append(summary);
  if(o.state==='reserved'||o.state==='quoted')card.append(node('p','Fecha límite: '+date(o.deadline),'order-deadline'));
  if(o.pickup_deadline)card.append(node('p','Recoger antes de: '+date(o.pickup_deadline)));
  if(o.state==='paid'&&o.delivery==='shipping')card.append(node('p','Listo para iniciar la expedición.'));
  if(o.forfeited)card.append(node('p','Señal retenida: '+money(o.forfeited)));
  const details=document.createElement('details');details.append(node('summary','Ver desglose y condiciones del pedido'),breakdown(o),node('p',`Señal ${o.terms.deposit_percent} % · Reserva ${o.terms.reservation_days} días · Presupuesto ${o.terms.quote_days} días`));card.append(details);
  const actions=node('div','','button-row');
  if(!adminMode){
   if(['awaiting_payment','reserved'].includes(o.state))actions.append(button(o.state==='reserved'?'Pagar saldo con tarjeta':'Pagar con tarjeta',()=>pay(o.id),'primary'));
   if(o.state==='quoted'){
    for(const [mode,label] of [['purchase','Comprar según presupuesto'],['deposit','Reservar con señal'],...(viewerVip?[['vip','Reservar como VIP']]:[])])actions.append(button(label,async()=>{await request('orders',{mode,codes:o.items.map(p=>p.code),delivery:o.delivery,postcode:o.postcode,address:o.address,quote_id:o.id,request_key:crypto.randomUUID(),consent:true});await loadAccount();}));
   }
   if(['reserved','awaiting_payment','quoted'].includes(o.state)){const cancel=node('a','Solicitar cancelación por correo','button secondary');cancel.href='mailto:comercial@bestcash.es?subject='+encodeURIComponent('Solicitud de cancelación '+o.id);actions.append(cancel);}
  }else{
   const reason=node('input');reason.placeholder='Motivo del cambio (obligatorio)';reason.setAttribute('aria-label','Motivo del cambio para '+o.id);reason.maxLength=500;card.append(reason);
   const change=async(action,extra={})=>{await request('admin/action',{action,order_id:o.id,reason:reason.value,...extra});await loadAdmin();};
   if(document.body.dataset.mode!=='live'&&!window.bestcashStripeReady&&['awaiting_payment','reserved'].includes(o.state))actions.append(button('Simular pago (sin dinero)',async()=>{await request('admin/simulate',{order_id:o.id});await loadAdmin();},'primary'));
   if(['reserved','quoted','paid'].includes(o.state)&&o.mode!=='vip'){
    const input=node('input');input.type='datetime-local';input.setAttribute('aria-label','Nueva fecha de '+o.id);card.append(input);actions.append(button('Ampliar fecha',()=>change('extend',{deadline:Math.floor(new Date(input.value).getTime()/1000)})));
   }

   if(['awaiting_payment','reserved','quoted'].includes(o.state))actions.append(button('Resolver cancelación',()=>change('cancel')));
   if(o.state==='paid')actions.append(button(o.delivery==='shipping'?'Registrar expedición':'Registrar recogida',()=>change('fulfill')));
  }
  card.append(actions);if(adminMode&&window.BestCashBilling)window.BestCashBilling.order(card,o);return card;
 }
 async function loadAccount(){
  const result=await request('account');if(window.BestCashBilling)await window.BestCashBilling.account(result);viewerVip=Boolean(result.user.vip);document.querySelector('#account-auth').hidden=true;document.querySelector('#account-dashboard').hidden=false;document.querySelector('#account-name').textContent=result.user.name;document.querySelector('#account-kind').textContent=result.user.vip?'CLIENTE VIP':'CLIENTE NORMAL';document.querySelector('#admin-link').hidden=result.user.role!=='admin';const list=document.querySelector('#account-orders');list.replaceChildren(...result.orders.map(o=>orderCard(o)));if(!result.orders.length)list.append(node('p','Todavía no tienes pedidos o presupuestos.'));const messages=document.querySelector('#account-messages');messages.replaceChildren(...result.messages.map(m=>node('p',`${m.order_id} · ${m.text}`)));}
 if(login){loadAccount().catch(()=>{});document.querySelector('#account-refresh').addEventListener('click',()=>loadAccount().catch(e=>report(e.message)));document.querySelector('#account-logout').addEventListener('click',async()=>{await request('logout',{});location.reload();});}
 const checkout=document.querySelector('#checkout-form');
 if(checkout){
  let requestKey=crypto.randomUUID(),verified=null;const status=document.querySelector('#checkout-status'),create=document.querySelector('#checkout-create'),estimate=document.querySelector('#checkout-estimate');
  if(checkout.dataset.mode==='quote')checkout.elements.mode.value='quote';
  try{const saved=JSON.parse(localStorage.getItem('bestcash-live-delivery-v1')||'{}');if(['pickup','shipping','own-carrier'].includes(saved.mode))checkout.elements.delivery.value=saved.mode;checkout.elements.postcode.value=saved.postcode||'';}catch{}
  const values=()=>{let codes=[];try{codes=JSON.parse(localStorage.getItem('bestcash-storefront-live-cart-v1')||'[]');}catch{}const lot=new URLSearchParams(location.search).get('lote');if(lot&&checkout.dataset.mode==='quote')codes=[lot];return {codes,mode:checkout.elements.mode.value,delivery:checkout.elements.delivery.value,postcode:checkout.elements.postcode.value,address:checkout.elements.address.value};};
  const invalidate=()=>{verified=null;create.disabled=true;document.querySelector('#checkout-summary').replaceChildren();const ship=checkout.elements.delivery.value==='shipping';checkout.elements.postcode.required=ship;checkout.elements.address.required=ship;checkout.elements.postcode.closest('label').hidden=!ship;checkout.elements.address.closest('label').hidden=!ship;};
  checkout.addEventListener('input',event=>{if(event.target.name!=='consent')invalidate();});invalidate();
  document.querySelectorAll('#cart-items').forEach(el=>new MutationObserver(invalidate).observe(el,{childList:true,subtree:true}));
  request('account').then(data=>{document.querySelector('#checkout-user').textContent=`${data.user.name} · ${data.user.vip?'VIP':'Cliente normal'}`;checkout.querySelector('option[value=vip]').disabled=!data.user.vip;checkout.querySelector('option[value=deposit]').textContent=`Reservar con señal del ${data.settings.deposit_percent} %`;}).catch(()=>{const target=document.querySelector('#checkout-user');target.replaceChildren(node('span','Necesitas acceder a tu cuenta para continuar. '));const a=node('a','Entrar o crear cuenta');a.href=base+'mi-cuenta/';target.append(a);});
  estimate.addEventListener('click',async()=>{estimate.disabled=true;try{const input=values();const result=await request('estimate',input);verified=JSON.stringify(input);document.querySelector('#checkout-summary').replaceChildren(breakdown(result),node('p',input.mode==='deposit'?`A pagar ahora: ${money(result.deposit)}. Resto: ${money(result.total-result.deposit)}.`:input.mode==='vip'?'Reserva sin señal, sin fecha de vencimiento.':input.mode==='quote'?'Presupuesto sin bloqueo de mercancía.':`A pagar: ${money(result.total)}.`));create.disabled=false;report('',status);}catch(error){invalidate();report(error.message,status);}finally{estimate.disabled=false;}});
  checkout.addEventListener('submit',async event=>{event.preventDefault();create.disabled=true;try{const data=values();if(verified!==JSON.stringify(data))throw Error('Vuelve a calcular el desglose antes de confirmar.');const result=await request('orders',{...data,request_key:requestKey,consent:checkout.elements.consent.checked});requestKey=crypto.randomUUID();location.assign(base+'mi-cuenta/?pedido='+encodeURIComponent(result.id));}catch(error){report(error.message,status);create.disabled=false;}});
 }
 const admin=document.querySelector('#admin-dashboard');
 async function loadAdmin(){
  const data=await request('admin');await publicReady;if(window.BestCashBilling)await window.BestCashBilling.admin(data);document.querySelector('#admin-auth').textContent='Acceso autorizado · Administración de pruebas';admin.hidden=false;
  const form=document.querySelector('#settings-form');for(const [key,value] of Object.entries(data.settings))if(form.elements[key])form.elements[key].value=String(value);
  document.querySelector('#rates-form').elements.enabled.checked=data.rates.enabled;document.querySelector('#rates-form').elements.rates.value=data.rates.rates.map(r=>`${r.prefix||'*'}; ${r.zone}; ${(r.amount_cents/100).toFixed(2)}; ${r.tax_included?'sí':'no'}`).join('\n');
  const users=document.querySelector('#admin-users');users.replaceChildren();for(const u of data.users){const row=node('div','','admin-user');row.append(node('span',`${u.name} · ${u.email} · ${u.vip?'VIP':'Normal'}`),button(u.vip?'Retirar VIP':'Autorizar VIP',async()=>{await request('admin/action',{action:'vip',user_id:u.id,vip:!u.vip,reason:u.vip?'Revocación VIP desde administración':'Autorización VIP desde administración'});await loadAdmin();}));users.append(row);}
  const orders=document.querySelector('#admin-orders');orders.replaceChildren(...data.orders.map(o=>orderCard(o,true)));if(!data.orders.length)orders.append(node('p','No hay pedidos de prueba.'));
  document.querySelector('#admin-audit').replaceChildren(...data.audit.map(a=>node('p',`${date(a.created)} · ${a.action} · ${a.target} · ${a.detail}`)));
 }
 if(admin){
  loadAdmin().catch(error=>{const p=document.querySelector('#admin-auth');p.textContent=error.message+' ';const a=node('a','Acceder a mi cuenta');a.href=base+'mi-cuenta/';p.append(a);});document.querySelector('#admin-refresh').addEventListener('click',()=>loadAdmin().catch(e=>report(e.message)));
  document.querySelector('#settings-form').addEventListener('submit',async e=>{e.preventDefault();try{const values={};for(const el of e.target.elements)if(el.name)values[el.name]=el.name==='prices_include_vat'?el.value==='true':Number(el.value);await request('admin/settings',values);await loadAdmin();report('Reglas guardadas.');}catch(error){report(error.message);}});
  document.querySelector('#rates-form').addEventListener('submit',async e=>{e.preventDefault();try{const rows=e.target.elements.rates.value.trim();const rates=rows?rows.split('\n').map(line=>{const p=line.split(';').map(x=>x.trim());if(p.length!==4||!p[2]||!Number.isFinite(Number(p[2].replace(',','.')))||!['sí','si','no'].includes(p[3].toLowerCase()))throw Error('Revisa el formato de la tabla.');return {prefix:p[0]==='*'?'':p[0],zone:p[1],amount_cents:Math.round(Number(p[2].replace(',','.'))*100),tax_included:p[3].toLowerCase()!=='no'};}):[];await request('admin/rates',{enabled:e.target.elements.enabled.checked,provisional:true,message:'Tarifa pendiente de confirmar.',rates});await loadAdmin();report('Transporte guardado.');}catch(error){report(error.message);}});
  document.querySelector('#external-sale-form').addEventListener('submit',async e=>{e.preventDefault();try{await request('admin/action',{action:'external_sale',code:e.target.elements.code.value.trim(),reason:e.target.elements.reason.value});await loadAdmin();report('Venta externa de prueba registrada.');e.target.reset();}catch(error){report(error.message);}});
 }
})();
