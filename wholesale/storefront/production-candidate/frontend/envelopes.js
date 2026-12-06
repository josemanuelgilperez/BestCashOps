'use strict';
(() => {
 const api=document.body.dataset.api+'admin/envelopes',el=(tag,text='',cls='')=>{const e=document.createElement(tag);e.textContent=text;e.className=cls;return e;};
 const money=c=>new Intl.NumberFormat('es-ES',{style:'currency',currency:'EUR'}).format(c/100),unit=v=>Number(v).toLocaleString('es-ES',{minimumFractionDigits:2,maximumFractionDigits:4})+' €',date=n=>new Date(n*1000).toLocaleString('es-ES',{timeZone:'Europe/Madrid'});
 const typeLabel=t=>t==='A'?'Tipo A · sobres grandes':t==='B'?'Tipo B · sobres pequeños':'Histórico · sin filtro de tipo';
 let host,output,results,history,counts,current;
 const inventoryView=new URLSearchParams(location.search).get('vista')==='disponibles';
 async function req(path='',data){const r=await fetch(api+path,{credentials:'include',...(data===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)})});const d=await r.json();if(!r.ok)throw Error(d.error||'No se ha completado la operación.');return d;}
 function button(label,fn){const b=el('button',label,'button secondary');b.type='button';b.onclick=async()=>{b.disabled=true;output.textContent='';try{await fn();}catch(e){output.textContent=e.message;}finally{b.disabled=false;}};return b;}
 function customerDocument(saved){
  const doc=el('article');doc.append(el('h1','BestCash · Propuestas de sobres'),el('p',saved.id+' · '+date(saved.created)+' · '+typeLabel(saved.payload.envelope_type)),el('p',`Objetivo: ${saved.payload.quantity} sobres · ${unit(saved.payload.unit_price)} por sobre, sin IVA.`),el('p','Propuestas válidas durante 7 días desde su creación original, sujetas a disponibilidad al confirmar. Transporte no incluido.'));
  for(const p of saved.payload.proposals.filter(p=>!(saved.invalid_alternatives||[]).includes(p.index))){const s=el('section');s.append(el('h2',`Alternativa ${p.index+1} · ${p.group==='profit'?'Mayor beneficio':p.group==='ideal'?'Precio ideal':'Mismo presupuesto, distinta cantidad'}`),el('p',p.items.map(i=>i.code+' ('+i.packets+' sobres)').join(' · ')),el('p',`${p.packets} sobres · ${unit(p.unit_price)}/sobre · Diferencia de cantidad: ${p.quantity_difference>0?'+':''}${p.quantity_difference}`),el('p',`Variación del precio por sobre: ${Number(p.price_difference_percent).toFixed(2)} %`),el('p',`Mercancía: ${money(p.net)} + IVA (21 %): ${money(Math.floor((p.net*21+50)/100))} = ${money(p.net+Math.floor((p.net*21+50)/100))}`));doc.append(s);}
  const blob=new Blob(['<!doctype html><html lang="es"><meta charset="utf-8"><title>Propuestas BestCash</title><style>body{font:16px system-ui;max-width:900px;margin:40px auto;padding:20px;color:#153b55}section{border-top:2px solid #0078be;padding:14px 0;break-inside:avoid}h1{color:#0078be}@media print{body{margin:0}}</style>'+doc.outerHTML+'</html>'],{type:'text/html;charset=utf-8'}),url=URL.createObjectURL(blob),a=el('a');a.href=url;a.download=saved.id+'-cliente.html';a.click();setTimeout(()=>URL.revokeObjectURL(url),10000);
 }
 async function remove(saved){
  if(!window.confirm(`¿Borrar el cálculo ${saved.id} y todas sus alternativas?${saved.draft_id?' También se eliminará su borrador sin confirmar.':''}`))return;
  await req('/delete',{id:saved.id});if(current?.id===saved.id){current=null;results.replaceChildren();history.hidden=false;const manual=document.querySelector('#manual-host');if(manual)manual.hidden=true;}await refresh();output.textContent='Cálculo borrado.';
 }
 function render(saved){current=saved;history.hidden=true;results.replaceChildren(el('h2',saved.id),el('p',typeLabel(saved.payload.envelope_type),'notice'),el('p',`Creado por ${saved.author} · ${date(saved.original_created||saved.created)}. Calcular no aparta mercancía.`));
  if(saved.invalid_alternatives?.length)results.append(el('p','Se han retirado '+saved.invalid_alternatives.length+' alternativas porque contienen pallets vendidos.','notice'));
  const actions=el('div','','envelope-actions');results.append(actions);actions.append(button('Ver cálculos guardados',()=>{current=null;results.replaceChildren();history.hidden=false;const manual=document.querySelector('#manual-host');if(manual)manual.hidden=true;}),...(!saved.needs_cost_recalculation?[button('Descargar propuestas',()=>customerDocument(saved))]:[]));
  if(!saved.archived&&!saved.order_id)actions.append(button('Borrar cálculo',()=>remove(saved)));
  if(saved.needs_cost_recalculation)results.append(el('p','Este cálculo histórico utiliza costes anteriores. Para obtener nuevas propuestas, utiliza el formulario Calcular.','notice'));
  if(saved.payload.ranking!=='gross_profit_total')results.append(el('p','Cálculo anterior: conserva sus condiciones originales. Utiliza el formulario Calcular para obtener nuevas propuestas con las condiciones actuales.','notice'));
  if(saved.order_id){const a=el('a','Ver reserva '+saved.order_id,'button primary');a.href=document.body.dataset.base+'administracion/pedidos/#pedido-'+saved.order_id;actions.append(a);}
  for(const [group,label] of (saved.payload.ranking==='gross_profit_total'?[['profit','Propuestas ordenadas por mayor beneficio bruto total']]:[['ideal','Precio ideal del cliente'],['budget','Alternativas manteniendo el presupuesto total ideal']])){
   const proposals=saved.payload.proposals.filter(p=>p.group===group&&!(saved.invalid_alternatives||[]).includes(p.index));results.append(el('h3',`${label} · ${proposals.length} propuestas`));const grid=el('div','','envelope-grid');results.append(grid);results.append(el('p','Costes y beneficio solo para administración. El beneficio bruto no incluye gastos generales ni transporte.','envelope-secondary'));
   if(!proposals.length)grid.append(el('p','No hay configuraciones distintas con beneficio positivo dentro de estas condiciones.'));
   for(const p of proposals){const card=el('article','','envelope-card'),perUnit=c=>(c/p.packets/100).toLocaleString('es-ES',{minimumFractionDigits:4,maximumFractionDigits:4})+' €/ud';
    card.append(el('h4',`Alternativa ${p.index+1}`),el('p',`Objetivo: ${saved.payload.quantity} sobres a ${unit(saved.payload.unit_price)}/ud`,'envelope-objective'));
    const pallets=el('ul','','envelope-pallets');for(const i of p.items)pallets.append(el('li',`${i.code}: ${i.packets} sobres`));card.append(pallets);
    const metrics=el('div','','envelope-metrics');metrics.append(el('strong',`Total: ${p.packets} sobres`),el('p',`Coste total: ${money(p.cost)} / ${perUnit(p.cost)}`),el('p',`Beneficio bruto: ${money(p.profit)} / ${perUnit(p.profit)}`,'envelope-profit'));card.append(metrics,el('p',`Valor de la mercancía: ${money(p.pvp)}.`,'envelope-value'));
    card.append(el('p',`Venta: ${money(p.net)} · ${unit(p.unit_price)}/ud, sin IVA`,'envelope-secondary'),el('p',`Desviación: ${p.quantity_difference>=0?'+':''}${p.quantity_difference} sobres · Precio: ${Number(p.price_difference_percent).toLocaleString('es-ES',{maximumFractionDigits:2})} %`,'envelope-secondary'));
    if(!saved.needs_cost_recalculation&&!saved.archived&&!saved.order_id&&(saved.chosen===null||saved.chosen===p.index))card.append(button(saved.chosen===p.index?'Continuar reserva de esta alternativa':'El cliente elige esta · Preparar reserva',async()=>{const selected=await req('/select',{id:saved.id,index:p.index});render(selected);await window.BestCashManual.openEnvelope(selected);}));
    grid.append(card);
   }
  }
 }
 function inventoryLink(){const a=el('a','Ver tabla de sobres disponibles','button secondary');a.href=document.body.dataset.base+'administracion/sobres/?vista=disponibles';return a;}
 async function showInventory(){
  host.replaceChildren();output=el('output');output.setAttribute('role','status');host.append(output);output.textContent='Consultando disponibilidad…';
  try{
   const data=await req('/available');output.textContent='';
   const actions=el('nav','','envelope-actions'),back=el('a','Volver a calcular propuestas','button secondary');back.href=document.body.dataset.base+'administracion/sobres/';actions.append(back,button('Actualizar tabla',showInventory));
   const heading=el('h2','Sobres disponibles'),summary=el('p'),stamp=el('p',`Disponibilidad consultada: ${date(data.checked_at)}. Importes de coste sin IVA. El PVP Amz es el valor de referencia de la mercancía.`,'envelope-secondary');
   const filters=el('div','','envelope-table-filters'),label=el('label','Buscar pallet'),search=el('input');search.type='search';search.placeholder='Código de pallet';label.append(search);
   filters.append(label,el('p','Pulsa una cabecera para ordenar; vuelve a pulsar para invertir el orden.','envelope-secondary'));
   const wrap=el('div','','envelope-table-scroll');wrap.tabIndex=0;wrap.setAttribute('role','region');wrap.setAttribute('aria-label','Tabla de pallets de sobres disponibles');
   const table=el('table','','envelope-stock-table'),caption=el('caption','Pallets de sobres disponibles · datos internos'),thead=el('thead'),tr=el('tr'),body=el('tbody'),foot=el('tfoot');
   const columns=[['code','Pallet'],['packets','Sobres'],['units','Artículos'],['cost','Coste'],['unit_cost','Coste / sobre'],['pvp','PVP Amz'],['updated_at','Actualización sobres']];
   let sortKey='code',direction=1;const headers=[];
   for(const [key,text] of columns){const th=el('th');th.scope='col';const control=el('button',text,'envelope-sort');control.type='button';control.onclick=()=>{direction=sortKey===key?-direction:1;sortKey=key;draw();};th.append(control);headers.push({key,text,th,control});tr.append(th);}thead.append(tr);table.append(caption,thead,body,foot);wrap.append(table);
   const sortValue=(r,key)=>key==='unit_cost'?(r.cost===null||!r.packets?null:r.cost/r.packets):key==='updated_at'?(r.updated_at?Date.parse(r.updated_at.replace(' ','T')+'Z'):null):r[key];
   function compare(a,b){const x=sortValue(a,sortKey),y=sortValue(b,sortKey),absent=v=>v===null||v===undefined||(typeof v==='number'&&!Number.isFinite(v));if(absent(x)||absent(y))return absent(x)?(absent(y)?a.code.localeCompare(b.code):1):-1;const diff=typeof x==='number'?x-y:String(x).localeCompare(String(y),'es',{numeric:true});return direction*diff||a.code.localeCompare(b.code);}
   const amount=v=>v===null?'—':money(v),per=(v,n)=>v===null||!n?'—':(v/n/100).toLocaleString('es-ES',{minimumFractionDigits:4,maximumFractionDigits:4})+' €';
   function draw(){
    const query=search.value.trim().toLocaleLowerCase('es');const rows=data.items.filter(r=>r.code.toLocaleLowerCase('es').includes(query)).sort(compare);
    for(const h of headers){const active=h.key===sortKey;h.th.setAttribute('aria-sort',active?(direction===1?'ascending':'descending'):'none');h.control.textContent=h.text+(active?(direction===1?' ↑':' ↓'):' ↕');h.control.setAttribute('aria-label',h.text+': ordenar '+(active&&direction===1?'descendente':'ascendente'));}
    body.replaceChildren();foot.replaceChildren();const sum=k=>rows.reduce((n,r)=>n+(r[k]||0),0),packets=sum('packets');
    summary.textContent=`${rows.length} de ${data.items.length} pallets · ${packets.toLocaleString('es-ES')} sobres con cantidad conocida · ${rows.filter(r=>r.calculable).length} aptos para calcular.`;
    for(const r of rows){const row=el('tr');let updated='—';if(r.updated_at){const dt=new Date(r.updated_at.replace(' ','T')+'Z');updated=Number.isNaN(dt.getTime())?r.updated_at:dt.toLocaleString('es-ES',{timeZone:'Europe/Madrid'});}
     for(const value of [r.code,r.packets===null?'Pendiente':r.packets.toLocaleString('es-ES'),r.units.toLocaleString('es-ES'),amount(r.cost),per(r.cost,r.packets),amount(r.pvp),updated])row.append(el('td',value));body.append(row);}
    if(!rows.length){const row=el('tr'),td=el('td','No hay pallets disponibles que coincidan.');td.colSpan=columns.length;row.append(td);body.append(row);}
    const total=el('tr');for(const value of ['Total mostrado',packets.toLocaleString('es-ES'),sum('units').toLocaleString('es-ES'),rows.some(r=>r.cost===null)?'Incompleto':money(sum('cost')),rows.some(r=>r.cost===null||!r.packets)?'—':per(sum('cost'),packets),rows.some(r=>r.pvp===null)?'Incompleto':money(sum('pvp')),''])total.append(el('td',value));foot.append(total);
   }
   search.oninput=draw;host.append(actions,heading,summary,stamp,filters,wrap);draw();
  }catch(e){output.textContent=e.message;host.append(button('Reintentar',showInventory));}
 }
 async function refresh(){const data=await req();counts.replaceChildren(el('p',`${data.available} pallets disponibles con datos · ${data.packets.toLocaleString('es-ES')} sobres. Se excluyen vendidos, reservados y bloqueados por otros pedidos.`));
  counts.append(el('p',`Tipo A: ${data.by_type?.A||0} pallets · Tipo B: ${data.by_type?.B||0} pallets. Sin tipo identificado: ${data.unclassified||0} (excluidos de los nuevos cálculos).`));
  const links=el('div','','envelope-actions');links.append(inventoryLink());counts.append(links);
  const missing=el('details');missing.append(el('summary',`Falta información en ${data.missing.length} pallets`));for(const r of data.missing)missing.append(el('p',r.code+' · '+r.status+(r.available?' · Pendiente para calcular':'')));if(data.missing.length)counts.append(missing);
  history.replaceChildren(el('h2','Propuestas guardadas'),el('p','Los cálculos sin reserva se retiran automáticamente a los 7 días de su creación original. Las alternativas con pallets vendidos dejan de mostrarse.','envelope-secondary'));for(const r of data.saved){const row=el('div','','envelope-history');row.append(el('span',r.id+' · '+typeLabel(r.envelope_type)+' · '+r.author+' · '+date(r.original_created||r.created)+(r.order_id?' · '+r.order_id:'')));const actions=el('div','','envelope-actions');actions.append(button('Abrir',async()=>render(await req('/read',{id:r.id}))));if(!r.order_id)actions.append(button('Borrar cálculo',()=>remove(r)));row.append(actions);history.append(row);}
 }
 async function mount(){if(inventoryView){host=document.querySelector('#envelopes-host');await showInventory();return;}if(host){await refresh();if(current)render(await req('/read',{id:current.id}));return;}
  host=document.querySelector('#envelopes-host');output=el('output');output.setAttribute('role','status');counts=el('section','','commerce-panel');results=el('section');history=el('section','','commerce-panel');
  const form=el('form','','commerce-panel envelope-inputs');form.append(el('p','Hasta cuatro propuestas, ordenadas por mayor beneficio bruto total. Se mantiene el precio ideal por sobre y se admite una cantidad entre el 90 % y el 110 % de la solicitada (por ejemplo, entre 450 y 550 para un objetivo de 500).'));
  const typeField=el('label','Tipo de sobres'),typeSelect=el('select');typeSelect.name='envelope_type';typeSelect.required=true;for(const [value,label] of [['','Selecciona tipo…'],['A','Tipo A · sobres grandes'],['B','Tipo B · sobres pequeños']]){const option=el('option',label);option.value=value;typeSelect.append(option);}typeField.append(typeSelect);form.append(typeField);
  for(const [name,label,step,max] of [['quantity','Cantidad ideal de sobres','1','20000'],['unit_price','Precio ideal por sobre, sin IVA (€)','0.0001','1000']]){const l=el('label',label),i=el('input');i.type='number';i.name=name;i.required=true;i.step=step;i.min=step;i.max=max;l.append(i);form.append(l);}
  const submit=el('button','Calcular','button primary');submit.type='submit';form.append(submit);form.onsubmit=async e=>{e.preventDefault();submit.disabled=true;output.textContent='Calculando configuraciones con la disponibilidad actual…';try{const result=await req('/calculate',{envelope_type:form.elements.envelope_type.value,quantity:Number(form.elements.quantity.value),unit_price:form.elements.unit_price.value});render(result);await refresh();output.textContent='Propuestas guardadas. Todavía no hay pallets reservados.';}catch(e){output.textContent=e.message;}finally{submit.disabled=false;}};
  host.append(counts,form,output,results,history);await refresh();
 }
 window.BestCashEnvelopes={mount};
})();
