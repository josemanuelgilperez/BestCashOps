'use strict';
(() => {
 const base=document.body.dataset.base;
 const money=n=>new Intl.NumberFormat('es-ES',{style:'currency',currency:'EUR'}).format(n);
 const percent=n=>new Intl.NumberFormat('es-ES',{maximumFractionDigits:1}).format(n)+' %';
 const node=(tag,value,cls)=>{const el=document.createElement(tag);el.textContent=value;if(cls)el.className=cls;return el;};
 const dialog=document.querySelector('#photo-dialog');
 const photos=[...document.querySelectorAll('.zoom-photo')];let current=0,opener;
 const large=document.querySelector('#photo-large'),stage=document.querySelector('.photo-stage'),zoom=document.querySelector('#photo-zoom');
 const resetZoom=()=>{stage.classList.remove('zoomed');zoom.textContent='Ampliar +';zoom.setAttribute('aria-pressed','false');stage.scrollTop=stage.scrollLeft=0;};
 const showPhoto=index=>{
  current=(index+photos.length)%photos.length;const anchor=photos[current];const thumb=anchor.querySelector('img');const row=anchor.closest('tr');const title=row?.cells[2]?.textContent.trim()||thumb.alt||'Imagen del producto';
  document.querySelector('#photo-title').textContent=title;large.alt=title;document.querySelector('#photo-error').hidden=true;large.hidden=false;large.src=anchor.href;document.querySelector('#photo-original').href=anchor.href;document.querySelector('#photo-position').textContent=`${current+1} / ${photos.length}`;resetZoom();
  for(const id of ['photo-prev','photo-next'])document.getElementById(id).disabled=photos.length<2;
 };
 photos.forEach((anchor,index)=>anchor.addEventListener('click',event=>{if(event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;event.preventDefault();opener=anchor;showPhoto(index);dialog.showModal();}));
 if(dialog){
  large.addEventListener('error',()=>{large.hidden=true;document.querySelector('#photo-error').hidden=false;});
  document.querySelector('#photo-prev').addEventListener('click',()=>showPhoto(current-1));document.querySelector('#photo-next').addEventListener('click',()=>showPhoto(current+1));
  zoom.addEventListener('click',()=>{const on=stage.classList.toggle('zoomed');zoom.setAttribute('aria-pressed',String(on));zoom.textContent=on?'Ajustar imagen −':'Ampliar +';});
  large.addEventListener('click',()=>zoom.click());
  dialog.querySelector('.dialog-close').addEventListener('click',()=>dialog.close());
  dialog.addEventListener('keydown',e=>{if(e.key==='ArrowRight'){e.preventDefault();showPhoto(current+1);}if(e.key==='ArrowLeft'){e.preventDefault();showPhoto(current-1);}});
  dialog.addEventListener('close',()=>{large.removeAttribute('src');opener?.focus();});
  dialog.addEventListener('click',event=>{const r=dialog.getBoundingClientRect();if(event.target===dialog&&(event.clientX<r.left||event.clientX>r.right||event.clientY<r.top||event.clientY>r.bottom))dialog.close();});
 }
 const checks=[...document.querySelectorAll('[data-guide-check]')];
 checks.forEach(c=>c.addEventListener('change',()=>{document.querySelector('#guide-progress').textContent=`${checks.filter(x=>x.checked).length} de ${checks.length} comprobaciones`;}));
 const margin=document.querySelector('#margin-form');
 if(margin){
  const select=document.querySelector('#margin-lot'),out=document.querySelector('#margin-results');let lots=[];
  const recalc=()=>{
   if(!margin.checkValidity()){out.replaceChildren(node('p','Introduce un coste y unos ingresos válidos. Los importes deben ser positivos o cero y la comisión entre 0 y 100 %.'));return;}
   const v=Object.fromEntries(['purchase','revenue','transport','preparation','other','fees'].map(k=>[k,Number(margin.elements[k].value)]));
   const fixed=v.purchase+v.transport+v.preparation+v.other,commission=v.revenue*v.fees/100,total=fixed+commission,result=v.revenue-total;
   const list=document.createElement('dl');
   for(const [title,value] of [['Ingresos previstos',money(v.revenue)],['Coste total estimado',money(total)],['Comisiones incluidas',money(commission)],['Resultado estimado',money(result)],['Margen sobre ventas',v.revenue>0?percent(result/v.revenue*100):'No calculable sin ingresos'],['Rentabilidad sobre coste',total>0?percent(result/total*100):'No calculable sin costes'],['Ventas para cubrir costes',v.fees<100?money(fixed/(1-v.fees/100)):'No calculable con comisión del 100 %']]){list.append(node('dt',title),node('dd',value,title==='Resultado estimado'?(result<0?'result-negative':'result-positive'):''));}
   out.replaceChildren(node('p',result<0?'Tu previsión produce pérdidas. Revisa los ingresos y costes.':'Resultado orientativo con los datos que has introducido.',result<0?'result-negative':'muted'),list);
   const scenarios=node('div','','margin-scenarios');scenarios.append(node('h3','Compara tres escenarios'));
   for(const [label,multiplier] of [['Ingresos −20 %',.8],['Tu previsión',1],['Ingresos +20 %',1.2]]){const revenue=v.revenue*multiplier;const value=revenue*(1-v.fees/100)-fixed;const card=node('article','');card.append(node('span',label),node('strong',money(value),value<0?'result-negative':'result-positive'),node('small','Resultado estimado'));scenarios.append(card);}out.append(scenarios);
  };
  margin.addEventListener('submit',event=>{event.preventDefault();recalc();});
  margin.addEventListener('input',()=>{if(margin.elements.purchase.value!==''&&margin.elements.revenue.value!=='')recalc();});
  margin.addEventListener('reset',()=>{setTimeout(()=>{document.querySelector('#margin-source').textContent='Introduce todos los importes con el mismo criterio de IVA.';out.replaceChildren(node('p','Introduce el coste de la mercancía y tus ingresos previstos.'));},0);});
  select.addEventListener('change',()=>{const lot=lots.find(p=>p.code===select.value);if(!lot)return; margin.elements.purchase.value=lot.precio_final;document.querySelector('#margin-source').textContent=`${lot.code} · ${lot.total_units} artículos · PVP de referencia ${money(lot.pvp_total)}. Coste importado sin IVA (21 %). El PVP no se usa como ingreso previsto.`;if(margin.elements.revenue.value!=='')recalc();});
  fetch(base+'assets/catalog.json').then(r=>{if(!r.ok)throw Error();return r.json();}).then(data=>{lots=data;for(const lot of lots){const option=node('option',`${lot.code} · ${lot.name} · ${money(lot.precio_final)}`);option.value=lot.code;select.append(option);}const selected=new URLSearchParams(location.search).get('lote');if(lots.some(p=>p.code===selected)){select.value=selected;select.dispatchEvent(new Event('change'));}}).catch(()=>{document.querySelector('#margin-source').textContent='No se ha cargado el catálogo. Puedes introducir el coste manualmente.';});
 }
 const form=document.querySelector('#alerts-form');
 if(form){
  const status=document.querySelector('#alerts-status'),inbox=document.querySelector('#alerts-inbox');let token='';try{token=localStorage.getItem('bestcash-preview-alert-token')||'';}catch{}
  const api=async(action,data={})=>{const response=await fetch(base+'api/alerts/'+action,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({...data,token})});const result=await response.json();if(!response.ok)throw Error(result.error||'No se ha podido completar la solicitud.');return result;};
  const render=data=>{
   inbox.replaceChildren();document.querySelector('#alerts-confirm').hidden=data.state!=='pending';document.querySelector('#alerts-sample').hidden=data.state!=='active';document.querySelector('#alerts-unsubscribe').hidden=!['pending','active'].includes(data.state);
   if(!data.state){inbox.append(node('p','Todavía no hay una suscripción en este navegador.'));return;}
   inbox.append(node('p',data.state==='active'?'Suscripción de prueba confirmada':'Pendiente de confirmación','subscription-state'));
   form.elements.email.value=data.email;form.querySelectorAll('[name=categories]').forEach(c=>c.checked=data.categories.includes(c.value));form.elements.consent.checked=true;
   for(const message of data.messages){const article=node('article','','alert-message');article.append(node('span',message.demo?'MENSAJE DE EJEMPLO · NO ENVIADO':'AVISO DE PRUEBA · NO ENVIADO','eyebrow'),node('h3',message.title),node('p',message.text));for(const lot of message.lots||[]){const a=node('a',`${lot.code} · ${lot.name}`);a.href=base+'lotes/'+encodeURIComponent(lot.code)+'.html';article.append(a);}inbox.append(article);}
  };
  form.addEventListener('submit',async event=>{event.preventDefault();const button=form.querySelector('button[type=submit]');button.disabled=true;try{const result=await api('subscribe',{email:form.elements.email.value,categories:[...form.querySelectorAll('[name=categories]:checked')].map(c=>c.value),consent:form.elements.consent.checked});token=result.token;try{localStorage.setItem('bestcash-preview-alert-token',token);}catch{}render(result);status.textContent='Solicitud guardada en pruebas. Confírmala en la bandeja para activar los avisos. No se ha enviado ningún correo.';}catch(error){status.textContent=error.message;}finally{button.disabled=false;}});
  for(const [id,action] of [['alerts-confirm','confirm'],['alerts-sample','sample'],['alerts-unsubscribe','unsubscribe']])document.getElementById(id).addEventListener('click',async event=>{event.target.disabled=true;try{const result=await api(action);render(result);if(action==='unsubscribe'){token='';try{localStorage.removeItem('bestcash-preview-alert-token');}catch{}form.reset();status.textContent='Suscripción eliminada. Se han borrado tus datos y avisos.';}else status.textContent=action==='confirm'?'Suscripción de prueba activa. Puedes actualizar tus categorías usando el formulario.':'Aviso de ejemplo añadido a tu bandeja.';}catch(error){status.textContent=error.message;}finally{event.target.disabled=false;}});
  if(token)api('status').then(render).catch(()=>{status.textContent='No se ha recuperado la suscripción. Puedes volver a probar el alta.';});
 }
})();
