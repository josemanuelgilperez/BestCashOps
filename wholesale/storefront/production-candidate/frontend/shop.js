'use strict';
(() => {
 const base=document.body.dataset.base;
 const key='bestcash-storefront-live-cart-v1';
 let catalog=[];
 let cart=[];
 try { const stored=JSON.parse(localStorage.getItem(key)||'[]'); if(Array.isArray(stored))cart=[...new Set(stored.filter(x=>typeof x==='string'))]; } catch {}
 const money=n=>new Intl.NumberFormat('es-ES',{style:'currency',currency:'EUR'}).format(n);
 const gross=n=>Math.round((n*121)+Number.EPSILON)/100;
 const text=(tag,value,cls)=>{const el=document.createElement(tag);el.textContent=value;if(cls)el.className=cls;return el;};
 const toast=message=>{const el=document.querySelector('#toast');el.textContent=message;el.classList.add('visible');clearTimeout(toast.timer);toast.timer=setTimeout(()=>el.classList.remove('visible'),5000);};
 const track=()=>fetch(document.body.dataset.api+'assistance/cart',{method:'POST',credentials:'include',headers:{'Content-Type':'application/json'},body:JSON.stringify({codes:cart})}).catch(()=>{});
 const count=()=>document.querySelectorAll('[data-cart-count]').forEach(el=>el.textContent=cart.length);
 const save=()=>{try {localStorage.setItem(key,JSON.stringify(cart));}catch {toast('No se puede guardar el carrito en este navegador.');}count();};
 const link=(path,label)=>{const el=text('a',label);el.href=base+path;return el;};
 const render=()=>{
  const items=catalog.filter(p=>cart.includes(p.code)&&window.BestCashAvailability?.[p.code]!=='hidden');
  const target=document.querySelector('#cart-items');
  if(target){
   target.replaceChildren();
   if(!items.length){const empty=text('div','','cart-empty');empty.append(text('h2','Tu carrito está vacío'),text('p','Explora el catálogo y añade los lotes que te interesen.'),link('lotes/index.html','Explorar lotes →'));target.append(empty);}
   for(const p of items){const row=text('article','','cart-item');if(p.images[0]){const im=document.createElement('img');im.src=p.images[0];im.alt='Referencia del contenido';row.append(im);}const info=text('div','');info.append(link('lotes/'+p.code+'.html',p.name),text('p',p.code+' · '+(p.content_text||(p.total_units+' artículos'))));const comparison=text('p','PVP de referencia '+money(p.pvp_total||0),'cart-pvp');if(p.saving_percent){comparison.append(text('span',' · −'+p.saving_percent+' %','cart-saving'));}info.append(comparison);const remove=text('button','Eliminar');remove.type='button';remove.setAttribute('aria-label','Eliminar '+p.code);remove.addEventListener('click',()=>{cart=cart.filter(c=>c!==p.code);save();track();render();});row.append(info,text('strong',money(gross(p.precio_final))+' IVA incluido'),remove);target.append(row);}
   document.querySelector('#cart-total').textContent=money(items.reduce((sum,p)=>sum+gross(p.precio_final),0));
  }
  const quote=document.querySelector('#quote-selection');
  if(quote){const code=new URLSearchParams(location.search).get('lote');const selected=code?catalog.filter(p=>p.code===code&&window.BestCashAvailability?.[p.code]!=='hidden'):items;quote.replaceChildren();if(!selected.length)quote.append(text('p','Selecciona primero los lotes que te interesen.'));for(const p of selected)quote.append(text('p',p.code+' — '+p.name+' · '+money(gross(p.precio_final))+' IVA incluido'));}
 };
 document.addEventListener('bestcash:availability',()=>{cart=cart.filter(code=>window.BestCashAvailability?.[code]!=='hidden');save();render();});
 count();
 document.querySelectorAll('[data-add]').forEach(button=>{button.disabled=true;button.addEventListener('click',()=>{const code=button.dataset.add;const product=catalog.find(p=>p.code===code);if(!product||product.status!=='Disponible'||(window.BestCashAvailability&&window.BestCashAvailability[code]!=='available'))return toast('Este lote no está disponible actualmente.');if(cart.includes(code))return toast('Este lote ya está en tu carrito.');cart.push(code);save();track();toast('Lote añadido al carrito. Se reservará al confirmar el pedido.');});});
 fetch(base+'assets/catalog.json').then(r=>{if(!r.ok)throw Error('catalog');return r.json();}).then(data=>{catalog=data;window.bestcashCatalogReady=true;const valid=new Set(catalog.filter(p=>p.status==='Disponible').map(p=>p.code));cart=cart.filter(c=>valid.has(c));save();render();document.querySelectorAll('[data-add]').forEach(b=>b.disabled=!window.BestCashAvailability||window.BestCashAvailability[b.dataset.add]!=='available');}).catch(()=>toast('No se ha podido cargar el catálogo. Recarga la página.'));
 document.querySelectorAll('[data-clear]').forEach(b=>b.addEventListener('click',()=>{cart=[];save();track();render();toast('Carrito vaciado.');}));
 document.querySelectorAll('[data-notify]').forEach(b=>b.addEventListener('click',()=>location.assign(base+'avisos/'+(b.dataset.notify?'?lote='+encodeURIComponent(b.dataset.notify):''))));
 const shippingConfig=fetch((document.body.dataset.api||base+'api/commerce/')+'rates',{credentials:'include'}).then(r=>{if(!r.ok)throw Error('tariff');return r.json();});
 shippingConfig.catch(()=>{});
 const calculateShipping=async(postcode,output)=>{
  output.textContent='Consultando tarifa…';
  try{
   const config=await shippingConfig;const result=BestCashShipping.lookup(config,postcode);
   output.textContent=result.ok?`${money(result.taxIncluded?result.amount:gross(result.amount))} por pallet · IVA incluido · ${result.zone}${result.provisional?' · Tarifa provisional':''}`:result.message;
  }catch{output.textContent='No se ha podido consultar la tarifa. Contacta con BestCash.';}
 };
 document.querySelector('[data-shipping-form]')?.addEventListener('submit',e=>{e.preventDefault();calculateShipping(e.target.elements.postcode.value,document.querySelector('[data-shipping-result]'));});
 const delivery=document.querySelector('#delivery'),postcode=document.querySelector('#postcode');
 const deliveryKey='bestcash-live-delivery-v1';
 const updateDelivery=()=>{
  if(!delivery)return;
  const ship=delivery.value==='shipping',own=delivery.value==='own-carrier';
  document.querySelector('#postcode-wrap').hidden=!ship;
  document.querySelector('#own-carrier-note').hidden=!own;
  document.querySelector('#cart-shipping-calculate').hidden=!ship;
  document.querySelector('#cart-shipping-result').textContent='';
  document.querySelector('#shipping-note').textContent=own?'Transporte contratado por el cliente.':ship?'Consulta la tarifa por pallet antes de confirmar el envío.':'Recogida: sin porte de transporte.';
  try{localStorage.setItem(deliveryKey,JSON.stringify({mode:delivery.value,postcode:postcode.value}));}catch{}
 };
 if(delivery){
  try{const saved=JSON.parse(localStorage.getItem(deliveryKey)||'{}');if(['pickup','shipping','own-carrier'].includes(saved.mode))delivery.value=saved.mode;if(typeof saved.postcode==='string')postcode.value=saved.postcode;}catch{}
  updateDelivery();delivery.addEventListener('change',updateDelivery);postcode.addEventListener('input',updateDelivery);
  document.querySelector('#cart-shipping-calculate').addEventListener('click',()=>calculateShipping(postcode.value,document.querySelector('#cart-shipping-result')));
 }
 const benefitDialog=document.querySelector('#benefit-dialog');
 let infoContent=null;let opener=null;
 const infoReady=fetch(base+'assets/benefits.json').then(r=>r.json()).then(data=>infoContent=data);infoReady.catch(()=>{});
 document.querySelectorAll('[data-info]').forEach(button=>button.addEventListener('click',async()=>{
  try{await infoReady;const content=infoContent[button.dataset.info];if(!content)return;opener=button;document.querySelector('#benefit-title').textContent=content[0];document.querySelector('#benefit-text').textContent=content[1];benefitDialog.showModal();}catch{toast('No se ha podido abrir la información. Inténtalo de nuevo.');}
 }));
 benefitDialog?.querySelector('.dialog-close').addEventListener('click',()=>benefitDialog.close());
 benefitDialog?.addEventListener('close',()=>opener?.focus());
 benefitDialog?.addEventListener('click',event=>{const r=benefitDialog.getBoundingClientRect();if(event.target===benefitDialog&&(event.clientX<r.left||event.clientX>r.right||event.clientY<r.top||event.clientY>r.bottom))benefitDialog.close();});
 const search=document.querySelector('#catalog-search');
 if(search){
  const grid=document.querySelector('.product-grid'),cards=[...grid.children],category=document.querySelector('#category-filter'),status=document.querySelector('#status-filter'),sort=document.querySelector('#sort'),onlyNew=document.querySelector('#only-new'),more=document.querySelector('#load-more');
  let limit=24;
  const params=new URLSearchParams(location.search);search.value=params.get('q')||'';onlyNew.checked=params.get('f')==='nuevos';
  const normalize=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
  const filter=()=>{
   const q=normalize(search.value.trim());
   const ordered=[...cards];if(sort.value!=='default')ordered.sort((a,b)=>(Number(a.dataset.price)-Number(b.dataset.price))*(sort.value==='asc'?1:-1));
   let matches=0;for(const card of ordered){const match=!['sold','external_sold','hidden'].includes(window.BestCashAvailability?.[card.dataset.code])&&normalize(card.dataset.search).includes(q)&&(!category.value||card.dataset.category===category.value)&&(!status.value||card.dataset.status===status.value)&&(!onlyNew.checked||card.dataset.new==='1');card.hidden=!match||matches>=limit;if(match)matches++;grid.append(card);}
   document.querySelector('#result-count').textContent=matches+' lotes';document.querySelector('#empty-results').hidden=matches!==0;more.hidden=matches<=limit;
  };
  [search,category,status,sort,onlyNew].forEach(el=>el.addEventListener('input',()=>{limit=24;filter();}));
  document.addEventListener('bestcash:availability',filter);
  more.addEventListener('click',()=>{limit+=24;filter();});
  document.querySelectorAll('[data-view]').forEach(b=>b.addEventListener('click',()=>{grid.classList.toggle('list-view',b.dataset.view==='table');document.querySelectorAll('[data-view]').forEach(x=>{x.classList.toggle('active',x===b);x.setAttribute('aria-pressed',String(x===b));});}));filter();
 }
})();
