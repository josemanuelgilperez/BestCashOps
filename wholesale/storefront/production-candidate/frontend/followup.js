'use strict';
(() => {
  const host = document.querySelector('#followup-host');
  if (!host) return;
  function el(tag, text='') {
    const n=document.createElement(tag); n.textContent=text; return n;
  }
  function button(text, action) {
    const b=el('button',text); b.type='button'; b.className='button secondary'; b.onclick=action; return b;
  }
  async function call(action, values={}) {
    const response=await fetch(document.body.dataset.api+'admin/followup/'+action,{
      method:'POST',credentials:'include',headers:{'Content-Type':'application/json'},body:JSON.stringify(values)
    });
    const result=await response.json();
    if(!response.ok) throw Error(result.error || 'No se pudo completar la operación.');
    return result;
  }
  function status(h) {
    return h.state==='sent'?'Aceptado por el servidor de correo':h.attempts>=5?'Error de envío':h.state==='pending'?'En cola':h.state;
  }
  function compose(data, person, contacts) {
    const dlg=el('dialog'), form=el('form');
    dlg.style.cssText='width:min(640px,92vw);padding:24px;border:1px solid #ccdae4;border-radius:12px';
    form.className='commerce-panel';
    const subject=el('input'),body=el('textarea'),out=el('output');
    subject.required=body.required=true;subject.maxLength=200;body.maxLength=8000;body.rows=8;
    subject.value=person.subject; body.value=person.body;
    const subjectLabel=el('label','Asunto'),bodyLabel=el('label','Mensaje');
    subjectLabel.append(subject);bodyLabel.append(body);
    const send=el('button',person.step?'Aprobar envío':contacts.length?'Enviar recordatorio':'Enviar correo');send.className='button primary';
    const buttons=el('div');buttons.className='button-row';
    buttons.append(button('Cerrar',()=>dlg.close()),send);
    form.append(el('h2','Revisar correo'),el('p','De '+data.sender),el('p','Para '+person.email),subjectLabel,bodyLabel,el('pre',data.signature),buttons,out);
    form.onsubmit=async ev=>{
      ev.preventDefault();send.disabled=true;
      try {
        const r=await call(person.step?'approve':'send',{client:person.client,version:person.version,previous:contacts[0]?.id||'',subject:subject.value,body:body.value});
        dlg.close();await load(r.queued?'Correo en cola.':'Este correo ya estaba registrado.');
      } catch(e){out.textContent=e.message;send.disabled=false;}
    };
    dlg.append(form);document.body.append(dlg);dlg.onclose=()=>dlg.remove();dlg.showModal();
  }
  async function load(message='') {
    try {
      const data=await call('read');
      host.replaceChildren(el('p',message||'Clientes con presupuestos o intentos de pago web pendientes de su primera compra.'));
      const schedule=data.schedule;
      const end=(schedule.started+7*86400)*1000;
      const when=t=>new Date(t).toLocaleString('es-ES',{timeZone:'Europe/Madrid'});
      host.append(el('h2','Bandeja de aprobación'),el('p',schedule.automatic?'Primer correo automático activo. Los recordatorios requieren revisión.':'Aprobación individual activa. Primera semana hasta '+when(end)+'.'));
      async function action(path,p={}){
        try{await call(path,p);await load();}catch(e){alert(e.message);}
      }
      if(!schedule.automatic && Date.now()>=end)host.append(button('Activar primeros correos automáticos',()=>{if(confirm('¿Activar el primer correo automático para los próximos casos?'))action('enable');}));
      if(!schedule.rows.length)host.append(el('p','Todavía no hay seguimientos nuevos pendientes.'));
      for(const p of schedule.rows){
        const card=el('section');card.className='commerce-panel';
        card.append(el('h3',p.name+' · '+p.reason),el('p',p.email+' · '+(p.step===1?'Primer correo':'Recordatorio')+' · '+when(p.due*1000)),
          el('p',p.codes.map(code=>code+(p.available.includes(code)?' · disponible':' · no disponible')).join(', ')));
        if(p.available.length && Date.now()>=p.due*1000)card.append(button('Revisar y aprobar',()=>compose(data,p,[])));
        card.append(button('Cliente atendido · cerrar',()=>{if(confirm('¿Cerrar el seguimiento de '+p.name+'?'))action('close',{client:p.client});}));
        host.append(card);
      }
      host.append(el('h2','Seguimiento manual anterior'));
      for(const p of data.clients) {
        const card=el('section');card.className='commerce-panel';
        const contacts=data.history.filter(h=>h.client===p.client);
        card.append(el('h2',p.name),el('p',p.email));
        for(const o of p.operations)card.append(el('p',[o.date,o.state,o.ref,Object.entries(o.lots).map(([k,v])=>k+' ('+v+')').join(', '),o.amount.toLocaleString('es-ES',{style:'currency',currency:'EUR'}),o.deadline?'Vencimiento '+o.deadline:''].filter(Boolean).join(' · ')));
        const last=contacts[0];
        if(last)card.append(el('p','Último contacto · '+status(last)));
        if(!last || (contacts.length===1 && last.state==='sent' && Date.now()/1000-last.created>=172800))
          card.append(button(last?'Preparar recordatorio':'Preparar correo',()=>compose(data,p,contacts)));
        host.append(card);
      }
      host.append(el('h2','Historial de seguimiento'),button('Actualizar',()=>load()));
      for(const h of data.history)host.append(el('p',[new Date((h.sent_at||h.created)*1000).toLocaleString('es-ES',{timeZone:'Europe/Madrid'}),h.recipient,h.subject,status(h)].join(' · ')));
      if(!data.history.length)host.append(el('p','Todavía no hay correos de seguimiento.'));
    }catch(e){host.replaceChildren(el('p',e.message),button('Volver a cargar',()=>load()));}
  }
  const observer=new MutationObserver(()=>{if(document.body.classList.contains('admin-ready')){observer.disconnect();load();}});
  if(document.body.classList.contains('admin-ready'))load();else observer.observe(document.body,{attributes:true,attributeFilter:['class']});
})();
