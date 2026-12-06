// One shared tariff lookup for the delivery page, cart and quote selection.
// Rates are unit prices per pallet. No parcel-to-pallet conversion is assumed.
(function(root){
 function lookup(config,postcode){
  const cp=String(postcode||'').trim();
  if(!/^(0[1-9]|[1-4][0-9]|5[0-2])[0-9]{3}$/.test(cp))return {ok:false,reason:'invalid',message:'Introduce un código postal español de cinco cifras válido.'};
  if(!config.enabled)return {ok:false,reason:'pending',message:config.message};
  const matches=[];
  for(const rate of config.rates||[]){
   let specificity=-1;
   if((rate.postcodes||[]).includes(cp))specificity=5;
   for(const prefix of rate.prefixes||(typeof rate.prefix==='string'?[rate.prefix]:[]))if(cp.startsWith(prefix))specificity=Math.max(specificity,prefix.length);
   if(specificity>=0)matches.push({rate,specificity});
  }
  matches.sort((a,b)=>b.specificity-a.specificity);
  if(!matches.length)return {ok:false,reason:'unavailable',message:'Consulta el porte de este destino con BestCash antes de completar la compra.'};
  if(matches[1]?.specificity===matches[0].specificity)return {ok:false,reason:'conflict',message:'Esta tarifa necesita revisión. Consulta el porte con BestCash.'};
  const rate=matches[0].rate;
  if(!Number.isInteger(rate.amount_cents)||rate.amount_cents<0||typeof rate.tax_included!=='boolean')return {ok:false,reason:'configuration',message:'Tarifa pendiente de revisión.'};
  return {ok:true,amount:rate.amount_cents/100,taxIncluded:rate.tax_included,zone:rate.zone||rate.name||'Destino',provisional:config.provisional!==false};
 }
 root.BestCashShipping={lookup};
 if(typeof module!=='undefined')module.exports={lookup};
})(typeof globalThis!=='undefined'?globalThis:this);
