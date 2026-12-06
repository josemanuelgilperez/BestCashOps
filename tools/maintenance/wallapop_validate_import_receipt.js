function validatePartialReceipt(ssh, originals, executionId, workflowId) {
 const fail=message=>{throw new Error(message);};
 const normalize=value=>{const v=String(value??'').trim();return /^[0-9]{1,100}$/.test(v)?(v.replace(/^0+/,'')||'0').padStart(8,'0'):null;};
 const lines=String(ssh.stdout??'').split(/\r?\n/).filter(l=>l.startsWith('BESTCASH_IMPORT_RESULT='));
 if(ssh.signal||![0,2].includes(ssh.code)||lines.length!==1)fail('Respuesta SSH inválida; no publicar');
 const receipt=JSON.parse(lines[0].slice('BESTCASH_IMPORT_RESULT='.length));
 if(receipt.schema_version!==1||!['committed','partial'].includes(receipt.status)||
    (receipt.status==='committed'?ssh.code!==0:ssh.code!==2)||
    String(receipt.execution_id)!==String(executionId)||receipt.workflow_id!==workflowId||
    !/^[a-f0-9-]{36}$/.test(receipt.run_id??'')||! /^[a-f0-9]{64}$/.test(receipt.file_sha256??'')||
    !Array.isArray(receipt.rows)||receipt.rows.length!==originals.length||!originals.length)fail('El recibo no acredita la ejecución y todas sus filas');
 const sourceCounts=new Map();for(const item of originals){const code=normalize(item.json.item);if(code)sourceCounts.set(code,(sourceCounts.get(code)||0)+1);}
 const counts={},accepted=[],seenIds=new Set(),seenCodes=new Set();
 for(let index=0;index<originals.length;index++){
  const row=receipt.rows[index],original=originals[index].json;
  if(row.line!==index+2||!['created','existing','rejected'].includes(row.status))fail('Fila ausente, desordenada o estado no admisible');
  counts[row.status]=(counts[row.status]||0)+1;
  const code=normalize(original.item),asin=String(original.asin??'').trim().toUpperCase();
  if((row.code!==undefined&&row.code!==code)||(row.asin!==undefined&&row.asin!==asin))fail('Identidad de fila no coincidente con origen');
  if(row.status==='rejected'){
   if(row.item_id!=null||typeof row.reason!=='string'||!row.reason.trim())fail('Rechazo sin motivo o con ID de alta');
   continue;
  }
  if(!code||row.code!==code||row.asin!==asin||!asin||sourceCounts.get(code)!==1||!Number.isSafeInteger(row.item_id)||row.item_id<=0||seenIds.has(row.item_id)||seenCodes.has(code))fail('Alta no acreditada o identidad duplicada');
  seenIds.add(row.item_id);seenCodes.add(code);
  accepted.push({json:{...original,import_run_id:receipt.run_id,import_item_id:row.item_id,import_status:row.status}});
 }
 if(receipt.publication_ready!==true||!Array.isArray(receipt.prepared_asins)||
    accepted.some(item=>!receipt.prepared_asins.includes(String(item.json.asin??'').trim().toUpperCase())))fail('Anuncios de Wallapop no preparados; no publicar');
 const declared=receipt.counts??{};
 if(Object.keys(declared).some(k=>!['created','existing','rejected'].includes(k)||!Number.isSafeInteger(declared[k])||declared[k]<0)||
    ['created','existing','rejected'].some(k=>(declared[k]??0)!==(counts[k]??0))||
    (receipt.status==='committed'&&(counts.rejected??0)!==0)||(receipt.status==='partial'&&!(counts.rejected>0)))fail('Recuentos o estado del lote incompatibles');
 return accepted;
}
return validatePartialReceipt($input.first().json, $('TPV | Prepare CSV Rows').all(), $execution.id, $workflow.id);
