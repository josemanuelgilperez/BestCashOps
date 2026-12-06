"""Private daily import reports from committed audit records; no inventory writes."""
import argparse
import html
import json
import os
from collections import Counter
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

MADRID = ZoneInfo('Europe/Madrid')

def build_report(repo, day):
    date = datetime.strptime(day, '%Y-%m-%d').date()
    start = datetime.combine(date, time.min, MADRID).astimezone(timezone.utc).replace(tzinfo=None)
    end = datetime.combine(date + timedelta(days=1), time.min, MADRID).astimezone(timezone.utc).replace(tzinfo=None)
    runs = repo.query("""SELECT run_id,source,execution_id,workflow_id,actor,file_name,status,started_at,finished_at,error_message
        FROM inventory_item_import_runs WHERE started_at >= %s AND started_at < %s
        AND source='wallapop_csv_import' AND status IN ('committed','partial','rejected','failed') ORDER BY started_at""", (start, end))
    entries = []
    for run in runs:
        rows = repo.query('SELECT line_number,item_code,asin,status,item_id,details_json FROM inventory_item_import_rows WHERE run_id=%s ORDER BY line_number', (run['run_id'],))
        for row in rows:
            details = row['details_json']
            if isinstance(details, str): details = json.loads(details)
            reason = details.get('reason') or details.get('error') or ''
            if row['status'] in ('created', 'existing'): continue
            category = ('Ya vendido: omitido' if reason == 'ITEM ya vendido' else
                        'Bloqueado por lote (histórico)' if row['status'] == 'blocked' else
                        'Fallo técnico' if row['status'] == 'failed' else 'Requiere revisión')
            entries.append({'run_id':run['run_id'], 'execution_id':run['execution_id'], 'line':row['line_number'],
                            'item':row['item_code'], 'asin':row['asin'], 'shop':details.get('shop') or (details.get('input') or {}).get('tienda'),
                            'status':row['status'], 'category':category, 'reason':reason, 'input':details.get('input')})
    return {'date':day,'timezone':'Europe/Madrid','generated_at':datetime.now(MADRID).isoformat(),
            'runs':runs,'counts':dict(Counter(e['category'] for e in entries)), 'entries':entries}

def render_report(report):
    esc = lambda value: html.escape('' if value is None else str(value))
    headings = ('Ejecución','Fila CSV','ITEM','ASIN','Tienda','Clasificación','Motivo')
    rows = ''.join('<tr>'+''.join('<td>'+esc(v)+'</td>' for v in (e['execution_id'] or e['run_id'],e['line'],e['item'],e['asin'],e['shop'],e['category'],e['reason']))+'</tr>' for e in report['entries'])
    runrows = ''.join('<tr>'+''.join('<td>'+esc(v)+'</td>' for v in (r['execution_id'] or r['run_id'],r['file_name'],r['status'],r['started_at'],r['error_message']))+'</tr>' for r in report['runs'])
    return '<!doctype html><html lang="es"><meta charset="utf-8"><title>Informe diario de importación '+esc(report['date'])+'</title><style>body{font:15px system-ui;margin:32px;color:#17212d}table{border-collapse:collapse;width:100%;margin:20px 0}td,th{border:1px solid #ccd4df;padding:9px;text-align:left;vertical-align:top}th{background:#eef3f8}h1{font-size:24px}p{max-width:1000px}</style><h1>Importación diaria · '+esc(report['date'])+'</h1><p>Zona horaria: Europe/Madrid. Los códigos ya vendidos se muestran como omitidos informativos. Las demás filas requieren revisión. Se muestran los intentos de importación: una fila puede repetirse en distintos intentos. Las comprobaciones sin altas están excluidas.</p><p>Intentos reales: '+str(len(report['runs']))+' · Ya vendidos: '+str(report['counts'].get('Ya vendido: omitido',0))+' · Bloqueados por lote (histórico): '+str(report['counts'].get('Bloqueado por lote (histórico)',0))+' · Fallos técnicos: '+str(report['counts'].get('Fallo técnico',0))+' · Filas para revisión: '+str(report['counts'].get('Requiere revisión',0))+'</p><table><thead><tr>'+''.join('<th>'+h+'</th>' for h in headings)+'</tr></thead><tbody>'+rows+'</tbody></table><h2>Ejecuciones y errores técnicos</h2><p>Horas de base de datos en UTC.</p><table><tr><th>Ejecución</th><th>Archivo</th><th>Estado</th><th>Inicio UTC</th><th>Error técnico</th></tr>'+runrows+'</table></html>'

def write_report(repo, day, directory):
    report = build_report(repo, day)
    root = Path(directory); root.mkdir(parents=True, exist_ok=True, mode=0o700)
    for suffix, text in (('json',json.dumps(report,ensure_ascii=False,default=str,indent=2)),('html',render_report(report))):
        path = root/(day+'.'+suffix); tmp = path.with_suffix(path.suffix+'.tmp')
        with tmp.open('w') as stream: os.chmod(tmp,0o600); stream.write(text)
        os.replace(tmp,path)
    return report

if __name__ == '__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--date',default=datetime.now(MADRID).strftime('%Y-%m-%d'));parser.add_argument('--directory',default=str(Path(__file__).resolve().parents[1]/'reports/inventory-imports'));args=parser.parse_args()
    from dotenv import load_dotenv
    import mysql.connector
    from wallapop_item_import import Repository
    load_dotenv(Path(__file__).resolve().parents[1]/'.env')
    db=mysql.connector.connect(host=os.environ['DB_HOST'],user=os.environ['DB_USER'],password=os.environ['DB_PASSWORD'],database=os.environ['DB_NAME'])
    try:
        report=write_report(Repository(db),args.date,args.directory)
        print(json.dumps({'date':args.date,'runs':len(report['runs']),'counts':report['counts'],'directory':args.directory},ensure_ascii=False))
    finally:db.close()
