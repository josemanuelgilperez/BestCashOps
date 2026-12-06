"""Verified pallet recovery costs. Never infer an envelope cost from an ASIN."""
import csv
import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

SOURCE_VERSION = 'envelope_costs.total_recovery.v1'
SCHEMA = '''CREATE TABLE IF NOT EXISTS box_envelope_costs (
 code VARCHAR(50) PRIMARY KEY,
 total_recovery DECIMAL(14,2) NOT NULL,
 source VARCHAR(255) NOT NULL,
 source_hash CHAR(64) NOT NULL,
 source_units INT NULL,
 actor VARCHAR(160) NOT NULL,
 updated_at DATETIME NOT NULL,
 history LONGTEXT NOT NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_spanish2_ci'''

def amount(value):
    text = str(value).strip().replace('€', '').replace(' ', '')
    if ',' in text:
        text = text.replace('.', '').replace(',', '.')
    try:
        value = Decimal(text)
    except InvalidOperation:
        raise ValueError('Coste de origen no válido') from None
    if not value.is_finite() or value <= 0 or value > Decimal('999999999999.99') or value != value.quantize(Decimal('.01')):
        raise ValueError('Coste de origen debe ser positivo, en euros y con hasta dos decimales')
    return value

def read_file(path):
    """Original aggregate workbook or explicit codigo,total_recovery CSV. No TotalCost fallback."""
    path = Path(path)
    if path.suffix.lower() == '.xlsx':
        import openpyxl
        workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
        try:
            sheet = workbook['Pallets'] if 'Pallets' in workbook.sheetnames else workbook.active
            rows = iter(sheet.values)
            headers = next(rows)
            data = [dict(zip(headers, row)) for row in rows if any(v is not None for v in row)]
        finally:
            workbook.close()
    elif path.suffix.lower() == '.csv':
        with path.open(encoding='utf-8-sig', newline='') as f:
            sample = f.read(4096);f.seek(0)
            dialect = csv.Sniffer().sniff(sample, delimiters=',;\t')
            data = list(csv.DictReader(f, dialect=dialect))
    else:
        raise ValueError('Utiliza XLSX o CSV')
    result = []
    def pick(r, names):
        return next((r[n] for n in names if n in r and r[n] not in (None,'')), None)
    for raw in data:
        r = {str(k).strip().lower():v for k,v in raw.items()}
        code = str(pick(r, ('pallet','codigo','code')) or '').strip().upper()
        cost = pick(r, ('total recovery (web)','total recovery','total_recovery','coste_total'))
        units = pick(r, ('total units (web)','source_units'))
        packets = pick(r, ('packets (web)','sobres','packets'))
        result.append(dict(code=code,total_recovery=str(amount(cost)),source_units=int(units) if units is not None else None,packets=int(packets) if packets is not None else None))
    if not result:raise ValueError('Archivo vacío')
    return result, hashlib.sha256(path.read_bytes()).hexdigest()

def init(conn):
    q = conn.cursor()
    try:q.execute(SCHEMA)
    finally:q.close()

def upsert(conn, rows, source, source_hash, actor):
    """Caller owns transaction. Validate whole batch before writes; preserve audit history."""
    if not source or len(source)>255 or not actor or len(actor)>160 or not re.fullmatch('[a-f0-9]{64}', source_hash):
        raise ValueError('Procedencia del coste inválida')
    q = conn.cursor(dictionary=True);seen=set();prepared=[]
    try:
        for row in sorted(rows,key=lambda r:r['code']):
            code=row['code'];cost=amount(row['total_recovery'])
            if not re.fullmatch(r'M[PL]\d+', code) or code in seen:raise ValueError('Pallet inválido o duplicado: '+code)
            seen.add(code)
            q.execute('SELECT category FROM boxes WHERE code=%s FOR UPDATE',(code,));box=q.fetchone()
            if not box or box['category'].strip().lower() not in ('sobre sorpresa','sobres sorpresa'):raise ValueError('No es un pallet de sobres: '+code)
            if row.get('packets') is not None:
                q.execute('SELECT packets FROM box_envelope_data WHERE code=%s',(code,));counts=q.fetchone()
                if not counts or counts['packets']!=row['packets']:raise ValueError('Recuento de sobres distinto al archivo: '+code)
            units=row.get('source_units')
            if units is not None and (type(units)!=int or units<=0):raise ValueError('Unidades de origen inválidas: '+code)
            q.execute('SELECT * FROM box_envelope_costs WHERE code=%s FOR UPDATE',(code,));old=q.fetchone()
            if old and old['total_recovery']==cost and old['source_hash']==source_hash and old['source_units']==units:continue
            history=json.loads(old['history']) if old else []
            stamp=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            history.append(dict(total_recovery=str(cost),source=source,source_hash=source_hash,source_units=units,actor=actor,updated_at=stamp))
            prepared.append((code,cost,source,source_hash,units,actor,stamp,json.dumps(history,ensure_ascii=False)))
        for row in prepared:
            q.execute('''INSERT INTO box_envelope_costs (code,total_recovery,source,source_hash,source_units,actor,updated_at,history)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE total_recovery=VALUES(total_recovery),source=VALUES(source),source_hash=VALUES(source_hash),source_units=VALUES(source_units),actor=VALUES(actor),updated_at=VALUES(updated_at),history=VALUES(history)''',row)
        return {'written':len(prepared),'unchanged':len(rows)-len(prepared)}
    finally:q.close()
