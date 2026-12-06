"""Fail-closed, atomic CSV inventory import used by Setup Wallapop Publish."""
import argparse
import csv
import hashlib
import io
import json
import re
import sys
import uuid
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

VERSION = 1
MARKER = 'BESTCASH_IMPORT_RESULT='
KEY = "COALESCE(NULLIF(TRIM(LEADING '0' FROM TRIM({})), ''), '0')"


def normalize_code(value):
    value = str(value).strip()
    if not re.fullmatch(r'[0-9]{1,100}', value):
        raise ValueError('ITEM debe contener únicamente dígitos (1–100)')
    return (value.lstrip('0') or '0').zfill(8)


def parse_csv(data):
    reader = csv.DictReader(io.StringIO(data.decode('utf-8-sig')))
    if not {'asin', 'item', 'precio', 'tienda'}.issubset(reader.fieldnames or []):
        raise ValueError('Faltan columnas obligatorias: asin, item, precio, tienda')
    rows = []
    for index, raw in enumerate(reader, 2):
        row = {'line': index, 'input': {k: raw.get(k) for k in ('item', 'asin', 'precio', 'tienda', 'ok_online')}}
        try:
            code = normalize_code(raw['item'])
            asin = raw['asin'].strip().upper()
            if not re.fullmatch(r'[A-Z0-9][A-Z0-9_-]{0,99}', asin):
                raise ValueError('ASIN no válido')
            price = Decimal(raw['precio'].strip().replace(',', '.'))
            if not price.is_finite() or price < 0 or price > Decimal('9999.99') or price != price.quantize(Decimal('.01')):
                raise ValueError('Precio no válido')
            if not re.fullmatch(r'[1-9][0-9]{0,5}', raw['tienda'].strip()):
                raise ValueError('Tienda no válida')
            online = (raw.get('ok_online') or '0').strip()
            if online not in ('0', '1'):
                raise ValueError('ok_online debe ser 0 o 1')
            row.update(code=code, asin=asin, price=str(price), shop=int(raw['tienda']), online=int(online))
        except (ValueError, InvalidOperation, AttributeError, TypeError) as error:
            row['error'] = str(error) or 'Fila no válida'
        rows.append(row)
    if not rows or len(rows) > 10000:
        raise ValueError('El lote debe contener entre 1 y 10000 filas')
    counts = Counter(r['code'] for r in rows if 'code' in r)
    for row in rows:
        if counts.get(row.get('code'), 0) > 1:
            row['error'] = 'ITEM repetido en el mismo lote (incluye ceros iniciales)'
    return rows


def classify(rows, stock, sold, holds=None):
    result = []
    for original in rows:
        row = dict(original)
        matches = stock.get(row.get('code'), [])
        if row.get('error'):
            row.update(status='rejected', reason=row['error'])
        elif row['code'] in (holds or {}):
            row.update(status='rejected', reason=holds[row['code']])
        elif sold.get(row['code']):
            row.update(status='rejected', reason='ITEM ya vendido', previous_sales=sold[row['code']])
        elif len(matches) > 1:
            row.update(status='rejected', reason='Más de una unidad activa con el mismo código')
        elif matches:
            item = matches[0]
            if item['asin'] != row['asin'] or str(item['shop']) != str(row['shop']) or item['is_many']:
                row.update(status='rejected', reason='El ITEM activo pertenece a otro ASIN, tienda o tipo')
            else:
                row.update(status='existing', item_id=item['id'], reference_id=item['reference_id'])
        else:
            row['status'] = 'ready'
        result.append(row)
    return result


class Repository:
    def __init__(self, connection):
        self.db = connection
        self.cursor = connection.cursor(dictionary=True, buffered=True)

    def query(self, sql, args=()):
        self.cursor.execute(sql, args)
        return self.cursor.fetchall() if self.cursor.with_rows else []

    def lookup(self, rows):
        stock, sold = {}, {}
        codes = list({r['code'] for r in rows if 'code' in r})
        for start in range(0, len(codes), 250):
            group = codes[start:start + 250]
            keys = [c.lstrip('0') or '0' for c in group]
            placeholders = ','.join(['%s'] * len(keys))
            for item in self.query(f'''SELECT ii.id,ii.code,ii.reference_id,ii.shop_id shop,ii.is_many,pi.asin
                FROM items_info ii LEFT JOIN references_info ri ON ri.id=ii.reference_id
                LEFT JOIN products_info pi ON pi.id=ri.product_id
                WHERE BINARY {KEY.format('ii.code')} IN ({placeholders})''', keys):
                stock.setdefault(normalize_code(item['code']), []).append(item)
            for item in self.query(f'''SELECT id,item_id,item_code,sales_id FROM items_sold
                WHERE BINARY {KEY.format('item_code')} IN ({placeholders})''', keys):
                sold.setdefault(normalize_code(item['item_code']), []).append({'sold_row_id': item['id'], 'item_id': item['item_id'], 'sales_id': item['sales_id']})
        return stock, sold

    def held_codes(self, rows):
        codes = list({r['code'] for r in rows if 'code' in r})
        held = {}
        for start in range(0, len(codes), 250):
            group = codes[start:start + 250]
            placeholders = ','.join(['%s'] * len(group))
            for row in self.query(f'''SELECT item_code,reason FROM inventory_item_import_holds
                WHERE released_at IS NULL AND item_code IN ({placeholders})''', group):
                held[row['item_code']] = row['reason']
        return held

    def start_run(self, context, rows):
        self.query('''INSERT INTO inventory_item_import_runs
            (run_id,source,execution_id,workflow_id,actor,file_name,file_sha256,row_count,status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'running')''',
            [context[k] for k in ('run_id', 'source', 'execution_id', 'workflow_id', 'actor', 'file_name', 'file_sha256')] + [len(rows)])
        self.db.commit()

    def save_result(self, context, rows, status, error=None):
        for row in rows:
            self.query('''INSERT INTO inventory_item_import_rows
                (run_id,line_number,item_code,asin,status,item_id,reference_id,details_json)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)''',
                (context['run_id'], row['line'], row.get('code'), row.get('asin'), row['status'],
                 row.get('item_id'), row.get('reference_id'), json.dumps(row, ensure_ascii=False)))
        self.query('''UPDATE inventory_item_import_runs SET status=%s,error_message=%s,finished_at=NOW(6)
            WHERE run_id=%s''', (status, error, context['run_id']))

    def product_metadata(self, rows, enrich):
        metadata = {}
        for row in rows:
            if row['status'] == 'ready' and row['asin'] not in metadata:
                found = self.query('SELECT id FROM products_info WHERE asin=%s ORDER BY id LIMIT 1', (row['asin'],))
                metadata[row['asin']] = None if found else enrich(row['asin'])
        self.db.rollback()  # End the lookup snapshot before the final validation.
        return metadata

    def create_item(self, row, context, metadata):
        found = self.query('SELECT id FROM products_info WHERE asin=%s ORDER BY id LIMIT 1', (row['asin'],))
        if found:
            product_id = found[0]['id']
        else:
            title = (metadata.get(row['asin']) or {}).get('title', 'DESCONOCIDO')
            self.query('''INSERT INTO products_info (asin,title,price_amz,category_id,category_tpv,image_s3,tax)
                VALUES (%s,%s,%s,0,0,0,21)''', (row['asin'], title, row['price']))
            product_id = self.cursor.lastrowid
        refs = self.query('SELECT id FROM references_info WHERE product_id=%s ORDER BY id LIMIT 1', (product_id,))
        if refs:
            reference_id = refs[0]['id']
        else:
            self.query('INSERT INTO references_info (fcsku,product_id) VALUES (%s,%s)', (row['asin'], product_id))
            reference_id = self.cursor.lastrowid
        self.query('''INSERT INTO items_info (code,reception_id,reference_id,shop_id,bestcash_price,is_many,ok_online)
            VALUES (%s,NULL,%s,%s,%s,0,%s)''', (row['code'], reference_id, row['shop'], row['price'], row['online']))
        row.update(item_id=self.cursor.lastrowid, reference_id=reference_id, status='created')
        details = {**context, 'line': row['line'], 'asin': row['asin'], 'price': row['price'], 'shop': row['shop']}
        self.query('''INSERT INTO inventory_item_state_events
            (item_id,item_code,event_type,source,source_reference,actor_email,details_json)
            VALUES (%s,%s,'created','wallapop_csv_import',%s,%s,%s)''',
            (row['item_id'], row['code'], context['run_id'], context['actor'], json.dumps(details, ensure_ascii=False)))


def finish_rows(rows, status, reason):
    return [dict(row, status=status if row.get('status') not in ('rejected',) else 'rejected', reason=row.get('reason', reason),
                 item_id=None, reference_id=None) for row in rows]


def import_batch(repo, rows, context, enrich, check_only=False, isolate_conflicts=True):
    repo.start_run(context, rows)
    try:
        stock, sold = repo.lookup(rows)
        classified = classify(rows, stock, sold, repo.held_codes(rows))
        repo.db.rollback()
        if not isolate_conflicts and any(r['status'] == 'rejected' for r in classified):
            classified = [dict(r, status='blocked', reason='Lote con filas rechazadas') if r['status'] != 'rejected' else r for r in classified]
            repo.save_result(context, classified, 'rejected')
            repo.db.commit()
            return summary(context, classified, 'rejected')
        if check_only:
            status = 'partial_checked' if any(r['status'] == 'rejected' for r in classified) else 'checked'
            repo.save_result(context, classified, status)
            repo.db.commit()
            return summary(context, classified, status)
        approved_lines = {r['line'] for r in classified if r['status'] in ('ready', 'existing')}
        def safe_enrich(asin):
            try:
                return enrich(asin) or {'title': None}
            except Exception:
                if not isolate_conflicts:
                    raise
                return {'title': None}

        metadata = repo.product_metadata(classified, safe_enrich)
        # None means an existing product in Repository.product_metadata.
        # A failed lookup for a NEW product must remain distinguishable.
        metadata_errors = {asin for asin, value in metadata.items()
                           if value is not None and (not str(value.get('title') or '').strip()
                                                     or str(value.get('title')).strip() in ('DESCONOCIDO', 'N/A'))}
        repo.db.start_transaction()
        stock, sold = repo.lookup(rows)
        classified = classify(rows, stock, sold, repo.held_codes(rows))
        for row in classified:
            if row['status'] == 'ready' and row['asin'] in metadata_errors:
                row.update(status='rejected', reason='Sin ficha de producto verificada; reintentar')
            if isolate_conflicts and row['status'] == 'ready' and row['line'] not in approved_lines:
                row.update(status='rejected', reason='Conflicto cambiado durante la validación; reintentar')
        if not isolate_conflicts and any(r['status'] == 'rejected' for r in classified):
            repo.db.rollback()
            classified = [dict(r, status='blocked', reason='Lote cambiado durante la validación') if r['status'] != 'rejected' else r for r in classified]
            repo.save_result(context, classified, 'rejected')
            repo.db.commit()
            return summary(context, classified, 'rejected')
        for row in classified:
            if row['status'] == 'ready':
                repo.create_item(row, context, metadata)
        status = 'partial' if any(r['status'] == 'rejected' for r in classified) else 'committed'
        repo.save_result(context, classified, status)
        repo.db.commit()
        return summary(context, classified, status)
    except Exception as error:
        repo.db.rollback()
        failed = finish_rows(rows, 'failed', str(error)[:1000])
        repo.save_result(context, failed, 'failed', str(error)[:1000])
        repo.db.commit()
        return summary(context, failed, 'failed')


def summary(context, rows, status):
    return {'schema_version': VERSION, 'run_id': context['run_id'], 'file_sha256': context['file_sha256'],
            'execution_id': context['execution_id'], 'workflow_id': context['workflow_id'], 'status': status,
            'counts': dict(Counter(r['status'] for r in rows)),
            'rows': [{k: r[k] for k in ('line', 'code', 'asin', 'status', 'item_id', 'reason') if k in r} for r in rows]}


def store_scraped_source(asin, found, translated):
    from base.bestcash_modules.content import save_source, source_data, content_connection
    product = found.get('product') or {}
    features = product.get('features') or []
    description = product.get('description') or ''
    save_source(asin, source_data(found['titulo_full'], description, features, found.get('domain')))
    with content_connection() as conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""INSERT INTO amazon_scraped_products
                (asin,titulo_amazon,scraping_domain,caracteristicas,descripcion_tecnica,fecha_scraping)
                VALUES (%s,%s,%s,%s,%s,NOW()) ON DUPLICATE KEY UPDATE asin=VALUES(asin)""",
                           (asin, translated, found.get('domain') or 'delivery',
                            '\n'.join(features), description))
            conn.commit()
        finally:
            cursor.close()


def prepare_import_ads(rows, result, scrape, translate):
    from base.bestcash_modules.content import content_connection, prepare_ad
    accepted = {r['line'] for r in result['rows'] if r['status'] in ('created', 'existing')}
    selected = sorted({r['asin'] for r in rows if r['line'] in accepted
                       and r.get('shop') == 5 and r.get('online') == 1})
    prepared, errors = [], []
    for asin in selected:
        try:
            with content_connection() as conn:
                cursor = conn.cursor()
                try:
                    cursor.execute("SELECT 1 FROM amazon_scraped_products WHERE asin=%s", (asin,))
                    exists = bool(cursor.fetchone())
                finally:
                    cursor.close()
            if not exists:
                found = scrape(asin)
                if not found:
                    raise ValueError('No se pudieron recopilar datos del producto')
                store_scraped_source(asin, found, translate(found['titulo_full']))
            prepare_ad(asin)
            prepared.append(asin)
        except Exception as error:
            errors.append({'asin': asin, 'error': str(error)[:300]})
    return {'publication_ready': not errors, 'prepared_asins': prepared, 'publication_errors': errors}


def cli(config, scrape, translate, title_summary, *, prepare_wallapop=False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv')
    parser.add_argument('--execution-id')
    parser.add_argument('--workflow-id')
    parser.add_argument('--actor', default='system:wallapop_csv_import')
    parser.add_argument('--check-only', action='store_true')
    parser.add_argument('--isolate-conflicts', action='store_true',
                        help='Importar filas válidas y auditar rechazos; salida 2 si quedan conflictos')
    args = parser.parse_args()
    connection = None
    locked = False
    result = {'schema_version': VERSION, 'status': 'failed', 'error': 'Importación no completada'}
    try:
        for value in (args.execution_id, args.workflow_id):
            if value is not None and not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', value):
                raise ValueError('Identificador de ejecución/workflow no válido')
        if len(args.actor) > 255:
            raise ValueError('Actor demasiado largo')
        data = Path(args.csv).read_bytes()
        if len(data) > 20 * 1024 * 1024:
            raise ValueError('CSV demasiado grande')
        context = {'run_id': str(uuid.uuid4()), 'source': 'wallapop_csv_import', 'execution_id': args.execution_id,
                   'workflow_id': args.workflow_id, 'actor': args.actor, 'file_name': Path(args.csv).name[:255],
                   'file_sha256': hashlib.sha256(data).hexdigest()}
        try:
            rows = parse_csv(data)
        except (ValueError, UnicodeError, csv.Error) as error:
            rows = [{'line': 0, 'error': str(error)}]
        import mysql.connector
        connection = mysql.connector.connect(**config)
        repo = Repository(connection)
        lock = repo.query("SELECT GET_LOCK('bestcash_wallapop_csv_import',0) acquired")[0]['acquired']
        connection.rollback()
        if lock != 1:
            raise RuntimeError('Otra importación está en curso; reintente después')
        locked = True

        def enrich(asin):
            existing = repo.query("SELECT titulo_amazon FROM amazon_scraped_products WHERE asin=%s", (asin,))
            if existing and existing[0].get('titulo_amazon'):
                return {'title': title_summary(translate(existing[0]['titulo_amazon']))}
            found = scrape(asin)
            if not found:
                return {'title': 'DESCONOCIDO'}
            translated = translate(found['titulo_full'])
            if prepare_wallapop:
                store_scraped_source(asin, found, translated)
            return {'title': title_summary(translated)}

        # Execution metadata must never change which valid ITEM reach the TPV.
        # Publication still requires its own complete, committed receipt.
        result = import_batch(repo, rows, context, enrich, args.check_only)
        if prepare_wallapop and not args.check_only and result.get('status') in ('committed', 'partial'):
            result.update(prepare_import_ads(rows, result, scrape, translate))
        if not args.check_only and result.get('status') in ('committed', 'partial', 'rejected', 'failed'):
            try:
                from inventory_import_report import write_report, MADRID
                from datetime import datetime
                report = write_report(repo, datetime.now(MADRID).strftime('%Y-%m-%d'),
                                      Path(__file__).resolve().parents[1] / 'reports/inventory-imports')
                result['daily_report'] = {'date': report['date'], 'counts': report['counts']}
            except Exception:
                # Audit is already committed. Reporting must not undo confirmed ITEM.
                result['daily_report_error'] = True
    except Exception as error:
        result = {'schema_version': VERSION, 'status': 'failed', 'error': str(error)[:1000]}
    finally:
        if connection:
            if locked:
                try:
                    cursor = connection.cursor(buffered=True)
                    cursor.execute("SELECT RELEASE_LOCK('bestcash_wallapop_csv_import')")
                    cursor.fetchall()
                    cursor.close()
                except Exception:
                    pass  # Session termination releases the advisory lock too.
            connection.close()
    print(MARKER + json.dumps(result, ensure_ascii=False, separators=(',', ':')))
    if result.get('publication_ready') is False:
        return 3
    return 0 if result['status'] in ('committed', 'checked') else 2
