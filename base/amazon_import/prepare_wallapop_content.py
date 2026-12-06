#!/usr/bin/env python3
"""Prepare adverts only for selected products; never publish them."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from base.bestcash_modules.content import content_connection, prepare_ad


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--asin', action='append', help='ASIN seleccionado para Wallapop; repetible.')
    parser.add_argument('--limit', type=int, default=50)
    parser.add_argument('--check-only', action='store_true', help='Listar selección sin generar ni escribir.')
    args = parser.parse_args()
    if args.limit < 1:
        parser.error('--limit debe ser positivo')
    with content_connection() as conn:
        cursor = conn.cursor()
        try:
            params = []
            condition = " AND (asp.descripcion IS NULL OR asp.descripcion='' OR asp.titulo_breve IS NULL OR asp.titulo_breve='')"
            if args.asin:
                condition = ' AND pi.asin IN (' + ','.join(['%s'] * len(args.asin)) + ')'
                params.extend(args.asin)
            cursor.execute('''SELECT DISTINCT pi.asin FROM items_info ii
                JOIN references_info ri ON ri.id=ii.reference_id
                JOIN products_info pi ON pi.id=ri.product_id
                LEFT JOIN amazon_scraped_products asp ON BINARY asp.asin=BINARY pi.asin
                WHERE ii.shop_id=5 AND ii.ok_online=1 AND pi.asin IS NOT NULL
                AND pi.asin<>'' ''' + condition + ' ORDER BY pi.asin LIMIT %s', tuple(params + [args.limit]))
            selected = [row[0] for row in cursor.fetchall()]
        finally:
            cursor.close()
    if args.asin and set(args.asin) - set(selected):
        parser.error('ASIN no seleccionado para Wallapop o excluido por --limit')
    errors = []
    if not args.check_only:
        for asin in selected:
            try:
                prepare_ad(asin)
            except Exception as error:
                errors.append({'asin': asin, 'error': str(error)})
    print(json.dumps({'selected': selected, 'check_only': args.check_only, 'errors': errors}, ensure_ascii=False))
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
