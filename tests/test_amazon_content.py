import json
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from base.bestcash_modules import content


class Store:
    def __init__(self):
        self.cache = {}
        self.source = None
        self.selected = True
        self.updates = []
        self.statements = []
        self.scraped = {'titulo_amazon': 'Título del catálogo', 'descripcion_tecnica': 'Datos originales',
                        'caracteristicas': 'Característica original', 'scraping_domain': 'es'}

    @contextmanager
    def connect(self):
        yield self

    def cursor(self, **kwargs):
        return Cursor(self, kwargs.get("dictionary", False))

    def commit(self): pass
    def close(self): pass
    def rollback(self): pass


class Cursor:
    def __init__(self, store, dictionary=False):
        self.dictionary = dictionary
        self.store = store
        self.result = None

    def execute(self, sql, params=()):
        self.store.statements.append(sql)
        if 'GET_LOCK' in sql:
            self.result = {'acquired': 1}
        elif 'RELEASE_LOCK' in sql:
            self.result = {'released': 1}
        elif 'SELECT output_json' in sql:
            value = self.store.cache.get(params[0])
            self.result = {'output_json': value} if value is not None else None
        elif 'INSERT INTO amazon_content_cache' in sql:
            self.store.cache[params[0]] = params[3]
        elif 'SELECT 1 FROM items_info' in sql:
            self.result = {'1': 1} if self.store.selected else None
        elif 'SELECT * FROM amazon_scraped_products' in sql:
            self.result = self.store.scraped
        elif 'SELECT source_json' in sql:
            if self.store.source:
                self.result = {'source_json': json.dumps(self.store.source)} if self.dictionary else (json.dumps(self.store.source),)
            else:
                self.result = None
        elif 'INSERT INTO amazon_product_sources' in sql:
            self.store.source = json.loads(params[1])
        elif 'UPDATE amazon_scraped_products' in sql:
            self.store.updates.append((sql, params))
        else:
            raise AssertionError(sql)

    def fetchone(self): return self.result
    def close(self): pass


class AmazonContentTest(unittest.TestCase):
    def test_titles_are_detected_from_text_not_storefront(self):
        self.assertFalse(content.needs_translation('Auriculares inalámbricos con cancelación de ruido', 'de'))
        self.assertTrue(content.needs_translation('Wireless headphones with noise cancellation', 'es'))
        self.assertTrue(content.needs_translation('Kopfhörer kabellos mit Geräuschunterdrückung', 'de'))
        self.assertTrue(content.needs_translation('Casque audio sans fil avec réduction de bruit', 'fr'))

    def test_short_titles_and_model_names(self):
        self.assertTrue(content.needs_translation('Wireless headphones'))
        self.assertFalse(content.needs_translation('Auriculares inalámbricos'))
        for title in ['Vestido negro', 'Bandeja de horno', 'Cable HDMI', 'Mesa plegable', 'Silla de oficina', 'Camisa floral']:
            self.assertFalse(content.needs_translation(title), title)
        for title in ['Sony WH-1000XM5', 'Samsung Galaxy S24 Ultra', 'Apple iPhone 15 Pro Max', 'Nike Air Max 90']:
            self.assertFalse(content.needs_translation(title), title)

    def test_spanish_title_never_opens_database_or_calls_openai(self):
        with patch.object(content, 'content_connection', side_effect=AssertionError('DB')), \
             patch.object(content, 'completion_json', side_effect=AssertionError('OpenAI')):
            self.assertEqual(content.spanish_title('Camiseta de algodón para mujer'), 'Camiseta de algodón para mujer')

    def test_translation_reuses_persistent_cache_across_domains(self):
        store = Store()
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', return_value={'titulo': 'Auriculares inalámbricos'}) as generate:
            first = content.spanish_title('Wireless headphones', 'es')
            second = content.spanish_title('Wireless headphones', 'de')
        self.assertEqual(first, second)
        self.assertEqual(generate.call_count, 1)
        self.assertEqual(len(store.cache), 1)

    def test_failed_or_empty_translation_is_not_cached(self):
        store = Store()
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', return_value={'titulo': ''}):
            with self.assertRaises(ValueError):
                content.spanish_title('Wireless headphones')
        self.assertFalse(store.cache)
        self.assertTrue(any('RELEASE_LOCK' in sql for sql in store.statements))

    def test_non_wallapop_products_cannot_generate_an_ad(self):
        store = Store()
        store.selected = False
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', side_effect=AssertionError('OpenAI')):
            with self.assertRaisesRegex(ValueError, 'no seleccionado'):
                content.prepare_ad('B012345678')
        self.assertFalse(store.cache)
        self.assertFalse(store.updates)

    def test_selected_product_gets_one_cached_ad_without_changing_catalogue_title(self):
        store = Store()
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', return_value={
                 'titulo': 'Título del anuncio', 'descripcion': 'Descripción para el comprador.', 'revision': 'Ninguno'}) as generate:
            first = content.prepare_ad('B012345678')
            second = content.prepare_ad('B012345678')
        self.assertEqual(first, second)
        self.assertEqual(generate.call_count, 1)
        self.assertEqual(store.scraped['titulo_amazon'], 'Título del catálogo')
        self.assertTrue(first['descripcion'].endswith('Ref. BestCash B012345678'))
        self.assertTrue(all('titulo_amazon=' not in sql for sql, _ in store.updates))

    def test_original_source_is_used_and_changed_source_invalidates_ad_cache(self):
        store = Store()
        store.source = content.source_data('Original foreign title', 'Original raw description', ['Raw feature'], 'de')
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', return_value={'titulo': 'Título', 'descripcion': 'Descripción'}) as generate:
            content.prepare_ad('B012345678')
            self.assertIn('Original raw description', generate.call_args.args[0])
            store.source['descripcion'] = 'Changed source description'
            content.prepare_ad('B012345678')
        self.assertEqual(generate.call_count, 2)

    def test_delivery_fallback_does_not_replace_amazon_source(self):
        store = Store()
        store.source = content.source_data('Original title', 'Description', domain='de')
        with patch.object(content, 'content_connection', store.connect):
            content.save_source('B012345678', content.source_data('Delivery fallback'))
        self.assertEqual(store.source['titulo'], 'Original title')

    def test_invalid_ad_does_not_update_or_cache(self):
        store = Store()
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'completion_json', return_value={'titulo': 'Título', 'descripcion': ''}):
            with self.assertRaises(ValueError):
                content.prepare_ad('B012345678')
        self.assertFalse(store.cache)
        self.assertFalse(store.updates)

    def test_lot_collection_never_generates_a_description(self):
        from wholesale.pipeline import enrich
        with patch.object(enrich, 'save_source') as save, \
             patch.object(enrich, 'spanish_title', return_value='Título del lote'):
            product = enrich.build_scraped_data_from_product('B012345678', {}, {
                'name': 'Original title', 'description': 'Original description', 'features': ['Original feature']}, 'de')
            fallback = enrich.build_scraped_data_from_delivery('B012345679', {'ItemDesc': 'Delivery title'})
        self.assertIsNone(product['descripcion'])
        self.assertIsNone(product['titulo_breve'])
        self.assertIn('Original description', product['descripcion_tecnica'])
        self.assertEqual(product['titulo_amazon'], 'Título del lote')
        self.assertIsNone(fallback['descripcion'])
        self.assertEqual(fallback['scraping_domain'], 'delivery')
        self.assertEqual(save.call_count, 2)

    def test_general_pipeline_collects_without_generating_an_ad(self):
        from base.bestcash_modules import pipeline
        store = Store()
        with patch.object(pipeline, 'get_connection', return_value=store), \
             patch.object(pipeline, 'get_delivery', return_value={'ItemDesc': 'Camiseta de algodón para mujer'}), \
             patch.object(pipeline, 'intentar_scraping_con_dominios', return_value=({'name': 'Camiseta de algodón para mujer', 'description': 'Descripción de origen', 'features': ['Algodón']}, 'amazon.es')), \
             patch.object(pipeline, 'save_source') as save, \
             patch.object(pipeline, 'download_and_upload_images', return_value=[]), \
             patch.object(pipeline, 'upsert_scraped_product') as upsert, \
             patch.object(content, 'completion_json', side_effect=AssertionError('OpenAI')):
            pipeline.run_pipeline(asin='B012345678', skip_existing=False)
        self.assertEqual(upsert.call_count, 1)
        data = upsert.call_args.args[1]
        self.assertIsNone(data['descripcion'])
        self.assertIsNone(data['titulo_breve'])
        self.assertIn('Descripción de origen', data['descripcion_tecnica'])
        self.assertEqual(save.call_args.args[1]['titulo'], 'Camiseta de algodón para mujer')

    def test_import_only_prepares_accepted_online_wallapop_products(self):
        import importlib.util
        from pathlib import Path
        path = Path(__file__).resolve().parents[1] / 'tpv/wallapop_item_import.py'
        spec = importlib.util.spec_from_file_location('content_import_test', path)
        importer = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(importer)
        class LookupCursor:
            def execute(self, *args): pass
            def fetchone(self): return (1,)
            def close(self): pass
        store = Store()
        store.cursor = lambda **kwargs: LookupCursor()
        rows = [dict(line=i+2, asin=f'B01234567{i}', shop=shop, online=online)
                for i, (shop, online) in enumerate([(5, 1), (5, 1), (1, 1), (5, 0)])]
        result = {'rows': [dict(line=i+2, status='rejected' if i == 1 else 'created') for i in range(4)]}
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'prepare_ad') as prepare:
            outcome = importer.prepare_import_ads(rows, result, lambda _: self.fail('scrape'), lambda _: self.fail('translate'))
        prepare.assert_called_once_with('B012345670')
        self.assertTrue(outcome['publication_ready'])
        self.assertEqual(outcome['prepared_asins'], ['B012345670'])
        with patch.object(content, 'content_connection', store.connect), \
             patch.object(content, 'prepare_ad', side_effect=ValueError('generation failed')):
            failure = importer.prepare_import_ads(rows, result, lambda _: None, lambda x: x)
        self.assertFalse(failure['publication_ready'])
        self.assertFalse(failure['prepared_asins'])
        self.assertEqual(failure['publication_errors'][0]['asin'], 'B012345670')

    def test_price_repair_preserves_text_and_never_uses_openai(self):
        from types import SimpleNamespace
        from unittest.mock import MagicMock
        from tools.wholesale import rescrape_missing_price_image as repair
        conn = MagicMock()
        cursor = conn.cursor.return_value
        args = SimpleNamespace(only_if_missing=False, domains='es', skip_images=True,
                               crawl_timeout=5, crawl_retries=1, max_images=4)
        with patch.object(repair, 'get_existing_product', return_value={'asin': 'B012345678', 'descripcion': 'Anuncio existente'}), \
             patch.object(repair, 'is_missing_price', return_value=True), \
             patch.object(repair, 'is_missing_image', return_value=False), \
             patch.object(repair, 'intentar_scraping_rapido', return_value=({'name': 'Different source title', 'rawPrice': '12.95'}, 'es')), \
             patch.object(content, 'completion_json', side_effect=AssertionError('OpenAI')):
            self.assertEqual(repair.process_asin(conn, 'B012345678', args), 'ok')
        self.assertEqual(cursor.execute.call_count, 1)
        self.assertEqual(cursor.execute.call_args.args[0], 'UPDATE amazon_scraped_products SET precio=%s WHERE asin=%s')

    def test_shopify_blocks_missing_ad_description(self):
        from dataclasses import replace
        from test_shopify_sync import _wallapop_candidate
        candidate = replace(_wallapop_candidate(), description='')
        self.assertIn('missing_description', candidate.issues)
        self.assertFalse(candidate.is_ready_to_publish)


if __name__ == '__main__':
    unittest.main()
