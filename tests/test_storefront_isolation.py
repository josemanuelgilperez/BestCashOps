import importlib.util
import os
from pathlib import Path
import unittest
from unittest.mock import patch

PATH = Path(__file__).resolve().parents[1]/'wholesale/storefront/production-candidate/mysql_test_support.py'
spec = importlib.util.spec_from_file_location('storefront_mysql_isolation', PATH)
support = importlib.util.module_from_spec(spec)
spec.loader.exec_module(support)


class StorefrontIsolationTests(unittest.TestCase):
    def test_mysql_is_opt_in(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(support.mysql.connector, 'connect') as connect:
            with self.assertRaises(unittest.SkipTest):
                support.connect('bestcash_storefront_integration_test')
            connect.assert_not_called()

    def test_operational_databases_hosts_and_accounts_are_rejected(self):
        valid = dict(BESTCASH_STOREFRONT_MYSQL_TESTS='1',BESTCASH_TEST_MYSQL_HOST='127.0.0.1',
                     BESTCASH_TEST_MYSQL_PORT='33307',BESTCASH_TEST_MYSQL_USER='bestcash_tests',
                     BESTCASH_TEST_MYSQL_PASSWORD='synthetic-test-password')
        with patch.dict(os.environ,valid,clear=True):
            with self.assertRaises(ValueError):
                support.connection_config('bestcash')
        for change in ({'BESTCASH_TEST_MYSQL_HOST':'192.0.2.1'},
                       {'BESTCASH_TEST_MYSQL_PORT':'3306'},
                       {'BESTCASH_TEST_MYSQL_USER':'root'}):
            with patch.dict(os.environ,{**valid,**change},clear=True),patch.object(support.mysql.connector,'connect') as connect:
                with self.assertRaises(ValueError):
                    support.connect('bestcash_storefront_integration_test')
                connect.assert_not_called()

    def test_sql_fixture_parser_preserves_trigger_bodies(self):
        source="CREATE TABLE fixture(id INT);\nDELIMITER //\nCREATE TRIGGER fixture_trigger BEFORE INSERT ON fixture FOR EACH ROW\nBEGIN\n SET NEW.id=1;\n SET NEW.id=2;\nEND//\nDELIMITER ;\n"
        statements=list(support.sql_statements(source))
        self.assertEqual(len(statements),2)
        self.assertIn('SET NEW.id=1;\n SET NEW.id=2;',statements[1])
        with self.assertRaises(ValueError):
            list(support.sql_statements('CREATE TABLE incomplete(id INT)'))


if __name__=='__main__':
    unittest.main()
