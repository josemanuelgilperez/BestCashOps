"""Opt-in MySQL fixtures restricted to a loopback test server and two test schemas."""
import os
from pathlib import Path
import unittest
import mysql.connector

DATABASES = frozenset({'bestcash_storefront_integration_test', 'bestcash_scan_test'})
_initialized = set()


def connection_config(database):
    if database not in DATABASES:
        raise ValueError('Only the isolated storefront test schemas are allowed')
    if os.getenv('BESTCASH_STOREFRONT_MYSQL_TESTS') != '1':
        raise unittest.SkipTest('MySQL integration requires the explicit isolated test environment')
    host = os.getenv('BESTCASH_TEST_MYSQL_HOST', '')
    port = int(os.getenv('BESTCASH_TEST_MYSQL_PORT', '0'))
    user = os.getenv('BESTCASH_TEST_MYSQL_USER', '')
    password = os.getenv('BESTCASH_TEST_MYSQL_PASSWORD', '')
    if host not in ('127.0.0.1', '::1') or port < 1024 or port == 3306:
        raise ValueError('MySQL tests require loopback and an explicit non-default port')
    if user != 'bestcash_tests' or not password:
        raise ValueError('MySQL tests require the dedicated bestcash_tests account')
    return dict(host=host, port=port, user=user, password=password, database=database,
                charset='utf8mb4', collation='utf8mb4_spanish2_ci', connection_timeout=5)


def connect(database):
    return mysql.connector.connect(**connection_config(database))


def sql_statements(text):
    delimiter = ';'
    pending = ''
    for line in text.splitlines():
        if line.strip().upper().startswith('DELIMITER '):
            if pending.strip():
                raise ValueError('Unexpected incomplete SQL before DELIMITER')
            delimiter = line.strip().split()[1]
            continue
        if not pending and (not line.strip() or line.lstrip().startswith('--')):
            continue
        pending += line + '\n'
        if line.rstrip().endswith(delimiter):
            yield pending.rstrip()[:-len(delimiter)].strip()
            pending = ''
    if pending.strip():
        raise ValueError('Incomplete test schema statement')


def ensure_schema(database):
    config = connection_config(database)
    identity = (config['host'], config['port'], database)
    if identity in _initialized:
        return
    folder = Path(__file__).resolve().parent
    with connect(database) as conn:
        cursor = conn.cursor()
        try:
            for statement in sql_statements((folder/'testing/mysql_schema.sql').read_text()):
                cursor.execute(statement)
            cursor.execute("SHOW TABLES LIKE 'storefront_claims'")
            claims_exists = bool(cursor.fetchone())
            if not claims_exists:
                for statement in sql_statements((folder/'inventory-schema.sql').read_text()):
                    cursor.execute(statement)
            import pallet_admin
            cursor.execute(pallet_admin.SCHEMA)
            conn.commit()
        finally:
            cursor.close()
    _initialized.add(identity)
