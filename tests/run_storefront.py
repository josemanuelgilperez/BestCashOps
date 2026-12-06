#!/usr/bin/env python3
"""Run storefront suites in separate processes with explicit integration opt-in."""
import argparse
import ast
import importlib
import inspect
import json
import os
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
STOREFRONT = ROOT/'wholesale/storefront'


def selected_modules(folder, integration):
    paths = {p.stem: p for p in folder.glob('test_*.py')}
    graph = {}
    mysql = set()
    for name, path in paths.items():
        imports = set()
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                imports.update(alias.name.split('.')[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imports.add(node.module.split('.')[0])
        graph[name] = imports & paths.keys()
        if 'mysql' in name or 'mysql_test_support' in imports:
            mysql.add(name)
    while True:
        expanded = mysql | {name for name, deps in graph.items() if deps & mysql}
        if expanded == mysql:
            break
        mysql = expanded
    names = mysql if integration else paths.keys() - mysql
    return sorted(names), sorted(paths.keys() - set(names))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--suite', choices=('preview', 'production', 'mysql'), default='production')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    integration = args.suite == 'mysql'
    # Never inherit real mail, payment or operational DB settings from the caller.
    for key in list(os.environ):
        if key.startswith(('STRIPE_', 'COMMERCE_', 'MAIL_', 'SMTP_', 'DB_', 'MYSQL_')):
            os.environ.pop(key)
    folder = STOREFRONT if args.suite == 'preview' else STOREFRONT/'production-candidate'
    sys.path.insert(0, str(folder))
    if integration:
        from mysql_test_support import connection_config
        try:
            connection_config('bestcash_storefront_integration_test')
        except unittest.SkipTest as error:
            parser.error(str(error))
    else:
        os.environ.pop('BESTCASH_STOREFRONT_MYSQL_TESTS', None)

    def no_external_network(event, arguments):
        if event != 'socket.connect':
            return
        address = arguments[1]
        if integration and isinstance(address, tuple) and address[0] in ('127.0.0.1', '::1') and address[1] == int(os.environ['BESTCASH_TEST_MYSQL_PORT']):
            return
        raise RuntimeError('External networking is blocked in storefront tests')

    sys.addaudithook(no_external_network)
    names, excluded = selected_modules(folder, integration)
    suite = unittest.TestSuite()
    import_errors = []
    for name in names:
        try:
            module = importlib.import_module(name)
            # Imported fixture TestCases are not separate test classes.
            for _, cls in inspect.getmembers(module, inspect.isclass):
                if issubclass(cls, unittest.TestCase) and cls.__module__ == name:
                    suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(cls))
        except Exception as error:
            import_errors.append({'module': name, 'error': repr(error)})
    identities = [test.id() for test in suite]
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    success = result.wasSuccessful() and not import_errors and result.testsRun > 0 and not result.skipped
    report = {'suite': args.suite, 'success': success, 'tests_run': result.testsRun,
              'test_ids': sorted(identities), 'modules': names, 'excluded_modules': excluded,
              'failures': [(test.id(), trace) for test, trace in result.failures],
              'errors': [(test.id(), trace) for test, trace in result.errors],
              'skipped': [(test.id(), reason) for test, reason in result.skipped],
              'import_errors': import_errors, 'network': 'blocked except explicit isolated MySQL'}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
    print(f"Storefront {args.suite}: {result.testsRun} tests, {len(result.failures)} failures, "
          f"{len(result.errors)} errors, {len(import_errors)} import errors, {len(result.skipped)} skipped")
    for error in import_errors:
        print(error, file=sys.stderr)
    return 0 if success else 1


if __name__ == '__main__':
    raise SystemExit(main())
