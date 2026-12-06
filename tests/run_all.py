#!/usr/bin/env python3
"""Run the same Python and JavaScript tests locally and on the production host."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / 'tests'


def test_ids(suite):
    for test in suite:
        if isinstance(test, unittest.TestSuite):
            yield from test_ids(test)
        else:
            yield test.id()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, help='Write a JSON report with test identities and file hashes.')
    parser.add_argument('--mysql', action='store_true', help='Also run explicitly configured isolated MySQL integration tests.')
    args = parser.parse_args()
    os.chdir(ROOT)
    sys.path.insert(0, str(ROOT))
    node = os.getenv('BESTCASH_TEST_NODE') or shutil.which('node')
    if not node:
        portable = ROOT / '.test-tools/node/bin/node'
        if portable.is_file():
            node = str(portable)
    if not node:
        parser.error('Node.js is required for JavaScript tests; install it or set BESTCASH_TEST_NODE.')
    node_version = subprocess.check_output([node, '--version'], text=True).strip()
    suite = unittest.defaultTestLoader.discover(str(TESTS), pattern='test_*.py')
    identities = sorted(test_ids(suite))
    hashes = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in sorted(TESTS.iterdir()) if p.is_file() and p.suffix in ('.py', '.js')}
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    javascript = {}
    for path in sorted(TESTS.glob('test_*.js')):
        completed = subprocess.run([node, str(path)], cwd=ROOT)
        javascript[str(path.relative_to(ROOT))] = completed.returncode
    storefront = {}
    import tempfile
    with tempfile.TemporaryDirectory(prefix='bestcash-test-results-') as folder:
        for name in ['preview', 'production'] + (['mysql'] if args.mysql else []):
            output = Path(folder)/(name+'.json')
            run = subprocess.run([sys.executable, str(TESTS/'run_storefront.py'), '--suite', name, '--report', str(output)], cwd=ROOT)
            storefront[name] = json.loads(output.read_text()) if output.exists() else {'success': False, 'exit_code': run.returncode}
            if run.returncode:
                storefront[name]['success'] = False
    success = result.wasSuccessful() and all(code == 0 for code in javascript.values()) and all(r['success'] for r in storefront.values())
    report = {'success': success, 'python_version': platform.python_version(),
              'node_version': node_version, 'python_test_ids': identities,
              'python_tests_run': result.testsRun, 'python_failures': len(result.failures),
              'python_errors': len(result.errors), 'python_skipped': len(result.skipped),
              'javascript_exit_codes': javascript, 'test_file_sha256': hashes, 'storefront': storefront}
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(f"Python: {result.testsRun} tests; JavaScript: {len(javascript)} files; "
          f"Node: {node_version}; result: {'PASS' if success else 'FAIL'}")
    return 0 if success else 1


if __name__ == '__main__':
    raise SystemExit(main())
