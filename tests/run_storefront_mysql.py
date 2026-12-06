#!/usr/bin/env python3
"""Run integration tests in a disposable MySQL container, with synthetic schemas only."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', default='mysql:8.0')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    name = 'bestcash-storefront-tests-' + secrets.token_hex(5)
    root_password = secrets.token_urlsafe(24)
    test_password = secrets.token_urlsafe(24)
    created = False
    try:
        command = ['docker', 'run', '--detach', '--rm', '--name', name,
                   '--publish', '127.0.0.1::3306', '--tmpfs', '/var/lib/mysql',
                   '--label', 'bestcash.purpose=isolated-storefront-tests',
                   '--env', 'MYSQL_ROOT_PASSWORD='+root_password,
                   '--env', 'MYSQL_USER=bestcash_tests', '--env', 'MYSQL_PASSWORD='+test_password,
                   '--env', 'MYSQL_DATABASE=bestcash_storefront_integration_test', args.image, '--skip-log-bin']
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL)
        created = True
        admin = ['docker', 'exec', '--env', 'MYSQL_PWD='+root_password, '-i', name,
                 'mysql', '--user=root', '--batch', '--skip-column-names']
        deadline = time.monotonic()+120
        while time.monotonic() < deadline:
            probe = subprocess.run(admin, input='SELECT 1;', text=True, capture_output=True, timeout=5)
            if probe.returncode == 0:
                break
            time.sleep(1)
        else:
            raise RuntimeError('Disposable MySQL did not become ready within 120 seconds')
        sql = "CREATE DATABASE bestcash_scan_test CHARACTER SET utf8mb4 COLLATE utf8mb4_spanish2_ci;\nGRANT ALL ON bestcash_scan_test.* TO 'bestcash_tests'@'%';\n"
        subprocess.run(admin, input=sql, text=True, check=True, stdout=subprocess.DEVNULL)
        ports = json.loads(subprocess.check_output(['docker','inspect','--format','{{json .NetworkSettings.Ports}}',name], text=True))
        port = ports['3306/tcp'][0]['HostPort']
        env = dict(os.environ, BESTCASH_STOREFRONT_MYSQL_TESTS='1',
                   BESTCASH_TEST_MYSQL_HOST='127.0.0.1', BESTCASH_TEST_MYSQL_PORT=port,
                   BESTCASH_TEST_MYSQL_USER='bestcash_tests', BESTCASH_TEST_MYSQL_PASSWORD=test_password)
        command = [sys.executable, str(ROOT/'tests/run_storefront.py'), '--suite', 'mysql']
        if args.report:
            command += ['--report',str(args.report.resolve())]
        print('Running synthetic MySQL fixtures on loopback with a dedicated test account', flush=True)
        return subprocess.run(command, cwd=ROOT, env=env).returncode
    finally:
        if created:
            cleanup = subprocess.run(['docker','rm','--force',name], capture_output=True, text=True)
            if cleanup.returncode:
                print('Could not remove test container '+name, file=sys.stderr)
            else:
                print('Disposable MySQL container removed', flush=True)


if __name__ == '__main__':
    raise SystemExit(main())
