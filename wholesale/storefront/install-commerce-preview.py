"""Install isolated commerce in staging only. Credentials are never part of static assets."""
from pathlib import Path
import shutil,subprocess,time
root=Path('/srv/bestcash/previews/ventadelotes');service=root/'commerce-service';service.mkdir(exist_ok=True)
for name in ('commerce.py','commerce_server.py','stripe_test.py','billing.py','invoice_template.py'):shutil.copy2(Path(__file__).parent/name,service/name)
private=Path('/etc/bestcash-lotes-preview');private.mkdir(mode=0o700,exist_ok=True)
credential=private/'commerce-bootstrap.json'
if not credential.exists():shutil.copy2(Path(__file__).parent/'bootstrap.json',credential);credential.chmod(0o600)
env=private/'commerce.env'
if not env.exists():env.write_text('STRIPE_TEST_SECRET_KEY=\nSTRIPE_TEST_WEBHOOK_SECRET=\nCOMMERCE_ORIGIN=https://recepcion.bestcash.es\n');env.chmod(0o600)
unit=Path('/etc/systemd/system/bestcash-lotes-preview-commerce.service')
unit.write_text('''[Unit]
Description=BestCash test-only pallet commerce
After=network.target
[Service]
Type=simple
DynamicUser=yes
StateDirectory=bestcash-lotes-commerce
StateDirectoryMode=0700
UMask=0077
EnvironmentFile=/etc/bestcash-lotes-preview/commerce.env
LoadCredential=bootstrap:/etc/bestcash-lotes-preview/commerce-bootstrap.json
ExecStart=/usr/bin/python3 /srv/bestcash/previews/ventadelotes/commerce-service/commerce_server.py --db /var/lib/bestcash-lotes-commerce/commerce.sqlite3 --catalog /srv/bestcash/previews/ventadelotes/current/assets/catalog.json --rates /srv/bestcash/previews/ventadelotes/current/assets/shipping-rates.json --bootstrap %d/bootstrap
Restart=on-failure
RestartSec=5
NoNewPrivileges=yes
PrivateTmp=yes
ProtectHome=yes
ProtectSystem=strict
RestrictAddressFamilies=AF_INET AF_UNIX
[Install]
WantedBy=multi-user.target
''')
subprocess.run(['systemctl','daemon-reload'],check=True);subprocess.run(['systemctl','enable','--now',unit.name],check=True);subprocess.run(['systemctl','restart',unit.name],check=True)
config=Path('/etc/nginx/sites-enabled/bestcash');original=config.read_text();marker='  # BEGIN VENTADELOTES COMMERCE PREVIEW'
if marker not in original:
 needle='  # BEGIN VENTADELOTES PREVIEW';assert original.count(needle)==1,'Unexpected configuration'
 block='''  # BEGIN VENTADELOTES COMMERCE PREVIEW
  location ^~ /pruebas-lotes/api/commerce/ {
    proxy_pass http://127.0.0.1:9097;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header Host $host;
    client_max_body_size 128k;
    proxy_read_timeout 30s;
    access_log off;
    add_header X-Robots-Tag "noindex, nofollow, noarchive" always;
    add_header Cache-Control "no-store" always;
  }
  # END VENTADELOTES COMMERCE PREVIEW
'''
 backup=Path('/etc/nginx/bestcash.before-preview-commerce-'+str(int(time.time())));shutil.copy2(config,backup);config.write_text(original.replace(needle,block+needle,1));check=subprocess.run(['nginx','-t'],capture_output=True,text=True)
 if check.returncode:shutil.copy2(backup,config);raise RuntimeError(check.stderr)
 subprocess.run(['systemctl','reload','nginx'],check=True)
print('Isolated test-only commerce installed.')
