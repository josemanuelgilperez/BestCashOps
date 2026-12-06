"""Install only the staging alerts route and isolated service. Run on the Apps host."""
from pathlib import Path
import shutil,subprocess,time
root=Path('/srv/bestcash/previews/ventadelotes');service=root/'service';service.mkdir(exist_ok=True)
shutil.copy2(Path(__file__).parent/'alerts_server.py',service/'alerts_server.py')
unit=Path('/etc/systemd/system/bestcash-lotes-preview-alerts.service')
unit.write_text('''[Unit]
Description=BestCash lotes preview subscriptions (no email delivery)
After=network.target
[Service]
Type=simple
DynamicUser=yes
StateDirectory=bestcash-lotes-preview
StateDirectoryMode=0700
UMask=0077
ExecStart=/usr/bin/python3 /srv/bestcash/previews/ventadelotes/service/alerts_server.py --db /var/lib/bestcash-lotes-preview/alerts.sqlite3 --catalog /srv/bestcash/previews/ventadelotes/current/assets/catalog.json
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
subprocess.run(['systemctl','daemon-reload'],check=True)
subprocess.run(['systemctl','enable','--now',unit.name],check=True)
subprocess.run(['systemctl','restart',unit.name],check=True)
config=Path('/etc/nginx/sites-enabled/bestcash');original=config.read_text()
marker='  # BEGIN VENTADELOTES ALERTS PREVIEW'
if marker not in original:
 needle='  # BEGIN VENTADELOTES PREVIEW'
 assert original.count(needle)==1,'Unexpected preview configuration'
 block='''  # BEGIN VENTADELOTES ALERTS PREVIEW
  location ^~ /pruebas-lotes/api/alerts/ {
    proxy_pass http://127.0.0.1:9096;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header Host $host;
    client_max_body_size 8k;
    proxy_read_timeout 10s;
    access_log off;
    add_header X-Robots-Tag "noindex, nofollow, noarchive" always;
    add_header Cache-Control "no-store" always;
  }
  # END VENTADELOTES ALERTS PREVIEW
'''
 backup=Path('/etc/nginx/bestcash.before-preview-alerts-'+str(int(time.time())))
 shutil.copy2(config,backup);config.write_text(original.replace(needle,block+needle,1))
 check=subprocess.run(['nginx','-t'],capture_output=True,text=True)
 if check.returncode:
  shutil.copy2(backup,config);raise RuntimeError(check.stderr)
 subprocess.run(['systemctl','reload','nginx'],check=True)
print('Isolated staging alerts installed. No email delivery is configured.')
