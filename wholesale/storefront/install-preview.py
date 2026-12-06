from pathlib import Path
import subprocess, shutil, time
config=Path('/etc/nginx/sites-enabled/bestcash').resolve()
text=config.read_text()
marker='# BEGIN VENTADELOTES PREVIEW'
block='''
  # BEGIN VENTADELOTES PREVIEW
  location = /pruebas-lotes { return 302 /pruebas-lotes/; }
  location ^~ /pruebas-lotes/ {
    alias /srv/bestcash/previews/ventadelotes/current/;
    index index.html;
    autoindex off;
    add_header X-Robots-Tag "noindex, nofollow, noarchive" always;
    add_header Cache-Control "no-store" always;
    add_header X-Content-Type-Options "nosniff" always;
  }
  # END VENTADELOTES PREVIEW
'''
if marker not in text:
 needle='  server_name 82.223.203.117 recepcion.bestcash.es;'
 assert text.count(needle)==2,'Unexpected configuration; refusing to edit'
 # Only the first occurrence is the existing TLS server; leave the HTTP redirect intact.
 updated=text.replace(needle,needle+'\n'+block,1)
 backup=Path('/etc/nginx/bestcash.before-lotes-preview-'+str(int(time.time())))
 shutil.copy2(config,backup);config.write_text(updated)
 check=subprocess.run(['nginx','-t'],capture_output=True,text=True)
 if check.returncode:
  shutil.copy2(backup,config)
  raise RuntimeError(check.stderr)
 subprocess.run(['systemctl','reload','nginx'],check=True)
 print('Preview location installed; existing configuration backed up.')
else:
 print('Preview location already installed.')
