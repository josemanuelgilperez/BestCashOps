#!/usr/bin/env python3
"""Validate generated preview links, source parity and absence of live actions."""
import argparse, json
from pathlib import Path
from html.parser import HTMLParser
from urllib.parse import urlparse, unquote
p=argparse.ArgumentParser();p.add_argument('--output',type=Path,required=True);p.add_argument('--source',type=Path,required=True);a=p.parse_args()
root=a.output.resolve();report=json.loads((root/'build-report.json').read_text());base=report['base_path'];broken=[]
class Links(HTMLParser):
 def handle_starttag(self,tag,attrs):
  d=dict(attrs)
  for key in ('href','src'):
   u=d.get(key,'');path=urlparse(u).path
   if path.startswith(base):
    target=root/unquote(path[len(base):])
    if target.is_dir():target=target/'index.html'
    if not target.exists():broken.append((str(current),u))
for current in root.rglob('*.html'):
 content=current.read_text();Links().feed(content)
 assert 'noindex,nofollow,noarchive' in content,current
 assert 'googletagmanager' not in content,current
 assert 'pallet-admin.js' not in content,current
 assert 'data-pallet-rename-button' not in content,current
assert not broken,broken[:10]
source=json.loads((a.source/'pallets.json').read_text());catalog=json.loads((root/'assets/catalog.json').read_text())
assert len(source)==len(catalog)==report['lots']
lookup={r['code']:r for r in catalog}
for r in source:
 x=lookup[r['code']]
 assert x['precio_final']==r['precio_final'] and x['status']==r['status'],r['code']
 detail=(root/'lotes'/f"{r['code']}.html").read_text()
 if r['status']!='Disponible':assert 'data-add=' not in detail
assert 'id="checkout-form"' in (root/'carrito/index.html').read_text()
assert 'noindex,nofollow,noarchive' in (root/'administracion/index.html').read_text()
print(json.dumps({'passed':True,'lots':len(catalog),'html_pages':len(list(root.rglob('*.html'))),'broken_links':len(broken)}))
