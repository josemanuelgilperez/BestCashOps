#!/usr/bin/env python3
"""Build/publish the approved storefront; old exports are inputs, never outputs."""
import argparse, contextlib, fcntl, hashlib, io, json, os, re, ssl, subprocess, sys, tempfile, uuid
from datetime import datetime, timezone
from ftplib import FTP_TLS, error_perm
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
STOREFRONT = BASE / 'storefront'
ACTIVATION = STOREFRONT / '.private' / 'publication.json'
RELEASE = 'storefront-release.json'
TEMPLATE = 'bestcash-storefront-v1'
DIRECT_SHARES = STOREFRONT / '.private' / 'direct-share-pages'


GTM_HEAD = """<!-- Google Tag Manager -->
<script>(function(w,d,s,l,i){w[l]=w[l]||[];w[l].push({'gtm.start':
new Date().getTime(),event:'gtm.js'});var f=d.getElementsByTagName(s)[0],
j=d.createElement(s),dl=l!='dataLayer'?'&l='+l:'';j.async=true;j.src=
'https://www.googletagmanager.com/gtm.js?id='+i+dl;f.parentNode.insertBefore(j,f);
})(window,document,'script','dataLayer','GTM-NBHNC2S2');</script>
<!-- End Google Tag Manager -->"""
GTM_BODY = """<!-- Google Tag Manager (noscript) -->
<noscript><iframe src="https://www.googletagmanager.com/ns.html?id=GTM-NBHNC2S2"
height="0" width="0" style="display:none;visibility:hidden"></iframe></noscript>
<!-- End Google Tag Manager (noscript) -->"""

def install_tag_manager(text):
    # Preserve installation during full publications and automatic report refreshes.
    if '<!-- Google Tag Manager -->' not in text:
        text,count=re.subn(r'(<head\b[^>]*>)',lambda m:m[0]+GTM_HEAD,text,count=1,flags=re.I)
        if count!=1:raise ValueError('Falta head para instalar Google Tag Manager')
    if '<!-- Google Tag Manager (noscript) -->' not in text:
        text,count=re.subn(r'(<body\b[^>]*>)',lambda m:m[0]+GTM_BODY,text,count=1,flags=re.I)
        if count!=1:raise ValueError('Falta body para instalar Google Tag Manager')
    return text

def enabled():
    if not ACTIVATION.exists(): return False
    config = json.loads(ACTIVATION.read_text())
    if config != {'template': TEMPLATE, 'domain': 'ventadelotes.bestcash.es'}:
        raise RuntimeError('Configuración de publicación no válida; se bloquea la subida antigua.')
    return True

def assert_legacy_allowed(ftp=None):
    if enabled(): raise RuntimeError('Publicación antigua bloqueada: utiliza publish_storefront.py.')
    if ftp is not None:
        try:
            ftp.voidcmd('TYPE I')
            ftp.size('/' + RELEASE)
        except error_perm as error:
            if not str(error).startswith('550'): raise
        else: raise RuntimeError('El servidor ya utiliza el nuevo diseño; activa el publicador nuevo en este equipo.')

def digest(path): return hashlib.sha256(path.read_bytes()).hexdigest()

def files_in(output):
    result = {}
    for p in sorted(output.rglob('*')):
        if not p.is_file(): continue
        rel = p.relative_to(output).as_posix()
        if any(part.startswith('.') for part in Path(rel).parts) or p.is_symlink():
            raise ValueError('Archivo oculto o enlace no permitido en publicación')
        if rel == 'build-report.json': continue
        allowed = p.suffix == '.html' or rel in ('robots.txt', 'sitemap.xml','assets/fonts/OFL.txt') or (
            rel.startswith('assets/') and p.suffix.lower() in {'.css','.js','.json','.png','.jpg','.jpeg','.svg','.webp','.woff','.woff2','.ttf','.ico'})
        if not allowed: raise ValueError('Archivo no publicable: ' + rel)
        result[rel] = digest(p)
    for required in ['index.html','lotes/index.html','assets/catalog.json','assets/commerce.js','robots.txt','sitemap.xml']:
        if required not in result: raise ValueError('Falta ' + required)
    return result

def prepare(source, output):
    frontend = STOREFRONT / 'production-candidate' / 'frontend'
    sys.path.insert(0,str(BASE.parent))
    from db import get_connection
    conn=get_connection();cur=conn.cursor(dictionary=True)
    try:
        cur.execute('SELECT code,packets FROM box_envelope_data')
        (source/'envelope-counts.json').write_text(json.dumps({r['code']:r['packets'] for r in cur.fetchall()}))
    finally:cur.close();conn.close()
    if source.resolve() == (BASE/'web'/'output').resolve():
        marker=BASE.parent/'tools'/'wholesale'/'mark_new_lots.py'
        subprocess.run([sys.executable,str(marker),'--site',str(source),'--new-codes-file',str(BASE/'data'/'new_published_pallets.txt')],check=True)
    subprocess.run([sys.executable,str(frontend/'build.py'),'--source',str(source),'--output',str(output),'--base','/'],check=True)
    # build.py remains safe for previews. Only this publisher makes pages indexable.
    for p in output.rglob('*.html'):
        rel=p.relative_to(output).as_posix()
        text=p.read_text()
        text=text.replace('<div class="preview">REVISIÓN PREVIA A PUBLICACIÓN · Pedidos todavía cerrados</div>','')
        text=text.replace('<span>Entorno de revisión</span>','')
        if not rel.startswith(('carrito/','mi-cuenta/','presupuesto/','administracion/','avisos/')):
            text=text.replace('content="noindex,nofollow,noarchive"','content="index,follow"')
        p.write_text(text)
    (output/'robots.txt').write_text('User-agent: *\nDisallow: /administracion/\nDisallow: /mi-cuenta/\nDisallow: /carrito/\nDisallow: /presupuesto/\nDisallow: /avisos/\nSitemap: https://ventadelotes.bestcash.es/sitemap.xml\n')
    # Internal report retains its server-side password protection and is never indexed.
    report=source/'resumen_general.html'
    if report.exists():
        text=report.read_text()
        text=re.sub(r'<meta\b[^>]*name=[\"\']robots[\"\'][^>]*>', '', text, flags=re.I)
        text=text.replace('</head>','<meta name="robots" content="noindex,nofollow,noarchive"></head>')
        (output/'resumen_general.html').write_text(text)
    if DIRECT_SHARES.exists():
        destination=output/'lotes';destination.mkdir(exist_ok=True)
        for shared in sorted(DIRECT_SHARES.iterdir()):
            if not shared.is_file() or not re.fullmatch(r'[A-Za-z0-9_-]+\.html',shared.name):
                raise ValueError('Ficha directa no válida: '+shared.name)
            text=shared.read_text()
            robots=re.search(r'<meta\b[^>]*name=["\']robots["\'][^>]*content=["\']([^"\']+)',text,re.I)
            if not robots or 'noindex' not in robots.group(1).lower():
                raise ValueError('La ficha directa debe ser noindex: '+shared.name)
            (destination/shared.name).write_text(text)
    for page in output.rglob('*.html'):
        page.write_text(install_tag_manager(page.read_text()))
    files_in(output)

def previous_release(ftp):
    data=io.BytesIO()
    try: ftp.retrbinary('RETR /'+RELEASE,data.write)
    except error_perm as error:
        if str(error).startswith('550'): return {'files':{}}
        raise
    if len(data.getvalue())>2_000_000: raise ValueError('Manifiesto remoto excesivo')
    value=json.loads(data.getvalue())
    if value.get('template')!=TEMPLATE or not isinstance(value.get('files'),dict):
        raise ValueError('Manifiesto remoto no reconocido')
    return value

def tombstones(output, previous):
    for rel in previous.get('files',{}):
        if not re.fullmatch(r'lotes/[A-Za-z0-9_-]+\.html',rel) or rel=='lotes/index.html' or (output/rel).exists(): continue
        code=Path(rel).stem
        (output/rel).write_text(install_tag_manager(f'<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width"><meta name="robots" content="noindex,follow"><title>Lote {code} no disponible · BestCash</title><link rel="stylesheet" href="/assets/shop.css"></head><body><main class="wrap section"><h1>Este lote ya no está disponible</h1><p>El lote {code} ha salido del catálogo.</p><a class="button primary" href="/lotes/index.html">Ver los lotes disponibles</a></main></body></html>'))

def put(ftp, rel, data):
    parent=Path(rel).parent
    if str(parent)!='.':
        current=''
        for part in parent.parts:
            current+='/'+part
            try: ftp.mkd(current)
            except error_perm as error:
                if not str(error).startswith('550'): raise
    temporary='/'+rel+'.upload-'+uuid.uuid4().hex
    try:
        ftp.storbinary('STOR '+temporary,io.BytesIO(data))
        if ftp.size(temporary)!=len(data): raise IOError('Tamaño de subida incorrecto: '+rel)
        ftp.rename(temporary,'/'+rel)
    except BaseException:
        try: ftp.delete(temporary)
        except Exception: pass
        raise

def publish(ftp, output):
    previous=previous_release(ftp)
    legacy=STOREFRONT/'.private'/'legacy-public-files.json'
    if not previous['files'] and legacy.exists():
        old_paths=json.loads(legacy.read_text())
        if not isinstance(old_paths,list) or any(not isinstance(p,str) for p in old_paths):raise ValueError('Inventario de migración no válido')
        tombstones(output,{'files':{p:'' for p in old_paths}})
    tombstones(output,previous)
    files=files_in(output)
    ftp.voidcmd('TYPE I')
    interrupted=False
    try: ftp.size('/.storefront-uploading')
    except error_perm as error:
        if not str(error).startswith('550'): raise
    else: interrupted=True
    changed=[r for r,h in files.items() if interrupted or previous['files'].get(r)!=h]
    put(ftp,'.storefront-uploading',b'publication in progress\n')
    # Assets precede pages. Catalog and release manifest commit last so the API
    # never accepts an incomplete release as a new catalog.
    def order(rel):
        return (3 if rel=='assets/catalog.json' else 2 if rel=='index.html' else 0 if rel.startswith('assets/') else 1,rel)
    for rel in sorted(changed,key=order): put(ftp,rel,(output/rel).read_bytes())
    release={'version':1,'template':TEMPLATE,'generated_at':datetime.now(timezone.utc).isoformat(),'catalog_sha256':files['assets/catalog.json'],'files':files}
    put(ftp,RELEASE,(json.dumps(release,ensure_ascii=False,sort_keys=True)+'\n').encode())
    ftp.delete('/.storefront-uploading')
    return {'uploaded':len(changed),'unchanged':len(files)-len(changed),'catalog_sha256':release['catalog_sha256']}

@contextlib.contextmanager
def publication_lock():
    folder=STOREFRONT/'.private';folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    with (folder/'publication.lock').open('a') as stream:
        fcntl.flock(stream,fcntl.LOCK_EX)
        yield

def run(dry_run=False, source=None, output=None):
    from dotenv import load_dotenv
    load_dotenv(BASE.parent/'.env')
    if not dry_run and not enabled(): raise RuntimeError('El nuevo diseño todavía no está activado para producción.')
    with publication_lock(), tempfile.TemporaryDirectory(prefix='bestcash-publish-') as temp:
        target=Path(output) if output else Path(temp)/'site'
        if target.exists() and any(target.iterdir()): raise ValueError('Usa una carpeta de salida vacía')
        prepare(Path(source) if source else BASE/'web'/'output',target)
        if dry_run:
            result={'dry_run':True,'files':len(files_in(target)),'catalog_sha256':digest(target/'assets/catalog.json')}
        else:
            host=os.environ.get('FTP_HOST','bestcash-es.espacioseguro.com')
            with FTP_TLS(context=ssl.create_default_context(),timeout=60) as ftp:
                ftp.connect(host,21);ftp.login(os.environ['FTP_USER'],os.environ['FTP_PASS']);ftp.prot_p();ftp.set_pasv(True)
                result=publish(ftp,target)
        print(json.dumps(result,ensure_ascii=False))
        return result

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--dry-run',action='store_true');parser.add_argument('--source',type=Path);parser.add_argument('--output',type=Path);args=parser.parse_args()
    run(args.dry_run,args.source,args.output)
