#!/usr/bin/env python3
"""Build an isolated storefront preview from the existing wholesale HTML export."""
import argparse, json, re, html, shutil, hashlib, unicodedata
from pathlib import Path
from urllib.parse import quote
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from commerce_views import account, checkout, admin
from admin_shell import admin_shell
from features import feature_links, guide, calculator, alerts, community, photo_dialog
from production_content import pages as production_pages
from content import SEO, CATEGORY_COPY, MODALS, benefits, dialog, shipping_form, delivery_options, shopping_routes, about

FIRST_LOT_MESSAGE = 'Hola José Manuel, estoy buscando mi primer lote. Me interesan ___ y mi presupuesto aproximado es de ___ €.'
FIRST_LOT_BUTTON = f'<a class="button secondary" href="https://wa.me/34654130603?text={quote(FIRST_LOT_MESSAGE)}" target="_blank" rel="noopener">Ayúdame a elegir mi primer lote</a>'

def esc(v): return html.escape(str(v), quote=True)
def money(v): return f'{float(v):,.2f}'.replace(',', '_').replace('.', ',').replace('_', '.') + ' €'
def gross(v): return (Decimal(str(v))*Decimal('1.21')).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP)
def slug(v): return re.sub(r'[^a-z0-9]+','-',unicodedata.normalize('NFKD',v).encode('ascii','ignore').decode().lower()).strip('-')

def production_copy(markup):
    replacements={
      'Añadir al carrito de prueba':'Añadir al carrito',
      'Confirmar pedido de prueba':'Confirmar pedido',
      'Crear cuenta de pruebas':'Crear cuenta',
      'Gestión de operaciones de prueba.':'Gestión de pedidos, reservas y facturas.',
      'Operaciones de prueba. No se cobra dinero ni se apartan pallets del almacén real.':'Revisa el desglose antes de confirmar tu pedido.',
      'Los pagos online se realizan con Stripe en modo de pruebas.':'Los pagos con tarjeta se realizan en la página segura de Stripe.',
      'Acepto las condiciones y la privacidad del entorno de pruebas.':'Acepto las condiciones de contratación y la política de privacidad.',
      'Entorno de pruebas: utiliza datos ficticios. Los pedidos y reservas afectan solo al catálogo de pruebas. Los avisos se muestran en tu cuenta; no se envían correos.':'Consulta tus pedidos, pagos y avisos desde tu cuenta.',
      'Administración del entorno de pruebas. Todos los cambios quedan registrados y afectan únicamente a esta copia del catálogo.':'Los cambios quedan registrados y afectan al inventario compartido.',
      'Las tarifas de transporte siguen pendientes de incorporación.':'El transporte se calcula por código postal y número de pallets, más un 21 % de IVA.',
      'La identificación fiscal y el domicilio del titular se incorporarán al documento definitivo.':'Titular: BESTCASH SLU, NIF B72508591. Calle Lanzarote, 12, 28700 San Sebastián de los Reyes (Madrid).',
      'Precios y disponibilidad de la copia de origen. No representan una oferta de compra en este entorno de pruebas.':'Precios con IVA incluido y base sin IVA indicada. El transporte se calcula aparte. La disponibilidad y el importe se comprueban al preparar el pedido.',
      'No. En esta versión no se realizan reservas reales. En la versión final, la reserva se confirmará con el pago de la señal o con la modalidad VIP autorizada.':'Añadir al carrito no reserva el pallet. Al confirmar el pedido se bloquea temporalmente durante el pago. La reserva se confirma con la señal o con la modalidad VIP autorizada.',
      'El modelo propuesto permite':'Puedes',
      '<span>Versión de pruebas · Pendiente de fotografías</span>':'',
      '<span>Versión de pruebas · Pendiente de testimonios</span>':''
    }
    for old,new in replacements.items():markup=markup.replace(old,new)
    return markup

def build(source, output, base, rates=None):
    source, output = source.resolve(), output.resolve()
    if source == output or source in output.parents or output in source.parents:
        raise ValueError('Source and output must be separate directories')
    if base != '/' and (not base.startswith('/') or not base.endswith('/') or '..' in base):
        raise ValueError('Base must be an absolute path ending in /')
    rates_path=Path(rates) if rates is not None else Path(__file__).with_name('shipping-rates.json')
    if not rates_path.is_file():
        raise ValueError('Provide shipping configuration with --rates; shipping-rates.example.json is a disabled test example')
    rates_config=json.loads(rates_path.read_text())
    if type(rates_config.get('enabled')) is not bool or not isinstance(rates_config.get('rates'),list):
        raise ValueError('Invalid shipping configuration')
    output.mkdir(parents=True, exist_ok=True)
    assets=output/'assets'; assets.mkdir(exist_ok=True)
    for name in ('shop.css','shop.js','shipping.js','features.js','billing.js','commerce.js','manual.js','envelopes.css','envelopes.js','pallet-admin.js','scan-pallets.js','newsletters.js','followup.js'): shutil.copy(Path(__file__).parent/name, assets/name)
    shutil.copy(rates_path, assets/'shipping-rates.json')
    brand=source/'assets/img' if (source/'assets/img').is_dir() else Path(__file__).parent/'brand'
    shutil.copytree(brand, assets/'img', dirs_exist_ok=True)
    shutil.copytree(Path(__file__).parent/'fonts', assets/'fonts', dirs_exist_ok=True)
    (assets/'benefits.json').write_text(json.dumps(MODALS,ensure_ascii=False))
    community_config={"photos":[],"stories":[],"demo":False}
    community_source=Path(__file__).parent/'community'
    if community_source.exists(): shutil.copytree(community_source,assets/'community',dirs_exist_ok=True)
    generated_paths=[]
    raw=json.loads((source/'pallets.json').read_text())
    index=(source/'lotes/index.html').read_text()
    new_codes=set(re.findall(r'data-pallet-code="([^"]+)"\s+data-new-lot="1"', index))
    counts=json.loads((source/'envelope-counts.json').read_text()) if (source/'envelope-counts.json').exists() else {}
    for entry in raw:
        typed=bool(re.search(r'\bTIPO\s*[AB]\b',entry.get('name',''),re.I))
        entry['content_quantity']=counts.get(entry['code']) if typed else entry['total_units']
        entry['content_unit']='sobres' if typed else 'artículos'
        entry['content_text']=(str(entry['content_quantity']) if entry['content_quantity'] is not None else 'Cantidad pendiente de registrar')+' '+entry['content_unit']
    records=[]
    names={'electronica':'Electrónica','iluminacion':'Iluminación','aire-libre':'Aire libre','textil':'Textil','sobre-sorpresa':'Sobres sorpresa','sobres-sorpresa':'Sobres sorpresa'}
    for r in raw:
        code=str(r['code'])
        if not re.fullmatch(r'[A-Za-z0-9_-]+',code): raise ValueError('Unsafe product code')
        f=source/'lotes'/f'{code}.html'
        if not f.exists(): raise ValueError(f'Missing source detail {code}')
        detail=f.read_text()
        category=names.get(slug(r['category_name']),unicodedata.normalize('NFC',r['category_name']))
        category_slug=slug(category)
        # Preserve the explicit liquidation grouping from the source catalog.
        if 'liquidaciones-especiales' in r.get('category_page',''):
            category,category_slug='Liquidaciones especiales','liquidaciones-especiales'
        name=unicodedata.normalize('NFC',r['name'])
        if name.lower() in ('vacío','vacio',''): name=f'Lote de {category.lower()}'
        pictures=re.findall(r'<img\s+src="([^"]+)"\s+class="product"',detail)
        pictures=[html.unescape(x) for x in pictures if x.startswith('https://') and not any(token in x.lower() for token in ('no-image','no_image','notfound','not-found','placeholder','imagen-no','image_not'))]
        table=re.search(r'<table\b.*?</table>', detail,re.S)
        # Reuse the entire item manifest, while removing inline events and scripts.
        table=table.group(0) if table else '<p>Contenido no disponible en la copia de origen.</p>'
        table=re.sub(r'\s+on\w+="[^"]*"','',table)
        table=table.replace('target="_blank"','target="_blank" rel="noopener noreferrer"')
        table=table.replace('Precio ud.', 'Precio ud. sin IVA')
        table=table.replace('class="product"','class="product" loading="lazy" alt="Imagen de referencia del artículo"')
        def zoom_picture(match):
            tag=match.group(0)
            source_match=re.search(r'src="([^"]+)"',tag)
            if not source_match:return tag
            src=source_match.group(1)
            if not src.startswith('https://') or any(x in src.lower() for x in ('no-image','no_image','notfound','not-found','placeholder','imagen-no','image_not')):return '<span class="muted small">Sin imagen</span>'
            return f'<a class="zoom-photo" href="{src}" aria-label="Ampliar imagen del artículo">{tag}<span>Ampliar ↗</span></a>'
        table=re.sub(r'<img[^>]*class="product"[^>]*>',zoom_picture,table)
        r=dict(r,name=name,category_name=category,category_slug=category_slug,images=pictures[:3],is_new=code in new_codes,table=table)
        records.append(r)
    by_code={r['code']:r for r in records}
    if len(by_code)!=len(records): raise ValueError('Duplicate catalog codes')
    cats=sorted({r['category_slug']:r['category_name'] for r in records}.items(),key=lambda x:x[1])
    asset_versions={('assets/'+p.name):hashlib.sha256(p.read_bytes()).hexdigest()[:12] for p in assets.iterdir() if p.suffix in ('.css','.js')}
    def url(path=''): return base+path+('?v='+asset_versions[path] if path in asset_versions else '')
    def a(path,label,cls=''): return f'<a class="{cls}" href="{url(path)}">{label}</a>'
    def page(path,title,body,active=''):
        title, description=SEO.get(path,(title, f'{title}. Consulta contenido, disponibilidad y precios en BestCash, mayorista de lotes y liquidaciones para revender.'))
        canonical_path='liquidaciones-especiales/' if path=='categorias/liquidaciones-especiales.html' else path
        full_url='https://ventadelotes.bestcash.es'+url(canonical_path)
        if path.startswith('categorias/'):
            category_key=Path(path).stem
            description=CATEGORY_COPY.get(category_key,f'{title} al por mayor. Compara lotes en liquidación, referencias y unidades para tu tienda, venta online o mercadillo.')
        breadcrumb=[{'@type':'ListItem','position':1,'name':'Inicio','item':'https://ventadelotes.bestcash.es'+url()}]
        if path: breadcrumb.append({'@type':'ListItem','position':2,'name':title,'item':full_url})
        graph=[{'@context':'https://schema.org','@type':'BreadcrumbList','itemListElement':breadcrumb}]
        if path.startswith('lotes/') and Path(path).stem in by_code:
            r=by_code[Path(path).stem]
            description=f"Lote {r['code']}: {r['name']}, {r['content_text']}. Consulta el contenido y el PVP de referencia de este lote de liquidación en BestCash."
            graph.append({'@context':'https://schema.org','@type':'Product','name':r['name'],'sku':r['code'],'category':r['category_name'],'image':r['images'],'description':description})
        schema=json.dumps(graph,ensure_ascii=False).replace('<','\\u003c')
        generated_paths.append(path)

        nav=''.join(a(p,t,('active ' if k==active else '')+('nav-deals' if k=='deals' else '')) for p,t,k in [('','Inicio','home'),('lotes/index.html','Tienda de lotes','shop'),('liquidaciones-especiales/','Liquidaciones especiales','deals'),('como-comprar/','Cómo comprar','buy'),('primer-lote/','Tu primer lote','guide'),('envios-y-recogidas/','Envíos y recogidas','shipping'),('sobre-nosotros/','Sobre nosotros','about'),('contacto/','Contacto','contact')])
        markup=f'''<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex,nofollow,noarchive"><title>{esc(title)} · BestCash</title><meta name="description" content="{esc(description)}"><link rel="canonical" href="{esc(full_url)}"><meta property="og:title" content="{esc(title)} · BestCash"><meta property="og:description" content="{esc(description)}"><meta property="og:type" content="website"><meta property="og:url" content="{esc(full_url)}"><script type="application/ld+json">{schema}</script><meta name="theme-color" content="#0078be"><link rel="icon" href="{url('assets/img/logo-bestcash.png')}"><link rel="stylesheet" href="{url('assets/shop.css')}"><script src="{url('assets/shipping.js')}" defer></script><script src="{url('assets/shop.js')}" defer></script><script src="{url('assets/features.js')}" defer></script><script src="{url('assets/billing.js')}" defer></script><script src="{url('assets/commerce.js')}" defer></script></head><body data-base="{base}" data-api="https://recepcion.bestcash.es/api/lotes/" data-mode="live"><a class="skip" href="#main">Saltar al contenido</a><div class="preview">REVISIÓN PREVIA A PUBLICACIÓN · Pedidos todavía cerrados</div><header><div class="header-main wrap">{a('',f'<img src="{url("assets/img/logo-bestcash.png")}" alt="BestCash"><span>Lotes de Liquidación<br>para tu Negocio</span>','brand')}<form class="search" action="{url('lotes/index.html')}"><label class="sr" for="global-search">Buscar en el catálogo</label><input id="global-search" type="search" name="q" placeholder="Buscar lotes o código…"><button aria-label="Buscar">⌕</button></form><div class="account">{a('mi-cuenta/','Mi cuenta')}{a('carrito/','Carrito <span data-cart-count>0</span>','cart-link')}</div></div><nav class="wrap" aria-label="Principal">{nav}</nav></header><main id="main">{body}</main>{benefits() if path and not path.startswith("administracion/") else ""}{dialog()}{photo_dialog()}<footer><div class="wrap footer-grid"><div><strong class="footer-brand">BestCash<span> / LOTES</span></strong><p>Mercancía para tu próximo paso.<br>Lotes para comercio, venta online y profesionales.</p></div><div><h3>Explora</h3>{a('lotes/index.html','Todos los lotes')}{a('lotes/index.html?f=nuevos','Novedades')}{a('liquidaciones-especiales/','Liquidaciones especiales')}{a('sobre-nosotros/','Sobre nosotros')}</div><div><h3>Te ayudamos</h3>{a('como-comprar/','Cómo comprar')}{a('envios-y-recogidas/','Envíos y recogidas')}{a('preguntas-frecuentes/','Preguntas frecuentes')}{a('primer-lote/','Tu primer lote')}{a('calculadora-margen/','Calculadora de margen')}{a('avisos/','Avisos de nuevos lotes')}{a('almacen-y-clientes/','Almacén y clientes')}{a('contacto/','Contacto')}</div><div><h3>Hablemos</h3><a href="mailto:comercial@bestcash.es">comercial@bestcash.es</a><a href="https://wa.me/34654130603">WhatsApp · 654 130 603</a></div></div><div class="wrap footer-bottom"><span>© 2026 BestCash</span>{a('condiciones/','Condiciones de contratación')}{a('cancelaciones-devoluciones/','Cancelaciones y devoluciones')}{a('reembolsos/','Reembolsos')}{a('privacidad/','Privacidad y cookies')}<span>Entorno de revisión</span></div></footer><div id="toast" role="status" aria-live="polite"></div></body></html>'''
        if path.startswith("administracion/"):
            markup=markup.replace('</head>', '<link rel="stylesheet" href="'+url('assets/envelopes.css')+'"></head>')
            if path=='administracion/seguimiento/':
                markup=markup.replace('</head>', '<script defer src="'+url('assets/followup.js')+'"></script></head>')
            markup=admin_shell(markup, base, path.strip("/").split("/")[-1] if path != "administracion/" else "inicio")
            markup=markup.replace('<script src="'+url('assets/commerce.js')+'"', '<script src="'+url('assets/scan-pallets.js')+'" defer></script><script src="'+url('assets/newsletters.js')+'" defer></script><script src="'+url('assets/pallet-admin.js')+'" defer></script><script src="'+url('assets/envelopes.js')+'" defer></script><script src="'+url('assets/manual.js')+'" defer></script><script src="'+url('assets/commerce.js')+'"')
        markup=production_copy(markup)
        dest=output/path
        if path=='' or path.endswith('/'): dest=dest/'index.html'
        dest.parent.mkdir(parents=True,exist_ok=True);dest.write_text(markup)
    def image(r):
        return f'<img src="{esc(r["images"][0])}" loading="lazy" alt="Referencia de un artículo de {esc(r["name"])}">' if r['images'] else '<div class="image-placeholder">BC<span>Contenido detallado en la ficha</span></div>'
    def saving(r):
        pvp=Decimal(str(r.get('pvp_total') or 0)); price=gross(r.get('precio_final') or 0)
        if pvp<=0 or price<0 or price>=pvp:return ''
        percentage=((pvp-price)*100/pvp).quantize(Decimal('0.1'),rounding=ROUND_HALF_UP)
        return format(percentage,'f').rstrip('0').rstrip('.').replace('.',',')
    def saving_badge(r):
        value=saving(r)
        return f'<span class="saving-circle" aria-label="{value} por ciento menos que el PVP de referencia"><strong>−{value}%</strong><small>sobre PVP</small></span>' if value else ''
    def card(r):
        status=r['status'];badge='reserved' if status=='Reservado' else ''
        return f'''<article class="lot-card" data-code="{esc(r['code'])}" data-search="{esc((r['code']+' '+r['name']+' '+r['category_name']).lower())}" data-price="{r['precio_final']}" data-category="{r['category_slug']}" data-status="{esc(status)}" data-new="{int(r['is_new'])}"><a class="card-image" href="{url('lotes/'+r['code']+'.html')}">{image(r)}<span class="badge {badge}">{esc(status)}</span>{saving_badge(r)}{'<span class="new">Novedad</span>' if r['is_new'] else ''}</a><div class="card-info"><p class="eyebrow">{esc(r['category_name'])} · {esc(r['code'])}</p><h3>{a('lotes/'+r['code']+'.html',esc(r['name']))}</h3><p class="muted">{r['content_text']} · Lote completo</p><p class="card-pvp">PVP de referencia <strong>{money(r['pvp_total'])}</strong></p><div class="card-bottom"><strong>{money(gross(r['precio_final']))}</strong>{a('lotes/'+r['code']+'.html','Ver lote →','view-lot')}</div><small>IVA incluido · {money(r['precio_final'])} sin IVA · Transporte aparte</small></div></article>'''
    def grid(rs): return '<div class="product-grid">'+''.join(card(r) for r in rs)+'</div>'
    def heading(kicker,title,text=''):return f'<div class="page-heading"><p class="eyebrow">{kicker}</p><h1>{title}</h1><p>{text}</p></div>'
    def categories():
        counts=Counter(r['category_slug'] for r in records)
        cards=[]
        for key,name in cats:
            representative=next((r for r in records if r['category_slug']==key and r['images'] and r['status']=='Disponible'),None)
            if representative is None: representative=next((r for r in records if r['category_slug']==key and r['images']),None)
            photo=f'<img src="{esc(representative["images"][0])}" alt="Artículo de referencia de la categoría {esc(name)}" loading="lazy">' if representative else f'<img src="{url("assets/img/venta-al-mayor.jpg")}" alt="Mercancía en almacén" loading="lazy">'
            path='liquidaciones-especiales/' if key=='liquidaciones-especiales' else f'categorias/{key}.html'
            cards.append(a(path,f'<div class="category-photo">{photo}</div><span>{esc(name)}</span><small>{counts[key]} lotes</small><b>↗</b>','category-card'))
        return '<div class="category-grid">'+''.join(cards)+'</div>'
    featured=[r for r in records if r['is_new'] and r['status']=='Disponible'][:4] or [r for r in records if r['status']=='Disponible'][:4]
    hero=f'''<section class="hero wrap"><div class="hero-copy"><p class="eyebrow">BESTCASH · VENTA AL POR MAYOR</p><h1>Lotes de liquidación<br><em>para vender más.</em></h1><p>Compra al por mayor para vender. Encuentra stocks, excedentes y lotes de devoluciones para tu tienda, tu venta online o tu mercadillo.</p><div class="button-row">{a('lotes/index.html','Explorar los lotes ↗','button primary')}{a('liquidaciones-especiales/','Liquidaciones especiales','button secondary')}</div><p class="hero-claim">Somos el mayorista que vende más barato.</p><div class="hero-note"><span>01 / ELIGE</span><span>02 / CONSULTA</span><span>03 / COMPRA</span></div></div><div class="hero-photo"><img src="{url('assets/img/venta-al-mayor.jpg')}" alt="Preparación de mercancía para venta por lotes"><div class="photo-caption"><span>PARA COMERCIO Y REVENTA</span><strong>Más posibilidades.<br>En cada lote.</strong></div></div></section>'''
    body=hero+benefits()+f'<section class="wrap section"><div class="section-heading"><div><p class="eyebrow">EXPLORA EL CATÁLOGO</p><h2>Encuentra tu categoría</h2></div>{a("lotes/index.html","Ver todos los lotes →")}</div>{categories()}</section><section class="section soft"><div class="wrap"><div class="section-heading"><div><p class="eyebrow">RECIÉN INCORPORADOS</p><h2>Últimos lotes publicados <span class="count-pill">{sum(r["is_new"] for r in records)}</span></h2></div>{a("lotes/index.html?f=nuevos","Ver novedades →")}</div>{grid(featured)}<p class="muted small">Las imágenes de artículos son referencias del contenido; no fotografías del pallet completo.</p></div></section><section class="wrap section"><div class="section-heading"><div><p class="eyebrow">TU PRIMER LOTE, PASO A PASO</p><h2>Comprar, con las cosas claras.</h2></div></div><div class="steps"><article><b>01</b><h3>Encuentra tu lote</h3><p>Explora categorías y compara el contenido de cada lote.</p></article><article><b>02</b><h3>Elige cómo recibirlo</h3><p>Envío a destino o recogida en almacén.</p></article><article><b>03</b><h3>Prepara tu compra</h3><p>Compra completa, reserva o presupuesto, según tus necesidades.</p></article></div></section><section class="wrap contact-banner"><div><p class="eyebrow">PERSONAS AL OTRO LADO</p><h2>¿Te ayudamos a elegir?</h2><p>Cuéntanos qué buscas y te orientamos.</p></div>{a("contacto/","Hablar con BestCash ↗","button primary")}</section>'
    liquidation_count=sum(r['category_slug']=='liquidaciones-especiales' for r in records)
    promo=f'<section class="wrap liquidation-promo"><div><p class="eyebrow">{liquidation_count} LOTES EN LIQUIDACIONES ESPECIALES</p><h2>Nuestros precios son los más bajos del mercado.</h2><p>Explora las liquidaciones especiales, compara su PVP y elige tu próxima oportunidad de reventa.</p></div>{a("liquidaciones-especiales/","Ver liquidaciones especiales ↗","button primary")}</section>'
    body=body.replace('<section class="wrap section"><div class="section-heading"><div><p class="eyebrow">TU PRIMER LOTE',promo+'<section class="wrap section"><div class="section-heading"><div><p class="eyebrow">TU PRIMER LOTE')
    body+=f'<section class="wrap section seo-intro"><h2>Comprar al por mayor para vender: stocks y liquidaciones</h2><p>En BestCash encontrarás productos para revender y lotes de mercancía en liquidación. Explora palets de devoluciones, excedentes de stock y categorías como hogar, textil, calzado o electrónica. Consulta las referencias y cantidades para elegir mercancía que encaje con tu canal de venta.</p><p><strong>Con nosotros tienes más beneficio real.</strong> Compara el precio de adquisición con el PVP de referencia y estudia tus costes de transporte, preparación y venta antes de elegir.</p>{a("como-comprar/","Descubre cómo comprar tu primer lote →")}</section>'
    body+=feature_links(base)
    page('', 'Lotes de liquidación al por mayor',body,'home')
    def listing(rs,title,category=False):
        intro=CATEGORY_COPY.get(category,"Compra productos al por mayor para revender. Compara lotes de mercancía en liquidación, referencias, unidades y PVP antes de elegir.")
        options=''.join(f'<option value="{s}">{esc(n)}</option>' for s,n in cats)
        filters=f'''<div class="filters"><label>Buscar<input id="catalog-search" type="search" placeholder="Nombre o código"></label><label>Categoría<select id="category-filter"><option value="">Todas las categorías</option>{options}</select></label><label>Disponibilidad<select id="status-filter"><option value="">Todos</option><option>Disponible</option><option>Reservado</option></select></label><label>Ordenar<select id="sort"><option value="default">Orden del catálogo</option><option value="asc">Precio: menor a mayor</option><option value="desc">Precio: mayor a menor</option></select></label></div><div class="catalog-bar"><label class="check"><input type="checkbox" id="only-new"> Solo novedades</label><span id="result-count" aria-live="polite">{len(rs)} lotes</span><div><button class="view active" data-view="cards" aria-pressed="true">Tarjetas</button><button class="view" data-view="table" aria-pressed="false">Lista</button></div></div>'''
        return f'<section class="wrap section">{heading("CATÁLOGO BESTCASH",esc(title),intro)}{filters}{grid(rs)}<p id="empty-results" hidden>No hay lotes con estos filtros. Prueba otra búsqueda.</p><button id="load-more" class="button secondary" hidden>Mostrar más lotes</button><p class="muted small">Precios y disponibilidad de la copia de origen. No representan una oferta de compra en este entorno de pruebas.</p></section>'
    page('lotes/index.html','Tienda de lotes',listing(records,'Lotes al por mayor para revender'),'shop')
    for s,n in cats: page(f'categorias/{s}.html',f'Lotes de {n}',listing([r for r in records if r['category_slug']==s],f'Lotes de {n.lower()}',s),'shop')
    liquidation_records=[r for r in records if r['category_slug']=='liquidaciones-especiales']
    page('liquidaciones-especiales/','Liquidaciones especiales',listing(liquidation_records,'Liquidaciones especiales de stock','liquidaciones-especiales'),'deals')
    for r in records:
        available=r['status']=='Disponible'
        controls=f'<button class="button primary" data-add="{esc(r["code"])}">Añadir al carrito de prueba</button>' if available else f'<button class="button secondary" data-notify="{esc(r["code"])}">Avísame si vuelve a estar disponible</button>'
        actions=controls+a('presupuesto/?lote='+r['code'],'Solicitar presupuesto','button secondary')
        body=f'''<section class="wrap section detail-page"><div class="breadcrumbs">{a('','Inicio')} / {a('lotes/index.html','Tienda')} / {a('categorias/'+r['category_slug']+'.html',esc(r['category_name']))} / {esc(r['code'])}</div><div class="detail-grid"><div class="detail-visual"><div class="detail-image">{image(r)}{saving_badge(r)}</div><p class="muted small">Imagen de referencia de un artículo del lote.</p></div><div class="detail-info"><p class="eyebrow">{esc(r['category_name'])} · {esc(r['code'])}</p><h1>{esc(r['name'])}</h1><span class="badge inline {'reserved' if not available else ''}">{esc(r['status'])}</span><div class="detail-prices"><strong class="detail-price">{money(gross(r['precio_final']))}</strong><span>PVP de referencia <b>{money(r['pvp_total'])}</b></span></div><p class="detail-composition">{r['content_text']} · Devoluciones {r.get('devoluciones',0)} % · Overstock {r.get('overstock',0)} %</p><p class="small muted">Comparativa con el PVP de referencia del contenido. Precio de venta con IVA incluido: {money(gross(r['precio_final']))}. Base sin IVA: {money(r['precio_final'])}. Transporte aparte.</p><div class="detail-actions">{actions}<a class="button products-button" href="#productos">Ver productos del lote ↓</a>{FIRST_LOT_BUTTON}</div><p class="small">Envío, recogida o tu propia agencia · {a('envios-y-recogidas/','Ver opciones de transporte')} · {a('calculadora-margen/?lote='+r['code'],'Calcular margen')}</p></div></div><div id="productos" class="section-heading"><div><p class="eyebrow">CONTENIDO DEL LOTE {esc(r['code'])}</p><h2>Productos incluidos</h2></div></div><div class="manifest">{r['table']}</div><div class="bottom-purchase"><div><strong>{esc(r['name'])}</strong><p>{money(gross(r['precio_final']))} IVA incluido · PVP {money(r['pvp_total'])}</p></div><div class="detail-actions">{actions}</div></div></section>'''
        page('lotes/'+r['code']+'.html',r['name']+' · '+r['code'],body,'shop')
    map_match=re.search(r'<iframe[^>]+src="(https://www.google.com/maps/embed[^"]+)"', (source/'index.html').read_text())
    map_embed=f'<iframe src="{esc(html.unescape(map_match.group(1)))}" title="Mapa de ubicación de BestCash" loading="lazy" referrerpolicy="no-referrer-when-downgrade" allowfullscreen></iframe>' if map_match else '<p>Contacta con BestCash para conocer la ubicación de recogida.</p>'
    info={
      'como-comprar':('Cómo comprar lotes al por mayor','buy','El itinerario de tu compra, paso a paso.',shopping_routes()+feature_links(base)),
      'envios-y-recogidas':('Envíos y recogidas','shipping','Tres formas de recibir tus lotes.',shipping_form()+'''<div class="info-grid shipping-methods"><article><h2>Envío con BestCash</h2><p>Consulta el transporte por código postal. El porte se confirmará con el pedido y se conservará en la reserva.</p><p>La expedición comienza tras el pago completo. La fecha de llegada depende de la ruta y el servicio.</p></article><article><h2>Recogida en almacén</h2><p>Recoge tu compra dentro del plazo previsto de 14 días. Si completas el pago al recoger, respeta el plazo de la reserva o su ampliación.</p></article><article class="own-agency"><h2>Envía tu propia agencia</h2><p>Puedes contratar tu transportista y enviarlo a recoger los pallets. Selecciona esta opción en el carrito o al preparar un presupuesto.</p><p>El transporte lo contratas y pagas directamente a tu agencia. Coordina la retirada con BestCash antes de enviar al transportista.</p></article></div>'''),
      'sobre-nosotros':('Sobre BestCash','about','Tu mayorista de stocks, excedentes y liquidaciones.',about()+feature_links(base)),
      'contacto':('Contacto','contact','Te ayudamos a elegir tus lotes y organizar la recogida.',f'''<div class="contact-layout"><div class="contact-cards"><article><p class="eyebrow">ESCRÍBENOS</p><h2>Por correo</h2><a href="mailto:comercial@bestcash.es">comercial@bestcash.es</a><p>Consultas sobre lotes, presupuestos y recogidas. Incluye el código del lote para que podamos ayudarte.</p></article><article><p class="eyebrow">HABLAMOS CONTIGO</p><h2>Teléfono o WhatsApp</h2><a href="tel:+34654130603" class="contact-phone">654 130 603</a><div class="button-row"><a class="button primary" href="tel:+34654130603">Llamar</a><a class="button secondary" href="https://wa.me/34654130603">WhatsApp ↗</a></div></article></div><div class="contact-map">{map_embed}<p>Calle Lanzarote, 12 · San Sebastián de los Reyes. Coordina tu recogida con el equipo. <a href="https://www.google.com/maps?q=40.5575249,-3.6203098" target="_blank" rel="noopener noreferrer">Abrir ubicación en Google Maps ↗</a></p></div></div>'''),
      'preguntas-frecuentes':('Preguntas frecuentes','','Antes de elegir tu lote.','''<details open><summary>¿Puedo consultar qué contiene un lote?</summary><p>Sí. Cada ficha conserva el listado de artículos disponible en el catálogo actual.</p></details><details><summary>¿Una imagen representa el pallet completo?</summary><p>Las fotografías de artículos son referencias del contenido. No deben interpretarse como fotografías reales del pallet completo.</p></details><details><summary>¿Añadir al carrito reserva el lote?</summary><p>No. En esta versión no se realizan reservas reales. En la versión final, la reserva se confirmará con el pago de la señal o con la modalidad VIP autorizada.</p></details><details><summary>¿Puedo pagar el resto al recoger?</summary><p>El modelo propuesto permite abonar el saldo al contado al recoger dentro del plazo de la reserva.</p></details>'''),
      'mi-cuenta':('Mi cuenta','','Pedidos, reservas, presupuestos y saldos.','<p>'+FIRST_LOT_BUTTON+'</p>'+account()),
      'administracion':('Administración de la tienda','','Gestión de operaciones de prueba.',admin(base=base)),
      'condiciones':('Condiciones de contratación','','Información sobre el proceso de compra y reserva.','''<div class="notice">Modelo comercial aprobado por gerencia. Este entorno solo permite operaciones de prueba; no cobra dinero ni aparta mercancía real.</div><div class="prose"><h2>Quién vende y cómo contactar</h2><p>La web de lotes se presenta bajo la marca BestCash. Puedes contactar con el equipo en <a href="mailto:comercial@bestcash.es">comercial@bestcash.es</a> o por WhatsApp en el 654 130 603. La identificación fiscal y el domicilio del titular se incorporarán al documento definitivo.</p><h2>Información de la mercancía</h2><p>Cada lote tiene un código identificativo y una ficha con el contenido disponible en el catálogo. Las imágenes de artículos son referencias del contenido y no necesariamente fotografías del pallet completo. El PVP de referencia no es un precio anterior de venta del lote.</p><h2>Modalidades de compra y reserva</h2><ul><li>Compra completa mediante Stripe.</li><li>Reserva con una señal del 20 % sobre la mercancía con IVA y un plazo de 14 días desde el pago de la señal para completar la compra.</li><li>Reserva sin señal para clientes VIP autorizados, sin vencimiento ni límite de pallets.</li><li>Presupuesto válido durante 14 días, que no aparta mercancía hasta confirmar compra o reserva.</li></ul><h2>Precios, pago y transporte</h2><p>Antes de habilitar la compra se mostrará el desglose de mercancía, IVA, transporte y total. El porte se calculará según el código postal y el número de pallets y se conservará con la reserva. La reserva no podrá modificarse por el cliente.</p><p>El saldo de una reserva podrá abonarse por Stripe o al contado al recoger dentro del plazo acordado. Los precios del catálogo no incluyen IVA. Se añade un 21 %. Un cliente normal puede mantener un máximo de 5 pallets en reservas con señal; los clientes VIP no tienen ese límite. Las tarifas de transporte siguen pendientes de incorporación.</p><h2>Envío y recogida</h2><p>El modelo prevé la expedición tras confirmar el pago completo y un plazo de 14 días para recoger una compra pagada en almacén. Las ampliaciones se gestionarán desde administración.</p><h2>Cancelaciones, devoluciones y reembolsos</h2><p>Consulta las páginas de <a href="../cancelaciones-devoluciones/">cancelaciones y devoluciones</a> y <a href="../reembolsos/">reembolsos</a>. El cliente solicita las cancelaciones por correo y administración resuelve cada solicitud.</p></div>'''),
      'cancelaciones-devoluciones':('Política de cancelación y devolución','','Cómo solicitar la revisión de una compra o reserva.','''<div class="notice">Modelo de reserva aprobado por gerencia. Las operaciones de esta web son de prueba y no afectan al stock real.</div><div class="prose"><h2>Solicitar una cancelación</h2><p>El modelo previsto no incluye un botón de cancelación automática. La solicitud se realizará por correo a <a href="mailto:comercial@bestcash.es">comercial@bestcash.es</a>, indicando la referencia del pedido o reserva, los códigos de los lotes afectados y el motivo. El equipo revisará la solicitud y comunicará su resolución.</p><h2>Reservas vencidas</h2><p>Las reservas con señal tienen un plazo de 14 días desde la confirmación del pago. Administración podrá ampliar ese plazo y registrar la nueva fecha. Las reservas VIP autorizadas no tienen vencimiento.</p><p>Si la reserva con señal vence sin completarse el pago, se libera la mercancía y se pierde la señal. Administración puede ampliar el plazo antes del vencimiento, dejando constancia de la nueva fecha. Los pagos pendientes de confirmar deben conciliarse antes de liberar los pallets.</p><h2>Solicitar una devolución o comunicar una incidencia</h2><p>Contacta por correo e identifica el pedido y los artículos afectados. Describe lo ocurrido y, si ayuda a revisarlo, adjunta fotografías. Este canal de contacto no presupone la aceptación ni la denegación de la devolución.</p><h2>Información pendiente de incorporar</h2><p>Antes del lanzamiento se concretarán los supuestos y plazos de devolución, el procedimiento de entrega de mercancía, la dirección de retorno y los gastos que correspondan. Este borrador no limita los derechos que resulten aplicables.</p><h2>Devolución de importes</h2><p>El tratamiento de los importes se detalla en la <a href="../reembolsos/">política de reembolso</a>.</p></div>'''),
      'reembolsos':('Política de reembolso','','Información sobre la devolución de importes.','''<div class="notice">Borrador para revisión. En este entorno no se realizan cobros ni reembolsos. La política definitiva se incorporará antes de activar las compras.</div><div class="prose"><h2>Revisión de la solicitud</h2><p>Las solicitudes relacionadas con importes abonados se tramitarán a través de <a href="mailto:comercial@bestcash.es">comercial@bestcash.es</a>. Indica la referencia del pedido o reserva y el motivo de la solicitud. No envíes números completos de tarjeta ni códigos de seguridad.</p><h2>Importes que se revisarán</h2><p>La resolución deberá identificar el importe correspondiente a mercancía, señal y transporte, según las condiciones aplicables a la operación. No se presupone un reembolso automático ni la pérdida automática de una cantidad.</p><h2>Medio y plazo de reembolso</h2><p>El medio de devolución, los plazos de tramitación y el procedimiento para pagos realizados al contado están pendientes de definición y aprobación. Se comunicarán en la política definitiva antes de admitir pagos.</p><h2>Seguimiento</h2><p>Para consultar una solicitud, utiliza el mismo correo e indica la referencia del pedido o reserva.</p><p>Consulta también las <a href="../condiciones/">condiciones de contratación</a> y la <a href="../cancelaciones-devoluciones/">política de cancelación y devolución</a>.</p></div>'''),
      'privacidad':('Privacidad y cookies','','Información del entorno de pruebas.','''<div class="prose"><p>Esta web de pruebas no cobra dinero ni carga las etiquetas publicitarias de producción. Las cuentas guardan nombre, correo, contraseña cifrada mediante hash, pedidos, reservas y registro de operaciones en una base de pruebas separada. Usa datos ficticios. El acceso usa una cookie de sesión necesaria, con duración de un día. Los datos de tarjeta no se recogen en esta web; cuando se configure Stripe de pruebas, el pago se realizará en su página alojada. El carrito y la forma de entrega se guardan en tu navegador. Los avisos de novedades utilizan un servicio aislado de pruebas: guarda el correo que introduzcas, categorías, consentimiento y mensajes de prueba durante un máximo de 30 días. Usa un correo ficticio. No se envían correos ni se añaden contactos a listas comerciales. Puedes borrar la suscripción y sus mensajes desde la página de avisos. El navegador conserva una clave de acceso a esa suscripción para recuperarla; no compartas esa clave.</p><p>Las imágenes de los artículos pueden cargarse desde los proveedores del catálogo original. Los enlaces de contacto abren servicios externos.</p><button class="button secondary" data-clear>Vaciar mi carrito de prueba</button><p>La información legal completa se incorporará antes del lanzamiento.</p></div>''')}
    info.update(production_pages())
    from commerce_views import ADMIN_TITLES
    for view,title in ADMIN_TITLES.items():
        if view != 'inicio':
            page('administracion/'+view+'/',title,'<section class="wrap section">'+admin(view,base)+'</section>','')
    for s,(t,k,intro,content) in info.items():page(s+'/',t,'<section class="wrap section">'+('' if s=='administracion' else heading('BESTCASH',t,intro))+content+'</section>',k)
    page('carrito/','Tu carrito',f'''<section class="wrap section">{heading('TU SELECCIÓN','Tu carrito','Compra completa, reserva con señal, VIP o presupuesto.')}<div id="cart-items"></div><div class="total"><span>Mercancía con IVA (transporte aparte)</span><strong id="cart-total">0,00 €</strong></div>{checkout(base)}</section>''')
    page('presupuesto/','Solicitar presupuesto',f'''<section class="wrap section">{heading('COMPRA A TU MEDIDA','Solicitar presupuesto','Vigencia de 14 días. El presupuesto no aparta mercancía.')}<div id="quote-selection"></div>{checkout(base,True)}</section>''')
    for path,title,content,active in [('primer-lote/','Cómo elegir tu primer lote',guide(base),'guide'),('calculadora-margen/','Calculadora de margen para lotes',calculator(),''),('avisos/','Avisos de nuevos lotes',alerts(base,cats),''),('almacen-y-clientes/','Nuestro almacén y clientes',community(base,community_config),'about')]:
        page(path,title,'<section class="wrap section">'+heading('HERRAMIENTAS BESTCASH',title)+content+'</section>',active)
    public=[dict({k:r[k] for k in ('code','name','category_name','category_slug','total_units','content_quantity','content_unit','content_text','precio_final','pvp_total','status','is_new','images')},saving_percent=saving(r)) for r in records]
    (assets/'catalog.json').write_text(json.dumps(public,ensure_ascii=False))
    sitemap='<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'+''.join('<url><loc>'+esc('https://ventadelotes.bestcash.es'+url(path))+'</loc></url>' for path in generated_paths if path!='categorias/liquidaciones-especiales.html' and not path.startswith(('carrito/','mi-cuenta/','presupuesto/','administracion/')))+'</urlset>'
    (output/'sitemap.xml').write_text(sitemap)
    (output/'robots.txt').write_text('User-agent: *\nDisallow: /\n')
    report={'generated_at':datetime.now(timezone.utc).isoformat(),'source':str(source),'catalog_sha256':hashlib.sha256((source/'pallets.json').read_bytes()).hexdigest(),'lots':len(records),'categories':len(cats),'statuses':dict(Counter(r['status'] for r in records)),'new_lots':len(new_codes),'mode':'preview-no-payments','base_path':base}
    (output/'build-report.json').write_text(json.dumps(report,indent=2));print(json.dumps(report,indent=2))
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--source',type=Path,required=True);p.add_argument('--output',type=Path,required=True);p.add_argument('--base',default='/pruebas-lotes/');p.add_argument('--rates',type=Path);a=p.parse_args();build(a.source,a.output,a.base,a.rates)
