import logging
import csv
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Semaphore

from .utils import (
    sanitize_text,
    parse_price,
    clean_price,
    get_product_price,
    generate_shopify_handle,
    traducir_categoria,
    extraer_dimensiones_y_peso,
    normalize_payload_dict,
)
from .attributes import extraer_atributos
from .scraping import intentar_scraping_con_dominios
from .images import download_and_upload_images
from .content import save_source, source_data, spanish_title
from .db import (
    get_connection,
    get_asins,
    get_pending_asins,
    filter_missing_asins,
    get_delivery,
    upsert_scraped_product,
)

MAX_WORKERS = 5
SCRAPING_SEMAPHORE = Semaphore(3)
IMAGE_SEMAPHORE = Semaphore(3)


def _read_asins_from_csv(csv_path):
    asins = []
    with open(csv_path, newline="", encoding="utf-8") as file_obj:
        reader = csv.reader(file_obj)
        for row in reader:
            if not row:
                continue
            asin = (row[0] or "").strip()
            if asin:
                asins.append(asin)
    return asins


def _read_asins_from_txt(txt_path):
    asins = []
    with open(txt_path, encoding="utf-8") as file_obj:
        for line in file_obj:
            asin = (line or "").strip()
            if asin:
                asins.append(asin)
    return asins


def run_pipeline(asin=None, limit=None, from_csv=None, from_txt=None, skip_existing=True):
    conn = get_connection()
    procesados = 0
    insertados = 0
    sin_delivery = 0
    sin_titulo = 0
    omitidos_existentes = 0

    try:
        if from_csv:
            asins = _read_asins_from_csv(from_csv)
            if skip_existing:
                before = len(asins)
                asins = filter_missing_asins(conn, asins)
                omitidos_existentes += before - len(asins)
        elif from_txt:
            asins = _read_asins_from_txt(from_txt)
            if skip_existing:
                before = len(asins)
                asins = filter_missing_asins(conn, asins)
                omitidos_existentes += before - len(asins)
        elif asin:
            asins = [asin]
            if skip_existing:
                filtered = filter_missing_asins(conn, asins)
                if not filtered:
                    logging.info("ASIN %s ya existe en amazon_scraped_products. Se omite.", asin)
                    asins = []
                    omitidos_existentes += 1
                else:
                    asins = filtered
        else:
            asins = get_pending_asins(conn) if skip_existing else get_asins(conn)

        if limit and limit > 0:
            asins = asins[:limit]

        conn.close()
        logging.info("ASINs a procesar: %s", len(asins))

        def process_single_asin(current_asin):
            conn = get_connection()
            try:
                logging.info("START ASIN %s", current_asin)
                delivery = get_delivery(conn, current_asin)

                if not delivery:
                    logging.warning("ASIN %s sin datos en amazon_delivery. Se omite.", current_asin)
                    return

                with SCRAPING_SEMAPHORE:
                    product, scraping_domain = intentar_scraping_con_dominios(current_asin)

                if not product:
                    cursor = conn.cursor()
                    try:
                        cursor.execute("SELECT 1 FROM amazon_scraped_products WHERE asin=%s", (current_asin,))
                        if cursor.fetchone():
                            logging.info("ASIN %s: scraping fallido; se conserva ficha existente", current_asin)
                            return
                    finally:
                        cursor.close()

                itemdesc = sanitize_text(delivery.get("ItemDesc"))
                atributos = extraer_atributos(itemdesc)

                precio = clean_price(get_product_price(product))
                precio_amazon = clean_price(parse_price(delivery.get("UnitCost")))
                precio_coste = clean_price(parse_price(delivery.get("UnitRecovery")))
                rate = parse_price(delivery.get("RecoveryRate"))
                peso_amazon = parse_price(delivery.get("ItemPkgWeight"))

                titulo_base = sanitize_text(product.get("name")) if product else itemdesc
                if not titulo_base:
                    titulo_base = f"Producto {current_asin}"

                imagenes_urls = []
                caracteristicas_raw = []
                caracteristicas_text = None
                descripcion_tecnica = None
                marca = None
                categoria = traducir_categoria((product or {}).get("gl") or delivery.get("GLDesc"))
                dimensiones = None
                peso = None
                desc_amz = product.get("description", "") if product else ""
                if product:
                    caracteristicas_raw = product.get("features", []) or []
                features = "\n".join(caracteristicas_raw) if caracteristicas_raw else ""

                source = source_data(titulo_base, desc_amz or itemdesc, caracteristicas_raw,
                                     scraping_domain or "delivery", atributos)
                save_source(current_asin, source)
                titulo_es = spanish_title(titulo_base, scraping_domain or "delivery")

                if product:
                    imagenes = product.get("highResolutionImages") or product.get("images") or []
                    with IMAGE_SEMAPHORE:
                        imagenes_urls = download_and_upload_images(current_asin, imagenes)
                    marca = sanitize_text(product.get("brand"))
                    dimensiones, peso = extraer_dimensiones_y_peso(product)
                    descripcion_tecnica = "\n".join(caracteristicas_raw) if caracteristicas_raw else None
                    logging.info(
                        "ASIN %s scraping OK (%s) | imagenes=%s | precio=%s",
                        current_asin,
                        scraping_domain,
                        len(imagenes_urls),
                        precio,
                    )
                else:
                    logging.info(
                        "ASIN %s sin scraping, usando fallback amazon_delivery",
                        current_asin,
                    )

                titulo = titulo_es[:120]
                # Commercial fields remain empty until explicit Wallapop preparation.
                titulo_breve = None
                descripcion = None
                caracteristicas_text = features or None
                descripcion_tecnica = "\n".join(filter(None, [desc_amz, features])) or itemdesc
                hashtags = None
                vendor = "BestCash"
                seo_title = None
                seo_description = None

                data = {
                    "asin": current_asin,
                    "scraping_domain": scraping_domain or "delivery",
                    "categoria": categoria,
                    "titulo_amazon": titulo,
                    "marca": marca,
                    "precio": precio,
                    "precio_amazon": precio_amazon,
                    "precio_coste": precio_coste,
                    "rate": rate,
                    "dimensiones": dimensiones,
                    "peso": peso,
                    "peso_amazon": peso_amazon,
                    "imagen_principal": imagenes_urls[0] if imagenes_urls else None,
                    "imagenes_adicionales": (
                        ", ".join(imagenes_urls[1:]) if len(imagenes_urls) > 1 else None
                    ),
                    "caracteristicas": caracteristicas_text,
                    "titulo_breve": titulo_breve,
                    "descripcion": descripcion,
                    "descripcion_tecnica": descripcion_tecnica,
                    "hashtags": hashtags,
                    "handle": generate_shopify_handle(titulo, current_asin),
                    "vendor": vendor,
                    "seo_title": seo_title,
                    "seo_description": seo_description,
                    "fecha_scraping": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                }

                upsert_scraped_product(conn, normalize_payload_dict(data))
                logging.info("END ASIN %s", current_asin)
            except Exception as e:
                logging.error(f"Error procesando ASIN {current_asin}: {e}")
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(process_single_asin, asin) for asin in asins]

            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as e:
                    logging.error(f"Error en ejecución paralela: {e}")
    finally:
        try:
            conn.close()
        except:
            pass

    logging.info("FIN procesamiento paralelo completado")
