"""Collect source data separately from paid, cached text generation."""
import hashlib
import json
import re
from contextlib import contextmanager
from functools import lru_cache
from threading import Semaphore, Lock

OPENAI_LIMIT = Semaphore(2)
_DETECTOR_LOCK = Lock()
_detector = None

TITLE_VERSION = "title-es-v1"
AD_VERSION = "wallapop-v1"


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def cache_key(purpose, data):
    return hashlib.sha256((purpose + encoded(data)).encode()).hexdigest()


@lru_cache(maxsize=4096)
def title_language(title):
    # Model names and codes alone contain no text worth translating.
    model_words = {"apple", "iphone", "ipad", "samsung", "galaxy", "sony", "nike", "air", "max", "pro", "ultra", "mini", "plus", "wh", "xm"}
    words = [w for w in re.findall(r"[^\W\d_]+", title.lower(), re.UNICODE)
             if w not in model_words and len(w) > 2]
    if not words:
        return "unknown"
    from lingua import Language, LanguageDetectorBuilder
    global _detector
    with _DETECTOR_LOCK:
        if _detector is None:
            _detector = LanguageDetectorBuilder.from_languages(
                Language.SPANISH, Language.ENGLISH, Language.GERMAN, Language.FRENCH,
                Language.ITALIAN, Language.DUTCH, Language.POLISH, Language.SWEDISH,
                Language.PORTUGUESE, Language.ARABIC,
            ).with_minimum_relative_distance(.10).build()
    language = _detector.detect_language_of(" ".join(words))
    return language.iso_code_639_1.name.lower() if language is not None else "unknown"


def needs_translation(title, domain=""):
    language = title_language(title)
    if language == "es":
        return False
    if language != "unknown":
        return True
    # Do not translate ambiguous brands/models. The storefront is only a hint;
    # a .es page can contain foreign text, a .de page Spanish text.
    return False


def completion_json(prompt):
    from .ai import get_client
    with OPENAI_LIMIT:
        response = get_client().chat.completions.create(
            model="gpt-4o-mini", response_format={"type": "json_object"},
            messages=[{"role": "user", "content": prompt}],
        )
    return json.loads(response.choices[0].message.content)


@contextmanager
def content_connection():
    from .db import get_connection
    conn = get_connection()
    try:
        yield conn
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def cached(purpose, data, generate):
    """Persistent cache and MySQL lock prevent duplicate calls across scripts."""
    key = cache_key(purpose, data)
    with content_connection() as conn:
        cursor = conn.cursor(dictionary=True)
        locked = False
        try:
            cursor.execute("SELECT GET_LOCK(%s, 60) AS acquired", (key,))
            locked = cursor.fetchone()["acquired"] == 1
            if not locked:
                raise RuntimeError("No se pudo bloquear la generación de contenido")
            cursor.execute("SELECT output_json FROM amazon_content_cache WHERE cache_key=%s", (key,))
            row = cursor.fetchone()
            if row:
                return json.loads(row["output_json"])
            result = generate()
            cursor.execute("""INSERT INTO amazon_content_cache
                (cache_key,purpose,input_json,output_json) VALUES (%s,%s,%s,%s)""",
                           (key, purpose, encoded(data), encoded(result)))
            conn.commit()
            return result
        finally:
            if locked:
                cursor.execute("SELECT RELEASE_LOCK(%s)", (key,))
                cursor.fetchone()
            cursor.close()


def spanish_title(title, domain=""):
    title = " ".join(str(title or "").split())
    if not title or not needs_translation(title, domain):
        return title

    def generate():
        result = completion_json(
            'Traduce este título de producto al español de España. Conserva marca, modelo, '
            'medidas y variante. No añadas información. Devuelve JSON con "titulo". '
            'Si ya está en español, consérvalo: ' + encoded(title))
        translated = result.get("titulo")
        if not isinstance(translated, str) or not translated.strip():
            raise ValueError("Traducción vacía")
        return translated.strip()
    return cached(TITLE_VERSION, {"title": title}, generate)


def source_data(title, description="", features=None, domain="", attributes=None):
    return {"titulo": title or "", "descripcion": description or "",
            "caracteristicas": features or [], "dominio": domain or "delivery",
            "variante": attributes or {}}


def save_source(asin, source):
    with content_connection() as conn:
        cursor = conn.cursor()
        try:
            # Never replace an actual Amazon source with a delivery-only fallback.
            cursor.execute("SELECT source_json FROM amazon_product_sources WHERE asin=%s", (asin,))
            row = cursor.fetchone()
            if row and source["dominio"] == "delivery" and json.loads(row[0])["dominio"] != "delivery":
                return
            cursor.execute("""INSERT INTO amazon_product_sources (asin,source_json) VALUES (%s,%s)
                ON DUPLICATE KEY UPDATE source_json=VALUES(source_json)""", (asin, encoded(source)))
            conn.commit()
        finally:
            cursor.close()


def prepare_ad(asin):
    """Only selected, in-stock Wallapop products can acquire an advert."""
    from .wallapop_prompt import build_wallapop_prompt
    from .wallapop import build_wallapop_title, build_wallapop_description
    with content_connection() as conn:
        cursor = conn.cursor(dictionary=True)
        try:
            cursor.execute("""SELECT 1 FROM items_info ii
                JOIN references_info ri ON ri.id=ii.reference_id
                JOIN products_info pi ON pi.id=ri.product_id
                WHERE pi.asin=%s AND ii.shop_id=5 AND ii.ok_online=1 LIMIT 1""", (asin,))
            if not cursor.fetchone():
                raise ValueError(f"{asin}: no seleccionado para Wallapop")
            cursor.execute("SELECT * FROM amazon_scraped_products WHERE asin=%s", (asin,))
            existing = cursor.fetchone()
            if not existing:
                raise ValueError(f"{asin}: faltan datos recopilados")
            cursor.execute("SELECT source_json FROM amazon_product_sources WHERE asin=%s", (asin,))
            row = cursor.fetchone()
            source = json.loads(row["source_json"]) if row else source_data(
                existing.get("titulo_amazon"), existing.get("descripcion_tecnica"),
                existing.get("caracteristicas"), existing.get("scraping_domain"))
            prompt = build_wallapop_prompt({**source, "asin": asin}, output="json")

            def generate():
                payload = completion_json(prompt)
                if not all(isinstance(payload.get(k), str) and payload[k].strip() for k in ("titulo", "descripcion")):
                    raise ValueError(f"{asin}: anuncio incompleto")
                # Preserve revision information for inspection without including it in the advert.
                return {**payload, "titulo": build_wallapop_title(payload["titulo"], asin=asin),
                        "descripcion": build_wallapop_description(asin=asin, description=payload["descripcion"])}

            ad = cached(AD_VERSION, {"prompt": prompt}, generate)
            cursor.execute("""UPDATE amazon_scraped_products SET titulo_breve=%s,
                descripcion=%s, seo_title=%s, seo_description=%s WHERE asin=%s""",
                           (ad["titulo"], ad["descripcion"], ad["titulo"], ad["descripcion"][:200], asin))
            conn.commit()
            return ad
        finally:
            cursor.close()
