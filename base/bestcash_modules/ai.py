import json
import logging
from openai import OpenAI

from .config import OPENAI_API_KEY
from .wallapop_prompt import build_wallapop_prompt
from .wallapop import build_wallapop_title, build_wallapop_description

client = None


def get_client():
    global client
    if client is None:
        client = OpenAI(api_key=OPENAI_API_KEY, timeout=30, max_retries=1)
    return client


def generar_ficha_wallapop(titulo, features, descripcion, itemdesc, atributos, asin=""):
    prompt = build_wallapop_prompt({
        "asin": asin, "titulo": titulo, "caracteristicas": features,
        "descripcion": descripcion, "itemdesc": itemdesc, "variante": atributos,
    }, output="json")

    try:
        res = get_client().chat.completions.create(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": prompt}],
        )
        content = res.choices[0].message.content.strip()
        content = content.replace("```json", "").replace("```", "").strip()
        if not content.startswith("{"):
            ini = content.find("{")
            fin = content.rfind("}")
            if ini != -1 and fin != -1 and fin > ini:
                content = content[ini : fin + 1]
        payload = json.loads(content)
        payload["titulo"] = build_wallapop_title(payload.get("titulo"), asin=asin)
        payload["descripcion"] = build_wallapop_description(asin=asin, description=payload.get("descripcion"))
        return payload
    except Exception as exc:
        logging.warning("Fallo generando ficha IA para '%s': %s", titulo, exc)
        return {"titulo": "", "descripcion": ""}


def generar_contenido_completo(titulo_original, descripcion_raw, caracteristicas_raw, asin="", atributos=None):
    prompt = build_wallapop_prompt({
        "asin": asin, "titulo": titulo_original, "descripcion": descripcion_raw,
        "caracteristicas": caracteristicas_raw, "variante": atributos or {},
    }, output="json") + """
Para este proceso, devuelve exclusivamente JSON con estas claves:
 titulo_amazon, titulo_breve, descripcion, caracteristicas, hashtags,
 descripcion_tecnica, vendor, seo_title, seo_description, revision.
Aplica las reglas del anuncio a titulo_breve y descripcion (en lugar de titulo).
Traduce los campos auxiliares al español; conserva su información técnica verificada.
hashtags debe estar vacío. seo_title: máximo 60 caracteres; seo_description: máximo 160.
revision: datos pendientes o contradictorios, o Ninguno. No los incluyas en el anuncio.
"""

    try:
        completion = get_client().chat.completions.create(
            model="gpt-4o-mini",
            response_format={"type": "json_object"},
            messages=[
                {
                    "role": "system",
                    "content": "Eres experto en redaccion ecommerce. Devuelve solo JSON valido en espanol.",
                },
                {"role": "user", "content": prompt},
            ],
        )
        payload = json.loads(completion.choices[0].message.content)
        payload["titulo_breve"] = build_wallapop_title(payload.get("titulo_breve"), fallback_title=titulo_original, asin=asin)
        payload["descripcion"] = build_wallapop_description(asin=asin, description=payload.get("descripcion"))
        return payload
    except Exception as exc:
        logging.warning("Fallo generando contenido completo IA para '%s': %s", titulo_original, exc)
        return {}


def traducir_a_espanol(texto):
    if not texto:
        return texto
    try:
        completion = get_client().chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Traduce al espanol neutro de ecommerce. "
                        "Devuelve solo el texto traducido, sin comillas."
                    ),
                },
                {"role": "user", "content": str(texto)},
            ],
        )
        return completion.choices[0].message.content.strip()
    except Exception as exc:
        logging.warning("Fallo traduciendo texto a espanol: %s", exc)
        return texto


def limpiar_dimensiones_y_extraer_peso_gramos(texto_fuente):
    if not texto_fuente:
        return None, None

    prompt = f"""
Devuelve exclusivamente un JSON valido con estas claves:
{{
  "dimensiones": "",
  "peso_gramos": null
}}

Entrada (texto posiblemente mixto con dimensiones y peso):
{texto_fuente}

Reglas:
- "dimensiones": conserva solo medidas del producto (por ejemplo: "30 x 20 x 15 cm").
- "peso_gramos": numero en gramos.
- Si el peso viene en kg, lb u onzas, convierte a gramos.
- Si no puede determinarse con seguridad, devuelve null en peso_gramos.
- No inventes datos.
"""
    try:
        completion = get_client().chat.completions.create(
            model="gpt-4o-mini",
            response_format={"type": "json_object"},
            messages=[
                {
                    "role": "system",
                    "content": "Eres experto extrayendo atributos tecnicos de producto. Devuelve solo JSON valido.",
                },
                {"role": "user", "content": prompt},
            ],
        )
        payload = json.loads(completion.choices[0].message.content)
        dimensiones = payload.get("dimensiones")
        peso = payload.get("peso_gramos")
        try:
            peso = float(peso) if peso is not None else None
        except (TypeError, ValueError):
            peso = None
        return dimensiones, peso
    except Exception as exc:
        logging.warning("Fallo limpiando dimensiones/peso con IA: %s", exc)
        return None, None
