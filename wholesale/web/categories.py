# =================================================
# GENERATE CATEGORY PAGES — BESTCASH
# =================================================

import os
import json
from jinja2 import Environment, FileSystemLoader
from slugify import slugify

try:
    from .liquidation import es_liquidacion_especial, es_liquidacion_exclusiva
except ImportError:
    from liquidation import es_liquidacion_especial, es_liquidacion_exclusiva

# =================================================
# BASE DIR
# =================================================
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

TEMPLATE_DIR = os.path.join(BASE_DIR, "web", "templates")
OUTPUT_DIR = os.path.join(BASE_DIR, "web", "output", "categorias")
DATA_FILE = os.path.join(BASE_DIR, "web", "output", "pallets.json")

os.makedirs(OUTPUT_DIR, exist_ok=True)


def es_sobre_sorpresa(pallet):
    return slugify(str(pallet.get("category_name") or "")) in {
        "sobre-sorpresa",
        "sobres-sorpresa",
    }


COLECCIONES_DESTACADAS = [
    {
        "nombre": "Sobres Sorpresa",
        "slug": "sobres-sorpresa",
        "filtro": es_sobre_sorpresa,
    },
    {
        "nombre": "Liquidaciones Especiales",
        "slug": "liquidaciones-especiales",
        "filtro": es_liquidacion_especial,
    },
]

# =================================================
# LOAD DATA
# =================================================
def cargar_pallets():
    if not os.path.exists(DATA_FILE):
        raise RuntimeError("No existe pallets.json. Ejecuta build_html.py primero")

    with open(DATA_FILE, "r", encoding="utf-8") as f:
        return json.load(f)

# =================================================
# GENERATE
# =================================================
def generar_colecciones_destacadas(pallets):
    env = Environment(loader=FileSystemLoader(TEMPLATE_DIR))
    template = env.get_template("index_category.html")
    generadas = []

    for coleccion in COLECCIONES_DESTACADAS:
        subset = [
            p for p in pallets
            if p.get("status") in ("Disponible", "Reservado") and coleccion["filtro"](p)
            and (coleccion["slug"] == "liquidaciones-especiales" or not es_liquidacion_exclusiva(p))
        ]

        html = template.render(
            pallets=subset,
            category_name=coleccion["nombre"],
            category_page=f"{coleccion['slug']}.html"
        )

        path = os.path.join(OUTPUT_DIR, f"{coleccion['slug']}.html")

        with open(path, "w", encoding="utf-8") as f:
            f.write(html)

        generadas.append((coleccion["nombre"], coleccion["slug"], len(subset)))
        print(f"✔ {coleccion['nombre']} → {coleccion['slug']}.html ({len(subset)})")

    return generadas


def generar_paginas_categoria(pallets, solo_categorias=None):
    """
    Genera páginas de categoría.
    solo_categorias: si se pasa, solo genera esas categorías (set o list de nombres).
    """
    env = Environment(loader=FileSystemLoader(TEMPLATE_DIR))
    template = env.get_template("index_category.html")

    categorias_en_dataset = {
        p["category_name"]
        for p in pallets
        if p.get("category_name")
    }
    if solo_categorias is not None:
        categorias = sorted(set(solo_categorias))
    else:
        categorias = sorted(categorias_en_dataset)

    for categoria in categorias:
        slug = slugify(categoria)

        subset = [p for p in pallets if p["category_name"] == categoria and not es_liquidacion_exclusiva(p)]

        html = template.render(
            pallets=subset,
            category_name=categoria,
            category_page=f"{slug}.html"
        )

        path = os.path.join(OUTPUT_DIR, f"{slug}.html")

        with open(path, "w", encoding="utf-8") as f:
            f.write(html)

        print(f"✔ {categoria} → {slug}.html")

    if solo_categorias is None:
        generar_colecciones_destacadas(pallets)

# =================================================
# MAIN
# =================================================
if __name__ == "__main__":
    import glob
    for f in glob.glob(os.path.join(OUTPUT_DIR, "*.html")):
        try:
            os.remove(f)
        except OSError:
            pass

    pallets = cargar_pallets()
    generar_paginas_categoria(pallets)
    print("🎉 Categorías generadas correctamente")
