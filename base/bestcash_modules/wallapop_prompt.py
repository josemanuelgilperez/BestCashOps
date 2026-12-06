"""Reglas compartidas para toda preparación de anuncios de Wallapop."""
import json

WALLAPOP_RULES = """Crea un anuncio de Wallapop con los datos verificados del producto.
REGLAS
- Usa español de España sencillo, cercano y natural, con frases cortas.
- Traduce cualquier texto en otro idioma. Conserva marcas, modelos, códigos y denominaciones técnicas necesarias.
- Redacta con tus propias palabras: no copies el título, la descripción ni las características de origen, ni los traduzcas literalmente.
- Convierte las características en beneficios prácticos que inviten a comprar: explica para qué sirve el producto y qué aporta al comprador.
- Evita tecnicismos innecesarios, exageraciones, presión comercial, emojis, hashtags y menciones a Amazon.
- No inventes datos ni beneficios. No afirmes estado, funcionamiento, garantía, accesorios o compatibilidad sin confirmación.
- Respeta el modelo y la variante exactos. Señala aparte cualquier dato esencial que falte o sea contradictorio.
TÍTULO
- Máximo 50 caracteres, incluidos espacios y signos.
- Identifica el producto y prioriza marca/modelo o el atributo más relevante.
- Escribe un título completo, sin cortar palabras ni usar reclamos genéricos.
DESCRIPCIÓN
- Máximo 640 caracteres, incluida la referencia final.
- Un único párrafo, sin listas ni saltos de línea.
- Amplía el título sin repetirlo y destaca los beneficios más útiles para decidir la compra.
- Termina con punto y seguido y la referencia exacta: “…última frase. Ref. BestCash {asin}”.
Comprueba los límites de caracteres, la fidelidad a los datos y el ASIN antes de responder."""


def build_wallapop_prompt(data, *, output="blocks"):
    if output == "json":
        formato = ('Devuelve exclusivamente JSON válido con titulo, descripcion y revision. '
                   'revision contiene los datos pendientes o contradictorios, o “Ninguno”.')
    else:
        formato = ("Devuelve [TITULO]título[/TITULO], [DESCRIPCION]descripción[/DESCRIPCION] "
                   "y [REVISION]datos pendientes o contradictorios; Ninguno si no los hay[/REVISION].")
    return WALLAPOP_RULES + "\n" + formato + "\nDATOS VERIFICADOS DEL PRODUCTO:\n" + json.dumps(data, ensure_ascii=False)
