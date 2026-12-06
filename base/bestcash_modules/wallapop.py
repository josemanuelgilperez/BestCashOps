import re


WALLAPOP_TITLE_MAX_CHARS = 50
WALLAPOP_DESCRIPTION_MAX_CHARS = 640


def compact_whitespace(value):
    return re.sub(r"\s+", " ", str(value or "")).strip()


def truncate_at_word(value, max_chars):
    text = compact_whitespace(value)
    if len(text) <= max_chars:
        return text

    clipped = text[:max_chars].rstrip()
    if " " in clipped:
        clipped = clipped.rsplit(" ", 1)[0].rstrip(" ,.;:-")
    return clipped or text[:max_chars].rstrip()


def build_wallapop_title(title, fallback_title=None, asin=None):
    source = title or fallback_title or (f"Producto {asin}" if asin else "Producto BestCash")
    return truncate_at_word(source, WALLAPOP_TITLE_MAX_CHARS)


def _clean_description_line(value):
    text = compact_whitespace(value)
    text = re.sub(r"\bREF\.?\s+BESTCASH\s+[A-Z0-9]{10}\b", "", text, flags=re.IGNORECASE)
    return text.strip(" -;")


def build_wallapop_description(
    *,
    asin,
    title=None,
    description=None,
    features=None,
    brand=None,
    size=None,
    color=None,
):
    # La descripción ya ha sido redactada: no añadir características repetidas.
    body = _clean_description_line(description) or _clean_description_line(title)
    ref_line = f"Ref. BestCash {asin}"
    body = truncate_at_word(body, WALLAPOP_DESCRIPTION_MAX_CHARS - len(ref_line) - 2)
    body = body.rstrip(" .;:!?,")
    return f"{body}. {ref_line}" if body else ref_line
