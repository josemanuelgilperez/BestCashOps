"""Approved liquidation cohort; independent of discounts on unrelated pallets."""
import json
from pathlib import Path

_CONFIG = json.loads(Path(__file__).with_name('liquidation_codes.json').read_text())
LIQUIDATION_CODES = frozenset(_CONFIG['codes'])
PROTECTED_RESERVED_CODES = frozenset(_CONFIG['protected_reserved_codes'])


def es_liquidacion_exclusiva(pallet):
    return pallet.get('code') in LIQUIDATION_CODES


def es_liquidacion_especial(pallet):
    if pallet.get('code') in PROTECTED_RESERVED_CODES:
        return False
    if es_liquidacion_exclusiva(pallet):
        return True
    try:
        return float(pallet.get('discount') or 0) > 0
    except (TypeError, ValueError):
        return False
