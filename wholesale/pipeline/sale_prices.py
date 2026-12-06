"""Validate exceptional prices and allocate exact cents without changing stock lines."""
import json
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR, localcontext
from functools import reduce
from math import gcd
from pathlib import Path
import re

CENT = Decimal('0.01')
MAX_AMOUNT = Decimal('9999999999.99')  # DECIMAL(12,2)
MAX_REMAINDER_STATES = 100_000


def decimal_amount(value, label, *, positive=False, cents_only=True):
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError(f'{label}: importe numérico obligatorio')
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        raise ValueError(f'{label}: importe no válido') from None
    if not amount.is_finite() or amount < 0 or amount > MAX_AMOUNT or (positive and amount == 0):
        raise ValueError(f'{label}: importe fuera de rango')
    if cents_only and amount != amount.quantize(CENT):
        raise ValueError(f'{label}: se admiten como máximo dos decimales')
    return amount


def validate_overrides(data):
    if not isinstance(data, dict):
        raise ValueError('Los overrides deben ser un objeto por código de pallet')
    result = {}
    seen = set()
    for key, rule in data.items():
        code = key.strip().upper() if isinstance(key, str) else ''
        if not re.fullmatch(r'M[PL][0-9]+', code) or code in seen:
            raise ValueError('Código de override inválido o duplicado')
        seen.add(code)
        if not isinstance(rule, dict) or not {'price', 'minimum_profit'} <= set(rule) or set(rule) - {'price', 'minimum_profit', 'approved'}:
            raise ValueError(f'{code}: se requieren price y minimum_profit; solo approved es opcional')
        approved = rule.get('approved', True)
        if type(approved) is not bool and not (isinstance(approved, str) and 0 < len(approved.strip()) <= 500):
            raise ValueError(f'{code}: approved debe ser booleano o texto de aprobación no vacío')
        validated = {
            'price': decimal_amount(rule['price'], f'{code}.price', positive=True),
            'minimum_profit': decimal_amount(rule['minimum_profit'], f'{code}.minimum_profit'),
        }
        if approved is not False:
            result[code] = validated
    return result


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Clave JSON duplicada')
        result[key] = value
    return result


def load_overrides(path):
    path = Path(path)
    if not path.exists():
        return {}
    # Decimal preserves the exact JSON value; never coerce booleans or NaN to money.
    data = json.loads(path.read_text(encoding='utf-8'), parse_float=Decimal,
                      object_pairs_hook=_unique_object)
    return validate_overrides(data)


def exceptional_price(rule, cost):
    cost = decimal_amount(cost, 'Coste del pallet', cents_only=False)
    minimum = (cost + rule['minimum_profit']).quantize(CENT, rounding=ROUND_CEILING)
    return decimal_amount(max(rule['price'], minimum), 'Precio excepcional', positive=True)


def allocate_unit_prices(items, price):
    """Return {line_id: Decimal unit price}; quantities and row identities stay intact.

    Floors the proportional unit shares, then distributes the remaining cents in
    blocks of each row's quantity. Prefer one increment per row; fall back to an
    exact nonnegative combination. Impossible or excessive searches fail closed.
    """
    price = decimal_amount(price, 'Precio a repartir', positive=True)
    if not items:
        raise ValueError('No hay líneas para repartir el precio excepcional')
    rows = sorted(items, key=lambda row: row['id'])
    ids, quantities, references = [], [], []
    for row in rows:
        identity, quantity = row['id'], row['quantity']
        if type(identity) is not int or identity <= 0 or identity in ids:
            raise ValueError('Identificador de línea inválido o duplicado')
        if type(quantity) is not int or quantity <= 0:
            raise ValueError('Cantidad de línea inválida')
        ids.append(identity)
        quantities.append(quantity)
        references.append(decimal_amount(row['pvp_ud'] if row['pvp_ud'] is not None else 0, 'PVP de línea'))
    weights = references if any(references) else [Decimal(1)] * len(rows)
    target = int(price*100)
    divisor = reduce(gcd, quantities)
    if target % divisor:
        raise ValueError('Precio no repartible en céntimos con las cantidades actuales')
    with localcontext() as context:
        context.prec = 64
        weight_total = sum(q*w for q,w in zip(quantities,weights))
        ideals = [Decimal(target)*w/weight_total for w in weights]
    floors = [int(value.to_integral_value(rounding=ROUND_FLOOR)) for value in ideals]
    coins = [q//divisor for q in quantities]
    order = sorted(range(len(rows)), key=lambda i: (-(ideals[i]-floors[i]), ids[i]))
    # Lowering floors can make a feasible total reachable (e.g. 2a+3b=7).
    # Try nearby shares first; use a bounded exact search from zero as a fallback.
    candidates = [floors, [max(unit-1,0) for unit in floors], [0]*len(rows)]
    units = None
    for baseline in candidates:
        remainder = (target - sum(q*u for q,u in zip(quantities,baseline)))//divisor
        if remainder > MAX_REMAINDER_STATES:
            continue
        increments = _cent_increments(coins, order, remainder)
        if increments is not None:
            units = list(baseline)
            for i in increments:
                units[i] += 1
            break
    if units is None:
        raise ValueError('No se encuentra un reparto exacto dentro del límite de cálculo; revisa precio o cantidades')
    if sum(q*u for q,u in zip(quantities,units)) != target:
        raise ValueError('El reparto no coincide con el precio excepcional')
    return {identity: Decimal(unit)*CENT for identity,unit in zip(ids,units)}


def _cent_increments(coins, order, target):
    # Prefer a single cent per unit on each row, then allow repeated increments.
    paths = [None]*(target+1)
    paths[0] = ()
    for i in order:
        for amount in range(target, coins[i]-1, -1):
            if paths[amount] is None and paths[amount-coins[i]] is not None:
                paths[amount] = (i, paths[amount-coins[i]])
    path = paths[target]
    if path is not None:
        result = []
        while path:
            i, path = path
            result.append(i)
        return result
    previous = [None]*(target+1)
    previous[0] = -1
    for amount in range(1,target+1):
        for i in order:
            if amount >= coins[i] and previous[amount-coins[i]] is not None:
                previous[amount] = i
                break
    if previous[target] is None:
        return None
    result = []
    while target:
        i = previous[target]
        result.append(i)
        target -= coins[i]
    return result
