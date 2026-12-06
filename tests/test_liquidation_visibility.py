import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from jinja2 import Environment, FileSystemLoader
from wholesale.web import categories
from wholesale.web.liquidation import (
    LIQUIDATION_CODES, PROTECTED_RESERVED_CODES,
    es_liquidacion_exclusiva, es_liquidacion_especial,
)


class LiquidationVisibilityTest(unittest.TestCase):
    def test_approved_cohort_and_reserved_rendering(self):
        # 152 originales + 12 incorporados en la ampliación de disfraces del 30/09/2026.
        self.assertEqual(len(LIQUIDATION_CODES), 164)
        self.assertEqual(len(PROTECTED_RESERVED_CODES), 16)
        self.assertFalse(LIQUIDATION_CODES & PROTECTED_RESERVED_CODES)
        approved = sorted(LIQUIDATION_CODES)[0]
        reserved = sorted(PROTECTED_RESERVED_CODES)[0]
        rows = []
        for code, status, discount in [(approved, 'Disponible', 45),
                                       (reserved, 'Reservado', 25),
                                       ('MP9999', 'Disponible', 0)]:
            row = dict(code=code, name='Ejemplo', status=status, discount=discount,
                       category_name='Hogar', total_units=1, pvp_total=100,
                       precio_final=25, weight=1, devoluciones=0, overstock=1)
            row['liquidacion_exclusiva'] = es_liquidacion_exclusiva(row)
            rows.append(row)
        self.assertFalse(es_liquidacion_especial(rows[1]))
        with tempfile.TemporaryDirectory() as folder, patch.object(categories, 'OUTPUT_DIR', folder):
            categories.generar_paginas_categoria(rows)
            regular = Path(folder, 'hogar.html').read_text()
            liquidation = Path(folder, 'liquidaciones-especiales.html').read_text()
            self.assertNotIn(approved, regular)
            self.assertIn(reserved, regular)
            self.assertIn(approved, liquidation)
            self.assertNotIn(reserved, liquidation)
        env = Environment(loader=FileSystemLoader(categories.TEMPLATE_DIR))
        general = env.get_template('lotes.html').render(pallets=rows)
        self.assertNotIn(approved, general)
        self.assertIn(reserved, general)
        self.assertIn('MP9999', general)


if __name__ == '__main__':
    unittest.main()
