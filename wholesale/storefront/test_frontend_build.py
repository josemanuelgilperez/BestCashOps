"""Synthetic build fixtures; no source snapshots, business rates or remote assets."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class FrontendBuildTests(unittest.TestCase):
    def test_preview_and_current_frontend_build_with_explicit_synthetic_rates(self):
        with tempfile.TemporaryDirectory() as folder:
            base=Path(folder)
            source=base/'source';(source/'assets/img').mkdir(parents=True)
            (source/'lotes').mkdir()
            (source/'lotes/index.html').write_text('<main></main>')
            (source/'index.html').write_text('<main></main>')
            (source/'lotes/TEST0001.html').write_text('<table><tr><td>Artículo ficticio</td></tr></table>')
            (source/'pallets.json').write_text(json.dumps([dict(code='TEST0001',name='Pallet ficticio',category_name='Hogar',
                total_units=2,precio_final=10,pvp_total=20,status='Disponible',category_page='../categorias/hogar.html',weight=1)]))
            rates=base/'synthetic-rates.json';rates.write_text('{"enabled":false,"rates":[]}')
            for i,script in enumerate([ROOT/'wholesale/storefront/build.py',ROOT/'wholesale/storefront/production-candidate/frontend/build.py']):
                output=base/f'output-{i}'
                result=subprocess.run([sys.executable,str(script),'--source',str(source),'--output',str(output),
                                       '--base','/','--rates',str(rates)],capture_output=True,text=True)
                self.assertEqual(result.returncode,0,result.stderr)
                self.assertEqual(json.loads((output/'assets/shipping-rates.json').read_text()),{'enabled':False,'rates':[]})
                self.assertTrue((output/'index.html').is_file())
                self.assertEqual(json.loads((output/'assets/catalog.json').read_text())[0]['code'],'TEST0001')


if __name__=='__main__':
    unittest.main()
