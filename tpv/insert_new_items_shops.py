import csv
import json
import os
import re
from urllib.parse import quote_plus
from urllib.request import urlopen

import mysql.connector
from mysql.connector import Error
from pathlib import Path

import sys
from dotenv import find_dotenv, load_dotenv

load_dotenv(find_dotenv())

# Configuración directa de la base de datos
destination_db_config = {
    'user': os.getenv('DB_USER', 'bestcash_app'),
    'password': os.getenv('DB_PASSWORD', 'Bc_TPV_2026!kjDERZtm#82'),
    'host': os.getenv('DB_HOST', '82.223.203.117'),
    'database': os.getenv('DB_NAME', 'bestcash')
}

if os.getenv("DB_PORT"):
    destination_db_config["port"] = int(os.environ["DB_PORT"])

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from base.bestcash_modules.content import spanish_title


def get_title_summary(title):
    text = " ".join(str(title or "").split())
    if len(text) <= 30:
        return text
    shortened = text[:31].rsplit(" ", 1)[0]
    return (shortened or text[:30])[:30]


def translate_to_spanish(text):
    return spanish_title(text)


def scrape_amazon_data_multi(asin):
    domains = ['es', 'de', 'fr', 'it', 'com', 'nl', 'com.be','pl', 'ae']
    for domain in domains:
        try:
            print(f"🌍 Intentando dominio .{domain} para ASIN {asin}")
            url = f'https://www.amazon.{domain}/dp/{asin}'
            encoded_url = quote_plus(url)
            api_url = f'https://api.crawlbase.com/?token=9a_E5QjtbAz2sAbVt2U3vQ&scraper=amazon-product-details&url={encoded_url}'
            response = urlopen(api_url, timeout=30).read().decode('utf-8')
            body = json.loads(response).get('body', {})
            product_information = body.get('productInformation', [])

            if not product_information or 'name' not in body:
                continue

            title = body.get('name', 'N/A')
            raw_price = body.get('rawPrice', 'N/A')

            dim_keys = [
                'Dimensiones del producto', 'Dimensiones del paquete',
                'Dimensiones Artículo', 'Dimensiones del artículo (profundidad x ancho x alto)',
                'Dimensiones del producto: largo x ancho x alto'
            ]
            weight_keys = ['Peso del producto', 'Recomendación de peso máximo', 'Peso del artículo']

            dimensions = 'N/A'
            weight = 'N/A'

            for item in product_information:
                name = re.sub(r'\s|\u200f', '', item['name']).lower()
                value = item['value']
                if any(re.sub(r'\s|\u200f', '', k).lower() == name for k in dim_keys):
                    if ';' in value:
                        dimensions, weight = map(str.strip, value.split(';'))
                        break
                    dimensions = value
                elif name in [re.sub(r'\s|\u200f', '', k).lower() for k in weight_keys]:
                    weight = value

            if weight != 'N/A':
                w_clean = re.sub(r'[^\d.,]', '', weight).replace(',', '.')
                try:
                    weight_g = float(w_clean) * 1000 if 'kg' in weight.lower() else float(w_clean)
                except:
                    weight_g = 'N/A'
            else:
                weight_g = 'N/A'

            return {
                'asin': asin,
                'titulo_full': title,
                'domain': domain,
                'product': body,
                'raw_price': raw_price,
                'dimensions': dimensions,
                'weight': weight_g
            }

        except Exception as e:
            print(f"❌ Error scraping {asin} en .{domain}: {e}")
            continue
    return None

def main():
    from wallapop_item_import import cli
    return cli(destination_db_config, scrape_amazon_data_multi,
               translate_to_spanish, get_title_summary, prepare_wallapop=True)


if __name__ == "__main__":
    sys.exit(main())
