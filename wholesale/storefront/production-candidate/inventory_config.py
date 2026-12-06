"""Explicit real-stock connection. Never enabled for the preview environment."""
import json,os
from pathlib import Path
from inventory import Inventory

def configured_inventory(mode):
 path=os.environ.get('COMMERCE_INVENTORY_CONFIG')
 if mode!='live':
  if path:raise ValueError('No se conecta el entorno de pruebas al inventario real.')
  return None
 if not path:raise ValueError('Falta la conexión al inventario real.')
 import mysql.connector
 cfg=json.loads(Path(path).read_text())
 if cfg.get('database')!='bestcash' or cfg.get('user')!='bestcash_storefront':raise ValueError('Conexión de inventario no autorizada.')
 return Inventory(lambda:mysql.connector.connect(**cfg),'bestcash-live')
