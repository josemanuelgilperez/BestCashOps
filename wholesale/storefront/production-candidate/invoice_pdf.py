"""Render the issued immutable invoice with the approved HTML design."""
import base64
from pathlib import Path
from invoice_template import render

def render_pdf(payload):
 from weasyprint import HTML
 logo=Path(__file__).with_name('invoice-logo.png').read_bytes()
 source=render(payload)
 for url in ('https://ventadelotes.bestcash.es/assets/img/logo-bestcash.png','/pruebas-lotes/assets/img/logo-bestcash.png'):
  source=source.replace(url,'data:image/png;base64,'+base64.b64encode(logo).decode())
 source=source.replace('</style>', '@media print{header{padding-bottom:10px}.brand img{width:135px;max-height:55px}.brand p{font-size:10px}.metadata{padding:12px 0;gap:8px 18px;font-size:10px}.parties{gap:18px;margin:6px 0 14px}.party{padding:12px}.party strong{font-size:13px}h1{font-size:25px}h3{font-size:14px;margin:16px 0 8px}table{font-size:11px}th,td{padding:7px 8px}.hint{margin:6px 0 14px;font-size:10px}.grand{margin-top:12px;padding:12px 16px}.grand strong{font-size:23px}.payment{padding:12px;margin:14px 0;font-size:11px}footer{font-size:9px}} </style>')
 # All invoice fields are escaped by invoice_template. Only the embedded logo is fetched.
 return HTML(string=source).write_pdf()
