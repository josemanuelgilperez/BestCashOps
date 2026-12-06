# Finanzas de pallets escaneados

Los códigos `BCP` seguidos únicamente de dígitos pertenecen a los pallets creados
por escaneo. El publicador guarda su coste de recuperación de origen, los datos
de sus líneas y el precio revisado por administración. El recálculo financiero
tradicional por ASIN no debe sobrescribir esos valores.

La consulta de candidatos excluye la serie completa `^BCP[0-9]+$`. La exclusión
se aplica tanto a la selección inicial como a la relectura bajo bloqueo. Afecta
al modo incremental, `--full`, `--boxes` y `--from-asins`. Los pallets tradicionales
siguen el cálculo existente. Otros códigos que solo contienen las letras BCP
no se excluyen por coincidencia parcial.

El selector explícito reconoce BCP y normaliza minúsculas y espacios. Un alcance
que contiene solo BCP conserva sus códigos hasta la consulta y obtiene cero
candidatos: no se convierte en un recálculo global de pallets tradicionales.

Este grupo no incluye overrides comerciales, archivos de configuración de
precios, migraciones ni cambios en el publicador o en datos existentes.

## Validación

```sh
venv/bin/python tests/run_all.py --report /tmp/scanned-finance-unit.json
venv/bin/python tests/run_storefront_mysql.py --report /tmp/scanned-finance-mysql.json
```

Las pruebas MySQL usan exclusivamente fixtures sintéticos y una base desechable.
Comprueban los distintos alcances, conservación de filas completas y de valores
incompletos, exclusión exacta y revalidación de candidatos. La prueba existente
de materialización ejecuta el worker real y confirma que ambos modos del
recálculo preservan su coste redondeado, precio revisado y líneas originales.
