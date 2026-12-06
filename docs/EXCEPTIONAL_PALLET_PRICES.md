# Precios excepcionales de pallets

El recálculo puede leer reglas locales de `sale_price_overrides.json`, junto a
`finance.py`. El archivo comercial no forma parte de este grupo de código.
Si no existe, el comportamiento de precios tradicionales se conserva. Para
reaplicar una regla a pallets que ya tienen finanzas, usar `--full` o `--boxes`.
La configuración completa se valida antes de consultar la base de datos.

## Contrato de las reglas

Cada código MP/ML numérico requiere `price` y `minimum_profit`. El código se
normaliza y no puede duplicarse, tampoco tras normalizar espacios o mayúsculas.
Se rechazan claves JSON duplicadas, campos desconocidos, booleanos como importes,
valores no finitos, negativos, precios cero, más de dos decimales e importes fuera
del rango de DECIMAL(12,2). El beneficio mínimo puede ser cero.

`approved` es opcional: admite booleanos o texto de aprobación no vacío de hasta
500 caracteres. `false` desactiva la regla; los importes se validan igualmente.
Se conserva la compatibilidad con los textos de aprobación existentes.
Los códigos BCP se excluyen del recálculo y no se admiten como reglas comerciales.

El precio aplicado es el mayor entre el precio solicitado y el coste actual más
el beneficio mínimo. Ese mínimo se redondea hacia arriba al céntimo; nunca se
redondea por debajo del beneficio requerido. Se usa Decimal y se vuelve a validar
el rango del resultado. El precio excepcional es final y no recibe otro descuento.
`base_price` conserva la base calculada por el margen tradicional.

## Reparto entre líneas

El reparto utiliza los PVP unitarios de las líneas y sus cantidades, normalizados
por su propia suma ponderada. No divide por un agregado de referencias Amazon
que puede diferir de esos PVP guardados. Si todos los PVP son cero o nulos, usa
pesos iguales por unidad. Los PVP negativos o no finitos y las cantidades inválidas
se rechazan. Cada actualización identifica la fila por su ID y su pallet: dos
variantes del mismo ASIN no se sobrescriben entre sí.

Se prefieren precios proporcionales con ajustes de céntimos. La suma de cantidad
por precio unitario debe coincidir exactamente con el precio final del pallet.
Se mantienen las cantidades, ASIN, variantes e identificadores originales. El
algoritmo intenta primero ajustes cercanos a las proporciones, con un respaldo
de búsqueda exacta acotada; el resultado es determinista por ID. La búsqueda
está limitada a 100.000 estados de resto, reducidos por el divisor común de las
cantidades, para evitar cálculos sin límite con lotes grandes.

Si no se encuentra reparto exacto dentro del límite, se rechaza la operación.
Algunos importes son imposibles: tres unidades con un único precio unitario de
dos decimales no pueden sumar 1 euro. No se modifican cantidades ni se crean
líneas para absorber diferencias. Cualquier fallo revierte el lote completo,
incluso si ya se habían recalculado otros pallets.

Las reservas y ventas protegidas por `storefront_claims` conservan sus precios,
aunque exista un override. El recálculo tradicional sin reglas no cambia.

## Pruebas

```sh
venv/bin/python -m unittest discover -s tests -p test_sale_prices.py
venv/bin/python tests/run_all.py --report /tmp/exceptional-prices-unit.json
venv/bin/python tests/run_storefront_mysql.py --report /tmp/exceptional-prices-mysql.json
```

Las pruebas usan reglas sintéticas. Comprueban validación, mínimos, variantes del
mismo ASIN, reparto ponderado, redondeo exacto, repetibilidad y rollback de un
lote completo tanto por importes no repartibles como por fallos tras escribir.
No se escriben reglas ni importes comerciales reales.
