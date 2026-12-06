# Protección de pedidos web en el pipeline

`ingest.process_file` y `finance.recalcular_finanzas` comparten el orden de
bloqueo del checkout: primero la fila de `boxes`, después su fila de
`storefront_claims`. La comprobación y las escrituras pertenecen a la misma
transacción explícita, también si la conexión se entrega con autocommit activado.
No se permite continuar si falla la lectura de las reservas.

## Importación

El Excel se lee y se validan sus columnas antes de abrir la transacción.
Un pallet con claim no se reimporta, sea una reserva o una venta confirmada.
La sustitución de sus líneas y la actualización de su cabecera se confirman
juntas. Ante un error se revierte todo, incluidos los pallets nuevos, y se cierra
la conexión. El archivo solo se mueve a procesados después del éxito.

## Finanzas

Los candidatos iniciales no autorizan la escritura. Bajo bloqueo se comprueban
otra vez la existencia, el estado y la ausencia de claim; después se vuelven a
consultar los datos financieros en esa misma conexión. READ COMMITTED evita
reutilizar una vista anterior al bloqueo. Los pallets se bloquean por código,
como en checkout. Los pallets protegidos se omiten, sin modificar sus importes.
Todos los cambios del lote se confirman juntos o se revierten juntos.

El checkout espera si el pipeline ha adquirido antes el bloqueo. Después del
commit comprueba de nuevo la disponibilidad y el precio, por lo que un precio
anterior deja de servir para reservar. Si el checkout gana primero, el pipeline
encuentra el claim confirmado y rechaza la importación u omite el recálculo.

## Pruebas

```sh
venv/bin/python tests/run_all.py --report /tmp/pipeline-unit-tests.json
venv/bin/python tests/run_storefront_mysql.py --report /tmp/pipeline-mysql-tests.json
```

`test_pipeline_orders_mysql.py` usa exclusivamente los esquemas sintéticos del
contenedor desechable y parchea las conexiones del pipeline. No consume los
overrides comerciales locales. Comprueba rollback tras escrituras reales,
autocommit, conservación de pedidos, entradas actualizadas y carreras en ambos
órdenes mediante dos conexiones y barreras de sincronización.

Este grupo no incluye overrides de precios ni el tratamiento de códigos BCP.
