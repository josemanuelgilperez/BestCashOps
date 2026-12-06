# Pruebas y alcance del código de tienda

La versión de producción está en `production-candidate/`; su frontend está en
`production-candidate/frontend/`. Los módulos de la raíz conservan el prototipo
anterior y tienen una batería separada. Cada batería se ejecuta en otro proceso:
no se comparten módulos con nombres como `commerce`, `billing` o `test_billing`.

Desde la raíz del repositorio:

```sh
venv/bin/python tests/run_all.py --report /tmp/bestcash-unit-tests.json
venv/bin/python tests/run_storefront.py --suite preview
venv/bin/python tests/run_storefront.py --suite production
venv/bin/python tests/run_storefront_mysql.py --report /tmp/bestcash-mysql-tests.json
```

El primer comando ejecuta los tests principales, los checks JavaScript y las dos
baterías unitarias de tienda. Los tests unitarios bloquean conexiones de red,
limpian la configuración heredada de pagos, correo y bases operativas, y usan
SQLite temporal, fixtures sintéticos y FTP/SMTP simulados. Las clases importadas
solo como fixtures no se cuentan otra vez como tests independientes. Un error de
importación o un test omitido provoca fallo, en lugar de dar una batería verde
incompleta.

Las pruebas MySQL son una fase explícita. El comando de contenedor usa la imagen
oficial `mysql:8.0`, datos en memoria, un puerto aleatorio en loopback y una cuenta
`bestcash_tests` con acceso únicamente a dos esquemas de integración. El contenedor
se elimina al terminar. No se monta el repositorio ni se copia ninguna tabla de
`bestcash`. Los esquemas y datos de prueba se construyen desde fixtures de código.

Para un servidor de integración que ya esté aislado, el ejecutor también admite:

```sh
BESTCASH_STOREFRONT_MYSQL_TESTS=1 \
BESTCASH_TEST_MYSQL_HOST=127.0.0.1 \
BESTCASH_TEST_MYSQL_PORT=33307 \
BESTCASH_TEST_MYSQL_USER=bestcash_tests \
BESTCASH_TEST_MYSQL_PASSWORD='<contraseña de pruebas>' \
venv/bin/python tests/run_all.py --mysql
```

Los fixtures rechazan bases operativas, cuentas root, hosts externos y el puerto
3306. El modo unitario omite explícitamente los módulos MySQL en su informe; el
modo MySQL requiere configuración válida y no acepta omisiones silenciosas.

## Publicación y snapshots

Los tests de publicación tienen su propio directorio de configuración y no leen
los ficheros privados del ordenador. Las pruebas que necesitan una lista de
páginas antiguas la crean dentro de su directorio temporal.

La autoría de una confirmación guarda el nombre normalizado del administrador en
ese momento; editar la cuenta después no reescribe la atribución. Al exportar un
pedido manual se enriquecen con las mismas unidades las líneas del pedido y su
snapshot manual. La exportación no modifica los acuerdos almacenados en SQLite.

## Datos que quedan fuera de Git

- `.private/`: credenciales, reglas revisadas de nombres de clientes y estados de
  activación. Los nombres específicos no están incrustados en el algoritmo.
- `shipping-rates.json` por entorno: configuración comercial real.
- `source-snapshot/`, `preview/`, `publication-output/`, bases SQLite, logs,
  respaldos y resultados generados.
- Los informes históricos de operación y lanzamiento indicados en `.gitignore`.
- Los manifiestos, listas de pallets y overrides comerciales del resto del repo.

Para una build sintética, crear el export HTML mínimo o usar un export autorizado
y suministrar explícitamente tarifas de prueba desactivadas:

```sh
venv/bin/python wholesale/storefront/production-candidate/frontend/build.py \
  --source /ruta/al/export \
  --output /tmp/tienda-preview \
  --base / \
  --rates wholesale/storefront/shipping-rates.example.json
```

El servidor conserva su argumento `--rates` obligatorio; una build no activa pagos,
correo, servicios, publicaciones ni migraciones de clientes.

La migración de nombres permite proporcionar datos revisados de forma explícita:
`customer_names.migrate(connection, timestamp, overrides=customer_names.load_overrides(path))`.
Las reglas locales conservadas están en `.private/customer-name-overrides.json`.
No se leen automáticamente y no se ejecutó esa migración sobre datos operativos.
