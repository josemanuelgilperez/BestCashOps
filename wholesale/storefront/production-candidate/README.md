# Backend y frontend de tienda

Este es el directorio autoritativo de la versión actual. El frontend está en
`frontend/`; los tests `test_*.py` incluyen unidades y contratos MySQL explícitos.
El prototipo anterior permanece en el directorio padre y se prueba en otro proceso.

La guía vigente de desarrollo y validación es [TESTING.md](../TESTING.md).
`inventory-schema.sql` define los bloqueos transaccionales de inventario. Los
fixtures de `testing/mysql_schema.sql` son tablas sintéticas exclusivas de pruebas.

Las credenciales, tarifas, activación y estados operativos no se versionan aquí.
La configuración del backend se suministra con sus argumentos de ejecución y el
entorno. Los ejemplos de desarrollo desactivan transporte configurado; no contienen
precios, clientes ni catálogos reales.

Preparar o probar esta carpeta no despliega servicios ni ejecuta operaciones
comerciales. La revisión de un commit y el despliegue son pasos separados.
