# Tienda VentaDeLotes

Este directorio contiene dos generaciones de la tienda:

- La raíz conserva el prototipo y sus pruebas independientes.
- `production-candidate/` contiene el backend actual de pedidos, stock, facturación
  y avisos; `production-candidate/frontend/` contiene su frontend.

El nombre histórico `production-candidate` no indica el estado de despliegue de un
servidor. Activación, credenciales, tarifas, catálogos y datos de clientes son
configuración operativa separada y quedan fuera de esta entrega de código.

Consulta [TESTING.md](TESTING.md) para ejecutar las baterías aisladas, construir con
fixtures y preparar la configuración sin depender de datos privados del equipo.
Los documentos de características describen el diseño; los informes históricos de
lanzamiento se mantienen separados del código y no sustituyen la configuración de
cada entorno.
