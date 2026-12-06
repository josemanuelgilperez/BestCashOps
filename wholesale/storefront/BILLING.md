# Facturación propia — entorno de pruebas

Implementación 23/09/2026. Exclusivamente en /pruebas-lotes/.

Cada cobro confirmado genera un registro y un borrador sin número. Stripe confirma por webhook/reconciliación. Transferencia, Bizum y efectivo se registran manualmente desde administración tras comprobar el cobro; no hay conexión bancaria ni con Bizum. Se exige importe, referencia única, fecha y motivo. No se admite registrar un cobro manual mientras existe un Checkout pendiente. Efectivo está limitado a recogida en almacén.

Administración completa los datos fiscales del emisor y cliente y emite el documento. La serie PRUEBAS-año/S001 es automática y transaccional; los borradores no consumen números, una repetición no duplica la factura y los documentos emitidos son inmutables. Cliente y administrador pueden ver/imprimir o guardar como PDF desde el navegador. La factura final descuenta los anticipos previos, con su base e IVA y referencias. Los documentos están marcados SIN VALIDEZ FISCAL.

Los pagos anteriores de pruebas se incorporan al registro al arrancar, sin modificar los saldos ni emitir facturas automáticamente. Se preserva su procedencia. Los datos fiscales se congelan al emitir; cambiarlos después no cambia las facturas emitidas. Cada cliente solo accede a sus documentos.

## Validación
28 pruebas unitarias (comercio, Stripe y facturación). Comprobación de permisos, duplicados, emisión concurrente, IVA, anticipos y conservación de documentos. Flujo real de interfaz local: señal 59,80 por transferencia, saldo 239,18 en efectivo, dos facturas de pruebas correlativas; total pedido 298,98, base 247,09, IVA 51,89. Construcción/validación estática: 841 páginas y cero enlaces rotos.

## Antes de facturación real
Pendiente recibir Excel de factura actual para datos fiscales y diseño. Confirmar último número real y fecha de transición (referencia comunicada: 2026/S050; siguiente 2026/S051 si no se han emitido más). Evitar numeración simultánea en Excel y aplicación. Implementar y validar requisitos fiscales aplicables, rectificativas/reembolsos y exportación contable antes de habilitar emisión real. La versión actual no constituye una solución fiscal certificada ni habilita la serie real.

Se mantienen pendientes las tarifas de transporte por pallet suministradas por el usuario. No usar CTT de paquetería para inventar precios por pallet.

## Despliegue verificado
Release de pruebas: billing-v5-20260923T093823Z. Copia previa en backups/billing-20260923T093823Z (código y SQLite). Cinco cobros históricos importados como cinco borradores, cero facturas emitidas en servidor. Datos fiscales del emisor pendientes. API autenticada verificada; rutas de facturas y facturación bloqueadas sin sesión; Stripe de pruebas sigue operativo. Producción no modificada.

## Plantilla adaptada a la factura aportada
23/09/2026: se incorpora logo, colores corporativos, datos del emisor e IBAN desde el PDF de referencia S048. IBAN editable solo en perfil del emisor; se muestra para transferencias. Nuevos pedidos conservan las unidades contenidas en cada pallet; los antiguos no inventan unidades desconocidas. La emisión conserva bases por lote, transporte separado, saldo tras cobro e IBAN en el documento. Reparto en céntimos garantiza que las bases de líneas sumen la base del pedido. Se conserva la serie de pruebas y los datos emitidos. 29 pruebas superadas. El PDF de muestra es local y no se incorpora al catálogo público ni importa datos del cliente como valores predeterminados.

Despliegue confirmado: invoice-v6-20260923T094819Z. Emisor e IBAN guardados mediante API autenticada y verificados; cero facturas emitidas en servidor.

Corrección fiscal confirmada por el usuario con tarjeta NIF: emisor BESTCASH SLU, NIF B72508591, Calle Lanzarote 12, 28700 San Sebastián de los Reyes (Madrid). Perfil actualizado y verificado en pruebas el 23/09/2026. IBAN confirmado por el usuario y conservado en configuración privada; no se guarda en este documento. La muestra de diseño S048 reproduce la factura original y no define los datos fiscales actuales. No se han emitido facturas ni vinculado una cuenta bancaria en Stripe con esta actualización.
