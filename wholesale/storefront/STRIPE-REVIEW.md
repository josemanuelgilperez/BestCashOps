# Revisión de Stripe — 23 de septiembre de 2026

## Conexión y recomendación confirmadas

Plugin oficial instalado. OAuth MCP confirmado. Única cuenta accesible: Entorno de prueba de BESTCASH SLU, `acct_1UIkijCvcKBh8ucy`, livemode=false.
Planificador oficial consultado y recorrido aceptado: `iguide_61VS9eOMiAl6dN77941CvcKBh8ucy`, hoja `out_of_box_hosted`, checkout_type=hosted, origin_context=web.

Mantener Checkout Sessions alojado en Stripe para pagos únicos. Cobrar realmente la señal del 20% de mercancía con IVA (21%), y crear otro pago por el saldo; no usar preautorización de 14 días ni cargos automáticos. Mantener facturas propias, incluyendo pagos externos, sin activar Stripe Invoicing. No consumir la serie real 2026/S en pruebas.

## Lo que ya cumple el código

- Importes calculados en servidor y céntimos enteros.
- Bloqueo de stock mediante transacciones SQLite; límites de reservas y reglas VIP.
- Clave de idempotencia estable por intento de pago.
- Webhook sobre cuerpo original con comprobación de firma y validación de importe, moneda, referencia y modo de pruebas.
- Confirmación de pago separada de la redirección del navegador; deduplicación del registro de cobros.
- Adaptador rechaza claves/eventos reales; no almacena datos de tarjeta.
- 16 pruebas locales superadas durante la configuración. No equivalen a una prueba conectada con Stripe.

## Hallazgos que deben resolverse antes de habilitar cobros

1. **Alta prioridad — recuperación de creación fallida.** Todos los errores HTTP se convierten en un resultado incierto. Un pago puede quedar en creating y retener stock indefinidamente al reintentar una sesión cuyo expires_at ya no es válido. Distinguir errores definitivos de resultados inciertos; reconciliar antes de liberar, registrar incidencias visibles al administrador y evitar reintentos sin fin.
2. **Alta prioridad — fecha real del pago.** La conciliación usa la hora actual para fijar los 14 días. Si gana al webhook, la deduplicación impide corregir después esa fecha. Obtener la fecha del evento confirmado también en conciliación y usarla para el plazo de recogida.
3. **Margen de caducidad.** La creación admite exactamente 1800 segundos restantes, sin margen para el tiempo de red; validar el plazo antes de enviar y permitir recuperación segura del intento rechazado.
4. **Adaptador.** Sustituir gestión HTTP/firma manual por SDK oficial y fijar una versión de API compatible, validada con pruebas; la actual es 2025-02-24.acacia.
5. **Reembolsos.** No hay conciliación de reembolsos ni vínculo contable completo con PaymentIntent/Charge. Implementar antes de ofrecer su gestión desde administración, evitando liberar mercancía automáticamente por una notificación monetaria.
6. **Otros métodos.** Actualmente Checkout solo permite tarjeta. Transferencia, Bizum y efectivo requieren registro y conciliación adecuados. No activar métodos de confirmación diferida sin sus estados y eventos async.

## Pendiente de conexión de la web

OAuth conecta Codex, no proporciona al servidor web una clave de cobro. Se necesita una clave secreta de pruebas guardada fuera del repositorio y el secreto del webhook de staging. No incluirlos en chat, documentación, logs ni frontend.

Endpoint previsto: https://recepcion.bestcash.es/pruebas-lotes/api/commerce/webhook
Comprobar cuenta y modo antes de configurar. Probar compra total, señal y saldo, tarjeta rechazada, autenticación adicional, repetición de eventos, interrupción de red y vencimiento. Toda ejecución debe permanecer en staging.

## Documentación oficial

- https://docs.stripe.com/payments/accept-a-payment?payment-ui=checkout&ui=stripe-hosted
- https://docs.stripe.com/checkout/fulfillment?payment-ui=stripe-hosted
- https://docs.stripe.com/payments/checkout/custom-success-page?payment-ui=stripe-hosted

Esta revisión registra hallazgos, no afirma que estén corregidos ni que los cobros conectados estén operativos.


## Ajustes desplegados — 23 de septiembre de 2026

Los hallazgos 1–3 se han abordado: conciliación paginada por referencia antes de liberar un intento sin sesión; no recrear sesiones con plazo insuficiente ni reutilizar claves de idempotencia antiguas; exclusión mutua de creación/conciliación en el proceso del servicio; margen de 31 minutos; fecha del evento Stripe tanto en webhook como conciliación para reserva y recogida. Si Stripe no responde se conserva el bloqueo; si la búsqueda completa no encuentra sesión, solo se libera tras vencer el plazo y 60 segundos de margen. La incidencia queda en auditoría y en la cuenta del cliente.

Validación: 22 pruebas unitarias superadas, incluyendo recuperación, interrupción de Stripe, paginación, fecha del pago recuperado, deduplicación y recuperación del saldo. Prueba conectada en staging: reserva ficticia BC-D6602F31EED3, señal 52,11 EUR sobre mercancía con IVA de 260,55 EUR; dos llamadas devolvieron el mismo Checkout. Se caducó sin pagar; la cuenta confirmó payment_expired y cero cobros.

Límites: el servicio sigue diseñado para un solo proceso (bloqueo de hilos, no entre procesos). La recuperación de fecha depende de eventos disponibles en Stripe durante 30 días; si no hay confirmación fechada, no se inventa una fecha y el pago requiere revisión. Siguen pendientes migración a SDK/versionado y gestión de reembolsos/métodos adicionales. No se ha completado aún una prueba de tarjeta pagada/denegada/3DS con Checkout en navegador. Producción no modificada.


## Checkout en navegador verificado — 23 de septiembre de 2026

Pedido ficticio BC-3886195CF7C1, creado en staging. Se completó Checkout alojado con tarjeta de pruebas 4242: señal 52,11 EUR sobre 260,55 EUR IVA incluido. El webhook confirmó reserved, paid=5211, balance=20844 y plazo de reserva. En el Checkout del saldo, la tarjeta de prueba de rechazo 4000…0002 mostró rechazo; la cuenta mantuvo reserva, señal y saldo sin cambios. Se reintentó la misma sesión con 4242 y se confirmó paid=26055, balance=0, state=paid, stock=sold y plazo de recogida. No hubo movimientos de dinero real ni escrituras en producción. El pedido queda como evidencia en staging. Pendientes: prueba separada de compra total en un solo pago y autenticación 3DS en navegador.


## Compra total y 3DS verificadas — 23 de septiembre de 2026

Pedido ficticio BC-420D5000A528, modalidad purchase, recogida en almacén, 462,44 EUR IVA incluido. Checkout mostró el desafío 3DS con la tarjeta oficial de pruebas terminada en 3220. Se canceló el desafío: el pedido permaneció awaiting_payment, paid=0, balance=46244, pickup_deadline=null y stock=checkout. Se reintentó la misma sesión y se completó el desafío: pedido paid, paid=46244, balance=0 y stock=sold. La API de Stripe confirmó PaymentIntent succeeded, livemode=false y three_d_secure.result=authenticated. El plazo de recogida coincide exactamente con checkout.session.completed.created + 14 días. Estas pruebas cierran los dos escenarios de navegador pendientes en la sección anterior. No se utilizaron tarjetas ni fondos reales. No se modificó código ni producción en esta comprobación.

## Cuenta real revisada — 23/09/2026
Dashboard de BESTCASH SLU, cuenta acct_1UIkiYCseqjgTv6Y: Estado de la cuenta muestra Pagos y Payouts activos; no hay tareas activas pendientes. Cartes Bancaires aparece pausado (método específico). Archivo .private/stripe-live.env preparado con permisos 0600, sin claves y sin conexión al servicio; valores exclusivos de https://ventadelotes.bestcash.es y ruta raíz /. La cuenta de pruebas y su webhook siguen separados en recepcion.bestcash.es/pruebas-lotes/. No se ha creado webhook real ni habilitado producción. Pendiente introducir credenciales de producción y completar adaptación del código antes del despliegue.

Credenciales reales aportadas: archivo privado 0600, clave publicable presente y clave restringida rk_live autenticada mediante GET /v1/account. Coincide con acct_1UIkiYCseqjgTv6Y; charges_enabled=true, payouts_enabled=true, currently_due vacío. No se han generado pagos ni conectado las claves al servicio. La clave restringida requiere comprobar permisos para crear Checkout antes de producción. Se mantiene pendiente secreto del webhook real.
