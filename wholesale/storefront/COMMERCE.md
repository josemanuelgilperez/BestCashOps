# Modelo comercial aprobado — 23/09/2026

Confirmado por el usuario: precios sin IVA, IVA del 21 %, máximo de 5 pallets reservados por cliente normal. Señal: 20 % de mercancía con IVA, sin incluir transporte. Compra y reserva VIP sin ese límite. Reserva VIP sin vencimiento ni señal; solo administración autoriza VIP. Reserva normal: 14 días desde confirmación del pago. Presupuesto: 14 días sin bloqueo. Pago completo: preparación inmediata de envío o 14 días para recoger. Saldo al contado en recogida. Ampliaciones administrativas con registro.

## Implementado en pruebas

`commerce.py` es el motor transaccional; SQLite separado del inventario real. Importa identificadores y precios del catálogo. Los importes se calculan en céntimos y los porcentajes se redondean con Decimal. Los pedidos conservan condiciones y porte al crearse. Los presupuestos pueden convertirse si siguen vigentes y hay stock; se respetan sus importes.

La selección para pago bloquea temporalmente la unidad mientras se completa Checkout. No se presenta como reserva confirmada hasta cobrar la señal. `BEGIN IMMEDIATE`, unicidad de solicitudes y validación en servidor evitan dobles reservas; la señal se cuenta en el límite desde el intento de reserva para evitar carreras. Una sesión Stripe abierta o de respuesta incierta se concilia antes de liberar el stock. No confiar en la página de retorno para confirmar pagos. Los estados del catálogo se actualizan en el navegador desde la API.

Se generan avisos de pago, recordatorio y vencimiento en Mi cuenta; no se envían correos. El cliente solicita la cancelación por correo. Administración resuelve solicitudes y conserva auditoría; no hay botón de cancelación automática del cliente. La pérdida de señal se aplica al vencer una reserva. Una cancelación administrativa no ejecuta automáticamente un reembolso ni determina la pérdida de la señal: la revisión de importes debe resolverse aparte.

Administración: ajustes, tarifas por prefijo postal, VIP, ampliación, saldo al contado, cancelación, entrega/expedición y venta por teléfono/WhatsApp/almacén, todo sobre esta disponibilidad de pruebas. Los pedidos existentes no se recalculan al modificar ajustes.

## Acceso e instalación

Páginas `/mi-cuenta/`, `/carrito/`, `/presupuesto/` y `/administracion/`, dentro de `/pruebas-lotes/`. Las cuentas de pruebas usan contraseñas PBKDF2 con sal aleatoria, sesiones de un día con cookie HttpOnly, Secure y SameSite, y verificaciones de rol, propietario y origen en servidor. Usar datos ficticios. Las credenciales iniciales de administración están únicamente en `.private/commerce-admin-access.txt` (ignorado por Git, permisos 0600); nunca se copian al directorio público.

Servicio: `bestcash-lotes-preview-commerce`, 127.0.0.1:9097. Datos: `/var/lib/bestcash-lotes-commerce/commerce.sqlite3`; credencial de arranque con systemd LoadCredential. `install-commerce-preview.py` añade solo la ruta `/pruebas-lotes/api/commerce/` y valida nginx con restauración si falla. No modifica las apps ni los stocks de producción. Mantenimiento cada 30 segundos; también se comprueban los vencimientos al consultar/operar.

## Stripe pendiente de cuenta

El usuario todavía no tiene cuenta. `stripe_test.py` prepara Checkout por tarjeta, claves exclusivamente `sk_test_` o `rk_test_`, idempotencia, firma HMAC del cuerpo original, tolerancia temporal de firma, rechazo de eventos reales y comprobación de referencia, importe y moneda. Implementación contrastada con https://docs.stripe.com/api/checkout/sessions/create y https://docs.stripe.com/webhooks. No probada contra una cuenta Stripe real de pruebas por faltar credenciales.

Para conectar después: crear la cuenta Stripe, cargar `STRIPE_TEST_SECRET_KEY` y `STRIPE_TEST_WEBHOOK_SECRET` en `/etc/bestcash-lotes-preview/commerce.env` y configurar los eventos `checkout.session.completed` y `checkout.session.expired` hacia `https://recepcion.bestcash.es/pruebas-lotes/api/commerce/webhook`. Reiniciar el servicio. Nunca pegar secretos en el chat ni en el código. Debe hacerse una prueba de extremo a extremo en Stripe antes de considerar validada la integración. Revisar también recuperación de sesiones de respuesta incierta y las conciliaciones tardías antes del lanzamiento.

Mientras Stripe no esté configurado, solo administración puede usar «Simular pago (sin dinero)». Se registra expresamente como simulación. La simulación se desactiva al configurar Stripe. La compra no puede cobrar dinero real con este servicio.

## Pendientes de lanzamiento (no bloquean pruebas)

- Crear y conectar Stripe; verificar pagos, webhooks, expiración y reembolsos contra su modo de prueba.
- Tabla provisional de transporte que facilitará el usuario. La recogida y la agencia propia funcionan; un envío sin tarifa no puede confirmarse con porte ficticio.
- Conectar correo verificado, recuperación de contraseñas y envío de avisos; actualmente la sesión y los mensajes permiten revisión en entorno aislado.
- Integrar/adaptar el stock común con los canales operativos de producción y migrar deliberadamente. El catálogo actual es una copia, no sincronización de disponibilidad real.
- Finalizar datos fiscales y política de devolución/reembolso; incorporar fotos y testimonios reales y retirar los ejemplos antes de publicar.

Pruebas: `python3 -m unittest test_commerce.py test_stripe_test.py`; validación de HTML y navegador con alta, reserva, simulación de señal, saldo al contado, recogida, presupuesto sin bloqueo, control de acceso y responsive.
