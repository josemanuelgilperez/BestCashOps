# n8n: agotamiento de canales SSH hacia MySQL

## Incidente del 29 de octubre de 2026

El nodo `PUBLICAR | Query Amazon Data` del workflow `Setup Wallapop Publish`
fallaba con `(SSH) Channel open failure: open failed`.

La credencial `MySQL account` apunta a:

- SSH: `root@82.223.203.117:22`.
- MySQL desde ese servidor: `127.0.0.1:3306`, base `bestcash`.
- Origen de n8n: `212.227.110.239`.

La sesión SSH de n8n, iniciada el 22 de octubre, tenía 1.024 descriptores
abiertos, exactamente su límite blando. El journal de su PID mostraba
`socket: Too many open files` y
`connect to 127.0.0.1 port 3306 failed: Too many open files`.
MySQL estaba operativo y SSH permitía TCP forwarding.

Se cerró únicamente aquella sesión mediante SIGTERM. Un túnel nuevo recibió
el saludo de MySQL correctamente y las dos consultas del workflow volvieron
a ejecutarse con éxito. No fue necesario cambiar credenciales.

La ejecución completa autorizada terminó correctamente en 15m 42.044s:
47 filas pasaron por PUBLICAR; la rama de imágenes subió 312 ficheros,
con cero ASIN con errores de subida y seis ASIN sin imágenes en S3.

## Primera mitigación (29 de octubre, insuficiente)

En el servidor MySQL se creó
`/etc/ssh/sshd_config.d/40-n8n-channel-timeout.conf`:

```sshconfig
# Release abandoned database forwarding channels from n8n.
# Only TCP forwarding channels expire; command sessions are unaffected.
Match Address 212.227.110.239
    ChannelTimeout direct-tcpip=30m
Match all
```

Se validó con `sshd -t`, se recargó `ssh` y se comprobó con `sshd -T -C`
que la regla aplica al origen de n8n y no a otros orígenes.
Solo afecta a sesiones SSH nuevas. Los canales TCP sin tráfico durante
30 minutos caducan; una consulta que no produzca tráfico durante más de
30 minutos también se interrumpiría. No caducan las sesiones de comandos.
Tras completar las consultas del workflow, se renovó también la sesión
anterior a la recarga, comprobando que las conexiones de `bestcash_app`
estaban en `Sleep`. Esa sesión ya acumulaba sockets MySQL en `CLOSE-WAIT`.

El 30 de octubre se confirmó que esta medida **no libera los sockets de este
incidente**: la sesión iniciada el 29 a las 12:23 UTC acumuló 1.018 sockets
`CLOSE-WAIT` y alcanzó 1.024 descriptores a las 14:30 UTC pese a la regla.
Se cerró esa sesión tras verificar que no había conexiones MySQL activas.
La regla se retiró de forma reversible renombrando el fichero a
`40-n8n-channel-timeout.conf.disabled-20261030` y recargando SSH.

## Protección de recuperación (30 de octubre)

Instalada en `82.223.203.117`:

- Script: `/usr/local/sbin/n8n_ssh_guard.py` (fuente en
  `tools/maintenance/n8n_ssh_guard.py`).
- Servicio: `n8n-ssh-guard.service`.
- Temporizador: `n8n-ssh-guard.timer`, cada minuto, habilitado al arrancar.
- Umbral: 256 sockets MySQL `CLOSE-WAIT`, antes del límite de 1.024.

El detector exige un proceso `sshd: root` procedente de `212.227.110.239`,
sin procesos hijos, sin tráfico SSH pendiente y sin conexiones TCP distintas
del transporte SSH y los sockets MySQL abandonados. Repite la comprobación
antes de enviar SIGTERM a esa sesión y usa pidfd para evitar errores por
reutilización del PID. Conserva sesiones con forwards activos y no reinicia
ni MySQL ni el servicio SSH. Sin `--apply` solo diagnostica.

Hay una ventana pequeña entre la última comprobación y SIGTERM: una petición
nueva que llegue justo entonces podría fallar y necesitar reintento. Esta
protección recupera la fuga observada, no corrige su origen en n8n. Si el
túnel mantiene forwards activos continuamente, el detector no lo renueva.

Validación del 30 de octubre: siete pruebas unitarias de selección y exclusión,
ejecución real del servicio con `Result=success`, temporizador habilitado y
consulta `PUBLICAR | Query Amazon Data` correcta en 214 ms (4 registros).
No se repitieron las ramas con escrituras del workflow en esta validación.

Comprobaciones:

```bash
systemctl status n8n-ssh-guard.timer
journalctl -u n8n-ssh-guard.service --since today
python3 /usr/local/sbin/n8n_ssh_guard.py
```

Para desactivar la protección:

```bash
systemctl disable --now n8n-ssh-guard.timer
```

La corrección de origen requiere revisar la gestión de canales y conexiones
del cliente SSH/MySQL de la versión instalada de n8n, o sustituir su túnel
integrado por un túnel externo supervisado. No se actualizó n8n en esta tarea.

## Diagnóstico y recuperación

1. Identificar el PID de la sesión desde `212.227.110.239` mediante `ss -tnp`.
2. Contar `/proc/<PID>/fd` y consultar `/proc/<PID>/limits`.
3. Revisar `journalctl _PID=<PID>` y confirmar que MySQL escucha en localhost.
4. Si se agotaron los descriptores, coordinar con ejecuciones activas antes
   de cerrar solo ese PID. No reiniciar globalmente SSH o MySQL.
5. Validar una consulta desde n8n. Antes de repetir un workflow con escrituras,
   revisar efectos parciales previos para evitar duplicados.

Referencia: https://man.openbsd.org/sshd_config#ChannelTimeout
