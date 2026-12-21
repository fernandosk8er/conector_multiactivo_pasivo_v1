# Conector MultiActivo Pasivo — IQ Option

Receptor independiente para observar velas Turbo M1 de múltiples activos. No incorpora motor de operaciones, gestión de martingala ni funciones de compra/venta.

## Versión 1.3 — recuperación automática

Esta versión conserva la autenticación y el protocolo validados en v1.2 e incorpora:

- Detección del cierre o interrupción del WebSocket.
- Registro del evento de desconexión en el JSONL.
- Reintentos automáticos con espera exponencial: 2, 4, 8, 16 y hasta 30 segundos.
- Nueva conexión y autenticación con la sesión local capturada previamente.
- Nueva solicitud del catálogo y de `timeSync`.
- Nueva selección de los activos Turbo M1 abiertos según el catálogo actualizado.
- Reenvío individual de todas las suscripciones M1.
- Conservación de contadores acumulados y registro del número de conexión.
- La cobertura reciente vuelve a cero naturalmente durante una interrupción y solo se recupera cuando vuelven a llegar velas.

Si IQ Option rechaza la sesión, el programa se detiene y solicita capturar una sesión nueva desde Chrome. No se queda reintentando indefinidamente con credenciales rechazadas.

## Alcance

- Usa Chrome existente mediante CDP (`127.0.0.1:9222`) para capturar la autenticación del WebSocket oficial.
- Abre una conexión WebSocket independiente.
- Obtiene el catálogo `binary-options.get-initialization-data`.
- Selecciona activos Turbo habilitados, no suspendidos, dentro de horario y con expiración de 60 segundos.
- Envía una suscripción `candle-generated` por cada activo seleccionado.
- Registra velas, cobertura y eventos de recuperación en `logs/*.jsonl`.
- No solicita historial, no escribe en SQLite y no se conecta al Core.
- No envía órdenes, no compra, no vende y no modifica `BOT_IQOPTION_CORE_v1`.

**Importante:** Turbo M1 no equivale a todos los modos Binary/Blitz. La cantidad real depende del catálogo recibido y de lo que el servidor acepte y transmita.

## Instalación y uso

1. Extrae el ZIP en una carpeta nueva, separada de v1.2, Sentinella y Core.
2. Copia la carpeta `data` de tu v1.2 a la carpeta nueva v1.3. Así reutilizas la sesión local sin enviarla a nadie.
3. Ejecuta `INSTALAR.cmd` solo si necesitas instalar dependencias.
4. Asegúrate de que Chrome esté abierto con CDP, IQ Option iniciado y la sesión vigente.
5. Ejecuta `INICIAR_RECEPTOR.cmd`.
6. Para probar recuperación, deja el programa funcionando, desconecta el Wi-Fi durante unos 15–30 segundos y vuelve a conectarlo.
7. No cierres el CMD. Debe mostrar los intentos de recuperación y, después, autenticación, catálogo, timeSync, suscripciones y cobertura.
8. Detén voluntariamente con Ctrl+C.

Si la sesión caduca o IQ Option la rechaza, vuelve a capturarla con `CAPTURAR_SESION_CHROME.cmd`. Nunca compartas `data/session.json`: contiene credenciales privadas.

## Cómo evaluar la recuperación

No consideres recuperada la conexión solo porque aparezca `WebSocket abierto` o `AUTH`. La recuperación queda demostrada cuando reaparecen los mensajes `[COBERTURA]` con velas recientes y los activos vuelven a recibir actualizaciones.

En el JSONL busca los eventos `disconnected`, `reconnect_wait` y `subscriptions_sent`. Cada reconexión incrementa `connection_number`; los registros de velas y snapshots también llevan ese número.

## Configuración

`config.json` permite ajustar:

- `subscription_delay_seconds`: pausa entre suscripciones (por defecto 0.04 s).
- `reconnect_base_seconds`: espera inicial (2 s).
- `reconnect_max_seconds`: máximo entre reintentos (30 s).

## Seguridad

`data/session.json` contiene credenciales de sesión. Mantenlo local y privado. Si sospechas que se expuso, cierra la sesión en IQ Option y vuelve a autenticarte.
