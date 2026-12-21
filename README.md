# Conector MultiActivo Pasivo — IQ Option

Prototipo aislado para comprobar suscripciones simultáneas de velas M1. Está inspirado en el flujo de conexión de Sentinella, pero **no incorpora su motor, selector de operaciones, gestión de martingala ni funciones de compra/venta**.

## Versión 1.2 — corrección de autenticación

La autenticación ahora usa el mensaje de nivel superior `authenticate` con el objeto de sesión directamente en `msg`, igual que el conector directo de Sentinella. Las solicitudes posteriores (por ejemplo, catálogo) continúan usando `sendMessage`. Esta diferencia era la causa del timeout observado en v1.1.

## Alcance de esta prueba

- Usa Chrome existente mediante CDP (`127.0.0.1:9222`) para capturar la autenticación del WebSocket oficial.
- Abre una conexión WebSocket independiente con esa sesión.
- Obtiene el catálogo `binary-options.get-initialization-data`.
- Selecciona todos los activos `turbo` que el catálogo marque como habilitados, no suspendidos, dentro de su horario y con expiración de 60 segundos.
- Envía una suscripción `candle-generated` por cada activo. No establece un límite fijo de cantidad.
- Registra las velas recibidas y resúmenes de cobertura en `logs/*.jsonl`.
- No solicita historial en esta primera prueba, no escribe en SQLite y no se conecta al Core.

**Importante:** la selección es exactamente la regla del selector de Sentinella: Turbo M1. No significa todos los modos (Binary/Blitz) ni garantiza que el servidor acepte o emita datos para todos. La prueba medirá solicitudes enviadas, activos con al menos una vela y activos con vela reciente.

## Requisitos

- Windows y Python 3.10 o superior.
- Chrome abierto con depuración remota habilitada en puerto 9222.
- IQ Option abierto en `https://iqoption.com/traderoom` y sesión iniciada.

## Pasos

1. Extrae esta carpeta en una ubicación independiente. No reemplaces ni mezcles archivos de Sentinella, V5.2 o Core.
2. Ejecuta `INSTALAR.cmd`.
3. Abre Chrome con el mismo acceso directo que ya utilizas para CDP y entra a Traderoom.
4. Ejecuta `CAPTURAR_SESION_CHROME.cmd`.
5. Cuando el CMD indique que está esperando, pulsa ENTER y recarga Traderoom en Chrome. Espera el mensaje de sesión capturada.
6. Ejecuta `INICIAR_RECEPTOR.cmd`.
7. Déjalo correr entre 3 y 5 minutos. Para detenerlo usa Ctrl+C.
8. Comparte el JSONL más reciente de la carpeta `logs` para analizar la cobertura.

## Seguridad

`data/session.json` contiene credenciales de sesión. No lo compartas ni lo subas a la biblioteca. Se crea localmente y debe mantenerse privado. Si sospechas que se expuso, cierra la sesión de IQ Option y vuelve a autenticarte.

## Limitaciones conocidas

- Esta versión no reconecta automáticamente. Si la conexión se interrumpe, registra el error y termina; la reconexión se implementará después de validar el patrón de suscripción.
- No interpreta el catálogo como prueba de recepción. La cobertura solo se acredita con mensajes `candle-generated` recibidos por `active_id`.
- No toca la base SQLite ni `BOT_IQOPTION_CORE_v1`.
