from __future__ import annotations

import asyncio
import json
import time
import traceback
from collections import Counter
from pathlib import Path

import aiohttp
from cdp_connector.catalog import select_open_turbo_m1


def retry_delay(attempt: int, base: float = 2.0, maximum: float = 30.0) -> float:
    """Espera exponencial limitada para reconexiones."""
    return min(maximum, max(1, int(attempt)) and base * (2 ** (max(1, int(attempt)) - 1)))


class Receiver:
    def __init__(self, session, cfg, log):
        self.session_data, self.cfg, self.log = session, cfg, log
        self.http = None
        self.ws = None
        self.reader = None
        self.pending = {}
        self.seq = 0
        self.send_lock = asyncio.Lock()
        self.server_time = None
        self.server_mono = None
        self.stage = "inicializando"
        self.catalog = {}
        self.assets = {}
        self.candle_counts = Counter()
        self.last_candle = {}
        self.frames = 0
        self.errors = 0
        self.disconnected = asyncio.Event()
        self.disconnected.set()
        self.disconnect_reason = "sin conexión"
        self.connection_number = 0
        self.reconnect_count = 0

    def rid(self):
        self.seq += 1
        return f"multi_passive_{self.seq}"

    def write_event(self, event, **fields):
        row = {
            "type": "diagnostic", "event": event, "received_at": time.time(),
            "connection_number": self.connection_number, **fields,
        }
        self.log.write(json.dumps(row, ensure_ascii=False) + "\n")
        self.log.flush()

    def server_now(self):
        if self.server_time is None or self.server_mono is None:
            raise ConnectionError("No hay referencia del reloj del servidor")
        if time.monotonic() - self.server_mono > 15:
            raise ConnectionError("La referencia del reloj del servidor está desactualizada")
        return self.server_time + time.monotonic() - self.server_mono

    async def send(self, payload):
        async with self.send_lock:
            if self.ws is None or self.ws.closed:
                raise ConnectionError("WebSocket cerrado")
            await self.ws.send_json(payload)

    async def outer(self, name, msg, expected, timeout=20):
        rid = self.rid()
        future = asyncio.get_running_loop().create_future()
        self.pending[rid] = (future, set(expected))
        try:
            self.stage = f"esperando respuesta: {name}"
            print(f"[ESPERA] {name} (límite {timeout}s)...", flush=True)
            await self.send({
                "name": name, "msg": msg, "request_id": rid,
                "local_time": int(time.monotonic() * 1000),
            })
            try:
                return await asyncio.wait_for(future, timeout)
            except asyncio.TimeoutError as exc:
                raise TimeoutError(
                    f"Sin respuesta del servidor para '{name}' después de {timeout}s."
                ) from exc
        finally:
            self.pending.pop(rid, None)

    async def request(self, name, version, body, expected, timeout=20):
        msg = {"name": name, "version": version}
        if body is not None:
            msg["body"] = body
        return await self.outer("sendMessage", msg, expected, timeout)

    async def subscribe(self, aid):
        await self.send({
            "name": "subscribeMessage", "request_id": self.rid(),
            "msg": {
                "name": "candle-generated", "version": "1.0",
                "params": {"routingFilters": {"active_id": int(aid), "size": 60}},
            },
        })

    async def connect(self):
        self.stage = "validando sesión local"
        if self.session_data.get("url") != "wss://ws.iqoption.com/echo/websocket":
            raise ValueError("Endpoint de sesión no reconocido")

        headers = {}
        if self.session_data.get("user_agent"):
            headers["User-Agent"] = self.session_data["user_agent"]

        self.server_time = None
        self.server_mono = None
        self.disconnect_reason = "conexión interrumpida"
        self.disconnected.clear()
        self.connection_number += 1
        self.http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30), headers=headers
        )

        self.stage = "abriendo WebSocket con IQ Option"
        print("[CONEXION] Abriendo WebSocket con IQ Option...", flush=True)
        self.ws = await self.http.ws_connect(
            self.session_data["url"], heartbeat=20,
            origin=self.session_data.get("origin", "https://iqoption.com"),
            max_msg_size=32 * 1024 * 1024,
        )
        print("[CONEXION] WebSocket abierto.", flush=True)
        self.reader = asyncio.create_task(self.read_loop())

        self.stage = "autenticando sesión"
        auth = await self.outer("authenticate", self.session_data["auth"], ["authenticated"])
        if auth.get("msg") is not True:
            raise PermissionError(
                "IQ Option rechazó la sesión. Captura una sesión nueva desde Chrome."
            )
        print("[AUTH] Sesión aceptada por IQ Option.", flush=True)

        self.stage = "solicitando catálogo"
        init = await self.request(
            "binary-options.get-initialization-data", "4.0", None,
            ["initialization-data"],
        )
        self.catalog = init.get("msg") or {}

        self.stage = "esperando timeSync del servidor"
        print("[RELOJ] Esperando timeSync...", flush=True)
        deadline = time.monotonic() + 12
        while self.server_time is None and time.monotonic() < deadline:
            if self.disconnected.is_set():
                raise ConnectionError(self.disconnect_reason)
            await asyncio.sleep(0.1)
        if self.server_time is None:
            raise TimeoutError("No llegó timeSync; no se puede seleccionar con seguridad los activos abiertos.")
        print("[RELOJ] timeSync recibido.", flush=True)

    async def read_loop(self):
        reason = "el flujo WebSocket terminó"
        try:
            async for frame in self.ws:
                if frame.type == aiohttp.WSMsgType.TEXT:
                    self.frames += 1
                    try:
                        data = json.loads(frame.data)
                    except (ValueError, TypeError):
                        self.errors += 1
                        continue
                    if not isinstance(data, dict):
                        continue

                    name, msg, rid = data.get("name"), data.get("msg"), data.get("request_id")
                    if name == "timeSync":
                        try:
                            value = float(msg)
                            self.server_time = value / 1000 if value > 1e11 else value
                            self.server_mono = time.monotonic()
                        except (TypeError, ValueError):
                            self.errors += 1
                    elif name == "candle-generated" and isinstance(msg, dict) and int(msg.get("size", 0) or 0) == 60:
                        try:
                            aid = int(msg["active_id"])
                            self.candle_counts[aid] += 1
                            self.last_candle[aid] = time.monotonic()
                            self.log.write(json.dumps({
                                "type": "candle", "received_at": time.time(),
                                "connection_number": self.connection_number,
                                "active_id": aid,
                                "asset": self.assets.get(aid, {}).get("name"),
                                "timeframe": 60, "from": msg.get("from"),
                                "open": msg.get("open"), "close": msg.get("close"),
                                "min": msg.get("min"), "max": msg.get("max"),
                                "volume": msg.get("volume"),
                            }, ensure_ascii=False) + "\n")
                            self.log.flush()
                        except (KeyError, TypeError, ValueError):
                            self.errors += 1

                    pair = self.pending.get(rid)
                    if pair:
                        future, expected = pair
                        if not future.done() and name in expected:
                            future.set_result(data)
                        elif not future.done() and name in ("error", "error-message"):
                            future.set_exception(RuntimeError(f"Respuesta del broker: {str(msg)[:250]}"))

                elif frame.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                    reason = f"WebSocket terminó con estado {frame.type}"
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
        finally:
            if not asyncio.current_task().cancelling():
                self.disconnect_reason = reason
                self.disconnected.set()
                for future, _ in list(self.pending.values()):
                    if not future.done():
                        future.set_exception(ConnectionError(reason))

    async def subscribe_selected_assets(self):
        self.stage = "seleccionando activos del catálogo"
        selected = select_open_turbo_m1(self.catalog, self.server_now())
        if not selected:
            raise RuntimeError("El catálogo no contiene activos Turbo abiertos con M1 en este momento.")

        new_assets = {a["active_id"]: a for a in selected}
        old_ids, new_ids = set(self.assets), set(new_assets)
        self.assets = new_assets
        print(f"[CATALOGO] Turbo M1 abiertos: {len(selected)}. No hay límite fijo de activos.", flush=True)
        if old_ids and old_ids != new_ids:
            self.write_event(
                "catalog_changed", previous_assets=len(old_ids), current_assets=len(new_ids),
                added_active_ids=sorted(new_ids - old_ids),
                removed_active_ids=sorted(old_ids - new_ids),
            )

        print("[SUSCRIPCIONES] Enviando solicitudes individuales, sin órdenes ni operaciones...", flush=True)
        self.stage = "enviando suscripciones de velas M1"
        for index, asset in enumerate(selected, 1):
            if self.disconnected.is_set():
                raise ConnectionError(self.disconnect_reason)
            await self.subscribe(asset["active_id"])
            if index % 25 == 0:
                print(f"  solicitudes enviadas: {index}/{len(selected)}", flush=True)
            await asyncio.sleep(float(self.cfg.get("subscription_delay_seconds", 0.04)))

        print(f"[LISTO] Solicitudes enviadas: {len(selected)}. Esperando velas en vivo.", flush=True)
        self.write_event("subscriptions_sent", selected_assets=len(selected), active_ids=sorted(new_ids), reconnect_count=self.reconnect_count)
        return selected

    async def monitor(self, selected):
        self.stage = "recibiendo velas en vivo"
        start = last_report = time.monotonic()
        while True:
            try:
                await asyncio.wait_for(self.disconnected.wait(), timeout=0.5)
                raise ConnectionError(self.disconnect_reason)
            except asyncio.TimeoutError:
                pass
            if self.ws is None or self.ws.closed:
                raise ConnectionError(self.disconnect_reason or "WebSocket cerrado")

            if time.monotonic() - last_report >= 10:
                now = time.monotonic()
                recent = [aid for aid, stamp in self.last_candle.items() if now - stamp <= 15]
                duration = int(now - start)
                print(
                    f"[COBERTURA] con velas recientes={len(recent)}/{len(selected)} | "
                    f"activos con al menos una vela={len(self.candle_counts)} | "
                    f"tramas={self.frames} | errores_parseo={self.errors} | duracion={duration}s",
                    flush=True,
                )
                self.log.write(json.dumps({
                    "type": "coverage_snapshot", "received_at": time.time(),
                    "connection_number": self.connection_number,
                    "selected_assets": len(selected),
                    "assets_with_any_candle": len(self.candle_counts),
                    "assets_recent_15s": len(recent), "frames": self.frames,
                    "parse_errors": self.errors, "duration_seconds": duration,
                    "reconnect_count": self.reconnect_count,
                    "counts_by_asset": dict(self.candle_counts),
                }, ensure_ascii=False) + "\n")
                self.log.flush()
                last_report = time.monotonic()

    async def close_connection(self):
        reader, self.reader = self.reader, None
        if reader and not reader.done():
            reader.cancel()
            try:
                await reader
            except asyncio.CancelledError:
                pass
        if self.ws and not self.ws.closed:
            await self.ws.close()
        self.ws = None
        if self.http:
            await self.http.close()
        self.http = None
        self.server_time = self.server_mono = None

    async def run(self):
        attempt = 0
        base_delay = float(self.cfg.get("reconnect_base_seconds", 2))
        max_delay = float(self.cfg.get("reconnect_max_seconds", 30))
        while True:
            try:
                await self.connect()
                selected = await self.subscribe_selected_assets()
                attempt = 0
                await self.monitor(selected)
            except asyncio.CancelledError:
                raise
            except (PermissionError, ValueError) as exc:
                self.stage = "error no recuperable"
                self.write_event("fatal_error", stage=self.stage, error_type=type(exc).__name__, error=str(exc))
                raise
            except Exception as exc:
                attempt += 1
                self.reconnect_count += 1
                reason = f"{type(exc).__name__}: {exc}"
                self.stage = "desconectado; preparando reconexión"
                self.write_event("disconnected", stage=self.stage, error_type=type(exc).__name__, error=str(exc), retry_attempt=attempt)
                print(f"\n[DESCONEXION] {reason}", flush=True)
                await self.close_connection()
                delay = retry_delay(attempt, base_delay, max_delay)
                print(f"[RECUPERACION] Nuevo intento en {delay:.1f}s. El proceso seguirá activo.", flush=True)
                self.write_event("reconnect_wait", retry_attempt=attempt, delay_seconds=delay)
                await asyncio.sleep(delay)
                print(f"[RECUPERACION] Intento de reconexión #{self.reconnect_count}...", flush=True)

    async def close(self):
        await self.close_connection()


async def main():
    base = Path(__file__).resolve().parent
    cfg = json.loads((base / "config.json").read_text(encoding="utf-8"))
    session_path = base / "data" / "session.json"
    if not session_path.is_file():
        raise SystemExit("No existe data/session.json. Ejecuta primero CAPTURAR_SESION_CHROME.cmd.")
    session = json.loads(session_path.read_text(encoding="utf-8"))
    logs = base / "logs"
    logs.mkdir(exist_ok=True)
    path = logs / f"multi_activo_{time.strftime('%Y%m%d_%H%M%S')}.jsonl"

    print("CONECTOR MULTIACTIVO PASIVO — IQ OPTION")
    print("Modo: solo autenticación, catálogo y suscripción de velas M1.")
    print("Reconexión automática habilitada.")
    print("No envía órdenes, no compra, no vende y no modifica BOT_IQOPTION_CORE_v1.")
    print("Registro:", path)

    receiver = Receiver(session, cfg, path.open("a", encoding="utf-8"))
    receiver.write_event("start", stage="inicializando")
    try:
        await receiver.run()
    finally:
        await receiver.close()
        receiver.log.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nDetenido por el usuario.")
    except Exception as exc:
        print(f"\nERROR: {type(exc).__name__}: {exc}", flush=True)
        traceback.print_exc()
        raise SystemExit(1)
