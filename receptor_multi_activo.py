from __future__ import annotations
import asyncio, json, time, traceback
from collections import Counter
from pathlib import Path
import aiohttp
from cdp_connector.catalog import select_open_turbo_m1

class Receiver:
    def __init__(self, session, cfg, log):
        self.session_data, self.cfg, self.log = session, cfg, log
        self.http = None; self.ws = None; self.reader = None
        self.pending = {}; self.seq = 0; self.send_lock = asyncio.Lock()
        self.server_time = None; self.server_mono = None
        self.stage = "inicializando"
        self.catalog = {}; self.assets = {}; self.candle_counts = Counter()
        self.last_candle = {}; self.frames = 0; self.errors = 0

    def rid(self):
        self.seq += 1
        return f"multi_passive_{self.seq}"

    def server_now(self):
        if self.server_time is None or time.monotonic() - self.server_mono > 15:
            raise ConnectionError('No hay una referencia reciente del reloj del servidor')
        return self.server_time + time.monotonic() - self.server_mono

    async def send(self, payload):
        async with self.send_lock:
            if self.ws is None or self.ws.closed:
                raise ConnectionError('WebSocket cerrado')
            await self.ws.send_json(payload)

    async def outer(self, name, msg, expected, timeout=20):
        """Envía un mensaje de protocolo de nivel superior y espera su respuesta."""
        rid = self.rid(); fut = asyncio.get_running_loop().create_future()
        self.pending[rid] = (fut, set(expected))
        try:
            self.stage = f"esperando respuesta: {name}"
            print(f"[ESPERA] {name} (límite {timeout}s)...", flush=True)
            await self.send({'name':name, 'msg':msg, 'request_id':rid,
                             'local_time':int(time.monotonic()*1000)})
            try:
                return await asyncio.wait_for(fut, timeout)
            except asyncio.TimeoutError as exc:
                raise TimeoutError(f"Sin respuesta del servidor para '{name}' después de {timeout}s.") from exc
        finally:
            self.pending.pop(rid, None)

    async def request(self, name, version, body, expected, timeout=20):
        msg = {'name': name, 'version': version}
        if body is not None: msg['body'] = body
        return await self.outer('sendMessage', msg, expected, timeout)

    async def subscribe(self, aid):
        await self.send({'name':'subscribeMessage','request_id':self.rid(),
                         'msg':{'name':'candle-generated','version':'1.0',
                                'params':{'routingFilters':{'active_id':int(aid),'size':60}}}})

    async def connect(self):
        self.stage = 'validando sesión local'
        if self.session_data.get('url') != 'wss://ws.iqoption.com/echo/websocket':
            raise ValueError('Endpoint de sesión no reconocido')
        headers = {'User-Agent':self.session_data['user_agent']} if self.session_data.get('user_agent') else {}
        self.http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30), headers=headers)
        self.stage = 'abriendo WebSocket con IQ Option'
        print('[CONEXION] Abriendo WebSocket con IQ Option...', flush=True)
        self.ws = await self.http.ws_connect(self.session_data['url'], heartbeat=20,
                    origin=self.session_data.get('origin','https://iqoption.com'), max_msg_size=32*1024*1024)
        print('[CONEXION] WebSocket abierto.', flush=True)
        self.reader = asyncio.create_task(self.read_loop())
        self.stage = 'autenticando sesión'
        auth = await self.outer('authenticate', self.session_data['auth'], ['authenticated'])
        if auth.get('msg') is not True:
            raise PermissionError('IQ Option rechazó la sesión. Captura una sesión nueva desde Chrome.')
        print('[AUTH] Sesión aceptada por IQ Option.')
        self.stage = 'solicitando catálogo'
        init = await self.request('binary-options.get-initialization-data','4.0',None,['initialization-data'])
        self.catalog = init.get('msg') or {}
        self.stage = 'esperando timeSync del servidor'
        print('[RELOJ] Esperando timeSync...', flush=True)
        deadline = time.monotonic()+12
        while self.server_time is None and time.monotonic()<deadline:
            await asyncio.sleep(.1)
        if self.server_time is None:
            raise TimeoutError('No llegó timeSync; no se puede determinar con seguridad qué activos están abiertos.')
        print('[RELOJ] timeSync recibido.', flush=True)
        self.stage = 'conectado y catálogo recibido'
        return

    async def read_loop(self):
        try:
            async for frame in self.ws:
                if frame.type != aiohttp.WSMsgType.TEXT: continue
                self.frames += 1
                try: d = json.loads(frame.data)
                except (ValueError, TypeError): self.errors += 1; continue
                if not isinstance(d,dict): continue
                name,msg,rid = d.get('name'),d.get('msg'),d.get('request_id')
                if name == 'timeSync':
                    try:
                        t=float(msg); self.server_time=t/1000 if t>1e11 else t
                        self.server_mono=time.monotonic()
                    except (TypeError,ValueError): self.errors += 1
                elif name == 'candle-generated' and isinstance(msg,dict) and int(msg.get('size',0) or 0)==60:
                    try:
                        aid=int(msg['active_id']); self.candle_counts[aid]+=1
                        self.last_candle[aid]=time.monotonic()
                        self.log.write(json.dumps({'type':'candle','received_at':time.time(),
                            'active_id':aid,'asset':self.assets.get(aid,{}).get('name'),
                            'timeframe':60,'from':msg.get('from'),'open':msg.get('open'),
                            'close':msg.get('close'),'min':msg.get('min'),'max':msg.get('max'),
                            'volume':msg.get('volume')},ensure_ascii=False)+'\n')
                        self.log.flush()
                    except (KeyError,TypeError,ValueError): self.errors += 1
                pair=self.pending.get(rid)
                if pair:
                    fut,expected=pair
                    if not fut.done() and name in expected: fut.set_result(d)
                    elif not fut.done() and name in ('error','error-message'):
                        fut.set_exception(RuntimeError(f'Respuesta del broker: {str(msg)[:250]}'))
        except asyncio.CancelledError: raise
        except Exception as exc:
            self.errors += 1
            for fut,_ in list(self.pending.values()):
                if not fut.done(): fut.set_exception(ConnectionError(f'Receptor interrumpido: {type(exc).__name__}'))

    async def run(self):
        self.stage = 'conectando'
        await self.connect()
        self.stage = 'seleccionando activos del catálogo'
        now=self.server_now()
        selected=select_open_turbo_m1(self.catalog,now)
        if not selected:
            raise RuntimeError('El catálogo no contiene activos Turbo abiertos con M1 en este momento.')
        self.assets={a['active_id']:a for a in selected}
        print(f'[CATALOGO] Turbo M1 abiertos: {len(selected)}. No hay límite fijo de activos.')
        print('[SUSCRIPCIONES] Enviando solicitudes individuales, sin órdenes ni operaciones...')
        self.stage = 'enviando suscripciones de velas M1'
        for index,a in enumerate(selected,1):
            await self.subscribe(a['active_id'])
            if index % 25 == 0: print(f'  solicitudes enviadas: {index}/{len(selected)}')
            await asyncio.sleep(float(self.cfg.get('subscription_delay_seconds',0.04)))
        print(f'[LISTO] Solicitudes enviadas: {len(selected)}. Esperando velas en vivo.')
        self.stage = 'recibiendo velas en vivo'
        start=time.monotonic(); last_report=start
        while True:
            await asyncio.sleep(.5)
            if self.ws.closed: raise ConnectionError('WebSocket cerrado durante la recepción')
            if time.monotonic()-last_report >= 10:
                active=[aid for aid,t in self.last_candle.items() if time.monotonic()-t<=15]
                print(f"[COBERTURA] con velas recientes={len(active)}/{len(selected)} | "
                      f"activos con al menos una vela={len(self.candle_counts)} | "
                      f"tramas={self.frames} | errores_parseo={self.errors} | "
                      f"duracion={int(time.monotonic()-start)}s")
                self.log.write(json.dumps({'type':'coverage_snapshot','received_at':time.time(),
                    'selected_assets':len(selected),'assets_with_any_candle':len(self.candle_counts),
                    'assets_recent_15s':len(active),'frames':self.frames,'parse_errors':self.errors,
                    'counts_by_asset':dict(self.candle_counts)},ensure_ascii=False)+'\n')
                self.log.flush(); last_report=time.monotonic()

    async def close(self):
        if self.reader:
            self.reader.cancel()
            try: await self.reader
            except asyncio.CancelledError: pass
        if self.ws and not self.ws.closed: await self.ws.close()
        if self.http: await self.http.close()

async def main():
    base=Path(__file__).resolve().parent
    cfg=json.loads((base/'config.json').read_text(encoding='utf-8'))
    session_path=base/'data'/'session.json'
    if not session_path.is_file():
        raise SystemExit('No existe data/session.json. Ejecuta primero CAPTURAR_SESION_CHROME.cmd.')
    session=json.loads(session_path.read_text(encoding='utf-8'))
    logs=base/'logs'; logs.mkdir(exist_ok=True)
    stamp=time.strftime('%Y%m%d_%H%M%S')
    path=logs/f'multi_activo_{stamp}.jsonl'
    print('CONECTOR MULTIACTIVO PASIVO — IQ OPTION')
    print('Modo: solo autenticación, catálogo y suscripción de velas M1.')
    print('No envía órdenes, no compra, no vende y no modifica BOT_IQOPTION_CORE_v1.')
    print('Registro:',path)
    receiver=Receiver(session,cfg,path.open('a',encoding='utf-8'))
    receiver.log.write(json.dumps({'type':'diagnostic','event':'start','received_at':time.time(),'stage':'inicializando'},ensure_ascii=False)+'\n')
    receiver.log.flush()
    try:
        await receiver.run()
    except Exception as exc:
        receiver.log.write(json.dumps({'type':'diagnostic','event':'error','received_at':time.time(),
            'stage':receiver.stage,'error_type':type(exc).__name__,'error':str(exc)},ensure_ascii=False)+'\n')
        receiver.log.flush()
        raise
    finally:
        await receiver.close(); receiver.log.close()

if __name__=='__main__':
    try: asyncio.run(main())
    except KeyboardInterrupt: print('\nDetenido por el usuario.')
    except Exception as exc:
        print(f'\nERROR: {type(exc).__name__}: {exc}', flush=True)
        traceback.print_exc()
        raise SystemExit(1)
