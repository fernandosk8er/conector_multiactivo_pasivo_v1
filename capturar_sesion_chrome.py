from __future__ import annotations
import json, os, time, urllib.request
from pathlib import Path
from cdp_connector.cdp_client import CDPWebSocket

ENDPOINT = 'wss://ws.iqoption.com/echo/websocket'


def targets(host='127.0.0.1', port=9222):
    with urllib.request.urlopen(f'http://{host}:{port}/json', timeout=5) as r:
        return json.loads(r.read().decode('utf-8'))


def decode_frame(payload):
    if not isinstance(payload, str):
        return None
    try:
        value = json.loads(payload)
        return value if isinstance(value, dict) else None
    except json.JSONDecodeError:
        return None


def main():
    base = Path(__file__).resolve().parent
    cfg = json.loads((base / 'config.json').read_text(encoding='utf-8'))
    ts = [t for t in targets(cfg['cdp_host'], cfg['cdp_port'])
          if t.get('type') == 'page' and 'iqoption.com/traderoom' in t.get('url', '')
          and t.get('webSocketDebuggerUrl')]
    if not ts:
        raise SystemExit('No encuentro la pestaña de IQ Option. Abre Chrome con CDP y entra a Traderoom.')
    target = ts[0]
    client = CDPWebSocket(target['webSocketDebuggerUrl'])
    client.connect()
    try:
        client.send_command(1, 'Network.enable', {})
        client.send_command(2, 'Runtime.enable', {})
        print('Chrome detectado:', target.get('title', 'IQ Option'))
        print('Esperando autenticación de IQ Option. No se realizan operaciones.')
        print('Cuando estés dentro de Traderoom, pulsa ENTER aquí y recarga la página en Chrome.')
        input()
        auth_by_ws = {}
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            event = client.receive_message(timeout=1)
            if not event or event.get('method') not in ('Network.webSocketCreated',
                    'Network.webSocketFrameSent', 'Network.webSocketFrameReceived'):
                continue
            method, p = event['method'], event.get('params') or {}
            rid = str(p.get('requestId', ''))
            if method == 'Network.webSocketCreated':
                if p.get('url') == ENDPOINT:
                    auth_by_ws[rid] = {'url': p['url'], 'auth': None}
                continue
            if rid not in auth_by_ws:
                continue
            response = p.get('response') or {}
            d = decode_frame(response.get('payloadData'))
            if not d:
                continue
            if method.endswith('FrameSent') and d.get('name') == 'authenticate':
                msg = d.get('msg')
                if isinstance(msg, dict) and msg.get('ssid'):
                    auth_by_ws[rid]['auth'] = msg
            elif method.endswith('FrameReceived') and d.get('name') == 'authenticated' and d.get('msg') is True:
                entry = auth_by_ws[rid]
                if not entry.get('auth'):
                    continue
                result = client.send_command(3, 'Runtime.evaluate', {'expression': 'navigator.userAgent', 'returnByValue': True})
                ua = ''
                end = time.monotonic() + 2
                while time.monotonic() < end:
                    reply = client.receive_message(timeout=.2)
                    if reply and reply.get('id') == 3:
                        ua = reply.get('result', {}).get('result', {}).get('value', '')
                        break
                from urllib.parse import urlsplit
                u = urlsplit(target.get('url', 'https://iqoption.com/traderoom'))
                session = {'url': ENDPOINT, 'auth': entry['auth'],
                           'origin': f'{u.scheme}://{u.netloc}', 'user_agent': ua,
                           'captured_at': time.time()}
                out = base / 'data' / 'session.json'
                out.parent.mkdir(exist_ok=True)
                temp = out.with_suffix('.tmp')
                temp.write_text(json.dumps(session), encoding='utf-8')
                try: os.chmod(temp, 0o600)
                except OSError: pass
                os.replace(temp, out)
                print('Sesión autenticada capturada y guardada localmente en data/session.json')
                print('No compartas ese archivo: contiene credenciales de sesión.')
                return
        raise SystemExit('No se capturó autenticación en 180 s. Comprueba que recargaste Traderoom.')
    finally:
        client.close()

if __name__ == '__main__':
    main()
