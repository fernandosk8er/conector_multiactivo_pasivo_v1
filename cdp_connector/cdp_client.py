from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import time
from urllib.parse import urlparse


class CDPConnectionError(RuntimeError):
    pass


class CDPWebSocket:
    """Cliente WebSocket mínimo para el endpoint local de Chrome DevTools."""

    GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def __init__(self, url: str):
        self.url = url
        self.sock = None
        self._buffer = b""
        self._fragment_opcode = None
        self._fragment_data = bytearray()
        self._next_id = 1

    def connect(self):
        parsed = urlparse(self.url)
        if parsed.scheme not in ("ws", "wss"):
            raise CDPConnectionError(f"Esquema WebSocket no compatible: {parsed.scheme}")
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        raw = socket.create_connection((host, port), timeout=5)
        if parsed.scheme == "wss":
            raw = ssl.create_default_context().wrap_socket(raw, server_hostname=host)
        raw.settimeout(1.0)
        self.sock = raw

        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_header = f"{host}:{port}"
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host_header}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode("ascii")
        self.sock.sendall(request)
        response = self._read_http_headers()
        lines = response.decode("latin-1").split("\r\n")
        if not lines or " 101 " not in lines[0]:
            raise CDPConnectionError(f"Handshake WebSocket rechazado: {lines[0] if lines else response!r}")
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                name, value = line.split(":", 1)
                headers[name.strip().lower()] = value.strip()
        expected = base64.b64encode(hashlib.sha1((key + self.GUID).encode("ascii")).digest()).decode("ascii")
        if headers.get("sec-websocket-accept") != expected:
            raise CDPConnectionError("Respuesta Sec-WebSocket-Accept no válida.")

    def _read_http_headers(self) -> bytes:
        data = bytearray()
        marker = b"\r\n\r\n"
        while marker not in data:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise CDPConnectionError("El navegador cerró durante el handshake.")
            data.extend(chunk)
            if len(data) > 65536:
                raise CDPConnectionError("Cabeceras HTTP demasiado grandes.")
        head, rest = bytes(data).split(marker, 1)
        self._buffer += rest
        return head

    def _recv_exact(self, count: int) -> bytes:
        while len(self._buffer) < count:
            try:
                chunk = self.sock.recv(max(4096, count - len(self._buffer)))
            except socket.timeout:
                raise
            if not chunk:
                raise CDPConnectionError("Conexión CDP cerrada por el navegador.")
            self._buffer += chunk
        result, self._buffer = self._buffer[:count], self._buffer[count:]
        return result

    def _send_frame(self, opcode: int, payload: bytes = b""):
        if self.sock is None:
            raise CDPConnectionError("No hay conexión.")
        first = 0x80 | (opcode & 0x0F)
        length = len(payload)
        mask_bit = 0x80
        if length < 126:
            header = struct.pack("!BB", first, mask_bit | length)
        elif length < 65536:
            header = struct.pack("!BBH", first, mask_bit | 126, length)
        else:
            header = struct.pack("!BBQ", first, mask_bit | 127, length)
        mask = os.urandom(4)
        masked = bytes(value ^ mask[i % 4] for i, value in enumerate(payload))
        self.sock.sendall(header + mask + masked)

    def send_command(self, command_id: int | None, method: str, params: dict | None = None):
        if command_id is None:
            command_id = self._next_id
            self._next_id += 1
        message = json.dumps({"id": command_id, "method": method, "params": params or {}}, separators=(",", ":"))
        self._send_frame(0x1, message.encode("utf-8"))
        return command_id

    def receive_message(self, timeout: float = 1.0):
        if self.sock is None:
            raise CDPConnectionError("No hay conexión.")
        self.sock.settimeout(timeout)
        while True:
            try:
                head = self._recv_exact(2)
            except socket.timeout:
                return None
            b1, b2 = head
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            mask = self._recv_exact(4) if masked else None
            payload = self._recv_exact(length) if length else b""
            if mask:
                payload = bytes(value ^ mask[i % 4] for i, value in enumerate(payload))

            if opcode == 0x8:
                raise CDPConnectionError("Chrome cerró el WebSocket CDP.")
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:
                continue
            if opcode in (0x1, 0x2):
                if fin:
                    data = payload
                    message_opcode = opcode
                else:
                    self._fragment_opcode = opcode
                    self._fragment_data = bytearray(payload)
                    continue
            elif opcode == 0x0:
                self._fragment_data.extend(payload)
                if not fin:
                    continue
                data = bytes(self._fragment_data)
                message_opcode = self._fragment_opcode
                self._fragment_opcode = None
                self._fragment_data = bytearray()
            else:
                continue

            if message_opcode != 0x1:
                continue
            try:
                return json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue

    def close(self):
        if self.sock is not None:
            try:
                self._send_frame(0x8, b"")
            except OSError:
                pass
            try:
                self.sock.close()
            finally:
                self.sock = None
