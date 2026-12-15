#!/usr/bin/env python3
"""Записывает входящие байты WebSocket Bitget в bitget.bin."""
import base64
import os
import socket
import ssl
import struct
import time


HOST = "ws.bitget.com"
PATH = "/v2/ws/public"
SECONDS = 35
FILE = "bitget.bin"
SUBSCRIBE = (b'{"op":"subscribe","args":[{"instType":"SPOT",'
             b'"channel":"ticker","instId":"BTCUSDT"}]}')


def client_frame(opcode, payload):
    n = len(payload)
    head = bytes([0x80 | opcode])
    head += bytes([0x80 | n]) if n < 126 else bytes([0x80 | 126]) + struct.pack("!H", n)
    key = os.urandom(4)
    return head + key + bytes(b ^ key[i % 4] for i, b in enumerate(payload))


def main():
    sock = ssl.create_default_context().wrap_socket(
        socket.create_connection((HOST, 443), timeout=10), server_hostname=HOST)

    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall((f"GET {PATH} HTTP/1.1\r\nHost: {HOST}\r\nUpgrade: websocket\r\n"
                  f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                  "Sec-WebSocket-Version: 13\r\n\r\n").encode())

    data = b""
    while b"\r\n\r\n" not in data:
        data += sock.recv(4096)
    head, data = data.split(b"\r\n\r\n", 1)
    assert b" 101 " in head.split(b"\r\n")[0], head

    sock.sendall(client_frame(1, SUBSCRIBE))
    sock.sendall(client_frame(9, b"probe"))
    sock.settimeout(1)

    start = time.monotonic()
    next_ping = start
    while time.monotonic() - start < SECONDS:
        if time.monotonic() >= next_ping:
            sock.sendall(client_frame(1, b"ping"))
            next_ping += 30
        try:
            chunk = sock.recv(65536)
        except socket.timeout:
            continue
        if not chunk:
            break
        data += chunk

    with open(FILE, "wb") as file:
        file.write(data)

    print(f"saved {len(data)} bytes")


if __name__ == "__main__":
    main()