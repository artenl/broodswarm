# /// script
# requires-python = ">=3.9"
# dependencies = ["websockets>=13"]
# ///
"""Local practice target for broodswarm: HTTP, TCP echo, UDP echo and WebSocket echo on 127.0.0.1.

    uv run mock_target.py --port 8800 --delay-ms 20 --error-rate 0.02

    http://127.0.0.1:8800/anything      JSON reply (HTTP 500 for --error-rate of the requests)
    tcp://127.0.0.1:8801                echoes what it receives
    udp://127.0.0.1:8802                echoes each datagram
    ws://127.0.0.1:8803                 echoes each message
"""
import argparse
import asyncio
import json
import random


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=8800, help="base port (HTTP); TCP/UDP/WS use +1/+2/+3")
    ap.add_argument("--delay-ms", type=float, default=0, help="average artificial latency")
    ap.add_argument("--error-rate", type=float, default=0, help="share of HTTP requests answered with 500")
    a = ap.parse_args()

    async def lag():
        if a.delay_ms:
            await asyncio.sleep(random.uniform(0.5, 1.5) * a.delay_ms / 1000)

    async def http(reader, writer):
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                m = [l for l in head.split(b"\r\n") if l.lower().startswith(b"content-length:")]
                n = int(m[0].split(b":")[1]) if m else 0
                body = await reader.readexactly(n) if n else b""
                await lag()
                fail = random.random() < a.error_rate
                out = json.dumps({"ok": not fail, "received_bytes": len(body)}).encode()
                status = b"500 Internal Server Error" if fail else b"200 OK"
                writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Type: application/json\r\nContent-Length: "
                             + str(len(out)).encode() + b"\r\n\r\n" + out)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    async def tcp(reader, writer):
        try:
            while data := await reader.read(65536):
                await lag()
                writer.write(data)
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    class Udp(asyncio.DatagramProtocol):
        def connection_made(self, transport):
            self.t = transport

        def datagram_received(self, data, addr):
            self.t.sendto(data, addr)

    async def ws(conn):
        try:
            async for msg in conn:
                await lag()
                await conn.send(msg)
        except Exception:
            pass

    loop = asyncio.get_running_loop()
    await asyncio.start_server(http, "127.0.0.1", a.port)
    await asyncio.start_server(tcp, "127.0.0.1", a.port + 1)
    await loop.create_datagram_endpoint(Udp, local_addr=("127.0.0.1", a.port + 2))
    try:
        from websockets.asyncio.server import serve
        await serve(ws, "127.0.0.1", a.port + 3)
        ws_note = f"ws://127.0.0.1:{a.port + 3}"
    except ImportError:
        ws_note = "(WebSocket disabled: 'websockets' not installed)"
    print(f"mock target ready: http://127.0.0.1:{a.port}  tcp://127.0.0.1:{a.port + 1}  "
          f"udp://127.0.0.1:{a.port + 2}  {ws_note}", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
