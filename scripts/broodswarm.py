# /// script
# requires-python = ">=3.9"
# dependencies = ["aiohttp>=3.9", "websockets>=13"]
# ///
"""broodswarm - one-command synthetic load generator (HTTP, WebSocket, gRPC, TCP, UDP).

    uv run broodswarm.py http://localhost:8080/api/orders -u 50 -d 30 --data-file order.json

The protocol is picked from the URL scheme:
    http:// https://            HTTP/1.1 requests (aiohttp)
    ws:// wss://                one persistent WebSocket per virtual user
    grpc:// grpcs://            unary gRPC call, path = /package.Service/Method
    tcp:// tls://               raw TCP (tls:// wraps it in TLS)
    udp://                      raw UDP datagrams

Exit codes: 0 = finished and thresholds met; 1 = a threshold was exceeded, nothing was
measured or every request failed; 2 = invalid command or refused target.

Payloads, URLs and headers are templates: {{uuid}}, {{int:1:100}}, {{email}}...
are replaced with fresh synthetic values on every request (see --list-fields).
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import ipaddress
import json
import math
import os
import random
import re
import shlex
import signal
import socket
import ssl
import string
import sys
import tempfile
import time
import uuid
from array import array
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

MAX_USERS = 2000
MAX_DURATION = 3600
MAX_FIELD_LEN = 1_000_000      # upper bound for {{str:N}}, {{hex:N}}, {{sentence:N}}
STALL_S = 1.0                  # an unanswered request older than this at the end is reported as stalled
LAG_WARN_MS = 25.0             # event-loop lag above which the generator itself is the bottleneck

# --------------------------------------------------------------------------
# Synthetic data templates
# --------------------------------------------------------------------------

FIRST_NAMES = ("Alice Bruno Chloe David Emma Farid Gabriel Hana Ines Jules Karim Lea Malik Nina "
               "Omar Paula Quentin Rosa Samir Tess Ugo Vera Wassim Xavier Yara Zoe").split()
LAST_NAMES = ("Martin Bernard Dubois Thomas Robert Petit Durand Leroy Moreau Simon Laurent Garcia "
              "Nguyen Fontaine Chevalier Lambert Rousseau Vincent Muller Lefevre Haddad Costa").split()
WORDS = ("alpha bravo cargo delta ember flux gamma harbor index jade kilo lumen metric nova orbit "
         "pixel quartz relay sigma tango ultra vector wave xenon yield zenith").split()
DOMAINS = ("example.com", "example.org", "example.net", "test.invalid")

_seq = 0


def _f_seq(_a):
    global _seq
    _seq += 1
    return str(_seq)


def _size(a, default):
    n = int(a[0]) if a else default
    if not 0 <= n <= MAX_FIELD_LEN:
        raise ValueError(f"length must be between 0 and {MAX_FIELD_LEN}")
    return n


def _f_int(a):
    lo = int(a[0]) if len(a) > 0 else 0
    hi = int(a[1]) if len(a) > 1 else 1_000_000
    return str(random.randint(lo, hi))


def _f_float(a):
    lo = float(a[0]) if len(a) > 0 else 0.0
    hi = float(a[1]) if len(a) > 1 else 1.0
    nd = int(a[2]) if len(a) > 2 else 2
    return f"{random.uniform(lo, hi):.{nd}f}"


def _f_str(a):
    n = _size(a, 12)
    return "".join(random.choices(string.ascii_letters + string.digits, k=n))


def _f_hex(a):
    n = _size(a, 16)
    return "".join(random.choices("0123456789abcdef", k=n))


def _f_choice(a):
    if not a:
        raise ValueError("needs at least one value, e.g. {{choice:a|b}}")
    return random.choice(":".join(a).split("|"))


def _f_email(_a):
    return (f"{random.choice(FIRST_NAMES)}.{random.choice(LAST_NAMES)}"
            f"{random.randint(1, 9999)}@{random.choice(DOMAINS)}").lower()


def _f_date(a):
    days = int(a[0]) if a else 365
    d = dt.date.today() - dt.timedelta(days=random.randint(0, days))
    return d.isoformat()


def _f_sentence(a):
    n = _size(a, 6)
    return " ".join(random.choice(WORDS) for _ in range(n))


FIELDS = {
    "uuid": (lambda a: str(uuid.uuid4()), "random UUID v4"),
    "int": (_f_int, "{{int:MIN:MAX}} random integer (default 0..1000000)"),
    "float": (_f_float, "{{float:MIN:MAX:DECIMALS}} random decimal (default 0..1, 2 decimals)"),
    "str": (_f_str, "{{str:N}} N random letters/digits (default 12)"),
    "hex": (_f_hex, "{{hex:N}} N random hex characters (default 16)"),
    "choice": (_f_choice, "{{choice:a|b|c}} one of the listed values"),
    "bool": (lambda a: random.choice(("true", "false")), "true or false"),
    "first_name": (lambda a: random.choice(FIRST_NAMES), "first name"),
    "last_name": (lambda a: random.choice(LAST_NAMES), "last name"),
    "name": (lambda a: f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}", "full name"),
    "email": (_f_email, "email address on a reserved example domain"),
    "word": (lambda a: random.choice(WORDS), "random word"),
    "sentence": (_f_sentence, "{{sentence:N}} N random words (default 6)"),
    "ip": (lambda a: f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}",
           "random private IPv4 address"),
    "timestamp": (lambda a: str(int(time.time())), "current Unix time (seconds)"),
    "timestamp_ms": (lambda a: str(int(time.time() * 1000)), "current Unix time (milliseconds)"),
    "iso_date": (lambda a: dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                 "current UTC date-time, ISO 8601"),
    "date": (_f_date, "{{date:DAYS}} random date in the last DAYS days (default 365)"),
    "seq": (_f_seq, "counter increasing by 1 at each use"),
}

_FIELD_RE = re.compile(r"\{\{\s*([a-z_]+)((?::[^{}]*?)?)\s*\}\}")


class Template:
    """A string with {{field}} placeholders, pre-split so rendering is cheap."""

    def __init__(self, text: str):
        self.text = text
        self.parts = []
        pos = 0
        for m in _FIELD_RE.finditer(text):
            name = m.group(1)
            if name not in FIELDS:
                raise SystemExit(f"error: unknown template field '{{{{{name}}}}}' "
                                 f"(run with --list-fields to see the available ones)")
            if m.start() > pos:
                self.parts.append(text[pos:m.start()])
            args = m.group(2)[1:].split(":") if m.group(2) else []
            if name != "seq":       # a trial render catches bad arguments before any traffic is sent
                try:
                    FIELDS[name][0](args)
                except (ValueError, IndexError) as e:
                    raise SystemExit(f"error: bad template field '{m.group(0)}': {e}\n"
                                     f"       expected: {FIELDS[name][1]}")
            self.parts.append((FIELDS[name][0], args))
            pos = m.end()
        if pos < len(text):
            self.parts.append(text[pos:])
        self.static = all(isinstance(p, str) for p in self.parts)

    def render(self) -> str:
        if self.static:
            return self.text
        return "".join(p if isinstance(p, str) else p[0](p[1]) for p in self.parts)


_ESC_RE = re.compile(rb"\\(x[0-9a-fA-F]{2}|[nrt0\\])")
_ESC_MAP = {b"n": b"\n", b"r": b"\r", b"t": b"\t", b"0": b"\0", b"\\": b"\\"}


def unescape(b: bytes) -> bytes:
    """Turn \\r \\n \\t \\0 \\xNN typed on a command line into the real bytes."""
    return _ESC_RE.sub(lambda m: bytes([int(m.group(1)[1:], 16)]) if m.group(1)[:1] == b"x"
                       else _ESC_MAP[m.group(1)], b)


class Payload:
    """Builds the bytes for one request from --data / --data-file / --data-hex."""

    def __init__(self, args, raw_socket: bool):
        self.is_hex = args.data_hex is not None
        self.escapes = raw_socket and args.data is not None
        text = None
        if args.data_hex is not None:
            text = re.sub(r"\s+", "", args.data_hex)
        elif args.data_file:
            try:
                text = Path(args.data_file).read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as e:
                raise SystemExit(f"error: cannot read --data-file {args.data_file}: {e}")
        elif args.data is not None:
            text = args.data
        self.template = Template(text) if text is not None else None

    @property
    def empty(self):
        return self.template is None

    def text(self) -> str:
        return self.template.render() if self.template else ""

    def bytes(self) -> bytes:
        if self.template is None:
            return b""
        s = self.template.render()
        if self.is_hex:
            return bytes.fromhex(s)     # validated once in main() through sample()
        b = s.encode("utf-8")
        return unescape(b) if self.escapes else b


# --------------------------------------------------------------------------
# Redaction: reports, JSON output and dry runs must never repeat a credential
# --------------------------------------------------------------------------

_SENSITIVE = re.compile(r"(?i)auth|cookie|token|secret|passw|credential|session|api[-_]?key|signature|\bkey\b|\bsig\b")
_URL_USERINFO = re.compile(r"(?<=://)[^/@\s]+@")
_URL_PARAM = re.compile(r"([?&]([^=&#\s]+)=)([^&#\s]*)")


def redact_header(h: str) -> str:
    name, sep, _value = h.partition(":")
    return f"{name}: ***" if sep and _SENSITIVE.search(name) else h


def redact_url(u: str) -> str:
    u = _URL_USERINFO.sub("***@", u)
    return _URL_PARAM.sub(lambda m: m.group(1) + ("***" if _SENSITIVE.search(m.group(2)) else m.group(3)), u)


def redact_argv(argv):
    out, i = [], 0
    while i < len(argv):
        a = argv[i]
        if a in ("-H", "--header") and i + 1 < len(argv):
            out += [a, redact_header(argv[i + 1])]
            i += 2
            continue
        if a.startswith("--header="):
            a = "--header=" + redact_header(a[9:])
        elif a.startswith("-H") and len(a) > 2:
            a = "-H" + redact_header(a[2:])
        elif "://" in a:
            a = redact_url(a)
        out.append(a)
        i += 1
    return out


# --------------------------------------------------------------------------
# Statistics
# --------------------------------------------------------------------------

def percentile(sorted_vals, p):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return float(sorted_vals[lo])
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


class Stats:
    def __init__(self):
        self.start = time.perf_counter()
        self.lat = array("f")          # latency of every request, ms
        self.buckets = {}              # second -> [count, failures, [latencies]]
        self.errors = Counter()
        self.count = 0
        self.failures = 0
        self.sent = 0
        self.received = 0
        self.lag = array("f")          # event-loop lag samples, ms (health of the generator itself)
        self.cut = 0                   # requests still in flight when the test ended (not counted)
        self.stalled = 0               # ... of which had already waited STALL_S or more
        self.interrupted = False

    def record(self, ok, latency_ms, sent, received, label):
        self.count += 1
        self.sent += sent
        self.received += received
        self.lat.append(latency_ms)
        sec = int(time.perf_counter() - self.start)
        b = self.buckets.get(sec)
        if b is None:
            b = self.buckets[sec] = [0, 0, []]
        b[0] += 1
        b[2].append(latency_ms)
        if not ok:
            self.failures += 1
            b[1] += 1
            self.errors[label or "error"] += 1

    def summary(self, elapsed):
        lat = sorted(self.lat)
        n = self.count
        out = {
            "requests": n,
            "failures": self.failures,
            "error_rate": (self.failures / n * 100.0) if n else 0.0,
            "elapsed_s": elapsed,
            "rps": n / elapsed if elapsed > 0 else 0.0,
            "bytes_sent": self.sent,
            "bytes_received": self.received,
            "in_flight_at_end": self.cut,
            "stalled_at_end": self.stalled,
            "latency_ms": {
                "min": float(lat[0]) if lat else 0.0,
                "mean": (sum(lat) / n) if n else 0.0,
                "p50": percentile(lat, 50), "p90": percentile(lat, 90),
                "p95": percentile(lat, 95), "p99": percentile(lat, 99),
                "max": float(lat[-1]) if lat else 0.0,
            },
            "errors": [{"label": k, "count": v} for k, v in self.errors.most_common(20)],
        }
        lag = sorted(self.lag)
        out["generator"] = {"loop_lag_p95_ms": round(percentile(lag, 95), 2),
                            "loop_lag_max_ms": round(float(lag[-1]), 2) if lag else 0.0,
                            "saturated": bool(lag) and percentile(lag, 95) > LAG_WARN_MS}
        return out, lat

    def series(self, elapsed):
        if not self.buckets:
            return {"t": [], "rps": [], "eps": [], "p50": [], "p95": []}
        last = max(self.buckets)
        # A final second that was barely started would draw a misleading drop to zero.
        if last > 0 and last >= int(elapsed) and elapsed - int(elapsed) < 0.5:
            last -= 1
        t, rps, eps, p50, p95 = [], [], [], [], []
        for s in range(last + 1):
            b = self.buckets.get(s)
            t.append(s)
            if b is None:
                rps.append(0), eps.append(0), p50.append(None), p95.append(None)
                continue
            vals = sorted(b[2])
            rps.append(b[0]), eps.append(b[1])
            p50.append(round(percentile(vals, 50), 2))
            p95.append(round(percentile(vals, 95), 2))
        return {"t": t, "rps": rps, "eps": eps, "p50": p50, "p95": p95}


def histogram(sorted_lat, bins=30):
    if not sorted_lat:
        return []
    top = percentile(sorted_lat, 99)
    if top <= 0:
        top = sorted_lat[-1] or 1.0
    width = top / bins
    counts = [0] * (bins + 1)
    for v in sorted_lat:
        counts[min(int(v / width), bins)] += 1
    out = [{"lo": round(i * width, 3), "hi": round((i + 1) * width, 3), "count": counts[i]}
           for i in range(bins)]
    if counts[bins]:
        out.append({"lo": round(top, 3), "hi": None, "count": counts[bins]})
    return out


# --------------------------------------------------------------------------
# Protocol drivers
#   request(state) -> (ok, bytes_sent, bytes_received, error_label)
#   reset(state) is called after any failure so the next request starts clean.
# --------------------------------------------------------------------------

def make_ssl(args, enabled):
    if not enabled:
        return None
    ctx = ssl.create_default_context()
    if args.insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


def parse_headers(items):
    headers = {}
    for h in items or []:
        if ":" not in h:
            raise SystemExit(f"error: header must look like 'Name: value', got '{h}'")
        k, v = h.split(":", 1)
        headers[k.strip()] = Template(v.strip())
    return headers


def parse_expect_status(spec):
    if not spec:
        return None
    allowed = set()
    for tok in spec.split(","):
        tok = tok.strip().lower()
        if re.fullmatch(r"[1-5]xx", tok):
            allowed.update(range(int(tok[0]) * 100, int(tok[0]) * 100 + 100))
        elif tok.isdigit():
            allowed.add(int(tok))
        else:
            raise SystemExit(f"error: bad --expect-status value '{tok}' (use e.g. 200,201 or 2xx)")
    return allowed


class Driver:
    name = "?"

    def __init__(self, args, url, port):
        self.args = args
        self.url = url
        self.host = url.hostname
        self.port = port
        self.expect = args.expect.encode() if args.expect else None

    async def setup(self):
        pass

    async def teardown(self):
        pass

    def new_user(self):
        return {}

    async def reset(self, state):
        pass

    def check(self, data: bytes):
        if self.expect is not None and self.expect not in data:
            return False, "response does not contain expected text"
        return True, None

    def sample(self) -> str:
        return ""


class HttpDriver(Driver):
    name = "http"

    def __init__(self, args, url, port):
        super().__init__(args, url, port)
        self.payload = Payload(args, raw_socket=False)
        self.method = (args.method or ("GET" if self.payload.empty else "POST")).upper()
        self.url_t = Template(args.target)
        self.headers = parse_headers(args.header)
        self.allowed = parse_expect_status(args.expect_status)
        self.auto_json = False
        if not self.payload.empty and not any(k.lower() == "content-type" for k in self.headers):
            self.auto_json = self.payload.template.text.lstrip()[:1] in ("{", "[")

    async def setup(self):
        import aiohttp
        self.aiohttp = aiohttp
        ssl_opt = False if self.args.insecure else None
        conn = aiohttp.TCPConnector(limit=0, ssl=ssl_opt)
        self.session = aiohttp.ClientSession(connector=conn, auto_decompress=True)

    async def teardown(self):
        await self.session.close()

    def _build(self):
        headers = {k: t.render() for k, t in self.headers.items()}
        if self.auto_json:
            headers["Content-Type"] = "application/json"
        body = None if self.payload.empty else self.payload.bytes()
        return self.url_t.render(), headers, body

    async def request(self, state):
        url, headers, body = self._build()
        async with self.session.request(self.method, url, headers=headers, data=body,
                                        allow_redirects=False) as resp:
            data = await resp.read()
            sent = len(body) if body else 0
            if self.allowed is not None:
                if resp.status not in self.allowed:
                    return False, sent, len(data), f"HTTP {resp.status}"
            elif resp.status >= 400:
                return False, sent, len(data), f"HTTP {resp.status}"
            ok, label = self.check(data)
            return ok, sent, len(data), label

    def sample(self):
        url, headers, body = self._build()
        lines = [f"{self.method} {redact_url(url)}"] + [redact_header(f"{k}: {v}") for k, v in headers.items()]
        if body:
            lines += ["", body.decode("utf-8", "replace")]
        return "\n".join(lines)


class WsDriver(Driver):
    name = "websocket"

    def __init__(self, args, url, port):
        super().__init__(args, url, port)
        self.payload = Payload(args, raw_socket=False)
        self.headers = parse_headers(args.header)
        self.ssl = make_ssl(args, url.scheme == "wss")
        if self.payload.empty and args.no_read:
            raise SystemExit("error: with ws:// give a message (--data) or drop --no-read")

    async def setup(self):
        from websockets.asyncio.client import connect
        self.connect = connect

    async def reset(self, state):
        ws = state.pop("ws", None)
        if ws is not None:
            try:
                await asyncio.wait_for(ws.close(), 2)
            except Exception:
                pass

    async def request(self, state):
        ws = state.get("ws")
        if ws is None:
            kw = {"ssl": self.ssl} if self.ssl else {}
            ws = state["ws"] = await self.connect(
                self.args.target, max_size=None, open_timeout=self.args.timeout,
                additional_headers={k: t.render() for k, t in self.headers.items()} or None, **kw)
        sent = 0
        if not self.payload.empty:
            msg = self.payload.bytes() if self.payload.is_hex else self.payload.text()
            await ws.send(msg)
            sent = len(msg)
        if self.args.no_read:
            return True, sent, 0, None
        reply = await ws.recv()
        data = reply.encode() if isinstance(reply, str) else reply
        ok, label = self.check(data)
        return ok, sent, len(data), label

    def sample(self):
        msg = self.payload.bytes() if self.payload.is_hex else self.payload.text()
        return f"WebSocket {redact_url(self.args.target)}\nmessage: {msg!r}"


class TcpDriver(Driver):
    name = "tcp"

    def __init__(self, args, url, port):
        super().__init__(args, url, port)
        self.payload = Payload(args, raw_socket=True)
        self.ssl = make_ssl(args, url.scheme == "tls")
        self.name = "tls" if self.ssl else "tcp"
        if self.payload.empty and not args.reconnect:
            raise SystemExit("error: with tcp:// give a payload (--data / --data-hex), or use "
                             "--reconnect to measure connection set-up only")

    async def reset(self, state):
        w = state.pop("w", None)
        state.pop("r", None)
        if w is not None:
            w.close()

    async def request(self, state):
        if state.get("w") is None:
            kw = {"ssl": self.ssl, "server_hostname": self.host} if self.ssl else {}
            state["r"], state["w"] = await asyncio.open_connection(self.host, self.port, **kw)
        r, w = state["r"], state["w"]
        body = self.payload.bytes()
        data = b""
        if body:
            w.write(body)
            await w.drain()
            if not self.args.no_read:
                data = await r.read(65536)
                if not data:
                    return False, len(body), 0, "connection closed by peer"
        if self.args.reconnect:
            await self.reset(state)
        ok, label = self.check(data) if (body and not self.args.no_read) else (True, None)
        return ok, len(body), len(data), label

    def sample(self):
        return f"{self.name.upper()} {self.host}:{self.port}\npayload: {self.payload.bytes()!r}"


class _UdpProto(asyncio.DatagramProtocol):
    def __init__(self):
        self.q = asyncio.Queue()

    def datagram_received(self, data, addr):
        self.q.put_nowait(data)

    def error_received(self, exc):
        self.q.put_nowait(exc)


class UdpDriver(Driver):
    name = "udp"

    def __init__(self, args, url, port):
        super().__init__(args, url, port)
        self.payload = Payload(args, raw_socket=True)
        if self.payload.empty:
            raise SystemExit("error: with udp:// give a payload (--data or --data-hex)")
        if args.no_read and not args.rate:
            raise SystemExit("error: udp:// with --no-read needs a rate cap (-r N): with no reply to wait "
                             "for, nothing else limits how fast datagrams are sent")

    async def reset(self, state):
        tr = state.pop("tr", None)
        state.pop("p", None)
        if tr is not None:
            tr.close()

    async def request(self, state):
        if state.get("tr") is None:
            loop = asyncio.get_running_loop()
            state["tr"], state["p"] = await loop.create_datagram_endpoint(
                _UdpProto, remote_addr=(self.host, self.port))
        body = self.payload.bytes()
        proto = state["p"]
        while not proto.q.empty():      # drop late replies to earlier datagrams
            proto.q.get_nowait()
        state["tr"].sendto(body)
        if self.args.no_read:
            await asyncio.sleep(0)
            return True, len(body), 0, None
        data = await proto.q.get()
        if isinstance(data, Exception):
            raise data
        ok, label = self.check(data)
        return ok, len(body), len(data), label

    def sample(self):
        return f"UDP {self.host}:{self.port}\npayload: {self.payload.bytes()!r}"


class GrpcDriver(Driver):
    name = "grpc"

    def __init__(self, args, url, port):
        super().__init__(args, url, port)
        try:
            import grpc  # noqa: F401
        except ImportError:
            raise SystemExit("error: gRPC needs the 'grpcio' package (and 'grpcio-tools' with --proto).\n"
                             "       Run:  uv run --with grpcio --with grpcio-tools broodswarm.py ...")
        if url.scheme == "grpcs" and args.insecure:
            raise SystemExit("error: --insecure is not supported with grpcs:// (gRPC always verifies the "
                             "certificate); use grpc:// for a plaintext test server")
        self.path = url.path
        if not re.fullmatch(r"/[\w.]+/\w+", self.path):
            raise SystemExit("error: gRPC target must look like grpc://host:port/package.Service/Method")
        self.payload = Payload(args, raw_socket=False)
        self.metadata = parse_headers(args.header)
        self.msg_cls = self._load_proto(args.proto) if args.proto else None
        if self.msg_cls is None and not self.payload.empty and not self.payload.is_hex:
            raise SystemExit("error: a JSON gRPC payload needs --proto FILE so it can be encoded; "
                             "without it, pass the already-encoded message with --data-hex")

    def _load_proto(self, proto_path):
        try:
            from grpc_tools import protoc
            import grpc_tools
        except ImportError:
            raise SystemExit("error: --proto needs 'grpcio-tools' (uv run --with grpcio --with grpcio-tools ...)")
        from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
        proto_path = Path(proto_path).resolve()
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "desc.pb")
            rc = protoc.main(["protoc", f"-I{proto_path.parent}",
                              f"-I{Path(grpc_tools.__file__).parent / '_proto'}",
                              "--include_imports", f"--descriptor_set_out={out}", str(proto_path)])
            if rc != 0:
                raise SystemExit(f"error: could not compile {proto_path}")
            fds = descriptor_pb2.FileDescriptorSet.FromString(Path(out).read_bytes())
        pool = descriptor_pool.DescriptorPool()
        for f in fds.file:
            pool.Add(f)
        service, method = self.path[1:].split("/")
        try:
            desc = pool.FindServiceByName(service).FindMethodByName(method)
        except KeyError:
            desc = None
        if desc is None:
            raise SystemExit(f"error: {service}/{method} not found in {proto_path.name}")
        return message_factory.GetMessageClass(desc.input_type)

    async def setup(self):
        import grpc
        self.grpc = grpc
        target = f"{self.host}:{self.port}"
        if self.url.scheme == "grpcs":
            self.channel = grpc.aio.secure_channel(target, grpc.ssl_channel_credentials())
        else:
            self.channel = grpc.aio.insecure_channel(target)
        self.call = self.channel.unary_unary(self.path, request_serializer=None, response_deserializer=None)

    async def teardown(self):
        await self.channel.close()

    def _encode(self):
        if self.msg_cls is not None:
            from google.protobuf import json_format
            return json_format.Parse(self.payload.text() or "{}", self.msg_cls()).SerializeToString()
        return self.payload.bytes()

    async def request(self, state):
        body = self._encode()
        md = [(k.lower(), t.render()) for k, t in self.metadata.items()] or None
        try:
            data = await self.call(body, metadata=md, timeout=self.args.timeout)
        except self.grpc.aio.AioRpcError as e:
            return False, len(body), 0, f"gRPC {e.code().name}"
        ok, label = self.check(data)
        return ok, len(body), len(data), label

    def sample(self):
        body = self._encode()
        return (f"gRPC {redact_url(self.args.target)}\nmessage: {self.payload.text() or '(empty)'}"
                f"\nencoded: {len(body)} bytes")


DRIVERS = {"http": HttpDriver, "https": HttpDriver, "ws": WsDriver, "wss": WsDriver,
           "tcp": TcpDriver, "tls": TcpDriver, "udp": UdpDriver, "grpc": GrpcDriver, "grpcs": GrpcDriver}
DEFAULT_PORTS = {"http": 80, "https": 443, "ws": 80, "wss": 443, "grpcs": 443}


# --------------------------------------------------------------------------
# Safety gate: only hit machines the operator is responsible for
# --------------------------------------------------------------------------

def target_scope(host, port):
    """'loopback', 'private' or 'external', judged on every address the host resolves to."""
    try:
        infos = socket.getaddrinfo(host, port)
    except socket.gaierror as e:
        raise SystemExit(f"error: cannot resolve '{host}': {e}")
    ips = [ipaddress.ip_address(i[4][0].split("%")[0]) for i in infos]
    ips = [ip.ipv4_mapped or ip if ip.version == 6 else ip for ip in ips]
    if all(ip.is_loopback for ip in ips):
        return "loopback"
    if all(ip.is_loopback or ip.is_private or ip.is_link_local for ip in ips):
        return "private"
    return "external"


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------

def error_label(exc):
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
        return "timeout"
    name = type(exc).__name__
    cause = getattr(exc, "os_error", None) or exc     # aiohttp wraps the socket error
    if isinstance(cause, ConnectionRefusedError):
        return "connection refused"
    if isinstance(cause, (ConnectionResetError, BrokenPipeError)) or name == "ServerDisconnectedError":
        return "connection reset"
    if isinstance(cause, socket.gaierror) or "DNS" in name:
        return "DNS resolution failed"
    if isinstance(cause, ssl.SSLCertVerificationError) or "Certificate" in name:
        return "TLS certificate not trusted"
    if isinstance(cause, ssl.SSLError):
        return "TLS error"
    if name == "ConnectionClosedOK" or name == "ConnectionClosedError" or name == "ConnectionClosed":
        return "websocket closed by peer"
    msg = str(exc).splitlines()[0][:70] if str(exc) else ""
    return f"{name}: {msg}" if msg else name


async def run(args, driver, stats):
    await driver.setup()
    stats.start = time.perf_counter()   # library imports in setup() must not eat into the test window
    stop = asyncio.Event()
    deadline = stats.start + args.duration
    issued = 0
    interval = (args.users / args.rate) if args.rate else None

    async def user(i):
        nonlocal issued
        if args.ramp_up:
            await asyncio.sleep(args.ramp_up * i / args.users)
        state = driver.new_user()
        next_t = time.perf_counter()
        try:
            while not stop.is_set() and time.perf_counter() < deadline:
                if args.requests and issued >= args.requests:
                    break
                issued += 1
                t0 = time.perf_counter()
                # A request still in flight at the deadline is cut there and not counted: letting it
                # run to its own timeout would stretch the test and understate the throughput.
                budget = min(args.timeout, deadline - t0)
                try:
                    ok, sent, recv, label = await asyncio.wait_for(driver.request(state), budget)
                except asyncio.CancelledError:
                    raise
                except Exception as e:  # noqa: BLE001 - every failure is a data point
                    if budget < args.timeout and isinstance(e, (asyncio.TimeoutError, TimeoutError)):
                        stats.cut += 1
                        if time.perf_counter() - t0 >= STALL_S:
                            stats.stalled += 1      # waiting that long is a lost reply, not bad timing
                        break
                    ok, sent, recv, label = False, 0, 0, error_label(e)
                stats.record(ok, (time.perf_counter() - t0) * 1000.0, sent, recv, label)
                if not ok:
                    await driver.reset(state)
                if interval:
                    next_t = max(next_t + interval, time.perf_counter() - interval)
                    delay = next_t - time.perf_counter()
                    if delay > 0:
                        await asyncio.sleep(delay)
                elif args.think:
                    await asyncio.sleep(args.think)
                elif not ok:
                    await asyncio.sleep(0.05)   # do not spin on a dead target
        finally:
            await driver.reset(state)

    async def progress():
        last_n = 0
        while True:
            await asyncio.sleep(args.progress)
            el = time.perf_counter() - stats.start
            n = stats.count
            print(f"[{el:5.0f}s] {n:>9} requests | {(n - last_n) / args.progress:8.1f} req/s | "
                  f"{stats.failures} failures", flush=True)
            last_n = n

    async def lag_monitor():
        # If the event loop wakes up late, latencies are inflated by the generator, not the target.
        while True:
            t0 = time.perf_counter()
            await asyncio.sleep(0.1)
            stats.lag.append(max(0.0, (time.perf_counter() - t0 - 0.1) * 1000.0))

    tasks = [asyncio.create_task(user(i)) for i in range(args.users)]
    prog = asyncio.create_task(progress()) if args.progress else None
    lagt = asyncio.create_task(lag_monitor())

    def halt():                         # SIGTERM: stop cleanly so a killed run still reports
        stats.interrupted = True
        stop.set()
        for t in tasks:
            t.cancel()
    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, halt)
    except (NotImplementedError, ValueError, RuntimeError, AttributeError):
        pass                            # Windows, or not the main thread
    try:
        await asyncio.gather(*tasks, return_exceptions=stats.interrupted)
    except asyncio.CancelledError:
        if not stats.interrupted:
            stop.set()
            for t in tasks:
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        lagt.cancel()
        if prog:
            prog.cancel()
        await driver.teardown()


def human_bytes(n):
    for unit in ("B", "kB", "MB", "GB"):
        if n < 1000 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1000.0


def print_summary(meta, s, checks, report_path):
    L = s["latency_ms"]
    print()
    print("== broodswarm summary ==")
    print(f"Target     : {meta['target']}")
    print(f"Protocol   : {meta['protocol']} | users: {meta['users']} | elapsed: {s['elapsed_s']:.1f} s")
    print(f"Requests   : {s['requests']} ({s['rps']:.1f} req/s)")
    print(f"Failures   : {s['failures']} ({s['error_rate']:.2f} %)")
    print(f"Latency ms : min {L['min']:.1f} | mean {L['mean']:.1f} | p50 {L['p50']:.1f} | "
          f"p90 {L['p90']:.1f} | p95 {L['p95']:.1f} | p99 {L['p99']:.1f} | max {L['max']:.1f}")
    print(f"Data       : sent {human_bytes(s['bytes_sent'])} | received {human_bytes(s['bytes_received'])}")
    if s["stalled_at_end"]:
        print(f"Stalled    : {s['stalled_at_end']} requests had been waiting over {STALL_S:g} s for a reply when the "
              "test ended (not counted; lost replies? try a lower --timeout)")
    if s["errors"]:
        print("Errors     :")
        for e in s["errors"]:
            print(f"  {e['count']:>8}  {e['label']}")
    g = s["generator"]
    if g["saturated"]:
        print(f"Warning    : the load generator itself was saturated (event-loop lag p95 {g['loop_lag_p95_ms']:.0f} ms): "
              "latencies are overstated and throughput understated. Use fewer users or a rate cap.")
    for c in checks:
        print(f"Check      : {'PASS' if c['passed'] else 'FAIL'} - {c['name']} = {c['value']:.2f} "
              f"(limit {c['limit']:g})")
    if report_path:
        print(f"Report     : {report_path}")


def write_report(path, data):
    tpl = Path(__file__).resolve().parent.parent / "assets" / "report_template.html"
    html = tpl.read_text(encoding="utf-8")
    # "<" is escaped so no payload text can close the <script> element or open a comment in it.
    blob = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c").replace("\u2028", "\\u2028") \
        .replace("\u2029", "\\u2029")
    Path(path).write_text(html.replace("/*__DATA__*/null", blob), encoding="utf-8")


def build_parser():
    p = argparse.ArgumentParser(
        prog="broodswarm", formatter_class=argparse.RawDescriptionHelpFormatter,
        description=__doc__.split("\n\n", 1)[1])
    p.add_argument("target", nargs="?", help="URL of the system under test; the scheme picks the protocol")
    g = p.add_argument_group("load shape")
    g.add_argument("-u", "--users", type=int, default=10, help="concurrent virtual users (default 10)")
    g.add_argument("-d", "--duration", type=float, default=30, help="test length in seconds (default 30)")
    g.add_argument("-n", "--requests", type=int, default=0, help="stop after this many requests")
    g.add_argument("-r", "--rate", type=float, default=0, help="cap total throughput at this many requests/s")
    g.add_argument("--ramp-up", type=float, default=0, help="seconds over which users are started gradually")
    g.add_argument("--think", type=float, default=0, help="pause in seconds between two requests of a user")
    g.add_argument("--timeout", type=float, default=10, help="per-request timeout in seconds (default 10)")
    g = p.add_argument_group("request")
    g.add_argument("-m", "--method", help="HTTP method (default GET, or POST when a body is given)")
    g.add_argument("-H", "--header", action="append", metavar="'Name: value'",
                   help="HTTP/WebSocket header or gRPC metadata; repeatable; templates allowed")
    g.add_argument("--data", help="payload template (\\r \\n \\xNN escapes are honoured for tcp/udp)")
    g.add_argument("--data-file", help="read the payload template from a file (best for JSON)")
    g.add_argument("--data-hex", help="binary payload as hex digits; templates allowed, e.g. 0001{{hex:8}} "
                                        "(hex:N gives N hex digits, i.e. N/2 bytes)")
    g.add_argument("--proto", help="gRPC: .proto file used to encode a JSON payload")
    g.add_argument("--no-read", action="store_true", help="ws/tcp/udp: send only, do not wait for a reply")
    g.add_argument("--reconnect", action="store_true", help="tcp: open a new connection for every request")
    g.add_argument("--insecure", action="store_true", help="do not verify TLS certificates")
    g = p.add_argument_group("pass / fail")
    g.add_argument("--expect-status", help="HTTP: statuses counted as success, e.g. 200,201 or 2xx")
    g.add_argument("--expect", help="a reply is a success only if it contains this text")
    g.add_argument("--max-error-rate", type=float, help="exit 1 if the failure rate (%%) is above this")
    g.add_argument("--max-p95", type=float, help="exit 1 if the p95 latency (ms) is above this")
    g = p.add_argument_group("output")
    g.add_argument("--report", help="HTML report path (default broodswarm-report-<time>.html)")
    g.add_argument("--no-report", action="store_true", help="do not write the HTML report")
    g.add_argument("--json", help="also write the results as JSON to this path")
    g.add_argument("--lang", choices=("fr", "en"), default="fr", help="language of the HTML report")
    g.add_argument("--progress", type=float, default=5, help="seconds between progress lines (0 = off)")
    g = p.add_argument_group("safety")
    g.add_argument("--authorized", action="store_true",
                   help="required for any target that is not localhost or a private address: states that "
                        "the operator owns the target or has explicit permission to load-test it")
    g.add_argument("--dry-run", action="store_true", help="print 3 sample requests and exit without sending")
    g.add_argument("--list-fields", action="store_true", help="list the {{...}} template fields and exit")
    return p


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list_fields:
        for name, (_fn, doc) in FIELDS.items():
            print(f"  {{{{{name}}}}}".ljust(20) + doc)
        return 0
    if not args.target:
        parser.error("a target URL is required")
    if sum(x is not None for x in (args.data, args.data_file, args.data_hex)) > 1:
        parser.error("use only one of --data, --data-file, --data-hex")

    if re.search(r"[\s\\]", args.target):
        parser.error("the target URL must not contain spaces or backslashes")
    url = urlsplit(args.target)
    scheme = url.scheme.lower()
    if scheme not in DRIVERS:
        parser.error(f"unsupported scheme '{scheme}://' (supported: {', '.join(sorted(DRIVERS))})")
    try:
        port = url.port or DEFAULT_PORTS.get(scheme)
    except ValueError:
        parser.error("invalid port in target URL")
    if not url.hostname or not port:
        parser.error(f"{scheme}:// targets need an explicit host and port, e.g. {scheme}://127.0.0.1:9000")
    if "{{" in url.netloc or "}}" in url.netloc:
        parser.error("template fields are not allowed in the host or port: the target machine must be fixed "
                     "so it can be checked before any traffic is sent (use them in the path, query or body)")
    for name in ("rate", "ramp_up", "think", "progress", "requests"):
        if getattr(args, name) < 0:
            parser.error(f"--{name.replace('_', '-')} cannot be negative")
    if args.timeout <= 0:
        parser.error("--timeout must be greater than 0")
    if args.ramp_up > args.duration:
        parser.error("--ramp-up cannot be longer than --duration")
    if not 1 <= args.users <= MAX_USERS:
        parser.error(f"--users must be between 1 and {MAX_USERS}")
    if not 0 < args.duration <= MAX_DURATION:
        parser.error(f"--duration must be between 0 and {MAX_DURATION} seconds")

    scope = target_scope(url.hostname, port)
    internal = scope != "external"
    if not internal and not args.authorized and not args.dry_run:
        print(f"refused: {url.hostname} is not localhost or a private address.\n"
              "Load tests can degrade or take down a service, so this tool only sends traffic to outside\n"
              "hosts when the operator confirms they own the target or have explicit permission to test\n"
              "it. If that is the case, run the same command again with --authorized.", file=sys.stderr)
        return 2

    driver = DRIVERS[scheme](args, url, port)

    try:
        first_sample = driver.sample()      # also proves the payload renders and encodes
    except SystemExit:
        raise
    except Exception as e:  # noqa: BLE001 - bad hex, JSON that does not match the .proto, ...
        print(f"error: the payload cannot be built: {type(e).__name__}: {e}", file=sys.stderr)
        return 2
    if args.dry_run:
        for i in range(3):
            print(f"--- sample request {i + 1} ---")
            print(first_sample if i == 0 else driver.sample())
        return 0

    target_shown = redact_url(args.target)
    print(f"broodswarm: {driver.name} -> {target_shown} | {args.users} users | {args.duration:g} s"
          + (f" | max {args.rate:g} req/s" if args.rate else "")
          + {"loopback": "", "private": " | private-network target",
             "external": " | external target (authorized by operator)"}[scope], flush=True)


    started = dt.datetime.now().astimezone()
    stats = Stats()
    interrupted = False
    try:
        asyncio.run(run(args, driver, stats))
    except KeyboardInterrupt:
        interrupted = True
    interrupted = interrupted or stats.interrupted
    if interrupted:
        print("\ninterrupted - reporting what was measured so far", flush=True)
    elapsed = time.perf_counter() - stats.start

    summary, lat = stats.summary(elapsed)
    checks = []
    if args.max_error_rate is not None:
        checks.append({"name": "error_rate_pct", "limit": args.max_error_rate, "value": summary["error_rate"],
                       "passed": summary["error_rate"] <= args.max_error_rate})
    if args.max_p95 is not None:
        checks.append({"name": "p95_ms", "limit": args.max_p95, "value": summary["latency_ms"]["p95"],
                       "passed": summary["latency_ms"]["p95"] <= args.max_p95})
    meta = {
        "target": target_shown, "scope": scope, "protocol": driver.name, "users": args.users,
        "duration_s": args.duration, "rate_limit": args.rate or None, "ramp_up_s": args.ramp_up,
        "started": started.isoformat(timespec="seconds"), "interrupted": interrupted,
        "command": "broodswarm " + " ".join(
            shlex.quote(a) for a in redact_argv(list(argv if argv is not None else sys.argv[1:]))),
    }
    data = {"lang": args.lang, "meta": meta, "summary": summary, "checks": checks,
            "series": stats.series(elapsed), "histogram": histogram(lat)}

    report_path = None
    if not args.no_report:
        report_path = args.report or f"broodswarm-report-{started.strftime('%Y%m%d-%H%M%S')}.html"
        write_report(report_path, data)
        report_path = str(Path(report_path).resolve())
    if args.json:
        Path(args.json).write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    print_summary(meta, summary, checks, report_path)

    if summary["requests"] == 0 or summary["failures"] == summary["requests"]:
        return 1        # nothing measured, or nothing succeeded: never report that as a pass
    return 0 if all(c["passed"] for c in checks) else 1


def cli():
    try:
        return main()
    except SystemExit as e:
        if isinstance(e.code, str):     # a usage error raised deep in a driver: same exit code as argparse
            print(e.code, file=sys.stderr)
            return 2
        raise


if __name__ == "__main__":
    sys.exit(cli())
