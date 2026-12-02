"""Minimal asyncio HTTP/1.1 client with response streaming (standard library only).

Used because httpx is not installed in the build environment. It supports
what the harness needs and nothing more: one request per connection
(``Connection: close``), http and https, an ``HTTPS_PROXY`` CONNECT tunnel,
chunked / content-length / read-to-close bodies, and line iteration for
server-sent events. Timings are taken with ``time.perf_counter``.
"""
from __future__ import annotations

import asyncio
import json
import os
import ssl
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Mapping
from urllib.parse import urlsplit

DEFAULT_CONNECT_TIMEOUT = 10.0
DEFAULT_READ_TIMEOUT = 120.0


class HTTPError(Exception):
    pass


def _ssl_context() -> ssl.SSLContext:
    cafile = os.environ.get("SSL_CERT_FILE") or os.environ.get("REQUESTS_CA_BUNDLE")
    return ssl.create_default_context(cafile=cafile) if cafile else ssl.create_default_context()


def _no_proxy(host: str) -> bool:
    raw = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    if host in ("127.0.0.1", "localhost", "::1"):
        return True
    for item in (x.strip().lstrip(".") for x in raw.split(",") if x.strip()):
        if item == "*" or host == item or host.endswith("." + item):
            return True
    return False


@dataclass
class StreamResponse:
    status: int
    headers: dict[str, str]
    _reader: asyncio.StreamReader
    _read_timeout: float
    _body_mode: str = "close"  # chunked | length | close
    _remaining: int = 0
    _buffer: bytes = b""
    _done: bool = False
    _chunk_left: int = field(default=0)

    async def _read(self, n: int) -> bytes:
        return await asyncio.wait_for(self._reader.read(n), self._read_timeout)

    async def _readline(self) -> bytes:
        return await asyncio.wait_for(self._reader.readline(), self._read_timeout)

    async def iter_raw(self) -> AsyncIterator[bytes]:
        if self._body_mode == "length":
            while self._remaining > 0:
                data = await self._read(min(65536, self._remaining))
                if not data:
                    raise HTTPError("connection closed before body complete")
                self._remaining -= len(data)
                yield data
        elif self._body_mode == "chunked":
            while True:
                size_line = await self._readline()
                if not size_line:
                    raise HTTPError("connection closed inside chunked body")
                size = int(size_line.split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    while (await self._readline()) not in (b"\r\n", b"\n", b""):
                        pass
                    break
                left = size
                while left:
                    data = await self._read(min(65536, left))
                    if not data:
                        raise HTTPError("connection closed inside chunk")
                    left -= len(data)
                    yield data
                await self._readline()  # CRLF after chunk
        else:
            while True:
                data = await self._read(65536)
                if not data:
                    break
                yield data
        self._done = True

    async def iter_lines(self) -> AsyncIterator[str]:
        buf = b""
        async for data in self.iter_raw():
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                yield line.rstrip(b"\r").decode("utf-8", "replace")
        if buf:
            yield buf.rstrip(b"\r").decode("utf-8", "replace")

    async def read(self) -> bytes:
        return b"".join([c async for c in self.iter_raw()])

    async def json(self) -> Any:
        return json.loads(await self.read() or b"null")


async def _open(host: str, port: int, tls: bool, connect_timeout: float):
    proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    if tls and proxy and not _no_proxy(host):
        p = urlsplit(proxy)
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(p.hostname, p.port or 80), connect_timeout)
        writer.write(f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n".encode())
        await writer.drain()
        status = await asyncio.wait_for(reader.readline(), connect_timeout)
        if b" 200" not in status:
            writer.close()
            raise HTTPError(f"proxy CONNECT failed: {status.decode(errors='replace').strip()}")
        while (await reader.readline()) not in (b"\r\n", b"\n", b""):
            pass
        await asyncio.wait_for(writer.start_tls(_ssl_context(), server_hostname=host),
                               connect_timeout)
        return reader, writer
    return await asyncio.wait_for(
        asyncio.open_connection(host, port, ssl=_ssl_context() if tls else None,
                                server_hostname=host if tls else None),
        connect_timeout)


@asynccontextmanager
async def request(method: str, url: str, headers: Mapping[str, str] | None = None,
                  json_body: Any = None, body: bytes | None = None,
                  connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
                  read_timeout: float = DEFAULT_READ_TIMEOUT) -> AsyncIterator[StreamResponse]:
    """``async with request("POST", url, json_body=...) as resp: async for line in resp.iter_lines()``"""
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https"):
        raise HTTPError(f"unsupported scheme: {parts.scheme}")
    tls = parts.scheme == "https"
    host = parts.hostname or ""
    port = parts.port or (443 if tls else 80)
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    if json_body is not None:
        body = json.dumps(json_body).encode()
    hdrs = {"Host": host if parts.port is None else f"{host}:{port}",
            "User-Agent": "bench-client/0.1", "Accept": "*/*", "Connection": "close"}
    if json_body is not None:
        hdrs["Content-Type"] = "application/json"
    if body is not None:
        hdrs["Content-Length"] = str(len(body))
    hdrs.update(headers or {})

    reader, writer = await _open(host, port, tls, connect_timeout)
    try:
        head = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items())
        writer.write(head.encode("latin-1") + b"\r\n" + (body or b""))
        await writer.drain()
        status_line = await asyncio.wait_for(reader.readline(), read_timeout)
        if not status_line:
            raise HTTPError("empty response")
        try:
            status = int(status_line.split()[1])
        except (IndexError, ValueError) as exc:
            raise HTTPError(f"bad status line: {status_line[:80]!r}") from exc
        resp_headers: dict[str, str] = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), read_timeout)
            if line in (b"\r\n", b"\n", b""):
                break
            k, _, v = line.decode("latin-1").partition(":")
            resp_headers[k.strip().lower()] = v.strip()
        resp = StreamResponse(status, resp_headers, reader, read_timeout)
        if method.upper() == "HEAD" or status in (204, 304):
            resp._body_mode, resp._remaining = "length", 0
        elif "chunked" in resp_headers.get("transfer-encoding", "").lower():
            resp._body_mode = "chunked"
        elif "content-length" in resp_headers:
            resp._body_mode, resp._remaining = "length", int(resp_headers["content-length"])
        yield resp
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, ssl.SSLError, OSError):
            pass
