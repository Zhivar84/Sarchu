"""Bounded HTTP(S) fetcher with SSRF destination checks and streaming limits.

Default policy allows only public IPv4/IPv6 destinations on ports 80/443,
resolves DNS once and connects directly to the validated IP (preventing DNS
rebinding), re-validates every redirect hop, streams decompression under a hard
byte cap, validates MIME types and enforces a single total request deadline.
"""

import http.client
import ipaddress
import math
import socket
import ssl
import time
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin, urlsplit

from .policy import is_valid_user_agent
from .store import canonical

DEFAULT_PORTS = frozenset({80, 443})
DEFAULT_CONTENT_TYPES = frozenset(
    {
        "text/html",
        "application/xhtml+xml",
        "text/plain",
        "application/rss+xml",
        "application/atom+xml",
        "application/xml",
        "text/xml",
    }
)
_REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
_CHUNK_BYTES = 16 * 1024

Resolver = Callable[..., list[Any]]
IpPredicate = Callable[[str], bool]


class FetchError(ValueError):
    """Raised when a fetch violates safety, budget, MIME or transport limits."""

    def __init__(self, reason: str, *, status: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status


@dataclass(frozen=True)
class FetchLimits:
    max_redirects: int = 5
    max_compressed_bytes: int = 2 * 1024 * 1024
    max_decompressed_bytes: int = 2 * 1024 * 1024
    timeout_seconds: float = 15.0
    allowed_ports: frozenset[int] = DEFAULT_PORTS
    allowed_content_types: frozenset[str] = DEFAULT_CONTENT_TYPES


@dataclass(frozen=True)
class FetchResponse:
    url: str
    status: int
    content_type: str | None
    body: bytes
    compressed_bytes: int
    etag: str | None
    last_modified: str | None
    retry_after: float | None
    x_robots_tags: tuple[str, ...]
    redirects: tuple[str, ...]


def is_public_ip(raw_ip: str) -> bool:
    """Return True only for globally routable public IPv4/IPv6 addresses."""
    try:
        ip = ipaddress.ip_address(raw_ip.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            return is_public_ip(str(ip.ipv4_mapped))
        if ip.sixtofour is not None and not is_public_ip(str(ip.sixtofour)):
            return False
        if ip.teredo is not None:
            server, client = ip.teredo
            if not is_public_ip(str(server)) or not is_public_ip(str(client)):
                return False
    return bool(
        ip.is_global
        and not ip.is_private
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_unspecified
    )


def resolve_and_validate(
    url: str,
    *,
    allowed_ports: frozenset[int] = DEFAULT_PORTS,
    resolver: Resolver = socket.getaddrinfo,
    ip_allowed: IpPredicate = is_public_ip,
) -> tuple[str, str, int, str, str]:
    """Validate URL, resolve DNS once, verify every IP and return pinned target."""
    try:
        norm = canonical(url)
    except ValueError as exc:
        raise FetchError("invalid-url") from exc
    parsed = urlsplit(norm)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username is not None:
        raise FetchError("invalid-url")
    port = parsed.port if parsed.port is not None else (443 if parsed.scheme == "https" else 80)
    if port not in allowed_ports:
        raise FetchError("disallowed-port")

    host = parsed.hostname
    try:
        infos = resolver(host, port, 0, socket.SOCK_STREAM)
    except OSError as exc:
        raise FetchError("dns-failed") from exc
    if not infos:
        raise FetchError("dns-failed")

    ips: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if not sockaddr or not isinstance(sockaddr[0], str):
            raise FetchError("dns-failed")
        ip_str = sockaddr[0]
        if not ip_allowed(ip_str):
            raise FetchError("non-public-ip")
        ips.append(ip_str)

    path = parsed.path or "/"
    target = f"{path}?{parsed.query}" if parsed.query else path
    return parsed.scheme, host, port, ips[0], target


def _parse_content_type(header: str | None) -> str | None:
    if not header:
        return None
    mime = header.split(";", 1)[0].strip().casefold()
    return mime or None


def _parse_retry_after(header: str | None) -> float | None:
    if not header:
        return None
    val = header.strip()
    try:
        seconds = float(val)
    except ValueError:
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _read_bounded(
    response: http.client.HTTPResponse,
    *,
    encoding: str,
    max_compressed: int,
    max_decompressed: int,
    deadline: float,
) -> tuple[bytes, int]:
    if encoding not in ("", "identity", "gzip", "deflate"):
        raise FetchError("unsupported-encoding")
    raw_len_hdr = response.getheader("Content-Length")
    if raw_len_hdr is not None and raw_len_hdr.strip().isdecimal():
        if int(raw_len_hdr.strip()) > max_compressed:
            raise FetchError("response-too-large")

    decomp: Any = None
    if encoding == "gzip":
        decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
    elif encoding == "deflate":
        decomp = zlib.decompressobj()

    out = bytearray()
    compressed = 0
    first_chunk = True
    while True:
        if time.monotonic() > deadline:
            raise FetchError("timeout")
        try:
            chunk = response.read(_CHUNK_BYTES)
        except TimeoutError as exc:
            raise FetchError("timeout") from exc
        except OSError as exc:
            raise FetchError("transport-error") from exc
        if not chunk:
            break
        compressed += len(chunk)
        if compressed > max_compressed:
            raise FetchError("response-too-large")
        if decomp is None:
            out.extend(chunk)
            if len(out) > max_decompressed:
                raise FetchError("decompressed-too-large")
        else:
            remaining = max_decompressed - len(out)
            try:
                piece = decomp.decompress(chunk, remaining + 1)
            except zlib.error as exc:
                if encoding == "deflate" and first_chunk:
                    decomp = zlib.decompressobj(-zlib.MAX_WBITS)
                    try:
                        piece = decomp.decompress(chunk, remaining + 1)
                    except zlib.error as inner:
                        raise FetchError("bad-compressed-stream") from inner
                else:
                    raise FetchError("bad-compressed-stream") from exc
            first_chunk = False
            if len(piece) > remaining or decomp.unconsumed_tail:
                raise FetchError("decompressed-too-large")
            out.extend(piece)
    if decomp is not None:
        remaining = max_decompressed - len(out)
        try:
            tail = decomp.flush()
        except zlib.error as exc:
            raise FetchError("bad-compressed-stream") from exc
        if len(tail) > remaining:
            raise FetchError("decompressed-too-large")
        out.extend(tail)
    return bytes(out), compressed


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, pinned_ip: str, port: int, timeout: float) -> None:
        super().__init__(pinned_ip, port=port, timeout=timeout)
        self._pinned_ip = pinned_ip

    def connect(self) -> None:
        self.sock = socket.create_connection((self._pinned_ip, self.port), self.timeout)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(
        self, pinned_ip: str, host: str, port: int, timeout: float, context: ssl.SSLContext
    ) -> None:
        super().__init__(pinned_ip, port=port, timeout=timeout, context=context)
        self._pinned_ip = pinned_ip
        self._sni_host = host
        self._ssl_ctx = context

    def connect(self) -> None:
        raw = socket.create_connection((self._pinned_ip, self.port), self.timeout)
        try:
            self.sock = self._ssl_ctx.wrap_socket(raw, server_hostname=self._sni_host)
        except OSError:
            raw.close()
            raise


def safe_fetch(
    url: str,
    *,
    user_agent: str,
    limits: FetchLimits = FetchLimits(),
    if_none_match: str | None = None,
    if_modified_since: str | None = None,
    extra_headers: dict[str, str] | None = None,
    redirect_allowed: Callable[[str], bool] | None = None,
    resolver: Resolver = socket.getaddrinfo,
    ip_allowed: IpPredicate = is_public_ip,
    ssl_context: ssl.SSLContext | None = None,
) -> FetchResponse:
    """Fetch a single URL safely under strict destination, redirect, size and time caps."""
    if not is_valid_user_agent(user_agent):
        raise FetchError("user-agent-unconfigured")
    if limits.max_redirects < 0 or limits.timeout_seconds <= 0:
        raise FetchError("invalid-limits")
    if limits.max_compressed_bytes <= 0 or limits.max_decompressed_bytes <= 0:
        raise FetchError("invalid-limits")

    deadline = time.monotonic() + limits.timeout_seconds
    current = url
    visited: list[str] = [current]
    seen: set[str] = set()

    for hop in range(limits.max_redirects + 1):
        remaining_time = deadline - time.monotonic()
        if remaining_time <= 0:
            raise FetchError("timeout")
        scheme, host, port, pinned_ip, target = resolve_and_validate(
            current,
            allowed_ports=limits.allowed_ports,
            resolver=resolver,
            ip_allowed=ip_allowed,
        )
        norm_current = canonical(current)
        if norm_current in seen:
            raise FetchError("redirect-loop")
        seen.add(norm_current)

        default_port = 443 if scheme == "https" else 80
        host_header = f"[{host}]" if ":" in host else host
        if port != default_port:
            host_header = f"{host_header}:{port}"
        headers = {
            "Host": host_header,
            "User-Agent": user_agent.strip(),
            "Accept-Encoding": "gzip, deflate, identity",
            "Connection": "close",
        }
        if if_none_match:
            headers["If-None-Match"] = if_none_match
        if if_modified_since:
            headers["If-Modified-Since"] = if_modified_since
        if extra_headers:
            for k, v in extra_headers.items():
                if k.casefold() not in ("host", "user-agent", "connection", "accept-encoding"):
                    headers[k] = v

        conn: http.client.HTTPConnection
        if scheme == "https":
            ctx = ssl_context or ssl.create_default_context()
            conn = _PinnedHTTPSConnection(pinned_ip, host, port, remaining_time, ctx)
        else:
            conn = _PinnedHTTPConnection(pinned_ip, port, remaining_time)

        try:
            conn.request("GET", target, headers=headers)
            response = conn.getresponse()
            status = response.status
            if status in _REDIRECT_CODES:
                location = response.getheader("Location")
                if not location:
                    raise FetchError("invalid-redirect", status=status)
                if hop >= limits.max_redirects:
                    raise FetchError("too-many-redirects", status=status)
                next_url = urljoin(norm_current, location.strip())
                if redirect_allowed is not None and not redirect_allowed(next_url):
                    raise FetchError("redirect-blocked", status=status)
                current = next_url
                visited.append(next_url)
                continue

            content_type = _parse_content_type(response.getheader("Content-Type"))
            retry_after = _parse_retry_after(response.getheader("Retry-After"))
            etag = response.getheader("ETag")
            last_modified = response.getheader("Last-Modified")
            x_robots_raw = response.msg.get_all("X-Robots-Tag") or []
            x_robots = tuple(v.strip() for v in x_robots_raw if v.strip())

            if status == 304:
                return FetchResponse(
                    url=norm_current,
                    status=304,
                    content_type=content_type,
                    body=b"",
                    compressed_bytes=0,
                    etag=etag,
                    last_modified=last_modified,
                    retry_after=retry_after,
                    x_robots_tags=x_robots,
                    redirects=tuple(visited[1:]),
                )

            if content_type not in limits.allowed_content_types:
                raise FetchError("unsupported-content-type", status=status)

            encoding = (response.getheader("Content-Encoding") or "").strip().casefold()
            body, compressed = _read_bounded(
                response,
                encoding=encoding,
                max_compressed=limits.max_compressed_bytes,
                max_decompressed=limits.max_decompressed_bytes,
                deadline=deadline,
            )
            return FetchResponse(
                url=norm_current,
                status=status,
                content_type=content_type,
                body=body,
                compressed_bytes=compressed,
                etag=etag,
                last_modified=last_modified,
                retry_after=retry_after,
                x_robots_tags=x_robots,
                redirects=tuple(visited[1:]),
            )
        except TimeoutError as exc:
            raise FetchError("timeout") from exc
        except FetchError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            raise FetchError("transport-error") from exc
        finally:
            conn.close()

    raise FetchError("too-many-redirects")
