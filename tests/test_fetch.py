import gzip
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from sarchu.fetch import FetchError, FetchLimits, is_public_ip, resolve_and_validate, safe_fetch

UA = "SarchuBot/0.2 (+mailto:ops@example.org)"


def _fake_resolver(*ips: str):
    def resolve(host, port, family=0, socktype=0):
        return [(socket.AF_INET, socktype, 6, "", (ip, port)) for ip in ips]

    return resolve


def test_public_ip_and_ssrf_blocking():
    for bad in (
        "127.0.0.1",
        "10.0.0.1",
        "172.16.5.1",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "0.0.0.0",
        "::1",
        "fc00::1",
        "fe80::1",
        "::ffff:127.0.0.1",
        "::ffff:169.254.169.254",
        "2002:0a00:0001::1",
        "not-an-ip",
    ):
        assert not is_public_ip(bad), bad
    assert is_public_ip("93.184.216.34")
    assert is_public_ip("2606:2800:220:1:248:1893:25c8:1946")

    for url in (
        "ftp://example.org/file",
        "http://user:pass@example.org/",
        "https://example.org:8443/",
    ):
        with pytest.raises(FetchError):
            resolve_and_validate(url, resolver=_fake_resolver("93.184.216.34"))

    # Mixed public + private DNS answer must fail closed.
    with pytest.raises(FetchError) as exc:
        resolve_and_validate(
            "https://rebind.example/",
            resolver=_fake_resolver("93.184.216.34", "169.254.169.254"),
        )
    assert exc.value.reason == "non-public-ip"

    with pytest.raises(FetchError) as exc:
        safe_fetch("http://127.0.0.1/", user_agent=UA, resolver=_fake_resolver("127.0.0.1"))
    assert exc.value.reason == "non-public-ip"

    with pytest.raises(FetchError) as exc:
        safe_fetch("https://example.org/", user_agent="SarchuBot/0.2")
    assert exc.value.reason == "user-agent-unconfigured"


def test_local_http_limits_redirects_mime_gzip_and_timeout():
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            if self.path == "/ok":
                body = b"<html><title>Hi</title><p>Hello</p></html>"
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("ETag", '"v1"')
                self.send_header("X-Robots-Tag", "noindex, noarchive")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/not-modified":
                self.send_response(304)
                self.send_header("ETag", '"v1"')
                self.end_headers()
            elif self.path == "/429":
                body = b"slow down"
                self.send_response(429)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Retry-After", "45")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/binary":
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Content-Length", "4")
                self.end_headers()
                self.wfile.write(b"\x00\x01\x02\x03")
            elif self.path == "/bomb":
                payload = gzip.compress(b"A" * 200_000)
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Encoding", "gzip")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
            elif self.path == "/br":
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Encoding", "br")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"xx")
            elif self.path == "/slow":
                time.sleep(0.6)
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")
            elif self.path.startswith("/hop/"):
                n = int(self.path.rsplit("/", 1)[1])
                self.send_response(302)
                self.send_header("Location", f"/hop/{n - 1}" if n > 0 else "/ok")
                self.end_headers()
            elif self.path == "/loop":
                self.send_response(302)
                self.send_header("Location", "/loop")
                self.end_headers()
            elif self.path == "/to-meta":
                self.send_response(302)
                self.send_header("Location", "http://169.254.169.254/latest/meta-data/")
                self.end_headers()
            else:
                self.send_response(404)
                self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        limits = FetchLimits(
            max_redirects=5,
            max_compressed_bytes=64 * 1024,
            max_decompressed_bytes=64 * 1024,
            timeout_seconds=2.0,
            allowed_ports=frozenset({port}),
        )

        def loopback_only(ip: str) -> bool:
            return ip == "127.0.0.1"

        def resolve_local(host, port, family=0, socktype=0):
            ip = "169.254.169.254" if host == "169.254.169.254" else "127.0.0.1"
            return [(socket.AF_INET, socktype, 6, "", (ip, port))]

        res = safe_fetch(
            f"{base}/hop/4",
            user_agent=UA,
            limits=limits,
            resolver=resolve_local,
            ip_allowed=loopback_only,
        )
        assert res.status == 200 and res.content_type == "text/html"
        assert res.etag == '"v1"' and res.x_robots_tags == ("noindex, noarchive",)
        assert len(res.redirects) == 5

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/hop/5",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "too-many-redirects"

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/loop",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "redirect-loop"

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/to-meta",
                user_agent=UA,
                limits=FetchLimits(
                    max_redirects=5,
                    max_compressed_bytes=4096,
                    max_decompressed_bytes=4096,
                    timeout_seconds=2.0,
                    allowed_ports=frozenset({port, 80}),
                ),
                resolver=resolve_local,
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "non-public-ip"

        # Redirect callback can block cross-origin hops before DNS/connect.
        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/hop/0",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
                redirect_allowed=lambda next_url: False,
            )
        assert exc.value.reason == "redirect-blocked"

        nm = safe_fetch(
            f"{base}/not-modified",
            user_agent=UA,
            limits=limits,
            if_none_match='"v1"',
            resolver=_fake_resolver("127.0.0.1"),
            ip_allowed=loopback_only,
        )
        assert nm.status == 304 and nm.body == b""

        rl = safe_fetch(
            f"{base}/429",
            user_agent=UA,
            limits=limits,
            resolver=_fake_resolver("127.0.0.1"),
            ip_allowed=loopback_only,
        )
        assert rl.status == 429 and rl.retry_after == 45.0

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/binary",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "unsupported-content-type"

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/bomb",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "decompressed-too-large"

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/br",
                user_agent=UA,
                limits=limits,
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "unsupported-encoding"

        with pytest.raises(FetchError) as exc:
            safe_fetch(
                f"{base}/slow",
                user_agent=UA,
                limits=FetchLimits(
                    max_redirects=1,
                    max_compressed_bytes=4096,
                    max_decompressed_bytes=4096,
                    timeout_seconds=0.15,
                    allowed_ports=frozenset({port}),
                ),
                resolver=_fake_resolver("127.0.0.1"),
                ip_allowed=loopback_only,
            )
        assert exc.value.reason == "timeout"
    finally:
        server.shutdown()
        server.server_close()
