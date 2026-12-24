import socket

from sarchu.fetch import resolve_and_validate
from sarchu.store import canonical


def test_persian_path_is_percent_encoded():
    url = canonical("https://fa.wikipedia.org/wiki/تهران")
    assert url == "https://fa.wikipedia.org/wiki/%D8%AA%D9%87%D8%B1%D8%A7%D9%86"
    url.encode("ascii")  # must be safe for http.client request line


def test_encoded_and_raw_persian_urls_converge():
    raw = canonical("https://fa.wikipedia.org/wiki/مریم_میرزاخانی")
    encoded = canonical(
        "https://fa.wikipedia.org/wiki/"
        "%D9%85%D8%B1%DB%8C%D9%85_%D9%85%DB%8C%D8%B1%D8%B2%D8%A7%D8%AE%D8%A7%D9%86%DB%8C"
    )
    assert raw == encoded


def test_persian_query_and_space_encoded_tracking_stripped():
    url = canonical("https://example.org/search?q=سلام دنیا&utm_source=x&page=2")
    assert (
        url
        == "https://example.org/search?q=%D8%B3%D9%84%D8%A7%D9%85%20%D8%AF%D9%86%DB%8C%D8%A7&page=2"
    )


def test_stray_percent_encoded_but_valid_escape_kept():
    assert canonical("https://example.org/100%") == "https://example.org/100%25"
    assert canonical("https://example.org/a%2Fb") == "https://example.org/a%2Fb"


def test_idna_host():
    assert canonical("https://مثال.ir/صفحه").startswith("https://xn--")


def test_fetch_target_is_ascii_for_persian_url():
    def resolver(host, port, *args):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", port))]

    scheme, host, port, ip, target = resolve_and_validate(
        "https://fa.wikipedia.org/wiki/تهران?x=سلام", resolver=resolver
    )
    assert (scheme, host, port) == ("https", "fa.wikipedia.org", 443)
    target.encode("ascii")
    assert target.startswith("/wiki/%D8%AA")
