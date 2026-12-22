"""HTML extraction, indexing directives, language detection and duplicate checks.

Pure stdlib implementation: strips scripts/styles/boilerplate, preserves original
text separately from normalized fingerprints, enforces stricter robots meta /
X-Robots-Tag directives, resolves canonical URLs and detects exact or near
reposts without merging translations or short critiques.
"""

import codecs
import hashlib
import re
from collections.abc import Iterable
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Literal
from urllib.parse import urljoin

from .queue import normalize_crawl_url
from .store import canonical
from .text import normalize

_VOID_TAGS = frozenset(
    {
        "area",
        "base",
        "br",
        "col",
        "embed",
        "hr",
        "img",
        "input",
        "link",
        "meta",
        "param",
        "source",
        "track",
        "wbr",
    }
)
_HARD_SKIP_TAGS = frozenset({"script", "style", "noscript", "template", "svg", "iframe"})
_BOILERPLATE_TAGS = frozenset({"nav", "header", "footer", "aside", "form", "button", "select"})
_BOILERPLATE_ROLES = frozenset({"navigation", "banner", "contentinfo", "complementary", "search"})
_BOILERPLATE_RE = re.compile(
    r"(?:^|[\s_-])(?:nav|navbar|sidebar|footer|header|menu|cookie|consent|advert|ads|"
    r"promo|share|social|comment|comments|breadcrumb|popup|modal)(?:$|[\s_-])",
    re.I,
)
_BLOCK_TAGS = frozenset(
    {
        "p",
        "div",
        "section",
        "article",
        "main",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "li",
        "blockquote",
        "pre",
        "tr",
        "br",
    }
)
_META_CHARSET_RE = re.compile(rb"charset\s*=\s*['\"]?([A-Za-z0-9._-]+)", re.I)
_LANG_RE = re.compile(r"^([a-z]{2,3})(?:[-_].*)?$")
_ARABIC_SCRIPT_RE = re.compile(r"[\u0600-\u06ff]")
_LATIN_RE = re.compile(r"[A-Za-z]")
_PERSIAN_CHARS = frozenset("پچژگکی")
_PERSIAN_WORDS = frozenset({"است", "در", "از", "که", "با", "برای", "را", "این", "بود", "شود"})
_ARABIC_WORDS = frozenset({"في", "من", "على", "إلى", "هذا", "التي", "الذي", "عن"})
_ARABIC_CHARS = frozenset("ةىأإ")
_SPACE_RE = re.compile(r"[ \t\r\f\v]+")
_BLANK_LINES_RE = re.compile(r"\n{3,}")
_DEFAULT_BOT = "sarchubot"


@dataclass(frozen=True)
class RobotsDirectives:
    noindex: bool = False
    nofollow: bool = False
    noarchive: bool = False
    nosnippet: bool = False


@dataclass(frozen=True)
class ExtractedPage:
    source_url: str
    canonical_url: str
    title: str
    text: str
    lang: str
    author: str | None
    published_at: str | None
    directives: RobotsDirectives
    links: tuple[str, ...]
    digest: str
    shingles: frozenset[int]


@dataclass(frozen=True)
class ExistingSignature:
    url: str
    canonical_url: str
    lang: str
    digest: str
    shingles: frozenset[int]


@dataclass(frozen=True)
class DuplicateMatch:
    kind: Literal["unique", "same_canonical", "exact", "near"]
    matched_url: str | None = None
    similarity: float = 0.0


def _clean_encoding(name: str | None) -> str:
    if not name:
        return "utf-8"
    candidate = name.strip().strip("\"'").casefold()
    try:
        return codecs.lookup(candidate).name
    except LookupError:
        return "utf-8"


def decode_html(raw: bytes, content_type: str | None = None) -> str:
    """Decode HTML bytes using header charset, meta charset fallback or UTF-8."""
    encoding: str | None = None
    if content_type and "charset=" in content_type.casefold():
        match = _META_CHARSET_RE.search(content_type.encode("ascii", "ignore"))
        if match:
            encoding = match.group(1).decode("ascii", "ignore")
    if encoding is None:
        match = _META_CHARSET_RE.search(raw[:2048])
        if match:
            encoding = match.group(1).decode("ascii", "ignore")
    return raw.decode(_clean_encoding(encoding), errors="replace")


def parse_robots_directives(
    raw_values: Iterable[str], *, bot_name: str = _DEFAULT_BOT
) -> RobotsDirectives:
    """Combine meta robots and X-Robots-Tag values; stricter directives always win."""
    target = bot_name.casefold()
    noindex = nofollow = noarchive = nosnippet = False
    for raw in raw_values:
        if not raw:
            continue
        text = raw.strip()
        if ":" in text:
            prefix, rest = text.split(":", 1)
            scope = prefix.strip().casefold()
            if scope and scope != target and not target.startswith(scope):
                continue
            text = rest
        for token in text.split(","):
            directive = token.strip().casefold()
            if directive == "none":
                noindex = True
                nofollow = True
            elif directive == "noindex":
                noindex = True
            elif directive == "nofollow":
                nofollow = True
            elif directive == "noarchive":
                noarchive = True
            elif directive == "nosnippet":
                nosnippet = True
    return RobotsDirectives(
        noindex=noindex, nofollow=nofollow, noarchive=noarchive, nosnippet=nosnippet
    )


def _norm_lang(value: str | None) -> str | None:
    if not value:
        return None
    match = _LANG_RE.match(value.strip().casefold())
    return match.group(1) if match else None


def detect_language(text: str, *, html_lang: str | None = None) -> str:
    """Lightweight deterministic language detection favoring Persian/Arabic/Latin."""
    declared = _norm_lang(html_lang)
    arabic_count = len(_ARABIC_SCRIPT_RE.findall(text))
    latin_count = len(_LATIN_RE.findall(text))
    if arabic_count == 0 and latin_count == 0:
        return declared or "und"
    if arabic_count >= latin_count:
        words = set(re.findall(r"[\u0600-\u06ff]+", text))
        fa_hits = sum(text.count(ch) for ch in _PERSIAN_CHARS) + len(words & _PERSIAN_WORDS) * 3
        ar_hits = sum(text.count(ch) for ch in _ARABIC_CHARS) + len(words & _ARABIC_WORDS) * 3
        if declared == "ar" and fa_hits == 0:
            return "ar"
        if declared == "fa" and ar_hits <= fa_hits:
            return "fa"
        if fa_hits > ar_hits:
            return "fa"
        if ar_hits > fa_hits:
            return "ar"
        return declared if declared in ("fa", "ar") else "fa"
    return declared if declared and declared not in ("fa", "ar") else "en"


def content_digest(text: str) -> str:
    return hashlib.sha256(normalize(text).encode("utf-8")).hexdigest()


def build_shingles(text: str, *, k: int = 5) -> frozenset[int]:
    tokens = normalize(text).split()
    if not tokens:
        return frozenset()
    if len(tokens) < k:
        digest = hashlib.blake2b(" ".join(tokens).encode("utf-8"), digest_size=8).digest()
        return frozenset({int.from_bytes(digest, "big")})
    out: set[int] = set()
    for i in range(len(tokens) - k + 1):
        gram = " ".join(tokens[i : i + k]).encode("utf-8")
        out.add(int.from_bytes(hashlib.blake2b(gram, digest_size=8).digest(), "big"))
    return frozenset(out)


def jaccard_similarity(a: frozenset[int], b: frozenset[int]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def _clean_text(parts: list[str]) -> str:
    joined = "".join(parts)
    lines = [_SPACE_RE.sub(" ", line).strip() for line in joined.split("\n")]
    return _BLANK_LINES_RE.sub("\n\n", "\n".join(lines)).strip()


class _PageParser(HTMLParser):
    def __init__(self, *, page_url: str, max_links: int) -> None:
        super().__init__(convert_charrefs=True)
        self.page_url = page_url
        self.max_links = max_links
        self.html_lang: str | None = None
        self.title_parts: list[str] = []
        self.h1_parts: list[str] = []
        self.og_title: str | None = None
        self.author: str | None = None
        self.published_at: str | None = None
        self.canonical_url: str | None = None
        self.meta_robots: list[str] = []
        self.links: list[str] = []
        self._seen_links: set[str] = set()
        self._body_parts: list[str] = []
        self._main_parts: list[str] = []
        self._stack: list[tuple[str, bool, bool, bool]] = []
        self._skip_depth = 0
        self._main_depth = 0
        self._in_title = False
        self._in_h1 = False
        self._in_body = False

    def _is_boilerplate(self, tag: str, attrs_map: dict[str, str]) -> bool:
        if tag in _HARD_SKIP_TAGS or tag in _BOILERPLATE_TAGS:
            return True
        # Never boilerplate-skip document root or primary content containers by CSS flag names.
        if tag in ("html", "body", "main", "article"):
            return False
        if attrs_map.get("hidden") is not None or attrs_map.get("aria-hidden") == "true":
            return True
        if attrs_map.get("role", "").casefold() in _BOILERPLATE_ROLES:
            return True
        marker = f"{attrs_map.get('id', '')} {attrs_map.get('class', '')}"
        return bool(marker.strip() and _BOILERPLATE_RE.search(marker))

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        name = tag.casefold()
        amap = {k.casefold(): (v or "") for k, v in attrs}
        if name == "html" and not self.html_lang and amap.get("lang"):
            self.html_lang = amap["lang"]
        elif name == "meta":
            meta_name = amap.get("name", "").casefold()
            meta_prop = amap.get("property", "").casefold()
            content = amap.get("content", "").strip()
            if content:
                if meta_name in ("robots", _DEFAULT_BOT):
                    self.meta_robots.append(content)
                elif meta_prop == "og:title" and not self.og_title:
                    self.og_title = content
                elif meta_name == "author" or meta_prop == "article:author":
                    if not self.author:
                        self.author = content
                elif meta_prop == "article:published_time" or meta_name in ("pubdate", "date"):
                    if not self.published_at:
                        self.published_at = content
        elif name == "link":
            rels = set(amap.get("rel", "").casefold().split())
            href = amap.get("href", "").strip()
            if "canonical" in rels and href and self.canonical_url is None:
                try:
                    self.canonical_url = normalize_crawl_url(urljoin(self.page_url, href))
                except ValueError:
                    pass
        elif name == "time" and not self.published_at and amap.get("datetime"):
            self.published_at = amap["datetime"].strip()
        elif name == "a" and self._skip_depth == 0:
            rels = set(amap.get("rel", "").casefold().split())
            href = amap.get("href", "").strip()
            if (
                href
                and len(self.links) < self.max_links
                and not rels.intersection({"nofollow", "ugc", "sponsored"})
            ):
                try:
                    resolved = normalize_crawl_url(urljoin(self.page_url, href))
                except ValueError:
                    resolved = ""
                if resolved and resolved not in self._seen_links:
                    self._seen_links.add(resolved)
                    self.links.append(resolved)

        if name == "br":
            if self._skip_depth == 0:
                if self._main_depth > 0:
                    self._main_parts.append("\n")
                if self._in_body:
                    self._body_parts.append("\n")
            return
        if name in _VOID_TAGS:
            return

        skip = self._is_boilerplate(name, amap)
        is_main = name in ("main", "article") and not skip and self._skip_depth == 0
        if name == "body":
            self._in_body = True
        if name == "title" and self._skip_depth == 0:
            self._in_title = True
        if name == "h1" and self._skip_depth == 0:
            self._in_h1 = True
        if skip:
            self._skip_depth += 1
        if is_main:
            self._main_depth += 1
        self._stack.append((name, skip, is_main, name == "body"))
        if name in _BLOCK_TAGS and self._skip_depth == 0:
            if self._main_depth > 0:
                self._main_parts.append("\n")
            if self._in_body:
                self._body_parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        name = tag.casefold()
        if name == "title":
            self._in_title = False
        if name == "h1":
            self._in_h1 = False
        for idx in range(len(self._stack) - 1, -1, -1):
            open_name, skip, is_main, is_body = self._stack[idx]
            if open_name == name:
                if name in _BLOCK_TAGS and self._skip_depth == 0:
                    if self._main_depth > 0:
                        self._main_parts.append("\n")
                    if self._in_body:
                        self._body_parts.append("\n")
                for _, s, m, b in self._stack[idx:]:
                    if s:
                        self._skip_depth -= 1
                    if m:
                        self._main_depth -= 1
                    if b:
                        self._in_body = False
                del self._stack[idx:]
                break

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)
            return
        if self._skip_depth > 0:
            return
        if self._in_h1:
            self.h1_parts.append(data)
        if self._main_depth > 0:
            self._main_parts.append(data)
        if self._in_body:
            self._body_parts.append(data)


def extract_html(
    raw: bytes | str,
    *,
    page_url: str,
    content_type: str | None = None,
    x_robots_tags: Iterable[str] = (),
    max_links: int = 200,
    max_text_chars: int = 300_000,
) -> ExtractedPage:
    """Extract clean metadata, main text, directives and outgoing links from HTML."""
    source_url = canonical(page_url)
    html = decode_html(raw, content_type) if isinstance(raw, bytes) else raw
    parser = _PageParser(page_url=source_url, max_links=max_links)
    parser.feed(html)
    parser.close()

    main_text = _clean_text(parser._main_parts)
    body_text = _clean_text(parser._body_parts)
    text = (main_text if len(main_text) >= 40 else body_text or main_text)[:max_text_chars]
    title = (
        _clean_text(parser.title_parts).replace("\n", " ")
        or (parser.og_title or "").strip()
        or _clean_text(parser.h1_parts).replace("\n", " ")
    )[:512]

    directives = parse_robots_directives([*parser.meta_robots, *x_robots_tags])
    links = () if directives.nofollow else tuple(parser.links)
    canon = parser.canonical_url or normalize_crawl_url(source_url)
    lang = detect_language(f"{title} {text}", html_lang=parser.html_lang)
    digest = content_digest(text)
    shingles = build_shingles(text)
    return ExtractedPage(
        source_url=source_url,
        canonical_url=canon,
        title=title,
        text=text,
        lang=lang,
        author=parser.author,
        published_at=parser.published_at,
        directives=directives,
        links=links,
        digest=digest,
        shingles=shingles,
    )


def classify_duplicate(
    page: ExtractedPage,
    existing: Iterable[ExistingSignature],
    *,
    near_threshold: float = 0.80,
    min_near_tokens: int = 20,
) -> DuplicateMatch:
    """Classify exact/near reposts while preserving translations and short critiques."""
    token_count = len(normalize(page.text).split())
    best_sim = 0.0
    best_url: str | None = None
    for other in existing:
        if page.canonical_url == other.canonical_url:
            return DuplicateMatch("same_canonical", other.url, 1.0)
        if page.lang != other.lang:
            continue
        if page.digest and page.digest == other.digest:
            return DuplicateMatch("exact", other.url, 1.0)
        if token_count >= min_near_tokens and page.shingles and other.shingles:
            sim = jaccard_similarity(page.shingles, other.shingles)
            if sim > best_sim:
                best_sim = sim
                best_url = other.url
    if best_url is not None and best_sim >= near_threshold:
        return DuplicateMatch("near", best_url, round(best_sim, 4))
    return DuplicateMatch("unique", None, round(best_sim, 4))
