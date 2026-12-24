"""Opt-in live search provider contract, real open-API connectors and resilience layer (P2).

Disabled by default. Local search never touches the network or sends queries externally.
Enabling requires explicit user consent, hard daily call/cost caps, tight timeouts and
separate result labeling. Responses marked non-storable (such as Brave standard tier)
must never enter offline caches, indexes or portable bundles.
"""

import hashlib
import json
import math
import os
import random
import re
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol
from urllib.parse import urlencode

from .connectivity import ConnectivityManager
from .fetch import FetchError, FetchLimits, safe_fetch
from .policy import utc_day
from .store import canonical, database

JSON_CONTENT_TYPES = frozenset(
    {
        "application/json",
        "text/json",
        "application/atom+xml",
        "application/xml",
        "text/xml",
    }
)
_UNSAFE_XML_RE = re.compile(r"<!\s*(?:doctype|entity)\b", re.I)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")

DEFAULT_PROVIDER_UA = "SarchuBot/0.3 (+https://github.com/Zhivar84/Sarchu)"

Transport = Callable[[str, dict[str, str], float, int], tuple[int, str | None, bytes]]


@dataclass(frozen=True)
class ProviderRegistryEntry:
    provider_id: str
    status: Literal["supported_open", "supported_env_key", "deprecated", "retired"]
    endpoint: str
    license_note: str
    storage_allowed_default: bool
    env_key: str | None = None
    notes: str = ""


PROVIDER_REGISTRY: dict[str, ProviderRegistryEntry] = {
    "wikipedia": ProviderRegistryEntry(
        provider_id="wikipedia",
        status="supported_open",
        endpoint="https://{lang}.wikipedia.org/w/api.php",
        license_note="CC-BY-SA-4.0",
        storage_allowed_default=True,
        notes="MediaWiki Action API; supports fa, en, ar, de, fr, es, ru, tr, zh and more.",
    ),
    "wikidata": ProviderRegistryEntry(
        provider_id="wikidata",
        status="supported_open",
        endpoint="https://www.wikidata.org/w/api.php",
        license_note="CC0-1.0",
        storage_allowed_default=True,
        notes="Entity search and multilingual aliases/descriptions.",
    ),
    "openalex": ProviderRegistryEntry(
        provider_id="openalex",
        status="supported_open",
        endpoint="https://api.openalex.org/works",
        license_note="CC0-1.0",
        storage_allowed_default=True,
        notes="Scholarly works metadata and reconstructed abstracts.",
    ),
    "crossref": ProviderRegistryEntry(
        provider_id="crossref",
        status="supported_open",
        endpoint="https://api.crossref.org/works",
        license_note="public-bibliographic-metadata",
        storage_allowed_default=True,
        notes="DOI/bibliographic metadata; polite pool uses optional SARCHU_CONTACT_EMAIL.",
    ),
    "arxiv": ProviderRegistryEntry(
        provider_id="arxiv",
        status="supported_open",
        endpoint="https://export.arxiv.org/api/query",
        license_note="arXiv-metadata-terms",
        storage_allowed_default=True,
        notes="Atom XML preprints metadata/abstracts; respect Crawl-delay and rate limits.",
    ),
    "europepmc": ProviderRegistryEntry(
        provider_id="europepmc",
        status="supported_open",
        endpoint="https://www.ebi.ac.uk/europepmc/webservices/rest/search",
        license_note="open-metadata",
        storage_allowed_default=True,
        notes="Open biomedical and scientific metadata/abstracts.",
    ),
    "pubmed": ProviderRegistryEntry(
        provider_id="pubmed",
        status="supported_open",
        endpoint="https://eutils.ncbi.nlm.nih.gov/entrez/eutils/",
        license_note="public-metadata",
        storage_allowed_default=True,
        env_key="NCBI_API_KEY",
        notes="NCBI E-utilities metadata; optional NCBI_API_KEY raises rate limit.",
    ),
    "brave": ProviderRegistryEntry(
        provider_id="brave",
        status="supported_env_key",
        endpoint="https://api.search.brave.com/res/v1/web/search",
        license_note="Brave-API-standard-no-storage",
        storage_allowed_default=False,
        env_key="BRAVE_SEARCH_API_KEY",
        notes="Paid ($5/1k, card required for $5 monthly credit). Live-only: no permanent indexing.",
    ),
    "google_cse": ProviderRegistryEntry(
        provider_id="google_cse",
        status="deprecated",
        endpoint="https://customsearch.googleapis.com/customsearch/v1",
        license_note="closed-to-new-customers",
        storage_allowed_default=False,
        notes="Closed to new customers and scheduled for discontinuation on 2027-01-01.",
    ),
    "bing_web_search": ProviderRegistryEntry(
        provider_id="bing_web_search",
        status="retired",
        endpoint="https://api.bing.microsoft.com/v7.0/search",
        license_note="retired",
        storage_allowed_default=False,
        notes="Retired on 2025-08-11; no standalone raw JSON REST search API remains.",
    ),
}


@dataclass(frozen=True)
class ProviderPolicy:
    provider_id: str
    endpoint_label: str
    enabled: bool = False
    daily_call_limit: int = 0
    daily_cost_cents_limit: int = 0
    cost_per_call_cents: int = 0
    timeout_seconds: float = 2.0
    allow_storage: bool = False
    min_interval_seconds: float = 1.0
    max_retries: int = 2
    base_backoff_seconds: float = 0.25
    circuit_failure_threshold: int = 3
    circuit_cooldown_seconds: float = 60.0
    cache_ttl_seconds: float = 3600.0
    max_response_bytes: int = 1024 * 1024


@dataclass(frozen=True)
class LiveResult:
    url: str
    title: str
    snippet: str
    provider_id: str
    storable: bool = False
    license: str = ""
    lang: str = "und"
    published_at: str | None = None
    author: str | None = None
    content_level: Literal["metadata", "abstract", "full_text"] = "metadata"
    topics: tuple[str, ...] = ()
    doi: str | None = None
    source_name: str = ""


@dataclass
class ProviderBudget:
    calls_used: int = 0
    cost_cents_used: int = 0


class LiveSearchProvider(Protocol):
    provider_id: str

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]: ...


@dataclass
class MockProvider:
    provider_id: str = "mock-provider"
    results: list[LiveResult] = field(default_factory=list)
    fail_with: Exception | None = None
    sleep_seconds: float = 0.0
    calls: list[str] = field(default_factory=list)

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        self.calls.append(query)
        if self.sleep_seconds > timeout_seconds:
            raise TimeoutError("provider-timeout")
        if self.fail_with is not None:
            raise self.fail_with
        return list(self.results)


def _clean_text(raw: Any, *, max_len: int = 1024) -> str:
    if not isinstance(raw, str):
        return ""
    text = _HTML_TAG_RE.sub(" ", raw)
    text = _CTRL_RE.sub("", text)
    return " ".join(text.split())[:max_len]


def _reconstruct_abstract(inverted_index: Any) -> str:
    if not isinstance(inverted_index, dict) or not inverted_index:
        return ""
    positioned: list[tuple[int, str]] = []
    for word, positions in inverted_index.items():
        if not isinstance(word, str) or not isinstance(positions, list):
            continue
        for pos in positions:
            if isinstance(pos, int) and not isinstance(pos, bool) and 0 <= pos < 2000:
                positioned.append((pos, word))
    positioned.sort()
    return _clean_text(" ".join(word for _, word in positioned), max_len=4000)


def _safe_parse_xml(raw: bytes) -> ET.Element:
    text = raw.decode("utf-8-sig", errors="replace")
    if "\0" in text or _UNSAFE_XML_RE.search(text):
        raise ValueError("unsafe-xml")
    try:
        return ET.fromstring(text)
    except ET.ParseError as exc:
        raise ValueError("invalid-xml") from exc


def _default_transport(
    url: str, headers: dict[str, str], timeout_seconds: float, max_bytes: int
) -> tuple[int, str | None, bytes]:
    ua = headers.get("User-Agent") or os.getenv("SARCHU_USER_AGENT", DEFAULT_PROVIDER_UA)
    extra = {k: v for k, v in headers.items() if k.casefold() != "user-agent"}
    resp = safe_fetch(
        url,
        user_agent=ua,
        extra_headers=extra or None,
        limits=FetchLimits(
            max_redirects=3,
            max_compressed_bytes=max_bytes,
            max_decompressed_bytes=max_bytes,
            timeout_seconds=timeout_seconds,
            allowed_content_types=JSON_CONTENT_TYPES,
        ),
    )
    return resp.status, resp.content_type, resp.body


def _validate_results(raw_items: list[LiveResult], *, max_items: int = 20) -> list[LiveResult]:
    out: list[LiveResult] = []
    seen: set[str] = set()
    for item in raw_items:
        try:
            url = canonical(item.url)
        except ValueError:
            continue
        if url in seen:
            continue
        title = _clean_text(item.title, max_len=512)
        if not title:
            continue
        seen.add(url)
        lang = item.lang.strip().casefold() if isinstance(item.lang, str) else "und"
        if len(lang) < 2 or len(lang) > 3 or not lang.isascii() or not lang.isalpha():
            lang = "und"
        out.append(
            LiveResult(
                url=url,
                title=title,
                snippet=_clean_text(item.snippet, max_len=1500),
                provider_id=item.provider_id,
                storable=bool(item.storable),
                license=_clean_text(item.license, max_len=128),
                lang=lang,
                published_at=item.published_at,
                author=_clean_text(item.author, max_len=256) or None if item.author else None,
                content_level=item.content_level,
                topics=tuple(_clean_text(t, max_len=120) for t in item.topics[:12] if t),
                doi=item.doi,
                source_name=_clean_text(item.source_name or item.provider_id, max_len=64),
            )
        )
        if len(out) >= max_items:
            break
    return out


def _contact_email() -> str | None:
    val = os.getenv("SARCHU_CONTACT_EMAIL", "").strip()
    return val if val and "@" in val and "\n" not in val else None


def _user_agent() -> str:
    return os.getenv("SARCHU_USER_AGENT", DEFAULT_PROVIDER_UA)


class _BaseHTTPProvider:
    provider_id: str = "base"

    def __init__(
        self,
        *,
        transport: Transport = _default_transport,
        max_results: int = 8,
        max_bytes: int = 1024 * 1024,
    ) -> None:
        self._transport = transport
        self._max_results = max(1, min(int(max_results), 20))
        self._max_bytes = max(4096, int(max_bytes))

    def _get_bytes(
        self, url: str, *, timeout_seconds: float, extra_headers: dict[str, str] | None = None
    ) -> bytes:
        headers = {"User-Agent": _user_agent(), "Accept": "application/json, application/xml"}
        if extra_headers:
            headers.update(extra_headers)
        status, _, body = self._transport(url, headers, timeout_seconds, self._max_bytes)
        if status == 429:
            raise RuntimeError("rate-limited")
        if status < 200 or status >= 300:
            raise RuntimeError(f"http-{status}")
        return body

    def _get_json(
        self, url: str, *, timeout_seconds: float, extra_headers: dict[str, str] | None = None
    ) -> dict[str, Any]:
        body = self._get_bytes(url, timeout_seconds=timeout_seconds, extra_headers=extra_headers)
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("malformed-json") from exc
        if not isinstance(data, dict):
            raise ValueError("malformed-json")
        return data


class WikipediaProvider(_BaseHTTPProvider):
    """MediaWiki Action API connector (CC-BY-SA-4.0, supports multilingual editions)."""

    def __init__(
        self,
        *,
        lang: str = "en",
        transport: Transport = _default_transport,
        max_results: int = 8,
        max_bytes: int = 1024 * 1024,
    ) -> None:
        super().__init__(transport=transport, max_results=max_results, max_bytes=max_bytes)
        clean = lang.strip().casefold()
        if not re.fullmatch(r"[a-z]{2,3}", clean):
            raise ValueError("invalid-language")
        self.lang = clean
        self.provider_id = f"wikipedia:{clean}"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        params = urlencode(
            {
                "action": "query",
                "list": "search",
                "srsearch": query,
                "srlimit": self._max_results,
                "format": "json",
                "utf8": "1",
            }
        )
        url = f"https://{self.lang}.wikipedia.org/w/api.php?{params}"
        data = self._get_json(url, timeout_seconds=timeout_seconds)
        items = data.get("query", {}).get("search", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict) or not isinstance(entry.get("title"), str):
                continue
            title = entry["title"]
            page_url = f"https://{self.lang}.wikipedia.org/wiki/{title.replace(' ', '_')}"
            results.append(
                LiveResult(
                    url=page_url,
                    title=title,
                    snippet=_clean_text(entry.get("snippet", "")),
                    provider_id=self.provider_id,
                    storable=True,
                    license="CC-BY-SA-4.0",
                    lang=self.lang,
                    content_level="abstract" if entry.get("snippet") else "metadata",
                    source_name="wikipedia",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class WikidataProvider(_BaseHTTPProvider):
    """Wikidata entity search API (CC0-1.0, multilingual labels and descriptions)."""

    provider_id = "wikidata"

    def __init__(self, *, lang: str = "en", **kwargs: Any) -> None:
        super().__init__(**kwargs)
        clean = lang.strip().casefold()
        if not re.fullmatch(r"[a-z]{2,3}", clean):
            raise ValueError("invalid-language")
        self.lang = clean

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        params = urlencode(
            {
                "action": "wbsearchentities",
                "search": query,
                "language": self.lang,
                "limit": self._max_results,
                "format": "json",
            }
        )
        data = self._get_json(
            f"https://www.wikidata.org/w/api.php?{params}", timeout_seconds=timeout_seconds
        )
        items = data.get("search", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
                continue
            qid = entry["id"]
            label = str(entry.get("label") or qid)
            desc = str(entry.get("description") or "")
            results.append(
                LiveResult(
                    url=str(entry.get("concepturi") or f"https://www.wikidata.org/wiki/{qid}"),
                    title=label,
                    snippet=desc,
                    provider_id=self.provider_id,
                    storable=True,
                    license="CC0-1.0",
                    lang=self.lang,
                    content_level="abstract" if desc else "metadata",
                    source_name="wikidata",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class OpenAlexProvider(_BaseHTTPProvider):
    """OpenAlex scholarly API (CC0-1.0 metadata and reconstructed abstracts)."""

    provider_id = "openalex"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        q: dict[str, Any] = {"search": query, "per-page": self._max_results}
        email = _contact_email()
        if email:
            q["mailto"] = email
        data = self._get_json(
            f"https://api.openalex.org/works?{urlencode(q)}", timeout_seconds=timeout_seconds
        )
        items = data.get("results", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            title = str(entry.get("title") or entry.get("display_name") or "").strip()
            raw_doi = entry.get("doi")
            doi = (
                str(raw_doi).removeprefix("https://doi.org/") if isinstance(raw_doi, str) else None
            )
            url = str(entry.get("id") or (f"https://doi.org/{doi}" if doi else ""))
            abstract = _reconstruct_abstract(entry.get("abstract_inverted_index"))
            authors = [
                str(a.get("author", {}).get("display_name", ""))
                for a in (entry.get("authorships") or [])[:4]
                if isinstance(a, dict)
            ]
            topics = tuple(
                str(t.get("display_name", ""))
                for t in (entry.get("concepts") or [])[:5]
                if isinstance(t, dict) and t.get("display_name")
            )
            pub_date = entry.get("publication_date")
            pub_utc = (
                f"{pub_date}T00:00:00Z"
                if isinstance(pub_date, str) and len(pub_date) == 10
                else None
            )
            results.append(
                LiveResult(
                    url=url,
                    title=title,
                    snippet=abstract,
                    provider_id=self.provider_id,
                    storable=True,
                    license="CC0-1.0",
                    lang=str(entry.get("language") or "en")[:3].casefold(),
                    published_at=pub_utc,
                    author=", ".join(a for a in authors if a) or None,
                    content_level="abstract" if abstract else "metadata",
                    topics=topics,
                    doi=doi,
                    source_name="openalex",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class CrossrefProvider(_BaseHTTPProvider):
    """Crossref bibliographic metadata API (DOI/author/title metadata)."""

    provider_id = "crossref"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        q: dict[str, Any] = {"query": query, "rows": self._max_results}
        email = _contact_email()
        if email:
            q["mailto"] = email
        data = self._get_json(
            f"https://api.crossref.org/works?{urlencode(q)}", timeout_seconds=timeout_seconds
        )
        items = data.get("message", {}).get("items", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            titles = entry.get("title") or []
            title = str(titles[0]) if isinstance(titles, list) and titles else ""
            doi = str(entry["DOI"]) if isinstance(entry.get("DOI"), str) else None
            url = str(entry.get("URL") or (f"https://doi.org/{doi}" if doi else ""))
            abstract = _clean_text(entry.get("abstract", ""))
            authors = [
                f"{a.get('given', '')} {a.get('family', '')}".strip()
                for a in (entry.get("author") or [])[:4]
                if isinstance(a, dict)
            ]
            results.append(
                LiveResult(
                    url=url,
                    title=title,
                    snippet=abstract,
                    provider_id=self.provider_id,
                    storable=True,
                    license="crossref-metadata",
                    lang="en",
                    author=", ".join(a for a in authors if a) or None,
                    content_level="abstract" if abstract else "metadata",
                    doi=doi,
                    source_name="crossref",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class ArxivProvider(_BaseHTTPProvider):
    """arXiv Atom XML metadata/abstract API (safe XML parsing, rejects DTD/ENTITY)."""

    provider_id = "arxiv"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        params = urlencode(
            {"search_query": f"all:{query}", "start": 0, "max_results": self._max_results}
        )
        raw = self._get_bytes(
            f"https://export.arxiv.org/api/query?{params}", timeout_seconds=timeout_seconds
        )
        root = _safe_parse_xml(raw)
        ns = {"a": "http://www.w3.org/2005/Atom"}
        results: list[LiveResult] = []
        for entry in root.findall("a:entry", ns):
            url = (entry.findtext("a:id", default="", namespaces=ns) or "").strip()
            title = _clean_text(entry.findtext("a:title", default="", namespaces=ns))
            summary = _clean_text(entry.findtext("a:summary", default="", namespaces=ns))
            published = (
                entry.findtext("a:published", default="", namespaces=ns) or ""
            ).strip() or None
            authors = [
                _clean_text(a.findtext("a:name", default="", namespaces=ns))
                for a in entry.findall("a:author", ns)[:4]
            ]
            cats = tuple(
                str(c.attrib.get("term", ""))
                for c in entry.findall("a:category", ns)[:4]
                if c.attrib.get("term")
            )
            results.append(
                LiveResult(
                    url=url,
                    title=title,
                    snippet=summary,
                    provider_id=self.provider_id,
                    storable=True,
                    license="arXiv-metadata-terms",
                    lang="en",
                    published_at=published,
                    author=", ".join(a for a in authors if a) or None,
                    content_level="abstract" if summary else "metadata",
                    topics=cats,
                    source_name="arxiv",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class EuropePMCProvider(_BaseHTTPProvider):
    """Europe PMC open biomedical/scientific REST API."""

    provider_id = "europepmc"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        params = urlencode(
            {"query": query, "format": "json", "pageSize": self._max_results, "resultType": "core"}
        )
        data = self._get_json(
            f"https://www.ebi.ac.uk/europepmc/webservices/rest/search?{params}",
            timeout_seconds=timeout_seconds,
        )
        items = data.get("resultList", {}).get("result", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            title = str(entry.get("title") or "").strip()
            doi = str(entry["doi"]) if isinstance(entry.get("doi"), str) else None
            pmid = str(entry.get("id") or "").strip()
            source = str(entry.get("source") or "MED").strip()
            url = (
                f"https://doi.org/{doi}"
                if doi
                else f"https://europepmc.org/article/{source}/{pmid}"
            )
            abstract = _clean_text(entry.get("abstractText", ""))
            author = _clean_text(entry.get("authorString", "")) or None
            results.append(
                LiveResult(
                    url=url,
                    title=title,
                    snippet=abstract,
                    provider_id=self.provider_id,
                    storable=True,
                    license="open-metadata",
                    lang="en",
                    author=author,
                    content_level="abstract" if abstract else "metadata",
                    doi=doi,
                    source_name="europepmc",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class PubMedProvider(_BaseHTTPProvider):
    """NCBI PubMed E-utilities connector (optional NCBI_API_KEY from environment)."""

    provider_id = "pubmed"

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        key = os.getenv("NCBI_API_KEY", "").strip()
        s_params: dict[str, Any] = {
            "db": "pubmed",
            "term": query,
            "retmax": self._max_results,
            "retmode": "json",
        }
        if key:
            s_params["api_key"] = key
        search_data = self._get_json(
            f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi?{urlencode(s_params)}",
            timeout_seconds=timeout_seconds,
        )
        ids = search_data.get("esearchresult", {}).get("idlist", [])
        if not isinstance(ids, list) or not ids:
            return []
        clean_ids = [str(i) for i in ids[: self._max_results] if str(i).isdecimal()]
        if not clean_ids:
            return []
        sum_params: dict[str, Any] = {
            "db": "pubmed",
            "id": ",".join(clean_ids),
            "retmode": "json",
        }
        if key:
            sum_params["api_key"] = key
        summary = self._get_json(
            f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi?{urlencode(sum_params)}",
            timeout_seconds=timeout_seconds,
        )
        result_map = summary.get("result", {})
        if not isinstance(result_map, dict):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for pmid in clean_ids:
            rec = result_map.get(pmid)
            if not isinstance(rec, dict):
                continue
            title = str(rec.get("title") or "").strip()
            authors = [
                str(a.get("name", ""))
                for a in (rec.get("authors") or [])[:4]
                if isinstance(a, dict)
            ]
            results.append(
                LiveResult(
                    url=f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/",
                    title=title,
                    snippet=_clean_text(rec.get("source", "")),
                    provider_id=self.provider_id,
                    storable=True,
                    license="public-metadata",
                    lang="en",
                    author=", ".join(a for a in authors if a) or None,
                    content_level="metadata",
                    source_name="pubmed",
                )
            )
        return _validate_results(results, max_items=self._max_results)


class BraveSearchProvider(_BaseHTTPProvider):
    """Optional Brave Search API connector (requires BRAVE_SEARCH_API_KEY; live-only, no storage)."""

    provider_id = "brave"

    def __init__(self, *, api_key: str | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._api_key = api_key if api_key is not None else os.getenv("BRAVE_SEARCH_API_KEY", "")

    def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
        if not self._api_key.strip():
            raise RuntimeError("missing-api-key")
        params = urlencode({"q": query, "count": self._max_results})
        data = self._get_json(
            f"https://api.search.brave.com/res/v1/web/search?{params}",
            timeout_seconds=timeout_seconds,
            extra_headers={"X-Subscription-Token": self._api_key.strip()},
        )
        items = data.get("web", {}).get("results", [])
        if not isinstance(items, list):
            raise ValueError("malformed-json")
        results: list[LiveResult] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            results.append(
                LiveResult(
                    url=str(entry.get("url") or ""),
                    title=str(entry.get("title") or ""),
                    snippet=_clean_text(entry.get("description", "")),
                    provider_id=self.provider_id,
                    # Standard Brave API terms prohibit permanent storage/indexing.
                    storable=False,
                    license="brave-live-only",
                    lang="und",
                    content_level="metadata",
                    source_name="brave",
                )
            )
        return _validate_results(results, max_items=self._max_results)


def disclose_request(query: str, policy: ProviderPolicy) -> dict:
    """Describe exactly what would leave the machine before any live call occurs."""
    return {
        "provider_id": policy.provider_id,
        "endpoint": policy.endpoint_label,
        "query_bytes": len(query.encode("utf-8")),
        "estimated_cost_cents": policy.cost_per_call_cents,
        "allow_storage": policy.allow_storage,
    }


def _cache_key(provider_id: str, query: str) -> str:
    return hashlib.sha256(f"{provider_id}\0{query.strip()}".encode()).hexdigest()


def _serialize_results(items: list[LiveResult]) -> str:
    return json.dumps(
        [
            {
                "url": r.url,
                "title": r.title,
                "snippet": r.snippet,
                "provider_id": r.provider_id,
                "storable": r.storable,
                "license": r.license,
                "lang": r.lang,
                "published_at": r.published_at,
                "author": r.author,
                "content_level": r.content_level,
                "topics": list(r.topics),
                "doi": r.doi,
                "source_name": r.source_name,
            }
            for r in items
        ],
        ensure_ascii=False,
    )


def _deserialize_results(raw: str) -> list[LiveResult]:
    data = json.loads(raw)
    if not isinstance(data, list):
        return []
    out: list[LiveResult] = []
    for entry in data:
        if not isinstance(entry, dict):
            continue
        level = entry.get("content_level", "metadata")
        if level not in ("metadata", "abstract", "full_text"):
            level = "metadata"
        out.append(
            LiveResult(
                url=str(entry.get("url", "")),
                title=str(entry.get("title", "")),
                snippet=str(entry.get("snippet", "")),
                provider_id=str(entry.get("provider_id", "")),
                storable=bool(entry.get("storable", False)),
                license=str(entry.get("license", "")),
                lang=str(entry.get("lang", "und")),
                published_at=entry.get("published_at"),
                author=entry.get("author"),
                content_level=level,
                topics=tuple(str(t) for t in entry.get("topics", [])),
                doi=entry.get("doi"),
                source_name=str(entry.get("source_name", "")),
            )
        )
    return _validate_results(out)


class ResilientProviderRunner:
    """Adds rate limiting, retries+jitter, circuit breaker, quotas, cache and health tracking."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.time,
        sleeper: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
        connectivity: ConnectivityManager | None = None,
    ) -> None:
        self._clock = clock
        self._sleeper = sleeper
        self._rng = rng or random.Random(0)
        self._connectivity = connectivity
        self._lock = threading.Lock()
        self._last_call_at: dict[str, float] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    def _load_health(
        self, db: sqlite3.Connection | None, provider_id: str, day: str
    ) -> dict[str, Any]:
        if db is None:
            return {
                "day": day,
                "calls_used": 0,
                "cost_cents_used": 0,
                "consecutive_failures": 0,
                "circuit_open_until": 0.0,
                "last_success_at": None,
                "last_error": "",
                "last_status": "unknown",
            }
        row = db.execute(
            "SELECT * FROM provider_health WHERE provider_id=?", (provider_id,)
        ).fetchone()
        if row is None:
            return {
                "day": day,
                "calls_used": 0,
                "cost_cents_used": 0,
                "consecutive_failures": 0,
                "circuit_open_until": 0.0,
                "last_success_at": None,
                "last_error": "",
                "last_status": "unknown",
            }
        data = dict(row)
        if data["day"] != day:
            data["day"] = day
            data["calls_used"] = 0
            data["cost_cents_used"] = 0
        return data

    def _save_health_status(
        self,
        db: sqlite3.Connection | None,
        provider_id: str,
        day: str,
        *,
        succeeded: bool,
        ts: float,
        last_error: str,
        last_status: str,
        circuit_failure_threshold: int,
        circuit_cooldown_seconds: float,
    ) -> None:
        """Update health & circuit breaker WITHOUT clobbering concurrent quota counters."""
        if db is None:
            return
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT consecutive_failures FROM provider_health WHERE provider_id=?",
                    (provider_id,),
                ).fetchone()
                if succeeded:
                    failures = 0
                    open_until = 0.0
                    success_at: float | None = ts
                else:
                    failures = (int(row[0]) if row else 0) + 1
                    open_until = (
                        ts + circuit_cooldown_seconds
                        if failures >= circuit_failure_threshold
                        else 0.0
                    )
                    success_at = None
                db.execute(
                    """INSERT INTO provider_health(
                         provider_id, day, calls_used, cost_cents_used, consecutive_failures,
                         circuit_open_until, last_success_at, last_error, last_status
                       ) VALUES(?, ?, 0, 0, ?, ?, ?, ?, ?)
                       ON CONFLICT(provider_id) DO UPDATE SET
                         consecutive_failures=excluded.consecutive_failures,
                         circuit_open_until=excluded.circuit_open_until,
                         last_success_at=COALESCE(excluded.last_success_at, provider_health.last_success_at),
                         last_error=excluded.last_error,
                         last_status=excluded.last_status""",
                    (
                        provider_id,
                        day,
                        failures,
                        open_until,
                        success_at,
                        str(last_error)[:128],
                        str(last_status)[:32],
                    ),
                )
        except sqlite3.Error:
            # Post-call telemetry must never erase local/live results; quota was already reserved.
            return

    def _reserve_attempt(
        self,
        db: sqlite3.Connection | None,
        policy: ProviderPolicy,
        budget: ProviderBudget | None,
        day: str,
        ts: float,
    ) -> str | None:
        """Atomically check circuit & reserve 1 call + cost BEFORE network I/O.

        Returns None when reserved, or a degraded error code to abort immediately.
        A temporary ProviderBudget can only be STRICTER than persistent SQLite usage.
        """
        if db is None:
            b_calls = budget.calls_used if budget is not None else 0
            b_cost = budget.cost_cents_used if budget is not None else 0
            if b_calls >= policy.daily_call_limit:
                return "live-quota-exhausted"
            if b_cost + policy.cost_per_call_cents > policy.daily_cost_cents_limit:
                return "live-cost-cap"
            if budget is not None:
                budget.calls_used += 1
                budget.cost_cents_used += policy.cost_per_call_cents
            return None

        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT day, calls_used, cost_cents_used, circuit_open_until "
                    "FROM provider_health WHERE provider_id=?",
                    (policy.provider_id,),
                ).fetchone()
                if row is not None and float(row["circuit_open_until"]) > ts:
                    return "circuit-open"
                if row is not None and str(row["day"]) == day:
                    p_calls = int(row["calls_used"])
                    p_cost = int(row["cost_cents_used"])
                else:
                    p_calls = 0
                    p_cost = 0
                b_calls = budget.calls_used if budget is not None else 0
                b_cost = budget.cost_cents_used if budget is not None else 0
                eff_calls = max(p_calls, b_calls)
                eff_cost = max(p_cost, b_cost)
                if policy.provider_id.casefold() == "brave" and policy.cost_per_call_cents <= 0:
                    return "live-cost-unknown"
                if eff_calls >= policy.daily_call_limit:
                    return "live-quota-exhausted"
                if eff_cost + policy.cost_per_call_cents > policy.daily_cost_cents_limit:
                    return "live-cost-cap"
                new_calls = p_calls + 1
                new_cost = p_cost + policy.cost_per_call_cents
                db.execute(
                    """INSERT INTO provider_health(
                         provider_id, day, calls_used, cost_cents_used, consecutive_failures,
                         circuit_open_until, last_success_at, last_error, last_status
                       ) VALUES(?, ?, ?, ?, 0, 0.0, NULL, '', 'reserved')
                       ON CONFLICT(provider_id) DO UPDATE SET
                         day=excluded.day,
                         calls_used=excluded.calls_used,
                         cost_cents_used=excluded.cost_cents_used""",
                    (policy.provider_id, day, new_calls, new_cost),
                )
        except sqlite3.Error:
            return "quota-store-unavailable"

        if budget is not None:
            budget.calls_used += 1
            budget.cost_cents_used += policy.cost_per_call_cents
        return None

    def execute(
        self,
        query: str,
        *,
        consent: bool,
        provider: LiveSearchProvider,
        policy: ProviderPolicy,
        budget: ProviderBudget | None = None,
        local_urls: set[str] | None = None,
        db: sqlite3.Connection | None = None,
        quota_db_path: Path | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        ts = self._clock() if now is None else float(now)
        day = utc_day(ts)
        disclosure = disclose_request(query, policy)
        if not policy.enabled:
            return {
                "mode": "local",
                "live_items": [],
                "degraded": ["live-disabled"],
                "cached": False,
                "disclosure": disclosure,
            }
        if not consent:
            return {
                "mode": "consent-required",
                "live_items": [],
                "degraded": ["consent-required"],
                "cached": False,
                "disclosure": disclosure,
            }
        if self._connectivity is not None and not self._connectivity.allow_request(
            policy.provider_id, now=ts
        ):
            return {
                "mode": "local",
                "live_items": [],
                "degraded": ["provider-offline"],
                "cached": False,
                "disclosure": disclosure,
            }

        def _with_quota_db(fn: Callable[[sqlite3.Connection | None], Any]) -> Any:
            if quota_db_path is not None:
                try:
                    with database(quota_db_path, write=True) as wdb:
                        return fn(wdb)
                except (sqlite3.Error, OSError, ValueError):
                    return fn(None) if db is not None else "quota-store-unavailable"
            return fn(db)

        health_read = self._load_health(db, policy.provider_id, day)
        if float(health_read["circuit_open_until"]) > ts:
            return {
                "mode": "local",
                "live_items": [],
                "degraded": ["circuit-open"],
                "cached": False,
                "disclosure": disclosure,
            }

        # Check persistent local cache strictly when policy allows storage.
        ckey = _cache_key(policy.provider_id, query)
        if db is not None and policy.allow_storage and policy.cache_ttl_seconds > 0:
            try:
                cached_row = db.execute(
                    "SELECT payload, expires_at FROM provider_cache WHERE cache_key=?", (ckey,)
                ).fetchone()
            except sqlite3.Error:
                cached_row = None
            if cached_row is not None and float(cached_row["expires_at"]) > ts:
                self.cache_hits += 1
                cached_items = _deserialize_results(str(cached_row["payload"]))
                return self._format_output(
                    cached_items, policy, local_urls or set(), disclosure, True
                )
            self.cache_misses += 1

        raw_items: list[LiveResult] | None = None
        last_error = ""
        last_degraded = "live-provider-failed"
        attempts = max(1, policy.max_retries + 1)
        made_any_call = False
        for attempt in range(attempts):
            # Reserve quota + cost atomically BEFORE EVERY attempt (including retries).
            if quota_db_path is not None:
                try:
                    with database(quota_db_path, write=True) as wdb:
                        denial = self._reserve_attempt(wdb, policy, budget, day, ts)
                except (sqlite3.Error, OSError, ValueError):
                    denial = "quota-store-unavailable"
            else:
                denial = self._reserve_attempt(db, policy, budget, day, ts)
            if denial is not None:
                if not made_any_call:
                    return {
                        "mode": "local",
                        "live_items": [],
                        "degraded": [denial],
                        "cached": False,
                        "disclosure": disclosure,
                    }
                break

            # Rate limiting (per provider minimum interval) ONLY after quota is reserved.
            with self._lock:
                last = self._last_call_at.get(policy.provider_id, 0.0)
                wait = (last + policy.min_interval_seconds) - ts
                if wait > 0 and math.isfinite(wait):
                    self._sleeper(min(wait, policy.timeout_seconds))
                self._last_call_at[policy.provider_id] = self._clock() if now is None else ts

            made_any_call = True
            started = time.monotonic()
            try:
                raw_items = provider.search(query, timeout_seconds=policy.timeout_seconds)
                if time.monotonic() - started > policy.timeout_seconds:
                    raise TimeoutError("provider-timeout")
                last_error = ""
                break
            except TimeoutError:
                last_error = "timeout"
                last_degraded = "live-timeout"
            except FetchError as exc:
                last_error = exc.reason
                last_degraded = (
                    "live-fetch-blocked" if "ip" in exc.reason else "live-provider-failed"
                )
                break
            except RuntimeError as exc:
                msg = str(exc)
                if msg == "missing-api-key":
                    last_error = "missing-api-key"
                    last_degraded = "missing-api-key"
                    break
                last_error = msg[:64]
                last_degraded = (
                    "live-rate-limited" if msg == "rate-limited" else "live-provider-failed"
                )
            except Exception as exc:
                last_error = type(exc).__name__
                last_degraded = "live-provider-failed"
            if attempt + 1 < attempts:
                backoff = policy.base_backoff_seconds * (2**attempt)
                jitter = self._rng.uniform(0.0, backoff * 0.5)
                self._sleeper(backoff + jitter)

        if raw_items is None:
            _with_quota_db(
                lambda wdb: self._save_health_status(
                    wdb,
                    policy.provider_id,
                    day,
                    succeeded=False,
                    ts=ts,
                    last_error=last_error,
                    last_status=last_degraded,
                    circuit_failure_threshold=policy.circuit_failure_threshold,
                    circuit_cooldown_seconds=policy.circuit_cooldown_seconds,
                )
            )
            if self._connectivity is not None:
                self._connectivity.record_failure(policy.provider_id, error=last_error, now=ts)
            return {
                "mode": "local",
                "live_items": [],
                "degraded": [last_degraded],
                "cached": False,
                "disclosure": disclosure,
            }

        validated = _validate_results(raw_items)
        _with_quota_db(
            lambda wdb: self._save_health_status(
                wdb,
                policy.provider_id,
                day,
                succeeded=True,
                ts=ts,
                last_error="",
                last_status="ok",
                circuit_failure_threshold=policy.circuit_failure_threshold,
                circuit_cooldown_seconds=policy.circuit_cooldown_seconds,
            )
        )
        if self._connectivity is not None:
            self._connectivity.record_success(policy.provider_id, now=ts)

        # Store in provider_cache STRICTLY when policy AND every cached item permit storage.
        storable_items = [item for item in validated if policy.allow_storage and item.storable]
        if policy.allow_storage and policy.cache_ttl_seconds > 0 and storable_items:

            def _write_cache(wdb: sqlite3.Connection | None) -> None:
                if wdb is None:
                    return
                try:
                    with wdb:
                        wdb.execute(
                            """INSERT OR REPLACE INTO provider_cache(
                                 cache_key, provider_id, payload, expires_at, created_at
                               ) VALUES(?, ?, ?, ?, ?)""",
                            (
                                ckey,
                                policy.provider_id,
                                _serialize_results(storable_items),
                                ts + policy.cache_ttl_seconds,
                                ts,
                            ),
                        )
                except sqlite3.Error:
                    return

            _with_quota_db(_write_cache)
        return self._format_output(validated, policy, local_urls or set(), disclosure, False)

    @staticmethod
    def _format_output(
        items: list[LiveResult],
        policy: ProviderPolicy,
        local_urls: set[str],
        disclosure: dict[str, Any],
        cached: bool,
    ) -> dict[str, Any]:
        local_canon: set[str] = set()
        for u in local_urls:
            try:
                local_canon.add(canonical(u))
            except ValueError:
                pass
        live_items: list[dict[str, Any]] = []
        seen: set[str] = set()
        for item in items:
            if item.url in local_canon or item.url in seen:
                continue
            seen.add(item.url)
            live_items.append(
                {
                    "url": item.url,
                    "title": item.title,
                    "snippet": item.snippet,
                    "provider_id": item.provider_id,
                    "source_name": item.source_name or item.provider_id,
                    "origin_mode": "live",
                    "storable": bool(policy.allow_storage and item.storable),
                    "license": item.license,
                    "lang": item.lang,
                    "published_at": item.published_at,
                    "author": item.author,
                    "content_level": item.content_level,
                    "topics": list(item.topics),
                    "doi": item.doi,
                }
            )
        return {
            "mode": "live-supplement",
            "live_items": live_items,
            "degraded": [],
            "cached": cached,
            "disclosure": disclosure,
        }


def run_live_search(
    query: str,
    *,
    consent: bool,
    provider: LiveSearchProvider,
    policy: ProviderPolicy,
    budget: ProviderBudget,
    local_urls: set[str],
) -> dict:
    """Backward-compatible single-call live query helper without retries or caching."""
    disclosure = disclose_request(query, policy)
    if not policy.enabled:
        return {
            "mode": "local",
            "live_items": [],
            "degraded": ["live-disabled"],
            "disclosure": disclosure,
        }
    if not consent:
        return {
            "mode": "consent-required",
            "live_items": [],
            "degraded": ["consent-required"],
            "disclosure": disclosure,
        }
    if budget.calls_used >= policy.daily_call_limit:
        return {
            "mode": "local",
            "live_items": [],
            "degraded": ["live-quota-exhausted"],
            "disclosure": disclosure,
        }
    if budget.cost_cents_used + policy.cost_per_call_cents > policy.daily_cost_cents_limit:
        return {
            "mode": "local",
            "live_items": [],
            "degraded": ["live-cost-cap"],
            "disclosure": disclosure,
        }

    started = time.monotonic()
    budget.calls_used += 1
    budget.cost_cents_used += policy.cost_per_call_cents
    try:
        raw_items = provider.search(query, timeout_seconds=policy.timeout_seconds)
        if time.monotonic() - started > policy.timeout_seconds:
            raise TimeoutError("provider-timeout")
    except TimeoutError:
        return {
            "mode": "local",
            "live_items": [],
            "degraded": ["live-timeout"],
            "disclosure": disclosure,
        }
    except Exception:
        return {
            "mode": "local",
            "live_items": [],
            "degraded": ["live-provider-failed"],
            "disclosure": disclosure,
        }

    validated = _validate_results(raw_items)
    res = ResilientProviderRunner._format_output(validated, policy, local_urls, disclosure, False)
    res.pop("cached", None)
    return res


@dataclass(frozen=True)
class OnlineConfig:
    """Explicit server-side administrator policy for external providers (OFF by default)."""

    enabled: bool = False
    provider_ids: tuple[str, ...] = ()
    daily_call_limit: int = 50
    daily_cost_cents_limit: int = 0
    brave_cost_cents: int | None = None
    timeout_seconds: float = 5.0
    allow_storage: bool = False
    persist_index: bool = False
    allow_record_gaps: bool = False
    max_retries: int = 1
    cache_ttl_seconds: float = 300.0
    providers_override: tuple[tuple[LiveSearchProvider, ProviderPolicy], ...] | None = None


def _env_bool(name: str) -> bool:
    return os.getenv(name, "").strip().casefold() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
    except ValueError:
        return default
    return max(minimum, min(maximum, val))


def load_online_config_from_env() -> OnlineConfig:
    """Load explicit admin online configuration from environment (disabled by default)."""
    if not _env_bool("SARCHU_ONLINE_ENABLED"):
        return OnlineConfig(enabled=False)
    raw_ids = [
        tok.strip().casefold()
        for tok in os.getenv("SARCHU_ONLINE_PROVIDERS", "").split(",")
        if tok.strip()
    ]
    allow_storage = _env_bool("SARCHU_ONLINE_ALLOW_STORAGE")
    persist_index = allow_storage and _env_bool("SARCHU_ONLINE_PERSIST_INDEX")
    allow_record_gaps = _env_bool("SARCHU_ONLINE_RECORD_GAPS")
    raw_brave_cost = os.getenv("SARCHU_BRAVE_COST_CENTS", "").strip()
    brave_cost: int | None = None
    if raw_brave_cost.isdecimal() and int(raw_brave_cost) > 0:
        brave_cost = min(10000, int(raw_brave_cost))
    return OnlineConfig(
        enabled=bool(raw_ids),
        provider_ids=tuple(dict.fromkeys(raw_ids)),
        daily_call_limit=_env_int("SARCHU_ONLINE_DAILY_CALL_LIMIT", 50, minimum=1, maximum=10000),
        daily_cost_cents_limit=_env_int(
            "SARCHU_ONLINE_DAILY_COST_CENTS_LIMIT", 0, minimum=0, maximum=100000
        ),
        brave_cost_cents=brave_cost,
        allow_storage=allow_storage,
        persist_index=persist_index,
        allow_record_gaps=allow_record_gaps,
    )


def build_online_providers(
    config: OnlineConfig,
) -> list[tuple[LiveSearchProvider, ProviderPolicy]]:
    """Construct allowlisted provider connectors from explicit admin config."""
    if not config.enabled:
        return []
    if config.providers_override is not None:
        return list(config.providers_override)
    built: list[tuple[LiveSearchProvider, ProviderPolicy]] = []
    for raw_id in config.provider_ids:
        pid = raw_id.strip().casefold()
        prov: LiveSearchProvider | None = None
        endpoint = ""
        storage_ok = False
        cost_cents = 0
        if pid.startswith("wikipedia:"):
            lang = pid.split(":", 1)[1]
            if re.fullmatch(r"[a-z]{2,3}", lang):
                prov = WikipediaProvider(lang=lang)
                endpoint = f"https://{lang}.wikipedia.org/w/api.php"
                storage_ok = True
        elif pid == "wikidata":
            prov = WikidataProvider()
            endpoint = "https://www.wikidata.org/w/api.php"
            storage_ok = True
        elif pid == "openalex":
            prov = OpenAlexProvider()
            endpoint = "https://api.openalex.org/works"
            storage_ok = True
        elif pid == "crossref":
            prov = CrossrefProvider()
            endpoint = "https://api.crossref.org/works"
            storage_ok = True
        elif pid == "arxiv":
            prov = ArxivProvider()
            endpoint = "https://export.arxiv.org/api/query"
            storage_ok = True
        elif pid == "europepmc":
            prov = EuropePMCProvider()
            endpoint = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
            storage_ok = True
        elif pid == "pubmed":
            prov = PubMedProvider()
            endpoint = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
            storage_ok = True
        elif pid == "brave" and os.getenv("BRAVE_SEARCH_API_KEY", "").strip():
            # Never enable paid Brave without explicit per-call price and sufficient budget.
            if (
                config.brave_cost_cents is None
                or config.brave_cost_cents <= 0
                or config.daily_cost_cents_limit < config.brave_cost_cents
            ):
                continue
            prov = BraveSearchProvider()
            endpoint = "https://api.search.brave.com/res/v1/web/search"
            storage_ok = False
            cost_cents = config.brave_cost_cents
        if prov is None:
            continue
        policy = ProviderPolicy(
            provider_id=prov.provider_id,
            endpoint_label=endpoint,
            enabled=True,
            daily_call_limit=config.daily_call_limit,
            daily_cost_cents_limit=config.daily_cost_cents_limit,
            cost_per_call_cents=cost_cents,
            timeout_seconds=config.timeout_seconds,
            allow_storage=bool(config.allow_storage and storage_ok),
            max_retries=config.max_retries,
            cache_ttl_seconds=config.cache_ttl_seconds,
        )
        built.append((prov, policy))
    return built
