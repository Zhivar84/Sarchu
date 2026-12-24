"""Autonomous source registry covering 12 domains and 9+ initial languages (Phase 5).

Discovery NEVER grants crawl permission: newly discovered or seeded domains enter
`discovered_sources` with status='unverified' and `sources.allow_crawl=0` until an
operator explicitly approves license terms, contact User-Agent and daily quotas.

Tokenization notes for initial languages (fa, en, ar, de, fr, es, ru, tr, zh):
- fa, en, ar, de, fr, es, ru work directly with SQLite FTS5 `unicode61 remove_diacritics 2`
  plus `text.normalize` (Persian/Arabic folding, ZWNJ and technical token rules).
- tr (Turkish) needs locale-aware dotted/dotless I folding and suffix analysis in a future
  normalizer v3 for optimal recall.
- zh (Chinese) and other unspaced CJK scripts need bigram indexing or an optional CJK
  segmenter plugin; exact Han substrings only partially match under `unicode61`.
"""

import sqlite3
from dataclasses import dataclass
from typing import Any, Literal

from .policy import SourcePolicy, set_source_policy
from .store import origin_of

DomainCategory = Literal[
    "science",
    "mathematics",
    "computer_science",
    "engineering",
    "history",
    "geography",
    "literature",
    "culture",
    "technology",
    "education",
    "documentation",
    "general",
]

INITIAL_DOMAINS: tuple[DomainCategory, ...] = (
    "science",
    "mathematics",
    "computer_science",
    "engineering",
    "history",
    "geography",
    "literature",
    "culture",
    "technology",
    "education",
    "documentation",
    "general",
)

INITIAL_LANGUAGES: tuple[str, ...] = ("fa", "en", "ar", "de", "fr", "es", "ru", "tr", "zh")

TOKENIZATION_NOTES: dict[str, str] = {
    "fa": "unicode61 + Persian/Arabic folding, digits, ZWNJ and technical token mapping",
    "en": "unicode61 case-folded English with technical token mapping",
    "ar": "unicode61 remove_diacritics 2 + Arabic letter/digit normalization",
    "de": "unicode61 Latin script (compound splitting not yet enabled)",
    "fr": "unicode61 remove_diacritics 2 for accented Latin script",
    "es": "unicode61 remove_diacritics 2 for Spanish Latin script",
    "ru": "unicode61 Cyrillic script (morphological stemming not yet enabled)",
    "tr": "limited: Turkish dotless/dotted I folding and agglutinative stemming need normalizer v3",
    "zh": "limited: unspaced CJK requires bigram projection or optional segmenter plugin",
}


@dataclass(frozen=True)
class SeedSource:
    origin: str
    category: DomainCategory
    lang: str
    license_hint: str
    notes: str = ""


DEFAULT_OPEN_SEEDS: tuple[SeedSource, ...] = (
    SeedSource("https://api.openalex.org", "science", "en", "CC0-1.0", "Open scholarly works API"),
    SeedSource("https://export.arxiv.org", "mathematics", "en", "arXiv-terms", "Preprint Atom API"),
    SeedSource("https://api.crossref.org", "science", "en", "public-metadata", "DOI metadata API"),
    SeedSource("https://www.ebi.ac.uk", "science", "en", "open-metadata", "Europe PMC REST API"),
    SeedSource(
        "https://eutils.ncbi.nlm.nih.gov", "science", "en", "public-metadata", "PubMed E-utilities"
    ),
    SeedSource(
        "https://docs.python.org", "computer_science", "en", "PSF-2.0", "Official Python docs"
    ),
    SeedSource(
        "https://developer.mozilla.org", "technology", "en", "CC-BY-SA-2.5+", "Web engineering docs"
    ),
    SeedSource(
        "https://www.gutenberg.org", "literature", "en", "public-domain", "Book catalog metadata"
    ),
    SeedSource("https://www.wikidata.org", "general", "en", "CC0-1.0", "Multilingual entities"),
    SeedSource("https://en.wikipedia.org", "general", "en", "CC-BY-SA-4.0", "General encyclopedia"),
    SeedSource("https://fa.wikipedia.org", "general", "fa", "CC-BY-SA-4.0", "Persian encyclopedia"),
    SeedSource("https://ar.wikipedia.org", "history", "ar", "CC-BY-SA-4.0", "Arabic encyclopedia"),
    SeedSource("https://de.wikipedia.org", "engineering", "de", "CC-BY-SA-4.0", "German wiki"),
    SeedSource("https://fr.wikipedia.org", "culture", "fr", "CC-BY-SA-4.0", "French wiki"),
    SeedSource("https://es.wikipedia.org", "geography", "es", "CC-BY-SA-4.0", "Spanish wiki"),
    SeedSource("https://ru.wikipedia.org", "mathematics", "ru", "CC-BY-SA-4.0", "Russian wiki"),
    SeedSource("https://tr.wikipedia.org", "education", "tr", "CC-BY-SA-4.0", "Turkish wiki"),
    SeedSource(
        "https://zh.wikipedia.org",
        "documentation",
        "zh",
        "CC-BY-SA-4.0",
        "Chinese wiki (CJK tokenizer limit)",
    ),
)


def register_discovered_source(
    db: sqlite3.Connection,
    url_or_origin: str,
    *,
    category: str = "general",
    lang: str = "und",
    license_hint: str = "",
    discovered_from: str = "",
    notes: str = "",
) -> bool:
    """Register a newly discovered origin strictly as 'unverified' (never enables crawling)."""
    origin = origin_of(url_or_origin)
    cat = category.strip().casefold() or "general"
    clean_lang = lang.strip().casefold() or "und"
    if (
        len(clean_lang) < 2
        or len(clean_lang) > 3
        or not clean_lang.isascii()
        or not clean_lang.isalpha()
    ):
        clean_lang = "und"
    with db:
        db.execute("INSERT OR IGNORE INTO sources(origin) VALUES(?)", (origin,))
        cur = db.execute(
            """INSERT OR IGNORE INTO discovered_sources(
                 origin, domain_category, lang, status, license_hint, discovered_from,
                 discovered_at, notes
               ) VALUES(?, ?, ?, 'unverified', ?, ?, datetime('now'), ?)""",
            (
                origin,
                cat[:64],
                clean_lang,
                license_hint.strip()[:128],
                discovered_from.strip()[:256],
                notes.strip()[:512],
            ),
        )
        return cur.rowcount == 1


def seed_default_sources(db: sqlite3.Connection) -> int:
    """Insert curated open-license seed origins strictly with status='unverified'."""
    added = 0
    for seed in DEFAULT_OPEN_SEEDS:
        if register_discovered_source(
            db,
            seed.origin,
            category=seed.category,
            lang=seed.lang,
            license_hint=seed.license_hint,
            discovered_from="default-seed-registry",
            notes=seed.notes,
        ):
            added += 1
    return added


def list_sources(
    db: sqlite3.Connection,
    *,
    status: str | None = None,
    category: str | None = None,
    lang: str | None = None,
) -> list[dict[str, Any]]:
    conds: list[str] = []
    params: list[Any] = []
    if status is not None:
        if status not in ("unverified", "approved", "denied"):
            raise ValueError("invalid-source-status")
        conds.append("d.status=?")
        params.append(status)
    if category is not None:
        conds.append("d.domain_category=?")
        params.append(category.strip().casefold())
    if lang is not None:
        conds.append("d.lang=?")
        params.append(lang.strip().casefold())
    where = f"WHERE {' AND '.join(conds)}" if conds else ""
    rows = db.execute(
        f"""SELECT d.origin, d.domain_category, d.lang, d.status, d.license_hint,
                   d.discovered_from, d.discovered_at, d.notes,
                   COALESCE(s.allow_crawl, 0) AS allow_crawl,
                   COALESCE(s.license_decision, 'undecided') AS license_decision,
                   COALESCE(s.daily_request_limit, 0) AS daily_request_limit,
                   COALESCE(s.daily_byte_limit, 0) AS daily_byte_limit,
                   COALESCE(s.min_interval_seconds, 5.0) AS min_interval_seconds,
                   COALESCE(s.paused, 0) AS paused
            FROM discovered_sources d
            LEFT JOIN sources s ON s.origin=d.origin
            {where}
            ORDER BY d.domain_category, d.origin""",
        params,
    ).fetchall()
    return [dict(r) for r in rows]


def approve_source(
    db: sqlite3.Connection,
    url_or_origin: str,
    *,
    license_label: str,
    daily_request_limit: int,
    daily_byte_limit: int,
    min_interval_seconds: float = 5.0,
    robots_ttl_seconds: int = 86400,
    notes: str = "",
) -> dict[str, Any]:
    """Explicit operator approval enabling crawl policy for a vetted open-license origin."""
    if not license_label.strip() or "\0" in license_label:
        raise ValueError("invalid-license")
    if daily_request_limit < 1 or daily_byte_limit < 1024:
        raise ValueError("invalid-quota")
    origin = origin_of(url_or_origin)
    register_discovered_source(db, origin, license_hint=license_label, discovered_from="operator")
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=daily_request_limit,
            daily_byte_limit=daily_byte_limit,
            min_interval_seconds=min_interval_seconds,
            robots_ttl_seconds=robots_ttl_seconds,
            policy_note=f"{license_label.strip()} {notes.strip()}".strip()[:256],
        ),
    )
    with db:
        db.execute(
            """UPDATE discovered_sources
               SET status='approved', license_hint=?, notes=CASE WHEN ? != '' THEN ? ELSE notes END
               WHERE origin=?""",
            (license_label.strip()[:128], notes.strip(), notes.strip()[:512], origin),
        )
    return {
        "origin": origin,
        "status": "approved",
        "license": license_label.strip(),
        "daily_request_limit": daily_request_limit,
        "daily_byte_limit": daily_byte_limit,
    }


def deny_source(
    db: sqlite3.Connection,
    url_or_origin: str,
    *,
    reason: str = "operator-denied",
) -> dict[str, Any]:
    """Explicitly deny crawling for an origin while keeping any existing record metadata clear."""
    origin = origin_of(url_or_origin)
    register_discovered_source(db, origin, discovered_from="operator")
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=False,
            license_decision="denied",
            daily_request_limit=0,
            daily_byte_limit=0,
            policy_note=reason.strip()[:256],
        ),
    )
    with db:
        db.execute(
            "UPDATE discovered_sources SET status='denied', notes=? WHERE origin=?",
            (reason.strip()[:512], origin),
        )
    return {"origin": origin, "status": "denied", "reason": reason.strip()}


def infer_category(text: str) -> DomainCategory:
    """Deterministic keyword classifier for assigning initial topic categories."""
    low = text.casefold()
    rules: tuple[tuple[DomainCategory, tuple[str, ...]], ...] = (
        (
            "mathematics",
            ("math", "geometry", "theorem", "algebra", "topology", "ریاضی", "هندسه", "جبر"),
        ),
        (
            "computer_science",
            ("algorithm", "compiler", "database", "sqlite", "python", "الگوریتم", "پایگاه داده"),
        ),
        ("engineering", ("circuit", "mechanical", "civil", "antenna", "مهندسی", "مدار")),
        (
            "science",
            ("physics", "biology", "chemistry", "quantum", "arxiv", "فیزیک", "زیست", "شیمی"),
        ),
        ("history", ("history", "century", "empire", "تاریخ", "قرن")),
        ("geography", ("geography", "mountain", "river", "city", "جغرافیا", "رود", "کوه")),
        ("literature", ("poetry", "novel", "literature", "author", "ادبیات", "شعر", "رمان")),
        ("culture", ("music", "art", "cinema", "culture", "فرهنگ", "هنر", "موسیقی")),
        (
            "technology",
            ("software", "hardware", "internet", "browser", "فناوری", "اینترنت", "نرم افزار"),
        ),
        ("education", ("university", "course", "tutorial", "school", "آموزش", "دانشگاه")),
        ("documentation", ("documentation", "manual", "reference", "api", "مستندات", "راهنما")),
    )
    for category, keywords in rules:
        if any(kw in low for kw in keywords):
            return category
    return "general"
