"""Write through one ingestion process. Readers use separate short-lived snapshots."""

import hashlib
import json
import re
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import BinaryIO, Literal
from urllib.parse import quote, urlsplit, urlunsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from .text import normalize

SCHEMA = 9
MAX_LINE = 1024 * 1024
DOI = re.compile(r"10\.[0-9]{4,9}/[^\s]+", re.I)


_STRAY_PERCENT = re.compile(r"%(?![0-9A-Fa-f]{2})")


def _encode_url_part(part: str, safe: str) -> str:
    """Percent-encode non-ASCII/unsafe chars without double-encoding %XX."""
    return quote(_STRAY_PERCENT.sub("%25", part), safe=safe)


def canonical(url: str) -> str:
    if len(url) > 4096 or re.search(r"[\\\x00-\x1f\x7f]", url):
        raise ValueError("Invalid URL")
    u = urlsplit(url.strip())
    if u.scheme not in ("http", "https") or not u.hostname or u.username is not None:
        raise ValueError("Invalid source URL")
    host = u.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    elif not host.isascii():
        try:
            host = host.encode("idna").decode("ascii")
        except UnicodeError as exc:
            raise ValueError("Invalid source URL") from exc
    if u.port is not None and u.port != (443 if u.scheme == "https" else 80):
        host += f":{u.port}"
    params = [
        v
        for v in u.query.split("&")
        if v and not v.lower().startswith(("utm_", "fbclid=", "gclid="))
    ]
    path = _encode_url_part(u.path or "/", safe="/%:@!$&'()*+,;=~-._")
    query = _encode_url_part("&".join(params), safe="/%:@!$&'()*+,;=~-._?+")
    return urlunsplit((u.scheme, host, path, query, ""))


def origin_of(url: str) -> str:
    parsed = urlsplit(canonical(url))
    return f"{parsed.scheme}://{parsed.netloc}"


class Document(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, strict=True)
    url: str
    title: str = Field(min_length=1, max_length=512)
    lang: str = Field(pattern=r"^[a-z]{2,3}$")
    kind: str = Field(default="article", pattern=r"^[a-z_]{1,32}$")
    content_level: Literal["metadata", "abstract", "full_text"]
    license: str = Field(min_length=1, max_length=256)
    text: str = Field(default="", max_length=300_000)
    aliases: list[str] = Field(default_factory=list, max_length=32)
    topics: list[str] = Field(default_factory=list, max_length=24)
    fetched_at: str | None = None
    published_at: str | None = None
    doi: str | None = None

    @field_validator("url")
    @classmethod
    def validate_url(cls, v):
        return canonical(v)

    @field_validator("doi")
    @classmethod
    def validate_doi(cls, v):
        if v is not None:
            v = v.casefold().removeprefix("https://doi.org/")
            if len(v) > 256 or not DOI.fullmatch(v):
                raise ValueError("Invalid DOI")
        return v

    @field_validator("aliases", "topics")
    @classmethod
    def labels(cls, items):
        if any(not s or len(s) > 150 for s in items):
            raise ValueError("Bad label")
        return list(dict.fromkeys(items))

    @field_validator("fetched_at", "published_at")
    @classmethod
    def timestamp(cls, value):
        if value is not None:
            dt = datetime.fromisoformat(value)
            offset = dt.utcoffset()
            if offset is None or offset.total_seconds() != 0:
                raise ValueError("Use UTC timestamps")
        return value

    @model_validator(mode="after")
    def check_content(self):
        if bool(self.text) != (self.content_level != "metadata"):
            raise ValueError("Content and access level disagree")
        if any(
            "\0" in s for s in (self.text, self.license, self.title, *self.topics, *self.aliases)
        ):
            raise ValueError("NUL in document")
        return self


@contextmanager
def database(path: Path, *, write: bool = False) -> Iterator[sqlite3.Connection]:
    path = path.resolve()
    if write:
        path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path if write else path.as_uri() + "?mode=ro", uri=not write, timeout=3)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA cache_size=-12288")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if (
            write
            and version == 0
            and not db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
        ):
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(Path(__file__).with_name("schema.sql").read_text("utf-8"))
            version = 1
        if write and version == 1:
            migrate_v1(db)
            version = 2
        if write and version == 2:
            migrate_v2(db)
            version = 3
        if write and version == 3:
            migrate_v3(db)
            version = 4
        if write and version == 4:
            migrate_v4(db)
            version = 5
        if write and version == 5:
            migrate_v5(db)
            version = 6
        if write and version == 6:
            migrate_v6(db)
            version = 7
        if write and version == 7:
            migrate_v7(db)
            version = 8
        if write and version == 8:
            migrate_v8(db)
            version = SCHEMA
        if (
            version != SCHEMA
            or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='search_rows'").fetchone()
        ):
            raise ValueError("Unsupported database version or unrelated file")
        if not write:
            db.execute("BEGIN")
        yield db
    finally:
        db.close()


def project(db, docid, title, aliases, topics, text):
    db.execute(
        "INSERT INTO search_rows VALUES(?,?,?,?,?)",
        (
            docid,
            normalize(title),
            normalize(" ".join(aliases)),
            normalize(" ".join(topics)),
            normalize(text),
        ),
    )


def record_version(db, docid, url):
    origin = origin_of(url)
    db.execute("INSERT OR IGNORE INTO sources(origin) VALUES(?)", (origin,))
    db.execute(
        """INSERT INTO revisions(doc,version,source,digest,license,fetched_at)
                  SELECT id,revision,?,digest,license,fetched_at FROM documents WHERE id=?""",
        (origin, docid),
    )


def migrate_v1(db: sqlite3.Connection):
    """Atomic upgrade. v1 retained the current version only, so never invent older history."""
    expected = {"documents", "search_rows", "topics", "fts", "tombstones", "state"}
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE sources(
                      origin TEXT PRIMARY KEY, allow_crawl INTEGER NOT NULL DEFAULT 0,
                      daily_byte_limit INTEGER NOT NULL DEFAULT 0)""")
        db.execute("""CREATE TABLE revisions(
                      doc INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
                      version INTEGER NOT NULL, source TEXT NOT NULL REFERENCES sources(origin),
                      digest TEXT NOT NULL, license TEXT NOT NULL, fetched_at TEXT,
                      PRIMARY KEY (doc,version)) WITHOUT ROWID""")
        db.execute("DELETE FROM search_rows")
        for r in db.execute("SELECT * FROM documents"):
            record_version(db, r["id"], r["url"])
            project(
                db,
                r["id"],
                r["title"],
                json.loads(r["aliases"]),
                json.loads(r["topics"]),
                r["body"],
            )
        db.execute("PRAGMA user_version=2")


def migrate_v2(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding crawl policy, budget accounting and global pause defaults."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    cols = {r[1] for r in db.execute("PRAGMA table_info(sources)")}
    if not {"origin", "allow_crawl", "daily_byte_limit"}.issubset(cols):
        raise ValueError("Incompatible sources table")
    additions = (
        "license_decision TEXT NOT NULL DEFAULT 'undecided' "
        "CHECK(license_decision IN ('undecided','approved','denied'))",
        "daily_request_limit INTEGER NOT NULL DEFAULT 0 CHECK(daily_request_limit >= 0)",
        "min_interval_seconds REAL NOT NULL DEFAULT 5.0 CHECK(min_interval_seconds >= 0)",
        "paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1))",
        "robots_body TEXT",
        "robots_fetched_at REAL",
        "robots_ttl_seconds INTEGER NOT NULL DEFAULT 86400 CHECK(robots_ttl_seconds >= 0)",
        "robots_status INTEGER",
        "next_allowed_at REAL NOT NULL DEFAULT 0.0",
        "in_flight INTEGER NOT NULL DEFAULT 0 CHECK(in_flight IN (0,1))",
        "policy_note TEXT NOT NULL DEFAULT ''",
    )
    with db:
        db.execute("BEGIN IMMEDIATE")
        for definition in additions:
            db.execute(f"ALTER TABLE sources ADD COLUMN {definition}")
        db.execute("""CREATE TABLE crawl_state(
                      singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                      paused INTEGER NOT NULL DEFAULT 1 CHECK(paused IN (0,1)),
                      pause_reason TEXT NOT NULL DEFAULT 'initial-safe-default',
                      user_agent TEXT NOT NULL DEFAULT 'SarchuBot/0.2 (+contact-not-configured)',
                      max_global_in_flight INTEGER NOT NULL DEFAULT 2
                        CHECK(max_global_in_flight BETWEEN 1 AND 8),
                      min_host_interval_seconds REAL NOT NULL DEFAULT 5.0
                        CHECK(min_host_interval_seconds >= 1.0),
                      updated_at REAL NOT NULL DEFAULT 0.0)""")
        db.execute("INSERT INTO crawl_state(singleton) VALUES(1)")
        db.execute("""CREATE TABLE crawl_usage(
                      origin TEXT NOT NULL REFERENCES sources(origin) ON DELETE CASCADE,
                      day TEXT NOT NULL,
                      requests INTEGER NOT NULL DEFAULT 0 CHECK(requests >= 0),
                      bytes INTEGER NOT NULL DEFAULT 0 CHECK(bytes >= 0),
                      PRIMARY KEY (origin,day)) WITHOUT ROWID""")
        db.execute("PRAGMA user_version=3")


def migrate_v3(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding a persistent crawl queue without touching search state."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
        "crawl_state",
        "crawl_usage",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "crawl_queue",
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE crawl_queue(
                      url TEXT PRIMARY KEY,
                      origin TEXT NOT NULL REFERENCES sources(origin) ON DELETE CASCADE,
                      kind TEXT NOT NULL DEFAULT 'page'
                        CHECK(kind IN ('page','feed','sitemap')),
                      depth INTEGER NOT NULL DEFAULT 0 CHECK(depth >= 0),
                      priority INTEGER NOT NULL DEFAULT 0,
                      status TEXT NOT NULL DEFAULT 'pending'
                        CHECK(status IN ('pending','leased','done','failed','skipped')),
                      attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                      max_attempts INTEGER NOT NULL DEFAULT 3
                        CHECK(max_attempts BETWEEN 1 AND 5),
                      next_attempt_at REAL NOT NULL DEFAULT 0.0,
                      discovered_from TEXT,
                      discovered_at REAL NOT NULL,
                      updated_at REAL NOT NULL,
                      last_error TEXT NOT NULL DEFAULT '')""")
        db.execute(
            """CREATE INDEX crawl_queue_ready
               ON crawl_queue(status, next_attempt_at, priority DESC, discovered_at)"""
        )
        db.execute("CREATE INDEX crawl_queue_origin ON crawl_queue(origin, status)")
        db.execute("PRAGMA user_version=4")


def migrate_v4(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding HTTP validators, error counts, tombstone seq and outbox."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "ALTER TABLE sources ADD COLUMN consecutive_errors INTEGER NOT NULL DEFAULT 0 "
            "CHECK(consecutive_errors >= 0)"
        )
        db.execute("ALTER TABLE tombstones ADD COLUMN reason TEXT NOT NULL DEFAULT 'deleted'")
        db.execute("ALTER TABLE tombstones ADD COLUMN seq INTEGER NOT NULL DEFAULT 0")
        db.execute("CREATE INDEX tombstones_seq ON tombstones(seq)")
        db.execute("""CREATE TABLE crawl_validators(
                      url TEXT PRIMARY KEY,
                      etag TEXT,
                      last_modified TEXT,
                      last_checked_at REAL NOT NULL,
                      not_found_count INTEGER NOT NULL DEFAULT 0
                        CHECK(not_found_count >= 0))""")
        db.execute("""CREATE TABLE outbox(
                      seq INTEGER PRIMARY KEY AUTOINCREMENT,
                      event_key TEXT NOT NULL UNIQUE,
                      kind TEXT NOT NULL CHECK(kind IN ('upsert','delete','reindex','prune')),
                      doc_id INTEGER,
                      url TEXT,
                      version INTEGER,
                      payload TEXT NOT NULL DEFAULT '{}',
                      status TEXT NOT NULL DEFAULT 'pending'
                        CHECK(status IN ('pending','leased','done','failed')),
                      attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
                      available_at REAL NOT NULL DEFAULT 0.0,
                      created_at TEXT NOT NULL,
                      last_error TEXT NOT NULL DEFAULT '')""")
        db.execute("CREATE INDEX outbox_ready ON outbox(status, available_at, seq)")
        db.execute("PRAGMA user_version=5")


def migrate_v5(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding entities, multilingual aliases and evidence-backed edges."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
        "crawl_validators",
        "outbox",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE entities(
                      id TEXT PRIMARY KEY,
                      kind TEXT NOT NULL CHECK(kind IN ('person','work','topic','org')),
                      canonical_name TEXT NOT NULL,
                      lang TEXT NOT NULL,
                      description TEXT NOT NULL DEFAULT '',
                      external_id TEXT UNIQUE)""")
        db.execute("""CREATE TABLE entity_aliases(
                      entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
                      alias TEXT NOT NULL,
                      norm_alias TEXT NOT NULL,
                      lang TEXT NOT NULL,
                      PRIMARY KEY (entity_id, norm_alias, lang)) WITHOUT ROWID""")
        db.execute("CREATE INDEX by_entity_alias ON entity_aliases(norm_alias, entity_id)")
        db.execute("""CREATE TABLE edges(
                      src TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
                      relation TEXT NOT NULL
                        CHECK(relation IN ('authored_by','about','cites','similar_to')),
                      dst TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
                      evidence_doc INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
                      evidence_version INTEGER NOT NULL,
                      evidence_span TEXT NOT NULL,
                      confidence REAL NOT NULL DEFAULT 1.0 CHECK(confidence > 0 AND confidence <= 1.0),
                      PRIMARY KEY (src, relation, dst, evidence_doc, evidence_version))""")
        db.execute("CREATE INDEX edges_src ON edges(src, relation)")
        db.execute("CREATE INDEX edges_dst ON edges(dst, relation)")
        db.execute("CREATE INDEX edges_doc ON edges(evidence_doc)")
        db.execute("PRAGMA user_version=6")


def migrate_v6(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding durable stream identity and applied delta sequence state."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or {
        "sync_state",
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE sync_state(
                      singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                      stream_id TEXT NOT NULL CHECK(length(stream_id) > 0),
                      applied_seq INTEGER NOT NULL DEFAULT 0 CHECK(applied_seq >= 0),
                      updated_at TEXT NOT NULL)""")
        max_outbox = int(db.execute("SELECT COALESCE(MAX(seq), 0) FROM outbox").fetchone()[0])
        db.execute(
            """INSERT INTO sync_state(singleton, stream_id, applied_seq, updated_at)
               VALUES(1, ?, ?, datetime('now'))""",
            (uuid.uuid4().hex, max_outbox),
        )
        db.execute("PRAGMA user_version=7")


def migrate_v7(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding autonomous source registry, expansion, provider cache/health and metadata."""
    expected = {
        "documents",
        "search_rows",
        "topics",
        "fts",
        "tombstones",
        "state",
        "sources",
        "revisions",
        "crawl_state",
        "crawl_usage",
        "crawl_queue",
        "crawl_validators",
        "outbox",
        "entities",
        "entity_aliases",
        "edges",
        "sync_state",
    }
    v8_tables = {
        "discovered_sources",
        "expansion_jobs",
        "provider_cache",
        "provider_health",
        "document_meta",
        "document_links",
    }
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if not expected.issubset(tables) or v8_tables.intersection(tables):
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE discovered_sources(
                      origin TEXT PRIMARY KEY,
                      domain_category TEXT NOT NULL DEFAULT 'general',
                      lang TEXT NOT NULL DEFAULT 'und',
                      status TEXT NOT NULL DEFAULT 'unverified'
                        CHECK(status IN ('unverified','approved','denied')),
                      license_hint TEXT NOT NULL DEFAULT '',
                      discovered_from TEXT NOT NULL DEFAULT '',
                      discovered_at TEXT NOT NULL,
                      notes TEXT NOT NULL DEFAULT '')""")
        db.execute("""CREATE TABLE expansion_jobs(
                      id INTEGER PRIMARY KEY AUTOINCREMENT,
                      topic_key TEXT NOT NULL UNIQUE,
                      lang TEXT NOT NULL DEFAULT 'und',
                      deficit_count INTEGER NOT NULL DEFAULT 1 CHECK(deficit_count >= 1),
                      status TEXT NOT NULL DEFAULT 'pending'
                        CHECK(status IN ('pending','running','done','paused','failed')),
                      last_reason TEXT NOT NULL DEFAULT '',
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL)""")
        db.execute(
            "CREATE INDEX expansion_jobs_status ON expansion_jobs(status, deficit_count DESC)"
        )
        db.execute("""CREATE TABLE provider_cache(
                      cache_key TEXT PRIMARY KEY,
                      provider_id TEXT NOT NULL,
                      payload TEXT NOT NULL,
                      expires_at REAL NOT NULL,
                      created_at REAL NOT NULL)""")
        db.execute("CREATE INDEX provider_cache_exp ON provider_cache(expires_at)")
        db.execute("""CREATE TABLE provider_health(
                      provider_id TEXT PRIMARY KEY,
                      day TEXT NOT NULL,
                      calls_used INTEGER NOT NULL DEFAULT 0 CHECK(calls_used >= 0),
                      cost_cents_used INTEGER NOT NULL DEFAULT 0 CHECK(cost_cents_used >= 0),
                      consecutive_failures INTEGER NOT NULL DEFAULT 0
                        CHECK(consecutive_failures >= 0),
                      circuit_open_until REAL NOT NULL DEFAULT 0.0,
                      last_success_at REAL,
                      last_error TEXT NOT NULL DEFAULT '',
                      last_status TEXT NOT NULL DEFAULT 'unknown')""")
        db.execute("""CREATE TABLE document_meta(
                      doc_id INTEGER PRIMARY KEY REFERENCES documents(id) ON DELETE CASCADE,
                      author TEXT,
                      source_name TEXT,
                      updated_at TEXT,
                      quality_score REAL NOT NULL DEFAULT 0.0,
                      next_refresh_at REAL,
                      entity_refs TEXT NOT NULL DEFAULT '[]')""")
        db.execute("""CREATE TABLE document_links(
                      src_doc INTEGER NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
                      dst_url TEXT NOT NULL,
                      PRIMARY KEY (src_doc, dst_url)) WITHOUT ROWID""")
        db.execute("CREATE INDEX document_links_dst ON document_links(dst_url)")
        db.execute("PRAGMA user_version=8")


def migrate_v8(db: sqlite3.Connection) -> None:
    """Atomic upgrade adding per-job explicit consent flag; legacy rows default to 0."""
    tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    if "expansion_jobs" not in tables:
        raise ValueError("Unrelated database")
    cols = {r[1] for r in db.execute("PRAGMA table_info(expansion_jobs)")}
    if "consented" in cols:
        raise ValueError("Unrelated database")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "ALTER TABLE expansion_jobs ADD COLUMN consented INTEGER NOT NULL DEFAULT 0 "
            "CHECK(consented IN (0,1))"
        )
        db.execute("PRAGMA user_version=9")


def upsert(db: sqlite3.Connection, d: Document) -> str:
    if db.execute("SELECT 1 FROM tombstones WHERE url=?", (d.url,)).fetchone():
        return "blocked"
    digest = hashlib.sha256(d.model_dump_json().encode()).hexdigest()
    old = db.execute("SELECT id,digest FROM documents WHERE url=?", (d.url,)).fetchone()
    if old and old["digest"] == digest:
        return "unchanged"
    docid, revision = db.execute(
        """INSERT INTO documents
      (url,title,lang,kind,level,body,license,fetched_at,published_at,aliases,topics,doi,digest)
      VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(url) DO UPDATE SET title=excluded.title,lang=excluded.lang,kind=excluded.kind,
      level=excluded.level,body=excluded.body,license=excluded.license,fetched_at=excluded.fetched_at,
      published_at=excluded.published_at,aliases=excluded.aliases,topics=excluded.topics,
      doi=excluded.doi,digest=excluded.digest,revision=revision+1 RETURNING id,revision""",
        (
            d.url,
            d.title,
            d.lang,
            d.kind,
            d.content_level,
            d.text,
            d.license,
            d.fetched_at,
            d.published_at,
            json.dumps(d.aliases),
            json.dumps(d.topics),
            d.doi,
            digest,
        ),
    ).fetchone()
    if old:
        db.execute("DELETE FROM search_rows WHERE id=?", (docid,))
        db.execute("DELETE FROM topics WHERE doc=?", (docid,))
    record_version(db, docid, d.url)
    project(db, docid, d.title, d.aliases, d.topics, d.text)
    db.executemany("INSERT INTO topics VALUES(?,?)", ((docid, t) for t in d.topics))
    db.execute(
        """INSERT OR IGNORE INTO outbox(event_key, kind, doc_id, url, version, created_at)
           VALUES(?, 'upsert', ?, ?, ?, datetime('now'))""",
        (f"upsert:{docid}:v{revision}", docid, d.url, revision),
    )
    return "updated" if old else "inserted"


def delete(db: sqlite3.Connection, url: str, *, reason: str = "deleted") -> None:
    if "\0" in reason or not reason.strip() or len(reason) > 128:
        raise ValueError("Invalid delete reason")
    canon = canonical(url)
    with db:
        row = db.execute("SELECT id, revision FROM documents WHERE url=?", (canon,)).fetchone()
        next_seq = db.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM tombstones").fetchone()[0]
        cur = db.execute(
            "INSERT OR IGNORE INTO tombstones(url, deleted_at, reason, seq) "
            "VALUES (?, datetime('now'), ?, ?)",
            (canon, reason.strip(), next_seq),
        )
        db.execute("DELETE FROM documents WHERE url=?", (canon,))
        if cur.rowcount == 1:
            db.execute(
                """INSERT OR IGNORE INTO outbox(event_key, kind, doc_id, url, version, payload,
                   created_at) VALUES(?, 'delete', ?, ?, ?, ?, datetime('now'))""",
                (
                    f"delete:{canon}:s{next_seq}",
                    row["id"] if row else None,
                    canon,
                    row["revision"] if row else None,
                    json.dumps({"reason": reason.strip(), "seq": next_seq}),
                ),
            )


def tombstones_since(db: sqlite3.Connection, after_seq: int = 0) -> list[dict]:
    if isinstance(after_seq, bool) or not isinstance(after_seq, int) or after_seq < 0:
        raise ValueError("Invalid tombstone sequence")
    rows = db.execute(
        "SELECT url, deleted_at, reason, seq FROM tombstones WHERE seq > ? ORDER BY seq",
        (after_seq,),
    ).fetchall()
    return [dict(row) for row in rows]


def prune_revisions(db: sqlite3.Connection, *, keep_latest: int = 2) -> int:
    """Remove obsolete revision rows while always keeping each document's active revision."""
    if isinstance(keep_latest, bool) or not isinstance(keep_latest, int) or keep_latest < 1:
        raise ValueError("keep_latest must be >= 1")
    with db:
        cur = db.execute(
            """DELETE FROM revisions
               WHERE EXISTS (
                 SELECT 1 FROM documents d
                 WHERE d.id = revisions.doc
                   AND revisions.version < d.revision
               )
               AND (
                 SELECT count(*) FROM revisions r2
                 WHERE r2.doc = revisions.doc AND r2.version > revisions.version
               ) >= ?""",
            (keep_latest,),
        )
        return cur.rowcount


def lines(src: BinaryIO) -> Iterator[bytes | None]:
    while line := src.readline(MAX_LINE + 1):
        if len(line) > MAX_LINE:
            while line and not line.endswith(b"\n"):
                line = src.readline(MAX_LINE + 1)
            yield None
        else:
            yield line


def ingest(db: sqlite3.Connection, src: BinaryIO, *, batch: int = 100) -> dict:
    start = time.monotonic()
    report: dict = {
        k: 0 for k in ("lines", "inserted", "unchanged", "updated", "blocked", "rejected")
    }
    report["errors"] = []
    with db:
        for i, line in enumerate(lines(src), 1):
            report["lines"] = i
            try:
                if line is None:
                    raise ValueError("Line too long")
                doc = Document.model_validate_json(line)
            except ValueError as exc:
                report["rejected"] += 1
                if len(report["errors"]) < 20:
                    issue = (
                        exc.errors(include_input=False)[0]
                        if isinstance(exc, ValidationError)
                        else None
                    )
                    message = f"{issue['loc']} {issue['type']}" if issue else "oversize"
                    report["errors"].append({"line": i, "reason": message})
            else:
                report[upsert(db, doc)] += 1
            if i % batch == 0:
                db.commit()
    report["seconds"] = round(time.monotonic() - start, 3)
    report.update(stats(db))
    return report


def stats(db: sqlite3.Connection) -> dict:
    return {
        "documents": db.execute("SELECT count(*) FROM documents").fetchone()[0],
        "generation": db.execute("SELECT generation FROM state").fetchone()[0],
        "database_bytes": db.execute("PRAGMA page_size").fetchone()[0]
        * db.execute("PRAGMA page_count").fetchone()[0],
    }


def verify(db: sqlite3.Connection, rebuild: bool = False) -> None:
    with db:
        if rebuild:
            db.execute("INSERT INTO fts(fts) VALUES('rebuild')")
            db.execute("UPDATE state SET generation=generation+1")
        if (
            db.execute("PRAGMA quick_check").fetchone()[0] != "ok"
            or db.execute("PRAGMA foreign_key_check").fetchone()
        ):
            raise ValueError("Failed SQLite check")
        if db.execute(
            "SELECT 1 FROM documents d LEFT JOIN search_rows s ON d.id=s.id WHERE s.id IS NULL LIMIT 1"
        ).fetchone():
            raise ValueError("Missing search projection")
        if db.execute("""SELECT 1 FROM documents d LEFT JOIN revisions r
                ON r.doc=d.id AND r.version=d.revision AND r.digest=d.digest
                WHERE r.doc IS NULL LIMIT 1""").fetchone():
            raise ValueError("Missing or stale revision")
        if not db.execute("SELECT 1 FROM crawl_state WHERE singleton=1").fetchone():
            raise ValueError("Missing crawl state")
        if not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='crawl_queue'"
        ).fetchone():
            raise ValueError("Missing crawl queue")
        if not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='outbox'"
        ).fetchone():
            raise ValueError("Missing outbox")
        if not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='entities'"
        ).fetchone():
            raise ValueError("Missing entities")
        if (
            not db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sync_state'"
            ).fetchone()
            or not db.execute("SELECT 1 FROM sync_state WHERE singleton=1").fetchone()
        ):
            raise ValueError("Missing sync state")
        for tbl in (
            "discovered_sources",
            "expansion_jobs",
            "provider_cache",
            "provider_health",
            "document_meta",
            "document_links",
        ):
            if not db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?", (tbl,)
            ).fetchone():
                raise ValueError(f"Missing {tbl}")
        exp_cols = {r[1] for r in db.execute("PRAGMA table_info(expansion_jobs)")}
        if "consented" not in exp_cols:
            raise ValueError("Missing expansion consent column")
        db.execute("INSERT INTO fts(fts,rank) VALUES('integrity-check',1)")
