"""Comprehensive offline tests for Sarchu Autonomous Search phases P1-P10.

Uses temporary SQLite databases, deterministic local fixtures and injectable transports.
Zero external network access, zero paid API calls and zero modification of prior tests.
"""

import json
import random
import socket
import threading
import time

import pytest
from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.connectivity import ConnectivityManager, drain_deferred_tasks
from sarchu.crawler import CrawlConfig, CrawlLicenseRule, crawl_batch, recover_crawler
from sarchu.entities import Edge, Entity, record_edge, upsert_entity
from sarchu.expansion import record_expansion_gap, run_expansion_pipeline
from sarchu.fetch import FetchLimits, FetchResponse, safe_fetch
from sarchu.orchestrator import (
    QualityThresholds,
    detect_intent,
    detect_query_language,
    estimate_quality,
    orchestrate_search,
    orchestrate_stream,
)
from sarchu.policy import (
    SourcePolicy,
    configure_crawler,
    record_robots,
    set_global_pause,
    set_source_policy,
)
from sarchu.providers import (
    PROVIDER_REGISTRY,
    ArxivProvider,
    BraveSearchProvider,
    CrossrefProvider,
    EuropePMCProvider,
    LiveResult,
    MockProvider,
    OpenAlexProvider,
    ProviderBudget,
    ProviderPolicy,
    PubMedProvider,
    ResilientProviderRunner,
    WikidataProvider,
    WikipediaProvider,
)
from sarchu.queue import enqueue, queue_stats
from sarchu.ranking import entity_knowledge_panel, rank_candidates
from sarchu.resources import ResourceSample, evaluate_resource_pressure, get_profile
from sarchu.search import Search, retrieve
from sarchu.sources_registry import (
    INITIAL_DOMAINS,
    INITIAL_LANGUAGES,
    approve_source,
    deny_source,
    list_sources,
    register_discovered_source,
    seed_default_sources,
)
from sarchu.store import Document, database, delete, upsert

T0 = 1_767_225_600.0
UA = "SarchuBot/0.3 (+mailto:ops@example.org)"


def _doc(
    url: str,
    title: str,
    text: str = "sample body text",
    *,
    lang: str = "en",
    level: str = "abstract",
    published_at: str | None = None,
    fetched_at: str | None = "2026-12-01T00:00:00Z",
    topics: list[str] | None = None,
    aliases: list[str] | None = None,
    license_name: str = "CC-BY-SA-4.0",
) -> Document:
    return Document(
        url=url,
        title=title,
        text="" if level == "metadata" else text,
        lang=lang,
        content_level=level,  # type: ignore[arg-type]
        license=license_name,
        published_at=published_at,
        fetched_at=fetched_at,
        topics=topics or [],
        aliases=aliases or [],
    )


def _setup_crawl(db, origin: str) -> None:
    configure_crawler(db, user_agent=UA, max_global_in_flight=2, now=T0)
    set_global_pause(db, False, reason="test", now=T0)
    set_source_policy(
        db,
        SourcePolicy(
            origin=origin,
            allow_crawl=True,
            license_decision="approved",
            daily_request_limit=50,
            daily_byte_limit=1_000_000,
            min_interval_seconds=1.0,
            robots_ttl_seconds=86400,
        ),
    )
    record_robots(db, origin, status=200, body="User-agent: *\nAllow: /\n", fetched_at=T0)


def test_p2_real_provider_parsers_registry_and_malformed_responses():
    assert PROVIDER_REGISTRY["google_cse"].status == "deprecated"
    assert PROVIDER_REGISTRY["bing_web_search"].status == "retired"
    assert PROVIDER_REGISTRY["brave"].storage_allowed_default is False

    def wiki_tx(url, headers, timeout, max_bytes):
        payload = {
            "query": {
                "search": [
                    {
                        "title": "Maryam Mirzakhani",
                        "snippet": "<b>Iranian</b> mathematician",
                    }
                ]
            }
        }
        return 200, "application/json", json.dumps(payload).encode()

    wiki_res = WikipediaProvider(lang="en", transport=wiki_tx).search(
        "Mirzakhani", timeout_seconds=2
    )
    assert len(wiki_res) == 1 and wiki_res[0].storable is True
    assert "<b>" not in wiki_res[0].snippet

    def wd_tx(url, headers, timeout, max_bytes):
        return (
            200,
            "application/json",
            json.dumps(
                {
                    "search": [
                        {
                            "id": "Q17497461",
                            "label": "Maryam Mirzakhani",
                            "description": "mathematician",
                            "concepturi": "https://www.wikidata.org/entity/Q17497461",
                        }
                    ]
                }
            ).encode(),
        )

    assert (
        WikidataProvider(transport=wd_tx).search("Mirzakhani", timeout_seconds=2)[0].license
        == "CC0-1.0"
    )

    def oa_tx(url, headers, timeout, max_bytes):
        return (
            200,
            "application/json",
            json.dumps(
                {
                    "results": [
                        {
                            "id": "https://openalex.org/W1",
                            "title": "Hyperbolic Surfaces",
                            "doi": "https://doi.org/10.1234/test",
                            "publication_date": "2024-05-01",
                            "abstract_inverted_index": {"curved": [0], "space": [1]},
                            "authorships": [{"author": {"display_name": "A. Researcher"}}],
                            "concepts": [{"display_name": "Geometry"}],
                        }
                    ]
                }
            ).encode(),
        )

    oa = OpenAlexProvider(transport=oa_tx).search("hyperbolic", timeout_seconds=2)[0]
    assert (
        oa.snippet == "curved space" and oa.content_level == "abstract" and oa.doi == "10.1234/test"
    )

    def cr_tx(url, headers, timeout, max_bytes):
        return (
            200,
            "application/json",
            json.dumps(
                {
                    "message": {
                        "items": [
                            {
                                "title": ["SQLite Internals"],
                                "DOI": "10.5555/sqlite",
                                "URL": "https://doi.org/10.5555/sqlite",
                                "author": [{"given": "Ada", "family": "Lovelace"}],
                            }
                        ]
                    }
                }
            ).encode(),
        )

    assert (
        CrossrefProvider(transport=cr_tx).search("sqlite", timeout_seconds=2)[0].author
        == "Ada Lovelace"
    )

    arxiv_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <entry>
        <id>https://arxiv.org/abs/2501.00001</id>
        <title>Fast Search</title>
        <summary>Local retrieval benchmarks.</summary>
        <published>2025-01-01T00:00:00Z</published>
        <author><name>B. Author</name></author>
        <category term="cs.IR"/>
      </entry>
    </feed>"""
    arx = ArxivProvider(transport=lambda *a: (200, "application/atom+xml", arxiv_xml)).search(
        "search", timeout_seconds=2
    )
    assert len(arx) == 1 and arx[0].topics == ("cs.IR",)

    # DTD/ENTITY XML bomb must be rejected.
    evil_xml = b'<!DOCTYPE x [<!ENTITY a "boom">]><feed/>'
    with pytest.raises(ValueError, match="unsafe-xml"):
        ArxivProvider(transport=lambda *a: (200, "application/xml", evil_xml)).search(
            "x", timeout_seconds=2
        )

    def epmc_tx(url, headers, timeout, max_bytes):
        return (
            200,
            "application/json",
            json.dumps(
                {
                    "resultList": {
                        "result": [
                            {
                                "id": "123",
                                "source": "MED",
                                "title": "Biomed Paper",
                                "abstractText": "Abstract body",
                                "authorString": "C. Scientist",
                            }
                        ]
                    }
                }
            ).encode(),
        )

    assert (
        EuropePMCProvider(transport=epmc_tx).search("biomed", timeout_seconds=2)[0].author
        == "C. Scientist"
    )

    def pm_tx(url, headers, timeout, max_bytes):
        if "esearch" in url:
            return (
                200,
                "application/json",
                json.dumps({"esearchresult": {"idlist": ["42"]}}).encode(),
            )
        return (
            200,
            "application/json",
            json.dumps(
                {
                    "result": {
                        "42": {
                            "title": "PubMed Entry",
                            "source": "Journal X",
                            "authors": [{"name": "D. Med"}],
                        }
                    }
                }
            ).encode(),
        )

    assert (
        PubMedProvider(transport=pm_tx).search("med", timeout_seconds=2)[0].title == "PubMed Entry"
    )

    # Missing Brave key fails cleanly; present key forces storable=False (live-only terms).
    with pytest.raises(RuntimeError, match="missing-api-key"):
        BraveSearchProvider(
            api_key="", transport=lambda *a: (200, "application/json", b"{}")
        ).search("q", timeout_seconds=2)
    brave_res = BraveSearchProvider(
        api_key="test-key-not-real",
        transport=lambda *a: (
            200,
            "application/json",
            json.dumps(
                {
                    "web": {
                        "results": [
                            {
                                "url": "https://other.example/p",
                                "title": "Web Hit",
                                "description": "Live",
                            }
                        ]
                    }
                }
            ).encode(),
        ),
    ).search("q", timeout_seconds=2)
    assert len(brave_res) == 1 and brave_res[0].storable is False

    # Malformed JSON response raises ValueError cleanly.
    with pytest.raises(ValueError, match="malformed-json"):
        OpenAlexProvider(transport=lambda *a: (200, "application/json", b"{broken")).search(
            "x", timeout_seconds=2
        )


def test_p2_runner_retry_circuit_breaker_cache_and_non_storable_guard(tmp_path):
    sleeps: list[float] = []
    conn = ConnectivityManager(offline_threshold=3)
    runner = ResilientProviderRunner(
        clock=lambda: T0,
        sleeper=sleeps.append,
        rng=random.Random(1),
        connectivity=conn,
    )
    policy = ProviderPolicy(
        provider_id="open-api",
        endpoint_label="https://api.example/search",
        enabled=True,
        daily_call_limit=10,
        daily_cost_cents_limit=100,
        cost_per_call_cents=1,
        timeout_seconds=2.0,
        allow_storage=True,
        max_retries=2,
        base_backoff_seconds=0.1,
        circuit_failure_threshold=2,
        circuit_cooldown_seconds=60.0,
        cache_ttl_seconds=300.0,
    )
    with database(tmp_path / "p.db", write=True) as db:
        flaky = MockProvider(
            provider_id="open-api",
            results=[
                LiveResult("https://other.example/1", "Doc 1", "snippet", "open-api", storable=True)
            ],
        )
        # First success caches storable item.
        r1 = runner.execute("geometry", consent=True, provider=flaky, policy=policy, db=db, now=T0)
        assert r1["mode"] == "live-supplement" and r1["cached"] is False
        r2 = runner.execute(
            "geometry", consent=True, provider=flaky, policy=policy, db=db, now=T0 + 10
        )
        assert r2["cached"] is True and len(flaky.calls) == 1

        # Non-storable items must NEVER enter provider_cache even if policy.allow_storage=True.
        nostore = MockProvider(
            provider_id="brave",
            results=[
                LiveResult("https://web.example/1", "NoStore", "live", "brave", storable=False)
            ],
        )
        b_pol = ProviderPolicy(
            provider_id="brave",
            endpoint_label="https://api.search.brave.com",
            enabled=True,
            daily_call_limit=5,
            daily_cost_cents_limit=10,
            allow_storage=True,
        )
        runner.execute("secret", consent=True, provider=nostore, policy=b_pol, db=db, now=T0)
        assert (
            db.execute("SELECT count(*) FROM provider_cache WHERE provider_id='brave'").fetchone()[
                0
            ]
            == 0
        )

        # Repeated timeouts open circuit breaker and record exponential backoff sleeps.
        slow = MockProvider(provider_id="open-api", sleep_seconds=5.0)
        for offset in (20, 21):
            fail = runner.execute(
                f"timeout-{offset}",
                consent=True,
                provider=slow,
                policy=policy,
                db=db,
                now=T0 + offset,
            )
            assert fail["degraded"] == ["live-timeout"]
        assert sleeps  # Exponential backoff + jitter invoked.
        blocked = runner.execute(
            "after-trip", consent=True, provider=flaky, policy=policy, db=db, now=T0 + 25
        )
        assert blocked["degraded"] == ["circuit-open"]


def test_p1_orchestrator_modes_quality_streaming_sse_and_privacy(tmp_path, monkeypatch):
    def no_network(*args, **kwargs):
        raise AssertionError("network must never be called in local mode")

    db_path = tmp_path / "orch.db"
    with database(db_path, write=True) as db:
        with db:
            upsert(
                db,
                _doc(
                    "https://a.example/old",
                    "Hyperbolic Geometry",
                    "Classic foundational theorem of hyperbolic geometry.",
                    published_at="2015-01-01T00:00:00Z",
                    topics=["math"],
                ),
            )
            upsert(
                db,
                _doc(
                    "https://b.example/dup1",
                    "Generic Note",
                    "Repeated identical content about quantum widgets.",
                    published_at="2020-01-01T00:00:00Z",
                ),
            )
            upsert(
                db,
                _doc(
                    "https://c.example/dup2",
                    "Generic Note",
                    "Repeated identical content about quantum widgets.",
                    published_at="2020-01-01T00:00:00Z",
                ),
            )

        # local mode never touches providers or sockets even if providers are passed.
        prov = MockProvider(
            provider_id="mock-api",
            results=[
                LiveResult(
                    "https://live.example/new",
                    "Quantum Widgets Today",
                    "Fresh update",
                    "mock-api",
                    storable=True,
                )
            ],
        )
        pol = ProviderPolicy(
            provider_id="mock-api",
            endpoint_label="mock://",
            enabled=True,
            daily_call_limit=5,
            daily_cost_cents_limit=10,
            allow_storage=False,
        )
        with monkeypatch.context() as m:
            m.setattr(socket.socket, "connect", no_network)
            m.setattr(socket, "getaddrinfo", no_network)
            local_only = orchestrate_search(
                db,
                Search(query="Hyperbolic Geometry"),
                mode="local",
                providers=[(prov, pol)],
                online_allowed=True,
                consent=True,
            )
        assert not prov.calls and local_only["online_triggered"] is False
        assert local_only["detected_language"] == "en"

        # High duplicate ratio triggers insufficient quality even with 2 hits (not count-only).
        dup_items = [
            dict(
                id=2,
                source_url="https://b.example/dup1",
                title="Generic Note",
                text="Repeated identical content about quantum widgets.",
                lang="en",
                content_level="abstract",
                published_at="2020-01-01T00:00:00Z",
            ),
            dict(
                id=3,
                source_url="https://c.example/dup2",
                title="Generic Note",
                text="Repeated identical content about quantum widgets.",
                lang="en",
                content_level="abstract",
                published_at="2020-01-01T00:00:00Z",
            ),
        ]
        qrep = estimate_quality(
            "quantum widgets latest",
            dup_items,
            query_lang="en",
            intent="time_sensitive",
            thresholds=QualityThresholds(max_duplicate_ratio=0.4),
            now_ts=T0,
        )
        assert qrep.sufficient is False
        assert "high-duplicate-ratio" in qrep.reasons
        assert "stale-for-time-sensitive" in qrep.reasons

        # auto mode streams local FIRST, then supplement from online provider.
        events = list(
            orchestrate_stream(
                db,
                Search(query="quantum widgets"),
                mode="auto",
                providers=[(prov, pol)],
                online_allowed=True,
                consent=True,
                record_gaps=True,
                now_ts=T0,
            )
        )
        assert [name for name, _ in events] == ["local", "supplement"]
        assert events[0][1]["phase"] == "local"
        assert events[1][1]["online_used"] is True
        assert any(it.get("origin_mode") == "live" for it in events[1][1]["items"])

        # Long raw queries are NEVER recorded in expansion_jobs without consent.
        assert (
            record_expansion_gap(
                db, "my private medical question about symptoms today", consent=False
            )
            is False
        )
        assert record_expansion_gap(db, "quantum optics", lang="en", consent=False) is True

    # Verify HTTP API orchestrated search + SSE streaming endpoints.
    client = TestClient(create_app(db_path))
    r_orch = client.post(
        "/v1/search/orchestrate", json={"query": "Hyperbolic Geometry", "mode": "local"}
    )
    assert r_orch.status_code == 200 and r_orch.json()["items"][0]["title"] == "Hyperbolic Geometry"
    r_sse = client.get("/v1/search/stream?q=Hyperbolic+Geometry&mode=local")
    assert r_sse.status_code == 200 and "event: local" in r_sse.text


def test_p6_ranking_freshness_evergreen_links_and_evidence_panel(tmp_path):
    with database(tmp_path / "r.db", write=True) as db:
        with db:
            upsert(
                db,
                _doc(
                    "https://a.example/classic",
                    "Hyperbolic Geometry",
                    "Classic foundational article about hyperbolic geometry.",
                    published_at="2010-01-01T00:00:00Z",
                    topics=["math"],
                ),
            )
            upsert(
                db,
                _doc(
                    "https://b.example/recent",
                    "Hyperbolic Geometry Update",
                    "Recent hyperbolic geometry summary.",
                    published_at="2026-12-20T00:00:00Z",
                    topics=["math"],
                ),
            )
            upsert(
                db,
                _doc(
                    "https://c.example/linker",
                    "Related Paper",
                    "Cites classic paper.",
                    topics=["math"],
                ),
            )
            db.execute(
                "INSERT INTO document_links(src_doc, dst_url) VALUES(3, 'https://a.example/classic')"
            )
            upsert_entity(
                db,
                Entity(
                    id="person:mirzakhani",
                    kind="person",
                    canonical_name="Maryam Mirzakhani",
                    lang="en",
                    aliases=[("مریم میرزاخانی", "fa")],
                ),
            )
            upsert_entity(
                db,
                Entity(
                    id="topic:hyperbolic",
                    kind="topic",
                    canonical_name="Hyperbolic Geometry",
                    lang="en",
                ),
            )
            record_edge(
                db,
                Edge(
                    src="person:mirzakhani",
                    relation="about",
                    dst="topic:hyperbolic",
                    evidence_doc=1,
                    evidence_version=1,
                    evidence_span="hyperbolic geometry",
                ),
            )

        base_items = retrieve(db, Search(query="Hyperbolic Geometry"))["items"]
        evergreen = rank_candidates(
            db,
            "Hyperbolic Geometry",
            base_items,
            query_lang="en",
            intent="informational",
            now_ts=T0,
        )
        assert evergreen[0]["source_url"] == "https://a.example/classic"  # Older classic stays #1!

        # Time-sensitive intent materially increases relative advantage of the recent article.
        fresh_ranked = rank_candidates(
            db,
            "Hyperbolic Geometry",
            base_items,
            query_lang="en",
            intent="time_sensitive",
            now_ts=T0,
        )
        ev_by_url = {it["source_url"]: it["rank_score"] for it in evergreen}
        ts_by_url = {it["source_url"]: it["rank_score"] for it in fresh_ranked}
        assert (ts_by_url["https://b.example/recent"] - ts_by_url["https://a.example/classic"]) > (
            ev_by_url["https://b.example/recent"] - ev_by_url["https://a.example/classic"]
        )

        # Evidence-backed knowledge panel resolves cross-language Persian alias.
        panel = entity_knowledge_panel(db, "مریم میرزاخانی")
        assert panel["entities"][0]["id"] == "person:mirzakhani"
        assert panel["related_topics"][0]["evidence_doc"] == 1
        # After deleting evidence doc, the unbacked edge vanishes automatically.
        delete(db, "https://a.example/classic", reason="test")
        assert entity_knowledge_panel(db, "مریم میرزاخانی")["related_topics"] == []


def test_p3_crawler_statuses_noindex_ssrf_ordering_and_recovery(tmp_path):
    origin = "https://pub.example"
    db_path = tmp_path / "crawl.db"
    with database(db_path, write=True) as db:
        _setup_crawl(db, origin)
        assert enqueue(db, f"{origin}/ok", now=T0).accepted
        assert enqueue(db, f"{origin}/gone", now=T0).accepted
        assert enqueue(db, f"{origin}/noindex", now=T0).accepted

        # Pre-seed /gone and /noindex so deletion on 410 / noindex is verified.
        with db:
            upsert(db, _doc(f"{origin}/gone", "Gone Page", "Will vanish on 410"))
            upsert(db, _doc(f"{origin}/noindex", "Private Later", "Will vanish on 304 noindex"))

        html_ok = (
            b"<html><head><title>Open Guide</title></head>"
            b"<body><main><p>Detailed offline crawl article about algorithms and data.</p>"
            b"<a href='https://external.example/new'>External</a></main></body></html>"
        )

        def fake_fetch(url, **kwargs):
            if url.endswith("/ok"):
                return FetchResponse(
                    url=url,
                    status=200,
                    content_type="text/html",
                    body=html_ok,
                    compressed_bytes=len(html_ok),
                    etag='"v1"',
                    last_modified=None,
                    retry_after=None,
                    x_robots_tags=(),
                    redirects=(),
                )
            if url.endswith("/gone"):
                return FetchResponse(
                    url=url,
                    status=410,
                    content_type="text/html",
                    body=b"",
                    compressed_bytes=0,
                    etag=None,
                    last_modified=None,
                    retry_after=None,
                    x_robots_tags=(),
                    redirects=(),
                )
            return FetchResponse(
                url=url,
                status=304,
                content_type="text/html",
                body=b"",
                compressed_bytes=0,
                etag=None,
                last_modified=None,
                retry_after=None,
                x_robots_tags=("noindex",),
                redirects=(),
            )

        # Policy enforces a minimum polite host interval (5.0s), so step clock past cooldown.
        total_processed = 0
        for step_now in (T0, T0 + 6.0, T0 + 12.0):
            res = crawl_batch(
                db,
                db_path=db_path,
                config=CrawlConfig(max_pages=5, revisit_seconds=3600.0, max_concurrency=1),
                license_rules={origin: CrawlLicenseRule("CC-BY-SA-4.0", allow_full_text=True)},
                fetcher=fake_fetch,
                now=step_now,
            )
            total_processed += res["processed"]
        assert total_processed == 3
        assert retrieve(db, Search(query="Open Guide"))["items"][0]["content_level"] == "full_text"
        assert not retrieve(db, Search(query="Gone Page"))["items"]
        assert not retrieve(db, Search(query="Private Later"))["items"]
        # Newly discovered external origin MUST remain 'unverified'.
        ext = [s for s in list_sources(db) if s["origin"] == "https://external.example"]
        assert len(ext) == 1 and ext[0]["status"] == "unverified" and ext[0]["allow_crawl"] == 0

        # Crash recovery resets stale leased jobs and in_flight flags.
        assert enqueue(db, f"{origin}/stale", now=T0).accepted
        with db:
            db.execute("UPDATE crawl_queue SET status='leased' WHERE url=?", (f"{origin}/stale",))
            db.execute("UPDATE sources SET in_flight=1 WHERE origin=?", (origin,))
        rec = recover_crawler(db, now=T0 + 10)
        assert rec["reset_in_flight"] == 1 and rec["reset_leases"] == 1
        assert queue_stats(db, origin=origin)["pending"] >= 1

    # SSRF guard remains strictly enforced (localhost / metadata IP blocked).
    with pytest.raises(ValueError, match="non-public-ip"):
        safe_fetch(
            "http://169.254.169.254/latest/meta-data/",
            user_agent=UA,
            limits=FetchLimits(timeout_seconds=1.0),
            resolver=lambda *a: [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 80))
            ],
        )


def test_p4_p5_expansion_sources_and_multilingual_detection(tmp_path):
    assert len(INITIAL_DOMAINS) == 12
    assert len(INITIAL_LANGUAGES) == 9
    assert detect_query_language("مریم میرزاخانی") == "fa"
    assert detect_query_language("معلومات عن التاريخ") == "ar"
    assert detect_query_language("information retrieval") == "en"
    assert detect_query_language("große Straße") == "de"
    assert detect_query_language("le guide de la science") == "fr"
    assert detect_query_language("la historia del mundo") == "es"
    assert detect_query_language("алгоритмы поиска") == "ru"
    assert detect_query_language("arama motoru çalışması") == "tr"
    assert detect_query_language("搜索引擎") == "zh"
    assert detect_intent("2026 latest news") == "time_sensitive"
    assert detect_intent("10.1000/xyz123") == "doi"

    with database(tmp_path / "exp.db", write=True) as db:
        seeded = seed_default_sources(db)
        assert seeded >= 18
        assert all(s["status"] == "unverified" and s["allow_crawl"] == 0 for s in list_sources(db))
        approved = approve_source(
            db,
            "https://docs.python.org",
            license_label="PSF-2.0",
            daily_request_limit=50,
            daily_byte_limit=1_000_000,
        )
        assert approved["status"] == "approved"
        denied = deny_source(db, "https://blocked.example", reason="no-permission")
        assert denied["status"] == "denied"

        # Unconsented short gap stays local (never sent), while explicitly consented gap is indexed.
        assert record_expansion_gap(db, "private topic", lang="en", consent=False, now=T0)
        assert record_expansion_gap(db, "riemann surface", lang="en", consent=True, now=T0)
        prov = MockProvider(
            provider_id="open-mock",
            results=[
                LiveResult(
                    "https://en.wikipedia.org/wiki/Riemann_surface",
                    "Riemann surface",
                    "Complex manifold text",
                    "open-mock",
                    storable=True,
                    license="CC-BY-SA-4.0",
                    lang="en",
                    content_level="abstract",
                ),
                LiveResult(
                    "https://paid.example/secret",
                    "Paid Hit",
                    "Cannot store this",
                    "open-mock",
                    storable=False,
                    license="proprietary",
                    lang="en",
                ),
            ],
        )
        pol = ProviderPolicy(
            provider_id="open-mock",
            endpoint_label="mock://",
            enabled=True,
            daily_call_limit=5,
            daily_cost_cents_limit=10,
            allow_storage=True,
        )
        out = run_expansion_pipeline(
            db,
            providers=[(prov, pol)],
            budget=ProviderBudget(),
            allow_full_text=False,
            allow_metadata=True,
            consent=True,
            now=T0,
        )
        assert out["indexed"] == 1 and out["skipped_license"] == 1
        assert out["skipped_consent"] == 1
        assert prov.calls == ["riemann surface"]
        assert retrieve(db, Search(query="Riemann surface"))["items"]
        assert not retrieve(db, Search(query="Paid Hit"))["items"]
        meta = db.execute("SELECT quality_score, next_refresh_at FROM document_meta").fetchone()
        assert meta is not None and meta[1] > T0


def test_p7_connectivity_p8_resources_and_p9_admin_dashboard(tmp_path, monkeypatch):
    # Phase 7: independent connectivity + gradual recovery ramp-up.
    cm = ConnectivityManager(offline_threshold=2, base_backoff_seconds=10.0, clock=lambda: T0)
    cm.register("intl-api", scope="international")
    cm.register("dom-api", scope="domestic")
    cm.record_success("dom-api", now=T0)
    cm.record_failure("intl-api", error="timeout", now=T0)
    cm.record_failure("intl-api", error="timeout", now=T0)
    assert cm.mode() == "domestic_only"
    assert cm.allow_request("dom-api", now=T0) is True
    assert cm.allow_request("intl-api", now=T0) is False
    # After backoff, recovery ramps gradually (0.25 -> 0.5 -> 1.0).
    assert cm.allow_request("intl-api", now=T0 + 30) is True
    cm.record_success("intl-api", now=T0 + 30)
    assert drain_deferred_tasks(cm, "intl-api", 100, base_batch_limit=20, now=T0 + 30) == 5
    cm.record_success("intl-api", now=T0 + 31)
    assert drain_deferred_tasks(cm, "intl-api", 100, base_batch_limit=20, now=T0 + 31) == 10
    cm.record_success("intl-api", now=T0 + 32)
    assert drain_deferred_tasks(cm, "intl-api", 100, base_batch_limit=20, now=T0 + 32) == 20
    assert cm.mode() == "full"

    # Phase 8: small/medium/large profiles, disk/memory pressure never delete existing docs.
    small = get_profile("small")
    medium = get_profile("medium")
    large = get_profile("large")
    assert small.crawler_concurrency < medium.crawler_concurrency < large.crawler_concurrency
    low_disk = evaluate_resource_pressure(
        small,
        ResourceSample(
            free_disk_bytes=1024,
            total_disk_bytes=10**9,
            db_bytes=10**6,
            available_memory_mib=2000,
            rss_mib=100.0,
            cpu_load_1m=0.2,
        ),
    )
    assert low_disk["allow_search"] is True
    assert low_disk["allow_ingest"] is False
    assert low_disk["pause_crawl"] is True
    assert low_disk["delete_existing_docs"] is False

    low_mem = evaluate_resource_pressure(
        small,
        ResourceSample(
            free_disk_bytes=10**11,
            total_disk_bytes=10**11,
            db_bytes=10**6,
            available_memory_mib=128,
            rss_mib=200.0,
            cpu_load_1m=0.2,
        ),
    )
    assert low_mem["allow_search"] is True and low_mem["disable_rerank"] is True
    assert low_mem["crawler_scale"] <= 0.25

    # Phase 9: admin dashboard disabled by default, token-protected when enabled.
    db_path = tmp_path / "admin.db"
    with database(db_path, write=True) as db:
        with db:
            upsert(db, _doc("https://example.org/1", "Doc One", "hello world"))
            register_discovered_source(db, "https://example.org", category="science", lang="en")
    monkeypatch.delenv("SARCHU_ADMIN_TOKEN", raising=False)
    client = TestClient(create_app(db_path))
    assert client.get("/admin/metrics").status_code == 403
    assert client.get("/admin").status_code == 403

    monkeypatch.setenv("SARCHU_ADMIN_TOKEN", "unit-test-admin-token")
    assert (
        client.get("/admin/metrics", headers={"Authorization": "Bearer wrong"}).status_code == 403
    )
    hdrs = {"Authorization": "Bearer unit-test-admin-token"}
    snap_res = client.get("/admin/metrics", headers=hdrs)
    assert snap_res.status_code == 200
    snap = snap_res.json()
    for key in (
        "total_indexed_documents",
        "documents_by_language",
        "documents_by_source",
        "crawl_queue_size",
        "failed_crawl_jobs",
        "documents_per_minute",
        "search_latency_ms",
        "cache_hit_rate",
        "memory_usage",
        "disk_usage",
        "provider_availability",
        "daily_network_usage",
        "last_successful_synchronization",
    ):
        assert key in snap
    dash = client.get("/admin", headers=hdrs)
    assert dash.status_code == 200 and "داشبورد مدیریت سرچو" in dash.text
    assert (
        client.post("/admin/crawler/pause", json={"reason": "maint"}, headers=hdrs).status_code
        == 200
    )
    assert (
        client.post(
            "/admin/sources/status",
            json={"origin": "https://example.org", "decision": "approved", "license_label": "CC0"},
            headers=hdrs,
        ).status_code
        == 200
    )


def test_concurrent_readers_and_writer_on_autonomous_db(tmp_path):
    db_path = tmp_path / "conc.db"
    with database(db_path, write=True) as db:
        with db:
            for i in range(10):
                upsert(
                    db,
                    _doc(f"https://example.org/{i}", f"Topic {i}", "concurrent retrieval sample"),
                )
    errors: list[Exception] = []

    def reader():
        try:
            for _ in range(15):
                with database(db_path) as rdb:
                    assert retrieve(rdb, Search(query="concurrent"))["items"]
        except Exception as exc:
            errors.append(exc)

    def writer():
        try:
            with database(db_path, write=True) as wdb:
                for i in range(10, 20):
                    with wdb:
                        upsert(
                            wdb,
                            _doc(
                                f"https://example.org/{i}",
                                f"Topic {i}",
                                "concurrent retrieval sample",
                            ),
                        )
                    time.sleep(0.005)
        except Exception as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=reader),
        threading.Thread(target=reader),
        threading.Thread(target=writer),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert not errors


def test_p3_crawler_upsert_failure_and_duplicate_suppression(tmp_path, monkeypatch):
    import sqlite3

    import sarchu.crawler as crawler_mod

    origin = "https://dup.example"
    db_path = tmp_path / "dup.db"
    with database(db_path, write=True) as db:
        _setup_crawl(db, origin)
        assert enqueue(db, f"{origin}/first", now=T0).accepted
        dup_enqueue = enqueue(db, f"{origin}/first#frag", now=T0)
        assert dup_enqueue.accepted is False or dup_enqueue.reason == "duplicate"
        assert enqueue(db, f"{origin}/copy", now=T0).accepted

        shared_body = (
            b"<html><head><title>Unique Study</title></head>"
            b"<body><main><p>Substantial reproducible passage about topological spaces "
            b"and compact manifolds used for duplicate detection testing across URLs.</p>"
            b"</main></body></html>"
        )

        def fetch_same(url, **kwargs):
            return FetchResponse(
                url=url,
                status=200,
                content_type="text/html",
                body=shared_body,
                compressed_bytes=len(shared_body),
                etag=None,
                last_modified=None,
                retry_after=None,
                x_robots_tags=(),
                redirects=(),
            )

        # Force SQLite failure inside upsert and verify queue item stays retryable (NOT done).
        real_upsert = crawler_mod.upsert

        def fail_once(*args, **kwargs):
            raise sqlite3.OperationalError("simulated disk write failure")

        monkeypatch.setattr(crawler_mod, "upsert", fail_once)
        res_fail = crawl_batch(
            db,
            db_path=db_path,
            config=CrawlConfig(max_pages=1, revisit_seconds=3600.0, max_concurrency=1),
            license_rules={origin: CrawlLicenseRule("CC0-1.0", allow_full_text=True)},
            fetcher=fetch_same,
            now=T0,
        )
        assert res_fail["processed"] == 1
        row_fail = db.execute(
            "SELECT url, status, attempts, last_error FROM crawl_queue WHERE last_error != ''"
        ).fetchone()
        assert (
            row_fail is not None and row_fail["status"] == "pending" and row_fail["attempts"] == 1
        )
        assert row_fail["last_error"] == "ingest-failed"
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 0

        # Restore upsert and advance time across two cooldown windows (5.0s floor); duplicate must be suppressed.
        monkeypatch.setattr(crawler_mod, "upsert", real_upsert)
        retried_processed = 0
        for step_now in (T0 + 3600.0, T0 + 3606.0):
            r = crawl_batch(
                db,
                db_path=db_path,
                config=CrawlConfig(max_pages=5, revisit_seconds=3600.0, max_concurrency=1),
                license_rules={origin: CrawlLicenseRule("CC0-1.0", allow_full_text=True)},
                fetcher=fetch_same,
                now=step_now,
            )
            retried_processed += r["processed"]
        assert retried_processed == 2
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 1


def test_p1_p6_p9_pagination_crosslang_partial_stability_and_admin_privacy(tmp_path, monkeypatch):
    db_path = tmp_path / "quality.db"
    with database(db_path, write=True) as db:
        with db:
            for i in range(6):
                upsert(
                    db,
                    _doc(
                        f"https://s{i}.example/p",
                        f"Quantum Lattice {i}",
                        f"Detailed note {i} on quantum lattice models and spectra.",
                        published_at=f"2026-0{i + 1}-01T00:00:00Z",
                    ),
                )
            upsert(
                db,
                _doc(
                    "https://fa.example/t",
                    "درخت دودویی",
                    "ساختار داده درخت دودویی برای جست‌وجوی سریع.",
                    lang="fa",
                    aliases=["binary tree"],
                ),
            )

        # Pagination consistency: page 1 + cursor page 2 have zero overlap and stay deterministic.
        p1 = orchestrate_search(
            db, Search(query="quantum lattice", limit=3), mode="local", now_ts=T0
        )
        assert len(p1["items"]) == 3 and p1["next_cursor"]
        p2 = orchestrate_search(
            db,
            Search(query="quantum lattice", limit=3, cursor=p1["next_cursor"]),
            mode="local",
            now_ts=T0,
        )
        assert len(p2["items"]) == 3
        ids1 = [it["id"] for it in p1["items"]]
        ids2 = [it["id"] for it in p2["items"]]
        assert not (set(ids1) & set(ids2))
        p1_again = orchestrate_search(
            db, Search(query="quantum lattice", limit=3), mode="local", now_ts=T0
        )
        assert [it["id"] for it in p1_again["items"]] == ids1

        # Cross-language retrieval via English alias on Persian document.
        cross = orchestrate_search(db, Search(query="binary tree"), mode="local", now_ts=T0)
        assert cross["items"] and cross["items"][0]["lang"] == "fa"

        # Partial vs exact matching (bilingual question partial fallback preserves strict keywords).
        exact_q = orchestrate_search(
            db,
            Search(query='"quantum lattice nonexistentterm"', allow_partial=False),
            mode="local",
            now_ts=T0,
        )
        partial_q = orchestrate_search(
            db,
            Search(query="quantum lattice nonexistentterm?", allow_partial=True),
            mode="local",
            now_ts=T0,
        )
        assert not exact_q["items"] and partial_q["items"]
        assert "fts5-partial" in partial_q["retrievers"]

        # DOI and quoted queries in Stage 11 gap recording must not crash or store raw syntax.
        for gq in ("10.1000/absent999", '"absent exact phrase"'):
            events = list(
                orchestrate_stream(
                    db,
                    Search(query=gq),
                    mode="auto",
                    online_allowed=False,
                    record_gaps=True,
                    now_ts=T0,
                )
            )
            assert events[0][0] == "local"
        assert db.execute("SELECT count(*) FROM expansion_jobs").fetchone()[0] == 0

    # Admin snapshot must NEVER leak raw query text or admin token secret.
    secret = "super-secret-admin-tok-999"
    sensitive_query = "private-patient-query-xyzzy"
    monkeypatch.setenv("SARCHU_ADMIN_TOKEN", secret)
    client = TestClient(create_app(db_path))
    client.post("/v1/search/orchestrate", json={"query": sensitive_query, "mode": "local"})
    raw_metrics = client.get("/admin/metrics", headers={"Authorization": f"Bearer {secret}"})
    assert raw_metrics.status_code == 200
    body = raw_metrics.text
    assert secret not in body
    assert sensitive_query not in body
