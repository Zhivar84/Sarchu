"""End-to-end integration tests for autonomous search review fixes (fix/autonomous-integration).

Covers atomic concurrent quota reservation, UTC day rollover, consent-gated expansion
and recovery, default local ordering parity, explicit admin online configuration,
POST SSE streaming without query text in URLs, offline persistence after restart,
and full source -> robots -> seed -> crawl -> local search lifecycle.
"""

import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from sarchu.__main__ import main as cli_main
from sarchu.api import create_app
from sarchu.crawler import CrawlConfig, CrawlLicenseRule, crawl_batch
from sarchu.expansion import record_expansion_gap, recover_expansion_jobs, run_expansion_pipeline
from sarchu.fetch import FetchResponse
from sarchu.orchestrator import orchestrate_search
from sarchu.policy import set_global_pause
from sarchu.providers import (
    LiveResult,
    MockProvider,
    OnlineConfig,
    ProviderBudget,
    ProviderPolicy,
    ResilientProviderRunner,
)
from sarchu.resources import ResourceSample
from sarchu.search import Search, retrieve
from sarchu.store import Document, database, upsert

T0 = 1_767_225_600.0


def _healthy_resources(_path):
    # Persistence is gated on host disk/memory; keep the test hermetic on small runners.
    return ResourceSample(32 << 30, 64 << 30, 1024, 4096, 32, 0)


UA = "SarchuBot/0.3 (+mailto:ops@example.org)"


def test_concurrent_workers_strict_persistent_quota_and_utc_rollover(tmp_path):
    db_path = tmp_path / "race.db"
    with database(db_path, write=True):
        pass

    lock = threading.Lock()
    call_count = 0

    class CountingProvider:
        provider_id = "race-api"

        def search(self, query: str, *, timeout_seconds: float) -> list[LiveResult]:
            nonlocal call_count
            time.sleep(0.03)
            with lock:
                call_count += 1
            return [
                LiveResult(
                    "https://open.example/hit",
                    f"Result {query}",
                    "Abstract body",
                    "race-api",
                    storable=True,
                )
            ]

    policy = ProviderPolicy(
        provider_id="race-api",
        endpoint_label="mock://race",
        enabled=True,
        daily_call_limit=1,
        daily_cost_cents_limit=10,
        cost_per_call_cents=1,
        min_interval_seconds=0,
        base_backoff_seconds=0,
        cache_ttl_seconds=0,
    )
    provider = CountingProvider()
    runner = ResilientProviderRunner()

    def worker(idx: int):
        return runner.execute(
            f"q-{idx}",
            consent=True,
            provider=provider,
            policy=policy,
            quota_db_path=db_path,
            now=T0,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(worker, (1, 2)))

    assert call_count == 1
    assert sum(1 for r in results if r["live_items"]) == 1
    assert sum(1 for r in results if "live-quota-exhausted" in r["degraded"]) == 1

    # Next UTC day rolls quota cleanly.
    next_day = runner.execute(
        "q-next-day",
        consent=True,
        provider=provider,
        policy=policy,
        quota_db_path=db_path,
        now=T0 + 86400.0,
    )
    assert call_count == 2 and next_day["live_items"]

    # Temporary ProviderBudget may only be STRICTER than persistent quota.
    tight_budget = ProviderBudget(calls_used=5, cost_cents_used=0)
    blocked = runner.execute(
        "q-tight",
        consent=True,
        provider=provider,
        policy=ProviderPolicy(**{**policy.__dict__, "daily_call_limit": 5}),
        budget=tight_budget,
        quota_db_path=db_path,
        now=T0 + 86400.0,
    )
    assert call_count == 2 and blocked["degraded"] == ["live-quota-exhausted"]


def test_expansion_consent_recovery_and_pause_respect(tmp_path):
    db_path = tmp_path / "exp_safe.db"
    prov = MockProvider(
        provider_id="exp-mock",
        results=[
            LiveResult(
                "https://open.example/a",
                "Open Topic",
                "Open abstract",
                "exp-mock",
                storable=True,
                license="CC-BY-SA-4.0",
                content_level="abstract",
            )
        ],
    )
    pol = ProviderPolicy(
        provider_id="exp-mock",
        endpoint_label="mock://exp",
        enabled=True,
        daily_call_limit=5,
        daily_cost_cents_limit=5,
        allow_storage=True,
    )
    with database(db_path, write=True) as db:
        record_expansion_gap(db, "secret topic", lang="en", consent=False, now=T0)
        record_expansion_gap(db, "approved topic", lang="en", consent=True, now=T0)
        # Re-recording with consent=False must never drop existing consent or elevate unconsented.
        record_expansion_gap(db, "secret topic", lang="en", consent=False, now=T0 + 1)
        assert (
            db.execute(
                "SELECT consented FROM expansion_jobs WHERE topic_key='secret topic'"
            ).fetchone()[0]
            == 0
        )
        # Mark approved job as interrupted 'running' and recover WITHOUT granting consent to secret.
        with db:
            db.execute(
                "UPDATE expansion_jobs SET status='running' WHERE topic_key='approved topic'"
            )
        assert recover_expansion_jobs(db, now=T0 + 2) == 1
        assert (
            db.execute(
                "SELECT consented FROM expansion_jobs WHERE topic_key='secret topic'"
            ).fetchone()[0]
            == 0
        )
        # Worker paused while global crawl pause active.
        paused_out = run_expansion_pipeline(
            db, providers=[(prov, pol)], consent=True, respect_crawl_pause=True, now=T0 + 3
        )
        assert paused_out["paused"] is True and not prov.calls
        # Worker without explicit consent refuses to send anything.
        no_consent = run_expansion_pipeline(
            db, providers=[(prov, pol)], consent=False, respect_crawl_pause=False, now=T0 + 4
        )
        assert no_consent["paused"] is True and not prov.calls
        # Unpause and run with consent: ONLY 'approved topic' is sent.
        set_global_pause(db, False, reason="test", now=T0 + 5)
        out = run_expansion_pipeline(
            db, providers=[(prov, pol)], consent=True, respect_crawl_pause=True, now=T0 + 6
        )
        assert prov.calls == ["approved topic"]
        assert out["indexed"] == 1 and out["skipped_consent"] == 1


def test_default_local_orchestrate_matches_retrieve_order(tmp_path):
    with database(tmp_path / "order.db", write=True) as db:
        with db:
            upsert(
                db,
                Document(
                    url="https://a.example/1",
                    title="Hyperbolic Geometry",
                    text="Classic foundational article about hyperbolic geometry.",
                    lang="en",
                    content_level="abstract",
                    license="CC-BY-SA-4.0",
                    published_at="2010-01-01T00:00:00Z",
                ),
            )
            upsert(
                db,
                Document(
                    url="https://b.example/2",
                    title="Hyperbolic Geometry Notes",
                    text="Fresh notes about hyperbolic geometry and curvature.",
                    lang="en",
                    content_level="full_text",
                    license="CC-BY-SA-4.0",
                    published_at="2026-12-20T00:00:00Z",
                ),
            )
        base = retrieve(db, Search(query="hyperbolic geometry"))
        orch = orchestrate_search(db, Search(query="hyperbolic geometry"), mode="local")
        assert [it["id"] for it in orch["items"]] == [it["id"] for it in base["items"]]


def test_e2e_api_stream_persist_and_offline_restart_plus_non_storable_isolation(
    tmp_path, monkeypatch
):
    monkeypatch.setattr("sarchu.orchestrator.sample_system_resources", _healthy_resources)
    db_path = tmp_path / "e2e.db"
    with database(db_path, write=True) as db:
        set_global_pause(db, False, reason="integration-test", now=T0)
        with db:
            upsert(
                db,
                Document(
                    url="https://local.example/keep",
                    title="Local Anchor",
                    text="Existing local document preserved even if online fails.",
                    lang="en",
                    content_level="abstract",
                    license="CC0-1.0",
                ),
            )

    # Default app ignores request consent when admin has not enabled online mode.
    with TestClient(create_app(db_path)) as default_client:
        exp = default_client.get("/v1/explore").json()
        assert exp["online_available"] is False
        r_def = default_client.post(
            "/v1/search/orchestrate",
            json={"query": "quantum magnet", "mode": "auto", "consent": True},
        )
        assert r_def.status_code == 200 and "online-disabled" in r_def.json()["degraded"]

    # Web UI uses POST stream & includes mode/consent controls without query text in GET stream URL.
    with TestClient(create_app(db_path)) as ui_client:
        html = ui_client.get("/").text
        assert 'id="mode"' in html and 'id="consent"' in html
        js = ui_client.get("/assets/app.js").text
        assert "/v1/search/stream" in js and 'method:"POST"' in js

    # Admin enables online provider with explicit persistence.
    mixed_prov = MockProvider(
        provider_id="mixed-api",
        results=[
            LiveResult(
                "https://open.example/storable",
                "Quantum Magnet Open",
                "Open licensed abstract on quantum magnet physics.",
                "mixed-api",
                storable=True,
                license="CC-BY-SA-4.0",
                lang="en",
                content_level="abstract",
                topics=["physics"],
            ),
            LiveResult(
                "https://paid.example/nostore",
                "Quantum Magnet Secret",
                "Proprietary snippet must never be cached or indexed.",
                "mixed-api",
                storable=False,
                license="proprietary-live-only",
                lang="en",
                content_level="abstract",
                topics=["physics"],
            ),
        ],
    )
    mixed_pol = ProviderPolicy(
        provider_id="mixed-api",
        endpoint_label="mock://mixed",
        enabled=True,
        daily_call_limit=5,
        daily_cost_cents_limit=0,
        allow_storage=True,
        cache_ttl_seconds=300.0,
    )
    cfg = OnlineConfig(
        enabled=True,
        allow_storage=True,
        persist_index=True,
        providers_override=((mixed_prov, mixed_pol),),
    )
    with TestClient(create_app(db_path, online_config=cfg)) as client:
        assert client.get("/v1/explore").json()["online_available"] is True
        # Filters apply cleanly to live results.
        filtered = client.post(
            "/v1/search/orchestrate",
            json={
                "query": "quantum magnet",
                "mode": "online",
                "consent": True,
                "filters": {"type": "paper"},
            },
        )
        assert filtered.status_code == 200 and filtered.json()["items"] == []
        # POST SSE stream carries private query in body (not URL), emits local then supplement.
        # available_offline=True must exclude live-only items that are not yet stored locally.
        live_off = client.post(
            "/v1/search/orchestrate",
            json={
                "query": "quantum magnet",
                "mode": "online",
                "consent": True,
                "filters": {"available_offline": True},
            },
        )
        assert live_off.status_code == 200 and live_off.json()["items"] == []
        stream = client.post(
            "/v1/search/stream",
            json={
                "query": "quantum magnet",
                "mode": "auto",
                "consent": True,
            },
        )
        assert stream.status_code == 200
        assert "event: local" in stream.text and "event: supplement" in stream.text
        assert "Quantum Magnet Open" in stream.text

    # Non-storable item must NEVER enter documents, provider_cache or expansion_jobs.
    with database(db_path, write=True) as db:
        titles = {r[0] for r in db.execute("SELECT title FROM documents")}
        assert "Quantum Magnet Open" in titles
        assert "Quantum Magnet Secret" not in titles
        cache_rows = [r[0] for r in db.execute("SELECT payload FROM provider_cache")]
        assert all("Quantum Magnet Secret" not in p for p in cache_rows)
        with db:
            db.execute("DELETE FROM provider_cache")

    # Restart completely offline with blocked network and empty cache: storable doc stays searchable.
    def no_net(*args, **kwargs):
        raise AssertionError("network must not be called offline")

    with TestClient(create_app(db_path, online_config=OnlineConfig(enabled=False))) as offline:
        with monkeypatch.context() as m:
            m.setattr(socket.socket, "connect", no_net)
            m.setattr(socket, "getaddrinfo", no_net)
            with database(db_path) as rdb:
                local_hit = orchestrate_search(
                    rdb, Search(query="Quantum Magnet Open"), mode="local"
                )
                assert (
                    local_hit["items"] and local_hit["items"][0]["title"] == "Quantum Magnet Open"
                )
        _ = offline

    # Failing provider never erases local results.
    boom = MockProvider(provider_id="boom-api")
    boom.fail_with = TimeoutError()
    boom_cfg = OnlineConfig(
        enabled=True,
        providers_override=(
            (
                boom,
                ProviderPolicy(
                    provider_id="boom-api",
                    endpoint_label="mock://boom",
                    enabled=True,
                    daily_call_limit=5,
                    daily_cost_cents_limit=0,
                    max_retries=0,
                    allow_storage=False,
                ),
            ),
        ),
    )
    with TestClient(create_app(db_path, online_config=boom_cfg)) as fail_client:
        res = fail_client.post(
            "/v1/search/orchestrate",
            json={"query": "Local Anchor", "mode": "online", "consent": True},
        )
        assert res.status_code == 200
        assert res.json()["degraded"] == ["boom-api:live-timeout"]
        auto_res = fail_client.post(
            "/v1/search/orchestrate",
            json={"query": "Local Anchor", "mode": "auto", "consent": True},
        )
        assert auto_res.status_code == 200
        # Local Anchor stays intact even though auto may not trigger or provider fails.
        assert any(it["title"] == "Local Anchor" for it in auto_res.json()["items"])


def test_e2e_cli_source_robots_seed_crawl_and_local_search(tmp_path, monkeypatch):
    db_path = tmp_path / "cli_crawl.db"
    with database(db_path, write=True):
        pass
    origin = "https://handbook.example"

    def run_cli(*argv: str) -> int:
        monkeypatch.setattr("sys.argv", ["sarchu", "--db", str(db_path), *argv])
        return cli_main()

    assert (
        run_cli("sources", "approve", origin, "--license", "CC-BY-SA-4.0", "--daily-requests", "20")
        == 0
    )
    assert run_cli("crawl-setup", "--user-agent", UA) == 0
    assert (
        run_cli("crawl-robots", origin, "--status", "200", "--body", "User-agent: *\nAllow: /\n")
        == 0
    )
    assert run_cli("crawl-seed", f"{origin}/guide") == 0
    assert run_cli("crawl-control", "resume", "--reason", "test") == 0

    html = (
        b"<html><head><title>Offline Handbook</title></head>"
        b"<body><main><p>Complete verified guide crawled into local offline index.</p>"
        b"</main></body></html>"
    )
    with database(db_path, write=True) as db:
        out = crawl_batch(
            db,
            db_path=db_path,
            config=CrawlConfig(max_pages=5, revisit_seconds=3600.0, max_concurrency=1),
            license_rules={origin: CrawlLicenseRule("CC-BY-SA-4.0", allow_full_text=True)},
            fetcher=lambda url, **kw: FetchResponse(
                url=url,
                status=200,
                content_type="text/html",
                body=html,
                compressed_bytes=len(html),
                etag='"v1"',
                last_modified=None,
                retry_after=None,
                x_robots_tags=(),
                redirects=(),
            ),
            now=time.time(),
        )
        assert out["processed"] == 1
        hits = retrieve(db, Search(query="Offline Handbook"))["items"]
        assert hits and hits[0]["content_level"] == "full_text"
