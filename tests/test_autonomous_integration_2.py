"""Supplementary regression and end-to-end integration tests for review round 2."""

import json
import socket

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.expansion import record_expansion_gap, run_expansion_pipeline
from sarchu.orchestrator import orchestrate_search
from sarchu.policy import set_global_pause
from sarchu.providers import (
    LiveResult,
    MockProvider,
    OnlineConfig,
    ProviderPolicy,
    ResilientProviderRunner,
    build_online_providers,
)
from sarchu.search import Search
from sarchu.store import Document, database, delete, upsert

URL = "https://en.wikipedia.org/wiki/Neutrino"
T0 = 1_767_225_600.0


def test_worker_and_online_preserve_full_text_aliases_and_honor_tombstones(tmp_path):
    path = tmp_path / "preserve.db"
    original = "Neutrino observatory. Complete verified local full text paragraph."
    deleted_url = "https://en.wikipedia.org/wiki/Removed_Page"
    with database(path, write=True) as db:
        set_global_pause(db, False, reason="test", now=T0)
        with db:
            upsert(
                db,
                Document(
                    url=URL,
                    title="Neutrino Full Title",
                    lang="en",
                    text=original,
                    content_level="full_text",
                    license="CC-BY-SA-4.0",
                    aliases=["neutrinos", "نوترینو"],
                    topics=["custom-topic"],
                ),
            )
        delete(db, deleted_url, reason="publisher-noindex")

    prov = MockProvider(
        provider_id="mock-wiki",
        results=[
            LiveResult(
                URL,
                "Short Title",
                "Tiny snippet.",
                "mock-wiki",
                storable=True,
                license="CC-BY-SA-4.0",
                lang="en",
                content_level="abstract",
                topics=["physics"],
            ),
            LiveResult(
                deleted_url,
                "Removed Page",
                "Must stay tombstoned.",
                "mock-wiki",
                storable=True,
                license="CC-BY-SA-4.0",
                lang="en",
                content_level="abstract",
            ),
        ],
    )
    pol = ProviderPolicy(
        provider_id="mock-wiki",
        endpoint_label="mock://wiki",
        enabled=True,
        daily_call_limit=10,
        allow_storage=True,
        cache_ttl_seconds=0,
    )
    with database(path, write=True) as db:
        record_expansion_gap(db, "neutrino", lang="en", consent=True, now=T0)
        res = run_expansion_pipeline(
            db, providers=[(prov, pol)], consent=True, respect_crawl_pause=True, now=T0
        )
        assert res["skipped_license"] == 1
        row = db.execute(
            "SELECT title, level, body, license, aliases, topics FROM documents WHERE url=?",
            (URL,),
        ).fetchone()
        assert row["title"] == "Neutrino Full Title"
        assert row["level"] == "full_text"
        assert row["body"] == original
        assert row["license"] == "CC-BY-SA-4.0"
        assert json.loads(row["aliases"]) == ["neutrinos", "نوترینو"]
        assert "custom-topic" in json.loads(row["topics"])
        assert db.execute("SELECT 1 FROM documents WHERE url=?", (deleted_url,)).fetchone() is None


def test_brave_blocked_with_unknown_cost_or_zero_budget(tmp_path, monkeypatch):
    monkeypatch.setenv("BRAVE_SEARCH_API_KEY", "fake-test-key")
    # Unknown price (brave_cost_cents=None) must NOT be enabled even with positive budget.
    cfg_unknown = OnlineConfig(
        enabled=True, provider_ids=("brave",), daily_cost_cents_limit=100, brave_cost_cents=None
    )
    assert build_online_providers(cfg_unknown) == []
    # Known price but zero/insufficient budget must NOT be enabled.
    cfg_insufficient = OnlineConfig(
        enabled=True, provider_ids=("brave",), daily_cost_cents_limit=4, brave_cost_cents=5
    )
    assert build_online_providers(cfg_insufficient) == []
    # Direct runner guard also refuses Brave with cost_per_call_cents=0.
    fake = MockProvider(provider_id="brave")
    pol = ProviderPolicy(
        provider_id="brave",
        endpoint_label="https://api.search.brave.com",
        enabled=True,
        daily_call_limit=5,
        daily_cost_cents_limit=100,
        cost_per_call_cents=0,
        allow_storage=False,
    )
    with database(tmp_path / "brave.db", write=True) as db:
        out = ResilientProviderRunner().execute(
            "neutrino", consent=True, provider=fake, policy=pol, db=db, now=T0
        )
        assert not fake.calls and out["degraded"] == ["live-cost-unknown"]


def test_completed_job_consumes_consent_and_allows_fresh_explicit_reconsent(tmp_path):
    prov = MockProvider(
        provider_id="rc-mock",
        results=[
            LiveResult(
                "https://open.example/rc",
                "Fresh",
                "Fresh abstract",
                "rc-mock",
                storable=True,
                license="CC0-1.0",
                content_level="abstract",
            )
        ],
    )
    pol = ProviderPolicy(
        provider_id="rc-mock",
        endpoint_label="mock://rc",
        enabled=True,
        daily_call_limit=10,
        allow_storage=True,
        cache_ttl_seconds=0,
    )
    with database(tmp_path / "reconsent.db", write=True) as db:
        record_expansion_gap(db, "neutrino", consent=True, now=T0)
        run_expansion_pipeline(db, providers=[(prov, pol)], consent=True, now=T0)
        row = db.execute("SELECT status, consented, deficit_count FROM expansion_jobs").fetchone()
        assert tuple(row) == ("done", 0, 1)
        # Unconsented repeat increments demand counter only.
        record_expansion_gap(db, "neutrino", consent=False, now=T0 + 1)
        run_expansion_pipeline(db, providers=[(prov, pol)], consent=True, now=T0 + 2)
        row = db.execute("SELECT status, consented, deficit_count FROM expansion_jobs").fetchone()
        assert tuple(row) == ("done", 0, 2) and prov.calls == ["neutrino"]
        # Explicit fresh consent reactivates the job once.
        record_expansion_gap(db, "neutrino", consent=True, now=T0 + 3)
        run_expansion_pipeline(db, providers=[(prov, pol)], consent=True, now=T0 + 4)
        assert prov.calls == ["neutrino", "neutrino"]
        row = db.execute("SELECT status, consented FROM expansion_jobs").fetchone()
        assert tuple(row) == ("done", 0)


def test_auto_pagination_walks_all_local_pages_without_duplicates_and_stale_cursor(tmp_path):
    path = tmp_path / "paginate.db"
    with database(path, write=True) as db, db:
        for i in range(3):
            upsert(
                db,
                Document(
                    url=f"https://local.example/{i}",
                    title=f"Neutrino {i}",
                    lang="en",
                    content_level="metadata",
                    license="CC0-1.0",
                ),
            )
    prov = MockProvider(
        provider_id="pg-mock",
        results=[
            LiveResult(
                "https://live.example/extra",
                "Neutrino Live",
                "Live only.",
                "pg-mock",
                storable=False,
                lang="en",
                content_level="abstract",
            )
        ],
    )
    pol = ProviderPolicy(
        provider_id="pg-mock",
        endpoint_label="mock://pg",
        enabled=True,
        daily_call_limit=10,
        cache_ttl_seconds=0,
    )
    cfg = OnlineConfig(enabled=True, providers_override=((prov, pol),))
    seen_urls: list[str] = []
    with TestClient(create_app(path, online_config=cfg)) as client:
        cursor = None
        for _ in range(3):
            r = client.post(
                "/v1/search/orchestrate",
                json={
                    "query": "neutrino",
                    "mode": "auto",
                    "consent": True,
                    "limit": 1,
                    "cursor": cursor,
                },
            )
            assert r.status_code == 200
            data = r.json()
            assert len(data["items"]) == 1
            seen_urls.append(data["items"][0]["source_url"])
            cursor = data["next_cursor"]
        assert len(set(seen_urls)) == 3 and cursor is None

        # Grab page 1 cursor, mutate index generation, and confirm 409 StaleCursor.
        c1 = client.post(
            "/v1/search/orchestrate",
            json={"query": "neutrino", "mode": "auto", "consent": True, "limit": 1},
        ).json()["next_cursor"]
        assert c1
        with database(path, write=True) as db, db:
            upsert(
                db,
                Document(
                    url="https://local.example/99",
                    title="Neutrino New",
                    lang="en",
                    content_level="metadata",
                    license="CC0-1.0",
                ),
            )
        stale = client.post(
            "/v1/search/orchestrate",
            json={
                "query": "neutrino",
                "mode": "auto",
                "consent": True,
                "limit": 1,
                "cursor": c1,
            },
        )
        assert stale.status_code == 409


def test_opt_in_gap_queue_e2e_expand_restart_offline_and_web_guidance(tmp_path, monkeypatch):
    path = tmp_path / "gap_e2e.db"
    with database(path, write=True) as db:
        set_global_pause(db, False, reason="test", now=T0)

    failing = MockProvider(provider_id="gap-mock")
    failing.fail_with = TimeoutError()
    pol = ProviderPolicy(
        provider_id="gap-mock",
        endpoint_label="mock://gap",
        enabled=True,
        daily_call_limit=10,
        max_retries=0,
        allow_storage=True,
        cache_ttl_seconds=0,
    )
    cfg = OnlineConfig(
        enabled=True,
        allow_storage=True,
        allow_record_gaps=True,
        providers_override=((failing, pol),),
    )
    with TestClient(create_app(path, online_config=cfg)) as client:
        assert client.get("/v1/explore").json()["record_gaps_available"] is True
        # Local or missing queue_gap NEVER records a job.
        client.post(
            "/v1/search/orchestrate",
            json={"query": "fermion star", "mode": "local", "consent": True, "queue_gap": True},
        )
        client.post(
            "/v1/search/orchestrate",
            json={"query": "fermion star", "mode": "auto", "consent": True, "queue_gap": False},
        )
        with database(path) as db:
            assert db.execute("SELECT count(*) FROM expansion_jobs").fetchone()[0] == 0

        # Explicit queue_gap=True on failing auto request records consented pending job.
        res = client.post(
            "/v1/search/orchestrate",
            json={"query": "fermion star", "mode": "auto", "consent": True, "queue_gap": True},
        )
        assert res.status_code == 200 and res.json()["gap_queued"] is True

        # Web UI exposes separate queue-gap opt-in, clears stream indicator and explains modes.
        html = client.get("/").text
        js = client.get("/assets/app.js").text
        assert 'id="queue-gap"' in html
        assert "stream-pending" in js and "finally" in js
        assert "تکمیل بعدی" in js

    # Read-only direct call with record_gaps=True and no writer reports gap-record-failed visibly.
    with database(path) as ro_db:
        ro_res = orchestrate_search(
            ro_db,
            Search(query="boson ring"),
            mode="auto",
            providers=[(failing, pol)],
            online_allowed=True,
            consent=True,
            record_gaps=True,
            queue_gap_consent=True,
            now_ts=T0,
        )
        assert "gap-record-failed" in ro_res["degraded"]

    # Provider recovers -> bounded expand indexes storable result -> empty cache -> offline search.
    ok_prov = MockProvider(
        provider_id="gap-mock",
        results=[
            LiveResult(
                "https://open.example/fermion-star",
                "Fermion Star",
                "Licensed overview of fermion star equilibrium.",
                "gap-mock",
                storable=True,
                license="CC-BY-SA-4.0",
                lang="en",
                content_level="abstract",
            )
        ],
    )
    with database(path, write=True) as db:
        out = run_expansion_pipeline(
            db, providers=[(ok_prov, pol)], consent=True, respect_crawl_pause=True, now=T0 + 10
        )
        assert out["indexed"] == 1
        with db:
            db.execute("DELETE FROM provider_cache")

    def no_net(*args, **kwargs):
        raise AssertionError("network forbidden offline")

    with monkeypatch.context() as m:
        m.setattr(socket.socket, "connect", no_net)
        m.setattr(socket, "getaddrinfo", no_net)
        with database(path) as rdb:
            found = orchestrate_search(rdb, Search(query="Fermion Star"), mode="local")
            assert found["items"] and found["items"][0]["title"] == "Fermion Star"
