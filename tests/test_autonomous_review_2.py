"""Offline acceptance checks for b552dad. No external API or credentials required."""

import json

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.expansion import record_expansion_gap, run_expansion_pipeline
from sarchu.policy import set_global_pause
from sarchu.providers import (
    LiveResult,
    MockProvider,
    OnlineConfig,
    ProviderPolicy,
    WikipediaProvider,
    build_online_providers,
)
from sarchu.resources import ResourceSample
from sarchu.store import Document, database, upsert

ENDPOINT = "/v1/search/orchestrate"
URL = "https://en.wikipedia.org/wiki/Neutrino"


def _provider():
    provider = MockProvider(
        provider_id="test",
        results=[
            LiveResult(
                "https://live.example/new",
                "Neutrino physics",
                "External only.",
                "test",
                lang="en",
                content_level="abstract",
                storable=False,
            )
        ],
    )
    policy = ProviderPolicy(
        provider_id="test",
        endpoint_label="mock://test",
        enabled=True,
        daily_call_limit=10,
        min_interval_seconds=0,
        cache_ttl_seconds=0,
    )
    return provider, policy


def _wiki(path, monkeypatch):
    with database(path, write=True) as db:
        set_global_pause(db, False, reason="offline-test", now=1767225600)
    monkeypatch.setenv("SARCHU_ONLINE_ENABLED", "1")
    monkeypatch.setenv("SARCHU_ONLINE_PROVIDERS", "wikipedia:en")
    monkeypatch.setenv("SARCHU_ONLINE_ALLOW_STORAGE", "1")
    monkeypatch.setenv("SARCHU_ONLINE_PERSIST_INDEX", "1")

    def transport(self, url, *, timeout_seconds, extra_headers=None):
        assert url.startswith("https://en.wikipedia.org/w/api.php?")
        return json.dumps(
            {"query": {"search": [{"title": "Neutrino", "snippet": "Neutrino particle overview."}]}}
        ).encode()

    monkeypatch.setattr(WikipediaProvider, "_get_bytes", transport)
    # Persistence is gated on host disk/memory; keep the test hermetic on small runners.
    monkeypatch.setattr(
        "sarchu.orchestrator.sample_system_resources",
        lambda _path: ResourceSample(32 << 30, 64 << 30, 1024, 4096, 32, 0),
    )
    return TestClient(create_app(path))


def test_wiki_fixture_survives_restart_without_cached_results(tmp_path, monkeypatch):
    path = tmp_path / "restart.db"
    with _wiki(path, monkeypatch) as client:
        with database(path) as db:
            assert db.execute("SELECT COUNT(*) FROM documents").fetchone()[0] == 0
        stream = client.post(
            "/v1/search/stream", json={"query": "neutrino", "mode": "auto", "consent": True}
        )
        assert stream.status_code == 200
        events = [
            json.loads(line[6:]) for line in stream.text.splitlines() if line.startswith("data: ")
        ]
        assert [e["phase"] for e in events] == ["local", "supplement"]
        assert not events[0]["items"]
        assert events[1]["persisted_count"] == 1
    with database(path, write=True) as db, db:
        db.execute("DELETE FROM provider_cache")
    with TestClient(create_app(path, online_config=OnlineConfig(enabled=False))) as offline:
        result = offline.post(ENDPOINT, json={"query": "neutrino", "mode": "local"}).json()
        assert result["items"][0]["source_url"] == URL


def test_online_snippet_does_not_replace_existing_full_text(tmp_path, monkeypatch):
    path = tmp_path / "archive.db"
    original = "Neutrino observatory. A local paragraph about scintillation."
    with database(path, write=True) as db, db:
        upsert(
            db,
            Document(
                url=URL,
                title="Neutrino",
                lang="en",
                text=original,
                content_level="full_text",
                license="CC-BY-SA-4.0",
                aliases=["neutrinos"],
            ),
        )
    with _wiki(path, monkeypatch) as client:
        r = client.post(ENDPOINT, json={"query": "neutrino", "mode": "online", "consent": True})
        assert r.status_code == 200
        assert r.json()["online_triggered"]
    with database(path) as db:
        row = db.execute("SELECT level,body FROM documents WHERE url=?", (URL,)).fetchone()
        assert tuple(row) == ("full_text", original)


def test_an_unconsented_repeat_cannot_reactivate_a_completed_job(tmp_path):
    pair = _provider()
    with database(tmp_path / "jobs.db", write=True) as db:
        record_expansion_gap(db, "neutrino", consent=True)
        run_expansion_pipeline(db, providers=[pair], consent=True)
        assert pair[0].calls == ["neutrino"]
        assert db.execute("SELECT status FROM expansion_jobs").fetchone()[0] == "done"
        record_expansion_gap(db, "neutrino", consent=False)
        run_expansion_pipeline(db, providers=[pair], consent=True)
        assert pair[0].calls == ["neutrino"]


def test_no_paid_connector_with_zero_budget(tmp_path, monkeypatch):
    monkeypatch.setenv("BRAVE_SEARCH_API_KEY", "test-placeholder")
    cfg = OnlineConfig(enabled=True, provider_ids=("brave",), daily_cost_cents_limit=0)
    for provider, policy in build_online_providers(cfg):
        fake = MockProvider(provider_id=provider.provider_id)
        safe = OnlineConfig(enabled=True, providers_override=((fake, policy),))
        path = tmp_path / "budget.db"
        with database(path, write=True):
            pass
        with TestClient(create_app(path, online_config=safe)) as client:
            response = client.post(
                ENDPOINT, json={"query": "neutrino", "mode": "online", "consent": True}
            )
            assert response.status_code == 200
        assert not fake.calls


def test_offline_filter_does_not_return_live_only_abstract(tmp_path):
    path = tmp_path / "filter.db"
    with database(path, write=True):
        pass
    pair = _provider()
    cfg = OnlineConfig(enabled=True, providers_override=(pair,))
    with TestClient(create_app(path, online_config=cfg)) as client:
        response = client.post(
            ENDPOINT,
            json={
                "query": "neutrino",
                "mode": "auto",
                "consent": True,
                "filters": {"available_offline": True},
            },
        )
        assert response.status_code == 200
        assert response.json()["items"] == []


def test_auto_supplement_does_not_hide_remaining_local_pages(tmp_path):
    path = tmp_path / "pages.db"
    with database(path, write=True) as db, db:
        for i in range(3):
            upsert(
                db,
                Document(
                    url=f"https://local.example/{i}",
                    title=f"Neutrino {i}",
                    lang="en",
                    content_level="metadata",
                    license="CC0",
                ),
            )
    cfg = OnlineConfig(enabled=True, providers_override=(_provider(),))
    with TestClient(create_app(path, online_config=cfg)) as client:
        response = client.post(
            "/v1/search/stream",
            json={"query": "neutrino", "mode": "auto", "consent": True, "limit": 1},
        )
        events = [
            json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")
        ]
        assert events[0]["next_cursor"]
        assert events[-1]["next_cursor"]
