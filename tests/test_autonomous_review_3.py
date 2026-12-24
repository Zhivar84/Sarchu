"""Offline combinations not covered by the individual integration scenarios at ea83052."""

import json

from fastapi.testclient import TestClient

from sarchu.__main__ import main
from sarchu.api import create_app
from sarchu.expansion import record_expansion_gap, run_expansion_pipeline
from sarchu.policy import set_global_pause
from sarchu.providers import (
    LiveResult,
    MockProvider,
    OnlineConfig,
    ProviderPolicy,
    WikipediaProvider,
)
from sarchu.resources import ResourceSample
from sarchu.store import Document, database, upsert

ENDPOINT = "/v1/search/orchestrate"


def _policy():
    return ProviderPolicy(
        provider_id="test",
        endpoint_label="mock://test",
        enabled=True,
        daily_call_limit=10,
        min_interval_seconds=0,
        max_retries=0,
        allow_storage=True,
        cache_ttl_seconds=0,
    )


def _healthy(_path):
    return ResourceSample(32 << 30, 64 << 30, 1024, 4096, 32, 0)


def test_api_gap_to_cli_expand_to_new_offline_app(tmp_path, monkeypatch, capsys):
    """Use the actual CLI and Wikipedia parser with fake bytes and no live service."""
    path = tmp_path / "archive.db"
    with database(path, write=True) as db:
        set_global_pause(db, False, reason="fixture", now=1767225600)
    for name, value in {
        "ENABLED": "1",
        "PROVIDERS": "wikipedia:en",
        "ALLOW_STORAGE": "1",
        "PERSIST_INDEX": "0",
        "RECORD_GAPS": "1",
        "DAILY_CALL_LIMIT": "20",
    }.items():
        monkeypatch.setenv("SARCHU_ONLINE_" + name, value)
    monkeypatch.setattr("sarchu.expansion.sample_system_resources", _healthy)
    responses = []

    def fixture(self, url, *, timeout_seconds, extra_headers=None):
        return json.dumps({"query": {"search": responses}}).encode()

    monkeypatch.setattr(WikipediaProvider, "_get_bytes", fixture)
    request = {"query": "helium star", "mode": "auto", "consent": True, "queue_gap": True}
    with TestClient(create_app(path)) as client:
        result = client.post(ENDPOINT, json=request).json()
        assert not result["items"] and result["gap_queued"]
    responses.append({"title": "Helium star", "snippet": "An overview of helium star formation."})
    monkeypatch.setattr(
        "sys.argv",
        [
            "sarchu",
            "--db",
            str(path),
            "expand",
            "--consent",
            "--max-jobs",
            "1",
            "--profile",
            "small",
        ],
    )
    assert main() == 0
    stats = json.loads(capsys.readouterr().out)
    assert stats["jobs_processed"] == 1 and stats["indexed"] == 1
    with database(path, write=True) as db, db:
        db.execute("DELETE FROM provider_cache")
    with TestClient(create_app(path, online_config=OnlineConfig(enabled=False))) as client:
        local = client.post(ENDPOINT, json={"query": "helium star", "mode": "local"}).json()
        assert local["items"][0]["title"] == "Helium star"


def test_auto_cursor_remains_usable_after_own_supplement_is_saved(tmp_path, monkeypatch):
    path = tmp_path / "paging.db"
    with database(path, write=True) as db, db:
        set_global_pause(db, False, reason="fixture", now=1767225600)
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
    monkeypatch.setattr("sarchu.orchestrator.sample_system_resources", _healthy)
    provider = MockProvider(
        provider_id="test",
        results=[
            LiveResult(
                "https://open.example/new",
                "Neutrino research",
                "A neutrino overview.",
                "test",
                lang="en",
                content_level="abstract",
                storable=True,
                license="CC0",
            ),
        ],
    )
    config = OnlineConfig(
        enabled=True,
        allow_storage=True,
        persist_index=True,
        providers_override=((provider, _policy()),),
    )
    request = {"query": "neutrino", "mode": "auto", "consent": True, "limit": 1}
    with TestClient(create_app(path, online_config=config)) as client:
        stream = client.post("/v1/search/stream", json=request)
        events = [
            json.loads(line[6:]) for line in stream.text.splitlines() if line.startswith("data: ")
        ]
        assert events[0]["next_cursor"]
        first = events[-1]
        assert first["persisted_count"] == 1 and first["next_cursor"]
        page = client.post(ENDPOINT, json={**request, "cursor": first["next_cursor"]})
        assert page.status_code == 200, page.text
        assert page.json()["items"][0]["source_url"] != first["items"][0]["source_url"]


def test_overlapping_workers_do_not_dispatch_a_completed_job_twice(tmp_path):
    """Run B while A waits for its first provider call, with separate SQLite connections."""
    path = tmp_path / "jobs.db"
    calls = []
    policy = _policy()

    class InterleavedProvider(MockProvider):
        def search(self, query, *, timeout_seconds):
            calls.append(query)
            if len(calls) == 1:
                with database(path, write=True) as second:
                    run_expansion_pipeline(
                        second, providers=[(self, policy)], consent=True, max_jobs=2
                    )
            return []

    provider = InterleavedProvider(provider_id="test")
    with database(path, write=True) as first:
        for topic in ["helium star", "neutrino"]:
            record_expansion_gap(first, topic, consent=True)
        run_expansion_pipeline(first, providers=[(provider, policy)], consent=True, max_jobs=2)
    assert sorted(calls) == ["helium star", "neutrino"]


def test_local_pagination_does_not_repeat_the_same_live_query(tmp_path):
    """The provider cannot consume a local cursor or request a new page."""
    path = tmp_path / "live.db"
    with database(path, write=True) as db, db:
        for i in range(12):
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
    provider = MockProvider(
        provider_id="test",
        results=[
            LiveResult(
                "https://live.example/new",
                "Neutrino extra",
                "Online only.",
                "test",
                lang="en",
                content_level="abstract",
                storable=False,
            ),
        ],
    )
    config = OnlineConfig(enabled=True, providers_override=((provider, _policy()),))
    request = {"query": "neutrino", "mode": "auto", "consent": True}
    with TestClient(create_app(path, online_config=config)) as client:
        first = client.post(ENDPOINT, json=request).json()
        assert first["next_cursor"] and provider.calls == ["neutrino"]
        second = client.post(ENDPOINT, json={**request, "cursor": first["next_cursor"]})
        assert second.status_code == 200
        assert provider.calls == ["neutrino"]
