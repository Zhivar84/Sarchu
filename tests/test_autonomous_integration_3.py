"""Supplementary integration tests for review round 3 (fix/autonomous-integration-3).

Covers atomic expansion job claiming across separate SQLite connections,
stale-only recovery, lossless snapshot cursors after self-persist, 409 invalidation
on independent writes (both during and after persist), zero repeated provider calls
across local continuation pages, and Web UI live-supplement display checks.
"""

import json

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.expansion import record_expansion_gap, recover_expansion_jobs, run_expansion_pipeline
from sarchu.policy import set_global_pause
from sarchu.providers import LiveResult, MockProvider, OnlineConfig, ProviderPolicy
from sarchu.resources import ResourceSample
from sarchu.store import Document, database, upsert

ENDPOINT = "/v1/search/orchestrate"
T0 = 1_767_225_600.0


def _policy(allow_storage: bool = True) -> ProviderPolicy:
    return ProviderPolicy(
        provider_id="test",
        endpoint_label="mock://test",
        enabled=True,
        daily_call_limit=10,
        min_interval_seconds=0,
        max_retries=0,
        allow_storage=allow_storage,
        cache_ttl_seconds=0,
    )


def _healthy(_path):
    return ResourceSample(32 << 30, 64 << 30, 1024, 4096, 32, 0)


def test_atomic_claim_and_stale_only_recovery(tmp_path):
    path = tmp_path / "claim.db"
    calls: list[str] = []
    pol = _policy()

    class OverlappingProvider(MockProvider):
        def search(self, query: str, *, timeout_seconds: float):
            calls.append(query)
            if len(calls) == 1:
                with database(path, write=True) as second:
                    # Recovering with the same clock resets ONLY the old stale job (never active alpha).
                    assert recover_expansion_jobs(second, now=T0, stale_after_seconds=300.0) == 1
                    run_expansion_pipeline(
                        second, providers=[(self, pol)], consent=True, max_jobs=2, now=T0
                    )
            return []

    prov = OverlappingProvider(provider_id="test")
    with database(path, write=True) as first:
        for topic in ("alpha topic", "beta topic"):
            record_expansion_gap(first, topic, consent=True, now=T0)
        # Seed an old stale unconsented job updated long before T0.
        record_expansion_gap(first, "stale topic", consent=False, now=T0 - 7200)
        with first:
            first.execute(
                "UPDATE expansion_jobs SET status='running', updated_at='2020-01-01T00:00:00Z' "
                "WHERE topic_key='stale topic'"
            )
        run_expansion_pipeline(first, providers=[(prov, pol)], consent=True, max_jobs=2, now=T0)
        assert sorted(calls) == ["alpha topic", "beta topic"]
        # Old stale job was reset to pending WITHOUT granting consent.
        row = first.execute(
            "SELECT status, consented FROM expansion_jobs WHERE topic_key='stale topic'"
        ).fetchone()
        assert tuple(row) == ("pending", 0)


def test_self_persist_snapshot_cursor_walks_all_pages_and_rejects_external_writes(
    tmp_path, monkeypatch
):
    path = tmp_path / "snap.db"
    with database(path, write=True) as db, db:
        set_global_pause(db, False, reason="fixture", now=T0)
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
    monkeypatch.setattr("sarchu.orchestrator.sample_system_resources", _healthy)
    # High-BM25 storable doc would jump to rank 0 and duplicate/skip docs under naive OFFSET.
    prov = MockProvider(
        provider_id="test",
        results=[
            LiveResult(
                "https://open.example/new",
                "Neutrino Neutrino",
                "Neutrino dense overview.",
                "test",
                lang="en",
                content_level="abstract",
                storable=True,
                license="CC0-1.0",
            )
        ],
    )
    cfg = OnlineConfig(
        enabled=True,
        allow_storage=True,
        persist_index=True,
        providers_override=((prov, _policy()),),
    )
    req = {"query": "neutrino", "mode": "auto", "consent": True, "limit": 1}
    with TestClient(create_app(path, online_config=cfg)) as client:
        stream = client.post("/v1/search/stream", json=req)
        assert stream.status_code == 200
        events = [
            json.loads(line[6:]) for line in stream.text.splitlines() if line.startswith("data: ")
        ]
        first = events[-1]
        assert first["persisted_count"] == 1 and first["next_cursor"]
        seen = [first["items"][0]["source_url"]]
        cursor = first["next_cursor"]
        while cursor is not None:
            resp = client.post(ENDPOINT, json={**req, "cursor": cursor})
            assert resp.status_code == 200, resp.text
            payload = resp.json()
            assert len(payload["items"]) == 1
            seen.append(payload["items"][0]["source_url"])
            cursor = payload["next_cursor"]
        # All 3 original local docs visited exactly once, in deterministic order.
        assert seen == [
            "https://local.example/0",
            "https://local.example/1",
            "https://local.example/2",
        ]
        # Changing query/limit with a snapshot cursor must return 409.
        bad_sig = client.post(
            ENDPOINT,
            json={"query": "other", "mode": "auto", "limit": 1, "cursor": first["next_cursor"]},
        )
        assert bad_sig.status_code == 409

        # Independent write AFTER page 1 must invalidate the snapshot cursor with 409.
        with database(path, write=True) as db, db:
            upsert(
                db,
                Document(
                    url="https://external.example/independent",
                    title="Neutrino external",
                    lang="en",
                    content_level="metadata",
                    license="CC0-1.0",
                ),
            )
        stale = client.post(ENDPOINT, json={**req, "cursor": first["next_cursor"]})
        assert stale.status_code == 409


def test_external_write_during_self_persist_keeps_cursor_stale(tmp_path, monkeypatch):
    import sarchu.orchestrator as orch_mod

    path = tmp_path / "race_persist.db"
    with database(path, write=True) as db, db:
        set_global_pause(db, False, reason="fixture", now=T0)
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
    monkeypatch.setattr("sarchu.orchestrator.sample_system_resources", _healthy)
    real_persist = orch_mod.persist_storable_live_items

    def persist_with_intervening_writer(wdb, *args, **kwargs):
        with wdb:
            upsert(
                wdb,
                Document(
                    url="https://intervening.example/ext",
                    title="Neutrino intervening",
                    lang="en",
                    content_level="metadata",
                    license="CC0-1.0",
                ),
            )
        return real_persist(wdb, *args, **kwargs)

    # First inject an external write right before wdb reads before_gen (simulating a race).
    prov = MockProvider(
        provider_id="test",
        results=[
            LiveResult(
                "https://open.example/race",
                "Neutrino race",
                "Abstract.",
                "test",
                lang="en",
                content_level="abstract",
                storable=True,
                license="CC0-1.0",
            )
        ],
    )
    orig_search = prov.search

    def racing_search(query: str, *, timeout_seconds: float):
        with database(path, write=True) as ext_db, ext_db:
            upsert(
                ext_db,
                Document(
                    url="https://external.example/mid-request",
                    title="Neutrino mid",
                    lang="en",
                    content_level="metadata",
                    license="CC0-1.0",
                ),
            )
        return orig_search(query, timeout_seconds=timeout_seconds)

    prov.search = racing_search  # type: ignore[method-assign]
    monkeypatch.setattr(orch_mod, "persist_storable_live_items", persist_with_intervening_writer)
    cfg = OnlineConfig(
        enabled=True,
        allow_storage=True,
        persist_index=True,
        providers_override=((prov, _policy()),),
    )
    req = {"query": "neutrino", "mode": "auto", "consent": True, "limit": 1}
    with TestClient(create_app(path, online_config=cfg)) as client:
        first = client.post(ENDPOINT, json=req).json()
        assert first["next_cursor"]
        second = client.post(ENDPOINT, json={**req, "cursor": first["next_cursor"]})
        assert second.status_code == 409


def test_pagination_skips_live_repeat_and_ui_renders_supplement(tmp_path):
    path = tmp_path / "ui_sup.db"
    with database(path, write=True) as db, db:
        for i in range(12):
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
        provider_id="test",
        results=[
            LiveResult(
                "https://live.example/temp",
                "Neutrino live",
                "Temporary online-only snippet.",
                "test",
                lang="en",
                content_level="abstract",
                storable=False,
            )
        ],
    )
    cfg = OnlineConfig(enabled=True, providers_override=((prov, _policy(allow_storage=False)),))
    req = {"query": "neutrino", "mode": "auto", "consent": True}
    with TestClient(create_app(path, online_config=cfg)) as client:
        p1 = client.post(ENDPOINT, json=req).json()
        assert len(p1["items"]) == 10 and len(p1["live_items"]) == 1
        assert prov.calls == ["neutrino"] and p1["next_cursor"]
        p2 = client.post(ENDPOINT, json={**req, "cursor": p1["next_cursor"]}).json()
        assert len(p2["items"]) == 2 and p2["live_items"] == []
        assert prov.calls == ["neutrino"]
        js = client.get("/assets/app.js").text
        assert "live-supplement" in js and "extraLive" in js and "shownUrls" in js
        assert "نتایج مکمل آنلاین" in js
    with database(path) as db:
        assert (
            db.execute("SELECT 1 FROM documents WHERE url='https://live.example/temp'").fetchone()
            is None
        )
        assert db.execute("SELECT count(*) FROM provider_cache").fetchone()[0] == 0
