"""Offline regression cases for feat/autonomous-search at 4cb172e."""

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.expansion import record_expansion_gap, run_expansion_pipeline
from sarchu.orchestrator import orchestrate_search
from sarchu.providers import (
    LiveResult,
    MockProvider,
    ProviderBudget,
    ProviderPolicy,
    ResilientProviderRunner,
)
from sarchu.search import Search
from sarchu.store import database


def _provider(**overrides):
    options = dict(
        provider_id="offline-test",
        endpoint_label="mock://offline",
        enabled=True,
        daily_call_limit=10,
        daily_cost_cents_limit=10,
        cost_per_call_cents=1,
        min_interval_seconds=0,
        base_backoff_seconds=0,
        cache_ttl_seconds=0,
    )
    policy = ProviderPolicy(**{**options, **overrides})
    provider = MockProvider(
        provider_id=policy.provider_id,
        results=[
            LiveResult(
                f"https://papers.example/{i}",
                f"Neutrino {i}",
                f"Neutrino experiment {i}",
                policy.provider_id,
                lang=lang,
            )
            for i, lang in enumerate(("en", "en", "fa"))
        ],
    )
    return provider, policy


def _online(db, **options):
    return orchestrate_search(
        db,
        Search(query="neutrino", **options),
        mode="online",
        providers=[_provider()],
        consent=True,
        online_allowed=True,
    )


def test_retries_obey_hard_daily_limits(tmp_path):
    provider, policy = _provider(daily_call_limit=1, daily_cost_cents_limit=1, max_retries=2)
    provider.fail_with = TimeoutError()
    with database(tmp_path / "retry.db", write=True) as db:
        runner = ResilientProviderRunner()
        result = runner.execute("neutrino", consent=True, provider=provider, policy=policy, db=db)
        assert result["degraded"]
        assert provider.calls == ["neutrino"]
        row = db.execute("SELECT calls_used, cost_cents_used FROM provider_health").fetchone()
        assert tuple(row) == (1, 1)


def test_fresh_request_budget_cannot_reset_daily_quota(tmp_path):
    provider, policy = _provider(daily_call_limit=1)
    path = tmp_path / "quota.db"
    for query in ("first", "second"):
        with database(path, write=True) as db:
            ResilientProviderRunner().execute(
                query,
                consent=True,
                provider=provider,
                policy=policy,
                db=db,
                budget=ProviderBudget(),
                now=1750000000,
            )
    assert provider.calls == ["first"]


def test_unconsented_topic_never_sent_to_provider(tmp_path):
    provider, policy = _provider()
    with database(tmp_path / "jobs.db", write=True) as db:
        record_expansion_gap(db, "private example", lang="en", consent=False)
        record_expansion_gap(db, "public example", lang="en", consent=True)
        run_expansion_pipeline(db, providers=[(provider, policy)], consent=True)
        assert provider.calls == ["public example"]


def test_live_limit_is_respected(tmp_path):
    with database(tmp_path / "limit.db", write=True) as db:
        result = _online(db, limit=1)
        assert len(result["items"]) == 1


def test_live_language_is_respected(tmp_path):
    with database(tmp_path / "lang.db", write=True) as db:
        result = _online(db, languages=["fa"])
        assert [item["lang"] for item in result["items"]] == ["fa"]


def test_orchestrate_accepts_existing_web_filters(tmp_path):
    path = tmp_path / "web.db"
    with database(path, write=True):
        pass
    with TestClient(create_app(path)) as client:
        body = {"query": "neutrino", "filters": {"available_offline": True, "type": "article"}}
        assert client.post("/v1/search", json=body).status_code == 200
        response = client.post("/v1/search/orchestrate", json={**body, "mode": "local"})
        assert response.status_code == 200
        assert response.json()["online_triggered"] is False


def test_read_only_search_does_not_crash_when_supplement_enabled(tmp_path):
    path = tmp_path / "reader.db"
    with database(path, write=True):
        pass
    provider, policy = _provider()
    with database(path) as reader:
        result = orchestrate_search(
            reader,
            Search(query="neutrino"),
            mode="auto",
            providers=[(provider, policy)],
            online_allowed=True,
            consent=True,
        )
        # Either account for the request via a separate writer or fail closed
        # before calling the provider if quota persistence is unavailable.
        assert (result["items"] and provider.calls) or (result["degraded"] and not provider.calls)


def test_server_defaults_stay_offline_even_with_request_consent(tmp_path):
    path = tmp_path / "default.db"
    with database(path, write=True):
        pass
    with TestClient(create_app(path)) as client:
        response = client.post(
            "/v1/search/orchestrate",
            json={"query": "neutrino", "mode": "online", "consent": True},
        )
        assert response.status_code == 200
        assert response.json()["online_triggered"] is False
        assert "online-disabled" in response.json()["degraded"]
