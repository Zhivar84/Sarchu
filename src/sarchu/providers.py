"""Opt-in live search provider contract with disclosure, quotas and isolation (P10).

Disabled by default. Local search never touches this module or sends queries
externally. Enabling requires explicit user consent, hard daily call/cost caps,
a tight timeout and separate result labeling; results marked non-storable must
never enter offline caches or bundles.
"""

import time
from dataclasses import dataclass, field
from typing import Protocol

from .store import canonical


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


@dataclass(frozen=True)
class LiveResult:
    url: str
    title: str
    snippet: str
    provider_id: str
    storable: bool = False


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


def disclose_request(query: str, policy: ProviderPolicy) -> dict:
    """Describe exactly what would leave the machine before any live call occurs."""
    return {
        "provider_id": policy.provider_id,
        "endpoint": policy.endpoint_label,
        "query_bytes": len(query.encode("utf-8")),
        "estimated_cost_cents": policy.cost_per_call_cents,
        "allow_storage": policy.allow_storage,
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
    """Run an optional live query without blocking, modifying or polluting local results."""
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

    local_canon = set()
    for u in local_urls:
        try:
            local_canon.add(canonical(u))
        except ValueError:
            pass

    live_items = []
    seen: set[str] = set()
    for item in raw_items:
        try:
            norm = canonical(item.url)
        except ValueError:
            continue
        if norm in local_canon or norm in seen:
            continue
        seen.add(norm)
        live_items.append(
            {
                "url": norm,
                "title": item.title,
                "snippet": item.snippet,
                "provider_id": item.provider_id,
                "origin_mode": "live",
                "storable": bool(policy.allow_storage and item.storable),
            }
        )
    return {
        "mode": "live-supplement",
        "live_items": live_items,
        "degraded": [],
        "disclosure": disclosure,
    }
