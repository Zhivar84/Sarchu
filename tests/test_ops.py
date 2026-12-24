from pathlib import Path

from fastapi.testclient import TestClient

from sarchu.api import create_app
from sarchu.metrics import MetricsCollector, PressureInput, evaluate_pressure
from sarchu.store import database, ingest


def test_metrics_anonymous_and_pressure_shedding(tmp_path):
    collector = MetricsCollector(max_samples=100)
    for ms in (10.0, 20.0, 30.0, 40.0, 200.0):
        collector.record(endpoint="/v1/search", status_code=200, duration_ms=ms)
    collector.record(endpoint="/v1/search", status_code=503, duration_ms=50.0)
    snap = collector.snapshot()
    assert snap["requests_total"] == 6
    assert snap["statuses"] == {"2xx": 5, "5xx": 1}
    assert snap["latency_ms"]["p95"] == 200.0
    assert "query" not in snap and "ip" not in snap

    ok = evaluate_pressure(
        PressureInput(
            free_disk_bytes=12 * 1024**3,
            min_free_disk_bytes=8 * 1024**3,
            available_memory_mib=2000,
            min_available_memory_mib=512,
            swap_in_active=False,
            p95_latency_ms=40.0,
        )
    )
    assert ok["healthy"] is True

    bad = evaluate_pressure(
        PressureInput(
            free_disk_bytes=4 * 1024**3,
            min_free_disk_bytes=8 * 1024**3,
            available_memory_mib=300,
            min_available_memory_mib=512,
            swap_in_active=True,
            p95_latency_ms=250.0,
        )
    )
    assert not bad["healthy"]
    assert bad["pause_crawl"] and bad["pause_vectors"] and bad["disable_rerank"]

    db_path = tmp_path / "demo.db"
    with database(db_path, write=True) as db, Path("examples/demo.jsonl").open("rb") as fh:
        ingest(db, fh)
    with TestClient(create_app(db_path)) as client:
        secret_query = "private-user-query-text"
        client.post("/v1/search", json={"query": secret_query})
        metrics_res = client.get("/health/metrics")
        assert metrics_res.status_code == 200
        assert secret_query not in metrics_res.text
        assert metrics_res.json()["endpoints"]["/v1/search"] == 1
