"""Read-only, local HTTP API. No provider calls or external documentation assets."""

import json
import sqlite3
import time
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from .admin import build_admin_snapshot, check_admin_auth, render_admin_html
from .discovery import SuggestCache, spell_suggest, suggest_terms
from .metrics import MetricsCollector
from .orchestrator import orchestrate_search, orchestrate_stream
from .policy import set_global_pause
from .providers import (
    OnlineConfig,
    ResilientProviderRunner,
    build_online_providers,
    load_online_config_from_env,
)
from .resources import get_profile
from .search import Filters, Search, StaleCursor, document, related, retrieve
from .sources_registry import approve_source, deny_source
from .store import database, stats


class SuggestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    prefix: str = Field(min_length=2, max_length=64)
    limit: int = Field(default=8, ge=1, le=10)


class OrchestrateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    query: str = Field(max_length=256)
    mode: Literal["local", "online", "hybrid", "auto"] = "local"
    languages: list[str] = Field(default_factory=list, max_length=12)
    filters: Filters = Field(default_factory=Filters)
    limit: int = Field(default=10, ge=1, le=20)
    allow_partial: bool = True
    consent: bool = False
    queue_gap: bool = False
    apply_rerank: bool = False
    cursor: str | None = Field(default=None, max_length=96)


class AdminPauseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    reason: str = Field(default="admin-action", min_length=1, max_length=128)


class AdminQuotaRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    origin: str = Field(min_length=8, max_length=256)
    daily_request_limit: int = Field(ge=0, le=100_000)
    daily_byte_limit: int = Field(ge=0, le=10 * 1024 * 1024 * 1024)
    min_interval_seconds: float = Field(default=5.0, ge=1.0, le=3600.0)


class AdminSourceStatusRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    origin: str = Field(min_length=8, max_length=256)
    decision: Literal["approved", "denied"]
    license_label: str = Field(default="open-license", min_length=1, max_length=128)
    daily_request_limit: int = Field(default=100, ge=1, le=100_000)
    daily_byte_limit: int = Field(default=10 * 1024 * 1024, ge=1024, le=10 * 1024 * 1024 * 1024)
    reason: str = Field(default="operator-decision", min_length=1, max_length=128)


def create_app(
    path: Path,
    *,
    online_config: OnlineConfig | None = None,
    provider_runner: ResilientProviderRunner | None = None,
    profile_name: str | None = None,
) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    metrics = MetricsCollector()
    suggest_cache = SuggestCache()
    runner = provider_runner or ResilientProviderRunner()
    resolved_online = online_config if online_config is not None else load_online_config_from_env()
    online_providers = build_online_providers(resolved_online)
    online_allowed = bool(resolved_online.enabled and online_providers)
    active_profile = get_profile(profile_name)

    @app.middleware("http")
    async def headers(request: Request, call_next):
        started = time.monotonic()
        if request.method == "POST":
            size = request.headers.get("content-length", "")
            if not size.isdecimal() or len(size) > 6 or int(size) > 8192:
                metrics.record(
                    endpoint=request.url.path,
                    status_code=413,
                    duration_ms=(time.monotonic() - started) * 1000.0,
                )
                return JSONResponse({"detail": "body-size"}, status_code=413)
        response = await call_next(request)
        route = request.scope.get("route")
        route_label = getattr(route, "path", "/other")
        metrics.record(
            endpoint=route_label,
            status_code=response.status_code,
            duration_ms=(time.monotonic() - started) * 1000.0,
        )
        response.headers.update(
            {
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
                "Content-Security-Policy": "default-src 'self'; base-uri 'none'; frame-ancestors 'none'; object-src 'none'; form-action 'self'",
            }
        )
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse({"detail": "invalid-input"}, status_code=422)

    def read(operation):
        try:
            with database(path) as db:
                end = time.monotonic() + 2
                db.set_progress_handler(lambda: int(time.monotonic() > end), 5000)
                return operation(db)
        except (sqlite3.Error, OSError, ValueError) as exc:
            raise HTTPException(503, "index-unavailable") from exc

    web = Path(__file__).with_name("web")
    app.mount("/assets", StaticFiles(directory=web), name="assets")

    @app.get("/")
    def home():
        return FileResponse(web / "index.html")

    @app.get("/v1/explore")
    def explore():
        def browse(db):
            return {
                "count": db.execute("SELECT COUNT(*) FROM documents").fetchone()[0],
                "topics": [
                    dict(row)
                    for row in db.execute("""
                    SELECT topic, count(*) AS total FROM topics
                    GROUP BY topic ORDER BY total DESC, topic LIMIT 6
                """)
                ],
                "examples": [
                    row[0]
                    for row in db.execute("""
                    SELECT title FROM documents WHERE lang='fa'
                    AND length(title)<=26 ORDER BY id LIMIT 3
                """)
                ],
                "kinds": [
                    row[0]
                    for row in db.execute(
                        "SELECT DISTINCT kind FROM documents ORDER BY kind LIMIT 32"
                    )
                ],
                "online_available": online_allowed,
                "online_providers": [p.provider_id for p, _ in online_providers]
                if online_allowed
                else [],
                "online_persist_index": bool(online_allowed and resolved_online.persist_index),
                "record_gaps_available": bool(online_allowed and resolved_online.allow_record_gaps),
            }

        return read(browse)

    @app.get("/health/live")
    def live():
        return {"ok": True}

    @app.get("/health/metrics")
    def health_metrics():
        return metrics.snapshot()

    @app.get("/health/ready")
    def ready():
        def check(db):
            db.execute("SELECT rowid FROM fts WHERE fts MATCH 'sarchuready' LIMIT 1").fetchone()
            return stats(db)

        return read(check)

    @app.post("/v1/search")
    def search(request: Search):
        def run(db):
            try:
                return retrieve(db, request)
            except StaleCursor as exc:
                raise HTTPException(409, "stale-cursor") from exc
            except ValueError as exc:
                raise HTTPException(422, "invalid-query") from exc

        return read(run)

    @app.post("/v1/search/orchestrate")
    def search_orchestrate(request: OrchestrateRequest):
        def run(db):
            try:
                req = Search(
                    query=request.query,
                    languages=request.languages,
                    filters=request.filters,
                    limit=request.limit,
                    allow_partial=request.allow_partial,
                    cursor=request.cursor,
                )
                return orchestrate_search(
                    db,
                    req,
                    mode=request.mode,
                    providers=online_providers if online_allowed else None,
                    consent=request.consent,
                    online_allowed=online_allowed,
                    quota_db_path=path if online_allowed else None,
                    persist_storable_to=path
                    if (online_allowed and resolved_online.persist_index)
                    else None,
                    resource_profile=active_profile,
                    record_gaps=bool(online_allowed and resolved_online.allow_record_gaps),
                    queue_gap_consent=bool(request.queue_gap),
                    apply_rerank=request.apply_rerank,
                    runner=runner,
                )
            except StaleCursor as exc:
                raise HTTPException(409, "stale-cursor") from exc
            except ValueError as exc:
                raise HTTPException(422, "invalid-query") from exc

        return read(run)

    @app.post("/v1/search/stream")
    def search_stream_post(request: OrchestrateRequest):
        """Stream phased search results via POST body so private queries never enter URLs."""

        def event_gen():
            try:
                with database(path) as db:
                    req = Search(
                        query=request.query,
                        languages=request.languages,
                        filters=request.filters,
                        limit=request.limit,
                        allow_partial=request.allow_partial,
                        cursor=request.cursor,
                    )
                    for phase, payload in orchestrate_stream(
                        db,
                        req,
                        mode=request.mode,
                        providers=online_providers if online_allowed else None,
                        consent=request.consent,
                        online_allowed=online_allowed,
                        quota_db_path=path if online_allowed else None,
                        persist_storable_to=path
                        if (online_allowed and resolved_online.persist_index)
                        else None,
                        resource_profile=active_profile,
                        record_gaps=bool(online_allowed and resolved_online.allow_record_gaps),
                        queue_gap_consent=bool(request.queue_gap),
                        apply_rerank=request.apply_rerank,
                        runner=runner,
                    ):
                        encoded = json.dumps(payload, ensure_ascii=False)
                        yield f"event: {phase}\ndata: {encoded}\n\n"
            except (sqlite3.Error, OSError, ValueError) as exc:
                err_payload = json.dumps({"detail": str(exc)}, ensure_ascii=False)
                yield f"event: error\ndata: {err_payload}\n\n"

        return StreamingResponse(event_gen(), media_type="text/event-stream")

    @app.get("/v1/search/stream")
    def search_stream(
        q: Annotated[str, Query(min_length=1, max_length=256)],
        mode: Literal["local", "online", "hybrid", "auto"] = "local",
        allow_partial: bool = True,
    ):
        # GET stream stays strictly offline/no-consent so queries with consent never travel in URLs.
        def event_gen():
            try:
                with database(path) as db:
                    req = Search(query=q, allow_partial=allow_partial)
                    for phase, payload in orchestrate_stream(
                        db,
                        req,
                        mode=mode,
                        consent=False,
                        online_allowed=False,
                        runner=runner,
                    ):
                        encoded = json.dumps(payload, ensure_ascii=False)
                        yield f"event: {phase}\ndata: {encoded}\n\n"
            except (sqlite3.Error, OSError, ValueError) as exc:
                err_payload = json.dumps({"detail": str(exc)}, ensure_ascii=False)
                yield f"event: error\ndata: {err_payload}\n\n"

        return StreamingResponse(event_gen(), media_type="text/event-stream")

    def require_admin(request: Request) -> None:
        token = request.headers.get("authorization") or request.headers.get("x-sarchu-admin-token")
        ok, reason = check_admin_auth(token)
        if not ok:
            raise HTTPException(403, reason)

    def write_admin(operation):
        try:
            with database(path, write=True) as db:
                return operation(db)
        except HTTPException:
            raise
        except (sqlite3.Error, OSError, ValueError) as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.get("/admin/metrics")
    def admin_metrics(request: Request):
        require_admin(request)
        return read(
            lambda db: build_admin_snapshot(
                db,
                path,
                metrics,
                provider_cache_hits=runner.cache_hits,
                provider_cache_misses=runner.cache_misses,
            )
        )

    @app.get("/admin", response_class=HTMLResponse)
    def admin_dashboard(request: Request):
        require_admin(request)
        snap = read(
            lambda db: build_admin_snapshot(
                db,
                path,
                metrics,
                provider_cache_hits=runner.cache_hits,
                provider_cache_misses=runner.cache_misses,
            )
        )
        return HTMLResponse(render_admin_html(snap))

    @app.post("/admin/crawler/pause")
    def admin_pause(request: Request, body: AdminPauseRequest):
        require_admin(request)

        def act(db):
            set_global_pause(db, True, reason=body.reason, now=time.time())
            return {"paused": True, "reason": body.reason}

        return write_admin(act)

    @app.post("/admin/crawler/resume")
    def admin_resume(request: Request, body: AdminPauseRequest):
        require_admin(request)

        def act(db):
            set_global_pause(db, False, reason=body.reason, now=time.time())
            return {"paused": False, "reason": body.reason}

        return write_admin(act)

    @app.post("/admin/sources/quota")
    def admin_quota(request: Request, body: AdminQuotaRequest):
        require_admin(request)

        def act(db):
            with db:
                cur = db.execute(
                    """UPDATE sources
                       SET daily_request_limit=?, daily_byte_limit=?, min_interval_seconds=?
                       WHERE origin=?""",
                    (
                        body.daily_request_limit,
                        body.daily_byte_limit,
                        body.min_interval_seconds,
                        body.origin.rstrip("/"),
                    ),
                )
                if cur.rowcount != 1:
                    raise HTTPException(404, "unknown-source")
            return {"ok": True, "origin": body.origin.rstrip("/")}

        return write_admin(act)

    @app.post("/admin/sources/status")
    def admin_source_status(request: Request, body: AdminSourceStatusRequest):
        require_admin(request)

        def act(db):
            if body.decision == "approved":
                return approve_source(
                    db,
                    body.origin,
                    license_label=body.license_label,
                    daily_request_limit=body.daily_request_limit,
                    daily_byte_limit=body.daily_byte_limit,
                    notes=body.reason,
                )
            return deny_source(db, body.origin, reason=body.reason)

        return write_admin(act)

    @app.post("/v1/suggest")
    def suggest(request: SuggestRequest):
        def run(db):
            return {
                "items": suggest_terms(
                    db, request.prefix, limit=request.limit, cache=suggest_cache
                ),
                "spelling": spell_suggest(db, request.prefix, cache=suggest_cache),
            }

        return read(run)

    def get(db, doc_id):
        row = document(db, doc_id)
        if row is None:
            raise HTTPException(404, "not-found")
        return row

    @app.get("/v1/documents/{doc_id}")
    def detail(doc_id: Annotated[int, PathParam(ge=1, le=2**63 - 1)]):
        return read(lambda db: get(db, doc_id))

    @app.get("/v1/documents/{doc_id}/related")
    def links(doc_id: Annotated[int, PathParam(ge=1, le=2**63 - 1)]):
        def lookup(db):
            get(db, doc_id)
            return {"items": related(db, doc_id)}

        return read(lookup)

    return app
