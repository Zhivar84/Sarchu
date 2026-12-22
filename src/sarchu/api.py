"""Read-only, local HTTP API. No provider calls or external documentation assets."""

import sqlite3
import time
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, HTTPException, Request
from fastapi import Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from .discovery import SuggestCache, spell_suggest, suggest_terms
from .metrics import MetricsCollector
from .search import Search, StaleCursor, document, related, retrieve
from .store import database, stats


class SuggestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    prefix: str = Field(min_length=2, max_length=64)
    limit: int = Field(default=8, ge=1, le=10)


def create_app(path: Path) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    metrics = MetricsCollector()
    suggest_cache = SuggestCache()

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
