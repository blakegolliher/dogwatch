"""Dogwatch FastAPI application.

Run:  DOGWATCH_MOCK=1 uvicorn dogwatch.app:app       (demo, no cluster)
      uvicorn dogwatch.app:app                       (real: env vars per README)
      dogwatch serve --mock                          (same, with env-file loading)

All catalog calls are blocking SDK calls; they run in a bounded worker pool
so the event loop stays responsive.
"""

from __future__ import annotations

import functools
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import anyio.to_thread
from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles

from .config import load_config
from .core import SNAPSHOT_HINT, parse_when
from .queries import QueryError, QueryService

_state: dict = {}

_access_log = logging.getLogger("dogwatch.http")


def _configure_logging():
    root = logging.getLogger("dogwatch")
    if root.handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname).1s %(name)s [%(threadName)s] %(message)s")
    )
    root.addHandler(handler)
    root.setLevel(logging.INFO)


@asynccontextmanager
async def _lifespan(app: FastAPI):
    _configure_logging()
    cfg = load_config()
    _state["cfg"] = cfg
    _state["limiter"] = anyio.CapacityLimiter(cfg.query_threads)
    _state["service"] = None
    _state["backend_error"] = None
    try:
        from .backend import make_backend

        _state["service"] = QueryService(make_backend(cfg), cfg)
    except Exception as e:
        # Start anyway so /api/health can explain what is wrong.
        _state["backend_error"] = str(e)
    yield
    _state.clear()


app = FastAPI(title="Dogwatch", docs_url=None, redoc_url=None, lifespan=_lifespan)


@app.middleware("http")
async def _timed_access_log(request, call_next):
    t0 = time.monotonic()
    response = await call_next(request)
    if request.url.path.startswith("/api/"):
        elapsed = time.monotonic() - t0
        response.headers["X-Dogwatch-Elapsed"] = f"{elapsed:.3f}"
        target = request.url.path + (f"?{request.url.query}" if request.url.query else "")
        client = request.client.host if request.client else "-"
        _access_log.info(
            "%s %s %s -> %d in %.3fs", client, request.method, target,
            response.status_code, elapsed,
        )
    return response


def _service() -> QueryService:
    svc = _state.get("service")
    if svc is None:
        raise HTTPException(503, f"catalog backend unavailable: {_state.get('backend_error')}")
    return svc


async def _run(fn, *args, **kwargs):
    try:
        return await anyio.to_thread.run_sync(
            functools.partial(fn, *args, **kwargs), limiter=_state["limiter"]
        )
    except QueryError as e:
        raise HTTPException(e.status_code, str(e)) from e
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    except Exception as e:
        raise HTTPException(502, f"catalog query failed: {e}") from e


def _parse_when_param(value: str | None, param: str) -> int | None:
    if not value:
        return None
    try:
        return parse_when(value)
    except ValueError as e:
        raise HTTPException(400, f"{param}: {e}") from e


@app.get("/api/user")
async def api_user(user: str = Query(..., min_length=1), days: float = 10, path: str = "/"):
    return await _run(_service().user_activity, user, days=days, path=path)


@app.get("/api/modified")
async def api_modified(
    user: str | None = None,
    since: str | None = None,
    until: str | None = None,
    days: float | None = None,
    path: str = "/",
    ext: str | None = None,
    name: str | None = None,
    limit: int | None = Query(None, ge=1),
):
    return await _run(
        _service().modified,
        user=user or None,
        since_ns=_parse_when_param(since, "since"),
        until_ns=_parse_when_param(until, "until"),
        days=days,
        path=path,
        ext=ext or None,
        name_contains=name or None,
        limit=limit,
    )


@app.get("/api/owners")
async def api_owners(path: str = "/", days: float | None = None):
    return await _run(_service().owners, path=path, days=days)


@app.get("/api/deleted")
async def api_deleted(
    days: float = 30,
    user: str | None = None,
    path: str = "/",
    limit: int | None = Query(None, ge=1),
    source: str = "auto",
):
    return await _run(
        _service().deleted,
        days=days,
        user=user or None,
        path=path,
        limit=limit,
        source=source,
    )


@app.get("/api/ops")
async def api_ops(
    user: str | None = None,
    path: str = "/",
    days: float | None = None,
    since: str | None = None,
    until: str | None = None,
    op: str | None = None,
    limit: int | None = Query(None, ge=1),
):
    return await _run(
        _service().ops,
        user=user or None,
        path=path,
        days=days,
        since_ns=_parse_when_param(since, "since"),
        until_ns=_parse_when_param(until, "until"),
        op=op or None,
        limit=limit,
    )


@app.get("/api/file")
async def api_file(path: str = Query(..., min_length=2)):
    return await _run(_service().file_info, path)


@app.get("/api/report")
async def api_report(user: str = Query(..., min_length=1), days: float = 10, path: str = "/"):
    return await _run(_service().report, user, days=days, path=path)


@app.get("/api/query")
async def api_query(q: str = Query(..., min_length=1)):
    from .querylang import run

    return await _run(run, _service(), q)


@app.get("/api/suggest")
async def api_suggest(kind: str, q: str = ""):
    if kind == "user":
        return await _run(_service().suggest_users, q)
    if kind == "path":
        return await _run(_service().suggest_paths, q)
    raise HTTPException(400, "kind must be 'user' or 'path'")


@app.get("/api/health")
async def api_health():
    cfg = _state["cfg"]
    svc = _state.get("service")
    if svc is None:
        return {
            "vastdb": f"error: {_state.get('backend_error')}",
            "catalog_reachable": False,
            "mode": "mock" if cfg.mock else "vastdb",
            "snapshot_hint": SNAPSHOT_HINT,
        }
    health = await anyio.to_thread.run_sync(svc.backend.health)
    snaps = await anyio.to_thread.run_sync(svc.backend.snapshots)
    audit = await anyio.to_thread.run_sync(svc.backend.audit_status)
    return {
        **health,
        "snapshot_hint": SNAPSHOT_HINT,
        "catalog_snapshot": snaps[-1].name if snaps else None,
        "oldest_snapshot": snaps[0].iso if snaps else None,
        "snapshots": len(snaps),
        "audit": audit,
    }


# ---- static frontend (mounted last so /api/* wins) --------------------------

app.mount("/", StaticFiles(directory=Path(__file__).parent / "static", html=True), name="static")
