"""Dogwatch configuration: environment variables first, CLI flags override.

Same connection conventions as Catwalk: VASTDB_ENDPOINT is a data VIP pool
DNS name or VIP, never the VMS address. Credentials can live in
<DOGWATCH_STATE_DIR>/dogwatch.env (plain KEY=VALUE lines, chmod 600).
"""

from __future__ import annotations

import math
import os
import socket
import sys
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse


def _env(name: str, default=None):
    v = os.environ.get(name)
    return v if v not in (None, "") else default


def _env_num(name: str, cast, default=None):
    v = os.environ.get(name)
    if v in (None, ""):
        return default
    try:
        return cast(v)
    except ValueError:
        sys.exit(f"error: environment variable {name}={v!r} is not a valid number")


def _env_bool(name: str, default: bool = False) -> bool:
    v = os.environ.get(name, "").strip().lower()
    if v == "":
        return default
    return v in ("1", "true", "yes", "on")


def state_dir() -> Path:
    return Path(_env("DOGWATCH_STATE_DIR", os.path.expanduser("~/.dogwatch")))


def load_env_file(path: Path | None = None) -> None:
    """Load KEY=VALUE lines into os.environ (existing variables win)."""
    path = path or (state_dir() / "dogwatch.env")
    if not path.is_file():
        return
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        key, sep, value = line.partition("=")
        if sep and key.strip() and key.strip() not in os.environ:
            os.environ[key.strip()] = value.strip().strip("'\"")


@dataclass
class Config:
    # Data plane (vastdb SDK -> data VIPs)
    endpoint: str | None = None
    access_key: str | None = None
    secret_key: str | None = None
    data_endpoints: list[str] | None = None
    auto_endpoints: bool = False

    # App
    host: str = "0.0.0.0"
    port: int = 8300
    mock: bool = False
    allow_root: bool = True

    # Query behavior
    num_splits: int = 64
    query_threads: int = 8
    query_concurrency: int = 24
    query_timeout: float = 60.0  # per-read socket timeout; 0 disables
    scan_row_cap: int = 500_000  # rows materialized per scan before truncation
    result_limit_default: int = 100
    result_limit_max: int = 10_000

    # Snapshot handling. The catalog is re-indexed from periodic snapshots;
    # dogwatch's time-travel queries (deleted, file history) read older
    # snapshots directly. The name prefix varies by VAST release (big_catalog_*,
    # bc_table_*); empty means "any snapshot with a parseable timestamp".
    snapshot_prefix: str = ""
    snapshot_poll: float = 60.0
    history_max_snapshots: int = 24  # per-file history point lookups

    # Audit-DB scans stream every row in the window when a filter cannot be
    # pushed down (short usernames, path prefixes). On a busy cluster that is
    # millions of rows per day, so ops collection stops after this many
    # seconds and marks the result truncated. 0 disables the budget.
    ops_time_budget: float = 30.0
    # Server-side prefilter for category/user filters (known rpc_type list +
    # login prefix). Disable if a workload logs operation names missing from
    # core.KNOWN_RPC_TYPES.
    ops_rpc_pushdown: bool = True
    # Lookback for the audited-operations tail of `dogwatch file`. Scan cost
    # grows with the window; audit retention (often ~a week) bounds what a
    # longer window could even find.
    file_ops_days: float = 7.0

    # Autocomplete
    suggest_limit: int = 20
    owners_cache_ttl: float = 600.0
    owner_sample_rows: int = 200_000  # rows sampled to enumerate distinct owners

    def validate(self) -> Config:
        errors = []

        def integer(name, value, minimum=0, maximum=None):
            if value < minimum or (maximum is not None and value > maximum):
                bound = f"{minimum}..{maximum}" if maximum is not None else f">= {minimum}"
                errors.append(f"{name} must be {bound} (got {value!r})")

        def number(name, value, minimum=0.0, allow_zero=False):
            if not math.isfinite(value) or value < minimum or (value == 0 and not allow_zero):
                op = ">=" if allow_zero else ">"
                errors.append(f"{name} must be finite and {op} {minimum:g} (got {value!r})")

        def endpoint(name, value):
            if not value:
                return
            parsed = urlparse(value)
            if parsed.scheme not in ("http", "https") or not parsed.hostname:
                errors.append(f"{name} must be an http(s) URL with a hostname (got {value!r})")

        integer("DOGWATCH_PORT", self.port, 0, 65_535)  # 0 = OS picks a free port
        integer("DOGWATCH_NUM_SPLITS", self.num_splits, 1)
        integer("DOGWATCH_QUERY_THREADS", self.query_threads, 1, 128)
        integer("DOGWATCH_QUERY_CONCURRENCY", self.query_concurrency, 0, 256)
        number("DOGWATCH_QUERY_TIMEOUT", self.query_timeout, allow_zero=True)
        integer("DOGWATCH_SCAN_ROW_CAP", self.scan_row_cap, 1)
        integer("DOGWATCH_RESULT_LIMIT_DEFAULT", self.result_limit_default, 1)
        integer("DOGWATCH_RESULT_LIMIT_MAX", self.result_limit_max, 1)
        if self.result_limit_default > self.result_limit_max:
            errors.append("DOGWATCH_RESULT_LIMIT_DEFAULT must not exceed DOGWATCH_RESULT_LIMIT_MAX")
        number("DOGWATCH_SNAPSHOT_POLL", self.snapshot_poll)
        number("DOGWATCH_OPS_TIME_BUDGET", self.ops_time_budget, allow_zero=True)
        number("DOGWATCH_FILE_OPS_DAYS", self.file_ops_days)
        integer("DOGWATCH_HISTORY_MAX_SNAPSHOTS", self.history_max_snapshots, 2, 500)
        integer("DOGWATCH_SUGGEST_LIMIT", self.suggest_limit, 1, 500)
        number("DOGWATCH_OWNERS_CACHE_TTL", self.owners_cache_ttl)
        integer("DOGWATCH_OWNER_SAMPLE_ROWS", self.owner_sample_rows, 1)
        endpoint("VASTDB_ENDPOINT", self.endpoint)
        for i, value in enumerate(self.data_endpoints or []):
            endpoint(f"VASTDB_DATA_ENDPOINTS[{i}]", value)

        if errors:
            raise ValueError("invalid Dogwatch configuration:\n  - " + "\n  - ".join(errors))
        return self

    def resolved_data_endpoints(self) -> list[str] | None:
        """Explicit VIP list, or DNS A-record fan-out when auto_endpoints is set."""
        if self.data_endpoints:
            return self.data_endpoints
        if self.auto_endpoints and self.endpoint:
            u = urlparse(self.endpoint)
            host = u.hostname
            port = u.port or (443 if u.scheme == "https" else 80)
            suffix = f":{u.port}" if u.port else ""
            ips = sorted(
                {
                    ai[4][0]
                    for ai in socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)
                }
            )
            return [f"{u.scheme}://{ip}{suffix}" for ip in ips]
        return None

    def fanout_endpoints(self) -> list[str] | None:
        """Endpoint list sized to query_concurrency (the vastdb SDK runs one
        worker per data_endpoints entry and supports repeated entries)."""
        if self.query_concurrency < 1:
            return self.resolved_data_endpoints()
        base = self.resolved_data_endpoints() or ([self.endpoint] if self.endpoint else None)
        if not base:
            return None
        return [base[i % len(base)] for i in range(self.query_concurrency)]


def load_config(env_file: Path | None = None) -> Config:
    load_env_file(env_file)
    eps = _env("VASTDB_DATA_ENDPOINTS")
    return Config(
        endpoint=_env("VASTDB_ENDPOINT"),
        access_key=_env("VASTDB_ACCESS_KEY"),
        secret_key=_env("VASTDB_SECRET_KEY"),
        data_endpoints=[e.strip() for e in eps.split(",") if e.strip()] if eps else None,
        auto_endpoints=_env_bool("DOGWATCH_AUTO_ENDPOINTS"),
        host=_env("DOGWATCH_HOST", "0.0.0.0"),
        port=_env_num("DOGWATCH_PORT", int, 8300),
        mock=_env_bool("DOGWATCH_MOCK"),
        allow_root=_env_bool("DOGWATCH_ALLOW_ROOT", True),
        num_splits=_env_num("DOGWATCH_NUM_SPLITS", int, 64),
        query_threads=_env_num("DOGWATCH_QUERY_THREADS", int, 8),
        query_concurrency=_env_num("DOGWATCH_QUERY_CONCURRENCY", int, 24),
        query_timeout=_env_num("DOGWATCH_QUERY_TIMEOUT", float, 60.0),
        scan_row_cap=_env_num("DOGWATCH_SCAN_ROW_CAP", int, 500_000),
        result_limit_default=_env_num("DOGWATCH_RESULT_LIMIT_DEFAULT", int, 100),
        result_limit_max=_env_num("DOGWATCH_RESULT_LIMIT_MAX", int, 10_000),
        snapshot_prefix=_env("DOGWATCH_SNAPSHOT_PREFIX", ""),
        snapshot_poll=_env_num("DOGWATCH_SNAPSHOT_POLL", float, 60.0),
        ops_time_budget=_env_num("DOGWATCH_OPS_TIME_BUDGET", float, 30.0),
        ops_rpc_pushdown=_env_bool("DOGWATCH_OPS_RPC_PUSHDOWN", True),
        file_ops_days=_env_num("DOGWATCH_FILE_OPS_DAYS", float, 7.0),
        history_max_snapshots=_env_num("DOGWATCH_HISTORY_MAX_SNAPSHOTS", int, 24),
        suggest_limit=_env_num("DOGWATCH_SUGGEST_LIMIT", int, 20),
        owners_cache_ttl=_env_num("DOGWATCH_OWNERS_CACHE_TTL", float, 600.0),
        owner_sample_rows=_env_num("DOGWATCH_OWNER_SAMPLE_ROWS", int, 200_000),
    ).validate()
