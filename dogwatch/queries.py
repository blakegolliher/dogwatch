"""Dogwatch's query operations over a catalog backend (real or mock).

Semantics worth stating once:

- "modified" means the catalog row's mtime falls in the window. The catalog
  records state, not operations, so byte counts are the files' *current
  logical size*, not bytes written.
- "user" means owner_name in catalog queries and login_name in audit (ops)
  queries; the catalog knows who owns a file, the audit DB knows who touched
  it.
- "deleted" is a snapshot diff: present in the baseline catalog snapshot
  (closest to now - days), absent in the newest one. Files created *and*
  deleted between the two snapshots are invisible to the diff.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.compute as pc

from .config import Config
from .core import (
    DAY_S,
    FILE_COLUMNS,
    KEY_COLUMNS,
    NS,
    OP_CATEGORIES,
    OPS_SCHEMA,
    days_ago_ns,
    normalize_prefix,
    now_s,
    ns_to_iso,
    op_category,
    pick_baseline,
    sample_snapshots,
    split_path,
)


class QueryError(ValueError):
    status_code = 400


class TooBroadError(QueryError):
    """The scan would exceed the row cap in a way that corrupts results."""

    status_code = 413


def _row_dicts(table: pa.Table) -> list[dict]:
    """Arrow table -> JSON-friendly row dicts with both ns and ISO times."""
    if table.num_rows == 0:
        return []
    names = table.column_names
    cols = {n: table.column(n).to_pylist() for n in names if n not in ("mtime", "atime")}
    mtime = table.column("mtime").cast(pa.int64()).to_pylist() if "mtime" in names else None
    atime = table.column("atime").cast(pa.int64()).to_pylist() if "atime" in names else None
    out = []
    for i in range(table.num_rows):
        row = {
            "path": cols["parent_path"][i] + cols["name"][i],
            "size": cols.get("size", [None] * table.num_rows)[i],
            "used": cols.get("used", [None] * table.num_rows)[i],
            "owner": cols.get("owner_name", [None] * table.num_rows)[i],
            "ext": cols.get("extension", [None] * table.num_rows)[i],
        }
        if mtime is not None:
            row["mtime_ns"] = mtime[i]
            row["mtime"] = ns_to_iso(mtime[i])
        if atime is not None:
            row["atime_ns"] = atime[i]
            row["atime"] = ns_to_iso(atime[i])
        out.append(row)
    return out


def _top_level_group(parent_path: str, prefix: str, depth: int = 2) -> str:
    parts = [p for p in parent_path[len(prefix) :].split("/") if p]
    rel = "/".join(parts[:depth])
    return (prefix + rel + "/") if rel else prefix


class QueryService:
    def __init__(self, backend, cfg: Config):
        self.backend = backend
        self.cfg = cfg
        self._owners: list[str] | None = None
        self._owners_at = float("-inf")
        self._owners_lock = threading.Lock()

    # -- shared plumbing --------------------------------------------------------

    def _limit(self, limit: int | None) -> int:
        if limit is None:
            return self.cfg.result_limit_default
        return max(1, min(limit, self.cfg.result_limit_max))

    def _epoch(self) -> str | None:
        return self.backend.current_epoch()

    def _collect(
        self, prefix: str, columns: list[str], epoch: str | None, **filters
    ) -> tuple[pa.Table, bool]:
        """Materialize a capped scan. Returns (table, truncated)."""
        batches, rows, truncated = [], 0, False
        for batch in self.backend.scan_files(prefix, columns, epoch=epoch, **filters):
            batches.append(batch)
            rows += batch.num_rows
            if rows >= self.cfg.scan_row_cap:
                truncated = True
                break
        if batches:
            table = pa.Table.from_batches(batches)
        else:
            from .core import SCHEMA

            table = SCHEMA.empty_table().select(columns)
        return table, truncated

    def _meta(self, t0: float, epoch: str | None, **extra) -> dict:
        return {
            "catalog_snapshot": epoch,
            "elapsed_s": round(time.monotonic() - t0, 3),
            "mode": self.backend.mode,
            **extra,
        }

    # -- audit-DB plumbing -------------------------------------------------------

    def _audit_available(self) -> dict:
        getter = getattr(self.backend, "audit_status", None)
        if getter is None:
            return {"available": False, "error": "backend has no audit plane"}
        return getter()

    def _collect_ops(
        self,
        since_ns: int,
        until_ns: int | None,
        user: str | None,
        prefix: str | None,
        categories: set[str] | None = None,
    ) -> tuple[pa.Table, bool]:
        """Materialize a capped ops scan.

        Truncates on either the row cap or the ops time budget: filters the
        server cannot apply (short usernames, path prefixes, categories)
        stream every audited row in the window, which on a busy cluster is
        millions per day — an un-budgeted scan would hang the request.
        """
        batches, rows, truncated = [], 0, False
        t0 = time.monotonic()
        budget = self.cfg.ops_time_budget
        gen = self.backend.scan_ops(
            since_ns, until_ns, user=user, path_prefix=prefix, categories=categories
        )
        for batch in gen:
            batches.append(batch)
            rows += batch.num_rows
            if rows >= self.cfg.scan_row_cap or (
                budget and time.monotonic() - t0 > budget
            ):
                truncated = True
                gen.close()
                break
        if batches:
            return pa.Table.from_batches(batches), truncated
        return OPS_SCHEMA.empty_table(), truncated

    @staticmethod
    def _with_categories(table: pa.Table) -> pa.Table:
        """Append a `category` column (read/write/delete/other) from rpc_type."""
        rpc = table.column("rpc_type")
        mapping = {v: op_category(v) for v in pc.unique(rpc).to_pylist()}
        cats = pa.array([mapping[v] for v in rpc.to_pylist()], pa.string())
        return table.append_column("category", cats)

    @staticmethod
    def _op_rows(table: pa.Table) -> list[dict]:
        t_ns = table.column("time").cast(pa.int64()).to_pylist()
        cols = {
            n: table.column(n).to_pylist()
            for n in (
                "client_ip", "protocol", "rpc_type", "path",
                "login_name", "status", "num_bytes", "category",
            )
        }
        return [
            {
                "time_ns": t_ns[i],
                "time": ns_to_iso(t_ns[i]),
                "client_ip": cols["client_ip"][i],
                "protocol": cols["protocol"][i],
                "rpc_type": cols["rpc_type"][i],
                "category": cols["category"][i],
                "path": cols["path"][i],
                "user": cols["login_name"][i],
                "status": cols["status"][i],
                "bytes": cols["num_bytes"][i],
            }
            for i in range(table.num_rows)
        ]

    @staticmethod
    def _ops_summary(table: pa.Table) -> dict:
        """Aggregate an ops table (with category column) for display."""

        def top(col: str, n: int = 8) -> list[dict]:
            if table.num_rows == 0:
                return []
            counts = pc.value_counts(table.column(col).combine_chunks())
            items = sorted(
                (c.as_py() for c in counts),
                key=lambda kv: kv["counts"],
                reverse=True,
            )
            return [{"value": kv["values"], "ops": kv["counts"]} for kv in items[:n]]

        by_category = dict.fromkeys(OP_CATEGORIES, 0)
        bytes_by_category = dict.fromkeys(OP_CATEGORIES, 0)
        if table.num_rows:
            cat = table.column("category")
            nb = table.column("num_bytes")
            nops = table.column("num_ops")
            for c in OP_CATEGORIES:
                mask = pc.equal(cat, c)
                by_category[c] = pc.sum(pc.if_else(mask, nops, 0)).as_py() or 0
                bytes_by_category[c] = pc.sum(pc.if_else(mask, nb, 0)).as_py() or 0
        errors = 0
        if table.num_rows:
            errors = pc.sum(
                pc.cast(pc.not_equal(table.column("status"), "Success"), pa.int64())
            ).as_py() or 0
        return {
            "events": table.num_rows,
            "total_ops": pc.sum(table.column("num_ops")).as_py() or 0 if table.num_rows else 0,
            "by_category": by_category,
            "bytes_by_category": bytes_by_category,
            "errors": errors,
            "top_rpc": top("rpc_type"),
            "top_users": top("login_name"),
            "top_clients": top("client_ip"),
        }

    def ops(
        self,
        user: str | None = None,
        path: str = "/",
        days: float | None = None,
        since_ns: int | None = None,
        until_ns: int | None = None,
        op: str | None = None,
        limit: int | None = None,
    ) -> dict:
        """Raw audit activity: who did what, when, from where.

        Unlike the catalog queries this reads *operations* — every access the
        cluster audited in the window, bounded by the audit DB's retention.
        """
        status = self._audit_available()
        if not status["available"]:
            raise QueryError(f"audit DB unavailable: {status['error']}")
        if op is not None and op not in OP_CATEGORIES:
            raise QueryError(f"op must be one of {', '.join(OP_CATEGORIES)}")
        t0 = time.monotonic()
        if since_ns is None:
            since_ns = days_ago_ns(days if days is not None else 1)
        prefix = normalize_prefix(path)
        limit = self._limit(limit)

        # The category filter is applied inside the scan, not after: capped
        # collection would otherwise fill up with non-matching rows and drop
        # exactly the events being asked for.
        table, truncated = self._collect_ops(
            since_ns, until_ns, user, prefix, categories={op} if op else None
        )
        table = self._with_categories(table)
        recent = table.sort_by([("time", "descending")]).slice(0, limit)
        return {
            "user": user,
            "path": prefix,
            "op": op,
            "since": ns_to_iso(since_ns),
            "until": ns_to_iso(until_ns) if until_ns else None,
            "summary": self._ops_summary(table),
            "rows": self._op_rows(recent),
            "limit": limit,
            "truncated": truncated,
            "source": "audit",
            **self._meta(t0, self._epoch()),
        }

    # -- operations ---------------------------------------------------------------

    def user_activity(self, user: str, days: float = 10, path: str = "/") -> dict:
        """What has this user's data been doing lately: files they own whose
        mtime falls inside the window, aggregated."""
        if not user:
            raise QueryError("user is required")
        t0 = time.monotonic()
        epoch = self._epoch()
        prefix = normalize_prefix(path)
        since_ns = days_ago_ns(days)
        table, truncated = self._collect(
            prefix, FILE_COLUMNS, epoch, owner=user, since_ns=since_ns
        )

        files = table.num_rows
        total_bytes = pc.sum(table.column("size")).as_py() or 0
        total_used = pc.sum(table.column("used")).as_py() or 0

        # Per-directory grouping (two path levels below the search prefix).
        groups: dict[str, dict] = {}
        for parent, size in zip(
            table.column("parent_path").to_pylist(),
            table.column("size").to_pylist(),
            strict=True,
        ):
            g = groups.setdefault(_top_level_group(parent, prefix), {"files": 0, "bytes": 0})
            g["files"] += 1
            g["bytes"] += size or 0
        dirs = [
            {"dir": k, **v}
            for k, v in sorted(groups.items(), key=lambda kv: kv[1]["bytes"], reverse=True)
        ][:10]

        ext_counts: dict[str, int] = {}
        for e in table.column("extension").to_pylist():
            key = e or "(none)"
            ext_counts[key] = ext_counts.get(key, 0) + 1
        extensions = [
            {"ext": k, "files": v}
            for k, v in sorted(ext_counts.items(), key=lambda kv: kv[1], reverse=True)[:8]
        ]

        # Audit-DB enrichment: what the user actually *did* (operations by
        # login), alongside what they own. Bounded by audit retention.
        audit = self._audit_available()
        if audit["available"]:
            ops_table, ops_trunc = self._collect_ops(since_ns, None, user, prefix)
            ops_table = self._with_categories(ops_table)
            ops_info = {
                "available": True,
                "truncated": ops_trunc,
                **self._ops_summary(ops_table),
            }
        else:
            ops_info = {"available": False, "error": audit["error"]}

        by_mtime = table.sort_by([("mtime", "descending")])
        by_size = table.sort_by([("size", "descending")])
        return {
            "ops": ops_info,
            "user": user,
            "days": days,
            "path": prefix,
            "since": ns_to_iso(since_ns),
            "files_modified": files,
            "bytes": total_bytes,
            "used": total_used,
            "dirs": dirs,
            "extensions": extensions,
            "recent": _row_dicts(by_mtime.slice(0, 20)),
            "largest": _row_dicts(by_size.slice(0, 10)),
            "truncated": truncated,
            **self._meta(t0, epoch),
        }

    def modified(
        self,
        user: str | None = None,
        since_ns: int | None = None,
        until_ns: int | None = None,
        days: float | None = None,
        path: str = "/",
        name_contains: str | None = None,
        ext: str | None = None,
        limit: int | None = None,
    ) -> dict:
        """Files whose mtime falls in the window, newest first."""
        t0 = time.monotonic()
        if since_ns is None:
            since_ns = days_ago_ns(days if days is not None else 7)
        epoch = self._epoch()
        prefix = normalize_prefix(path)
        limit = self._limit(limit)
        table, truncated = self._collect(
            prefix,
            FILE_COLUMNS,
            epoch,
            owner=user,
            since_ns=since_ns,
            until_ns=until_ns,
            name_contains=name_contains,
            ext=ext,
        )
        table = table.sort_by([("mtime", "descending")])
        return {
            "user": user,
            "path": prefix,
            "since": ns_to_iso(since_ns),
            "until": ns_to_iso(until_ns) if until_ns else None,
            "matched": table.num_rows,
            "bytes": pc.sum(table.column("size")).as_py() or 0,
            "rows": _row_dicts(table.slice(0, limit)),
            "limit": limit,
            "truncated": truncated,
            **self._meta(t0, epoch),
        }

    def owners(self, path: str = "/", days: float | None = None) -> dict:
        """Who owns the data under a path: per-owner file count, bytes, and
        newest mtime. Optional days filter restricts to recently-modified."""
        t0 = time.monotonic()
        epoch = self._epoch()
        prefix = normalize_prefix(path)
        since_ns = days_ago_ns(days) if days is not None else None
        # Only the aggregated columns are fetched — the path strings are by
        # far the widest part of a catalog row and this query never shows one.
        table, truncated = self._collect(
            prefix, ["owner_name", "size", "used", "mtime"], epoch, since_ns=since_ns
        )
        if table.num_rows == 0:
            owners = []
        else:
            # Aggregate mtime as int64 ns: to_pylist() on timestamp columns
            # yields naive datetimes whose .timestamp() applies the local
            # zone — epoch ns are unambiguous.
            flat = table.set_column(
                table.schema.get_field_index("mtime"),
                "mtime",
                table.column("mtime").cast(pa.int64()),
            )
            agg = flat.group_by("owner_name").aggregate(
                [("size", "sum"), ("used", "sum"), ("mtime", "max"), ("size", "count")]
            )
            owners = [
                {
                    "owner": r["owner_name"],
                    "files": r["size_count"],
                    "bytes": r["size_sum"],
                    "used": r["used_sum"],
                    "last_modified": ns_to_iso(r["mtime_max"]),
                }
                for r in agg.to_pylist()
            ]
            owners.sort(key=lambda o: o["bytes"] or 0, reverse=True)
        return {
            "path": prefix,
            "days": days,
            "total_files": table.num_rows,
            "total_bytes": pc.sum(table.column("size")).as_py() or 0,
            "owners": owners,
            "truncated": truncated,
            **self._meta(t0, epoch),
        }

    def deleted(
        self,
        days: float = 30,
        user: str | None = None,
        path: str = "/",
        limit: int | None = None,
        source: str = "auto",
    ) -> dict:
        """Files deleted in the window, from one of two sources.

        "catalog": snapshot diff (present in the baseline snapshot, gone from
        the newest) — knows the file's last size/owner, but only brackets the
        deletion time, and needs a full existence scan under the path.
        "audit": audited delete events — exact times and deleters, but no
        size/owner, bounded by audit retention; here `user` matches the
        *deleter's login*, not the file's owner.
        "auto" (default): catalog, falling back to audit when the diff cannot
        work (path too broad, or too little snapshot history for the window).
        """
        if source not in ("auto", "catalog", "audit"):
            raise QueryError("source must be auto, catalog, or audit")
        t0 = time.monotonic()
        prefix = normalize_prefix(path)
        limit = self._limit(limit)
        if source == "audit":
            status = self._audit_available()
            if not status["available"]:
                raise QueryError(f"audit DB unavailable: {status['error']}")
            return self._deleted_from_audit(days, user, prefix, limit, t0, None)
        try:
            return self._deleted_from_catalog(days, user, prefix, limit, t0)
        except QueryError as e:
            if source == "catalog" or not self._audit_available()["available"]:
                raise
            return self._deleted_from_audit(days, user, prefix, limit, t0, str(e))

    def _deleted_from_catalog(
        self, days: float, user: str | None, prefix: str, limit: int, t0: float
    ) -> dict:
        snaps = self.backend.snapshots()
        if len(snaps) < 2:
            raise QueryError(
                "deleted-file queries need at least two catalog snapshots; "
                f"found {len(snaps)}"
            )
        oldest_span_days = (now_s() - snaps[0].ts) / DAY_S
        if oldest_span_days < days * 0.5:
            raise QueryError(
                f"catalog snapshots only reach back {oldest_span_days:.1f} days "
                f"({len(snaps)} retained) — far short of the requested {days:g}-day window"
            )
        current = snaps[-1]
        baseline = pick_baseline(snaps[:-1], now_s() - days * DAY_S)

        base_table, base_trunc = self._collect(
            prefix, FILE_COLUMNS, baseline.name, owner=user
        )
        # The current-side existence check must NOT filter by owner: a file
        # whose owner changed since the baseline still exists.
        cur_keys: set[tuple[str, str]] = set()
        cur_rows = 0
        for batch in self.backend.scan_files(prefix, KEY_COLUMNS, epoch=current.name):
            cur_keys.update(
                zip(
                    batch.column("parent_path").to_pylist(),
                    batch.column("name").to_pylist(),
                    strict=True,
                )
            )
            cur_rows += batch.num_rows
            if cur_rows >= self.cfg.scan_row_cap:
                raise TooBroadError(
                    f"more than {self.cfg.scan_row_cap:,} current files under {prefix}; "
                    "narrow --path (a truncated existence check would misreport "
                    "live files as deleted)"
                )

        base_parents = base_table.column("parent_path").to_pylist()
        base_names = base_table.column("name").to_pylist()
        gone_idx = [
            i for i, key in enumerate(zip(base_parents, base_names, strict=True))
            if key not in cur_keys
        ]
        gone = base_table.take(gone_idx).sort_by([("mtime", "descending")])
        rows = _row_dicts(gone.slice(0, limit))

        # Audit-DB attribution: the snapshot diff only brackets the deletion
        # between two snapshots; delete events in the audit log pin down who
        # deleted what, exactly when — for whatever the retention still holds.
        audit = self._audit_available()
        attribution = {"available": audit["available"]}
        if not audit["available"]:
            attribution["error"] = audit["error"]
        elif rows:
            del_table, del_trunc = self._collect_ops(
                int(baseline.ts * NS), None, None, prefix, categories={"delete"}
            )
            latest: dict[str, dict] = {}
            if del_table.num_rows:
                t_ns = del_table.column("time").cast(pa.int64()).to_pylist()
                for i, p in enumerate(del_table.column("path").to_pylist()):
                    ev = latest.get(p)
                    if ev is None or t_ns[i] > ev["time_ns"]:
                        latest[p] = {
                            "time_ns": t_ns[i],
                            "by": del_table.column("login_name")[i].as_py(),
                            "client_ip": del_table.column("client_ip")[i].as_py(),
                            "protocol": del_table.column("protocol")[i].as_py(),
                        }
            matched = 0
            for r in rows:
                ev = latest.get(r["path"])
                if ev is not None:
                    matched += 1
                    r["deleted_at"] = ns_to_iso(ev["time_ns"])
                    r["deleted_by"] = ev["by"]
                    r["deleted_via"] = f"{ev['protocol']} from {ev['client_ip']}"
            attribution.update(
                {
                    "matched": matched,
                    "of": len(rows),
                    "truncated": del_trunc,
                    "note": "unmatched rows were deleted before audit retention "
                    "or via an unaudited protocol",
                }
            )

        return {
            "source": "catalog",
            "user": user,
            "path": prefix,
            "days": days,
            "baseline_snapshot": baseline.name,
            "baseline_time": baseline.iso,
            "current_snapshot": current.name,
            "current_time": current.iso,
            "deleted_count": gone.num_rows,
            "bytes": pc.sum(gone.column("size")).as_py() or 0,
            "rows": rows,
            "attribution": attribution,
            "limit": limit,
            "truncated": base_trunc,
            "note": (
                "metadata is the file's last state in the baseline snapshot; "
                "deletion happened between baseline_time and current_time"
            ),
            **self._meta(t0, current.name),
        }

    def _deleted_from_audit(
        self,
        days: float,
        user: str | None,
        prefix: str,
        limit: int,
        t0: float,
        fallback_reason: str | None,
    ) -> dict:
        """Deletions straight from the audit log: exact events, no diff."""
        since_ns = days_ago_ns(days)
        table, truncated = self._collect_ops(
            since_ns, None, user, prefix, categories={"delete"}
        )
        if table.num_rows:
            table = table.filter(pc.equal(table.column("status"), "Success"))
        events = table.num_rows

        # A path deleted, recreated, and deleted again appears once, at its
        # latest deletion.
        latest: dict[str, int] = {}
        t_ns = table.column("time").cast(pa.int64()).to_pylist()
        for i, p in enumerate(table.column("path").to_pylist()):
            if p not in latest or t_ns[i] > t_ns[latest[p]]:
                latest[p] = i
        order = sorted(latest.values(), key=lambda i: t_ns[i], reverse=True)
        logins = table.column("login_name").to_pylist()
        ips = table.column("client_ip").to_pylist()
        protos = table.column("protocol").to_pylist()
        rows = [
            {
                "path": table.column("path")[i].as_py(),
                "deleted_at_ns": t_ns[i],
                "deleted_at": ns_to_iso(t_ns[i]),
                "deleted_by": logins[i],
                "deleted_via": f"{protos[i]} from {ips[i]}",
            }
            for i in order[:limit]
        ]
        note = (
            "from the audit DB: rows are audited delete events (a user filter "
            "matches the deleter's login, and file size/owner are not recorded); "
            "coverage is bounded by audit retention"
        )
        return {
            "source": "audit",
            "user": user,
            "path": prefix,
            "days": days,
            "since": ns_to_iso(since_ns),
            "deleted_count": len(latest),
            "events": events,
            "rows": rows,
            "limit": limit,
            "truncated": truncated,
            "note": note,
            "fallback_reason": fallback_reason,
            **self._meta(t0, self._epoch()),
        }

    def file_info(self, path: str) -> dict:
        """Current state and snapshot-history timeline for one file."""
        t0 = time.monotonic()
        parent, name = split_path(path)
        full = parent + name
        snaps = self.backend.snapshots()
        current_epoch = snaps[-1].name if snaps else None
        checked = sample_snapshots(snaps, self.cfg.history_max_snapshots)

        # Each lookup is a predicate scan of the catalog: the server bounds
        # how many run at once, so the wins here are fetching only the three
        # columns the timeline needs and overlapping the three independent
        # phases (current row, history batch, audit ops tail).
        history_columns = ["size", "mtime", "owner_name"]

        def fetch_history():
            with ThreadPoolExecutor(
                max_workers=min(8, max(1, len(checked))), thread_name_prefix="file-hist"
            ) as pool:
                return list(
                    pool.map(
                        lambda s: self.backend.lookup(
                            parent, name, s.name, columns=history_columns
                        ),
                        checked,
                    )
                )

        def fetch_ops():
            audit = self._audit_available()
            if not audit["available"]:
                return {"available": False, "error": audit["error"]}
            ops_table, ops_trunc = self._collect_ops(
                days_ago_ns(self.cfg.file_ops_days), None, None, full
            )
            if ops_table.num_rows:
                ops_table = ops_table.filter(pc.equal(ops_table.column("path"), full))
            ops_table = self._with_categories(ops_table)
            recent = ops_table.sort_by([("time", "descending")]).slice(0, 25)
            return {
                "available": True,
                "days": self.cfg.file_ops_days,
                "truncated": ops_trunc,
                "events": ops_table.num_rows,
                "rows": self._op_rows(recent),
            }

        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="file-info") as pool:
            current_f = pool.submit(self.backend.lookup, parent, name, current_epoch)
            history_f = pool.submit(fetch_history)
            ops_f = pool.submit(fetch_ops)
            current = current_f.result()
            rows = history_f.result()
            recent_ops = ops_f.result()
        timeline = []
        prev = None
        for snap, row in zip(checked, rows, strict=True):
            state = (
                None
                if row is None
                else (row["size"], row["mtime"], row["owner_name"])
            )
            if prev is not None and state == prev[1]:
                prev = (snap, state)
                continue
            event: dict = {"snapshot": snap.name, "time": snap.iso}
            if state is None:
                event["event"] = "absent" if prev is None else "deleted"
                if prev is not None and prev[1] is not None:
                    event["last_seen"] = prev[0].iso
            else:
                size, mtime, owner = state
                if prev is None or prev[1] is None:
                    event["event"] = "appeared" if prev is not None else "first_seen"
                else:
                    event["event"] = "changed"
                event.update(
                    {"size": size, "mtime": ns_to_iso(mtime), "owner": owner}
                )
            timeline.append(event)
            prev = (snap, state)

        result_current = None
        if current is not None:
            result_current = {
                "path": full,
                "size": current["size"],
                "used": current["used"],
                "owner": current["owner_name"],
                "ext": current["extension"],
                "mtime": ns_to_iso(current["mtime"]),
                "atime": ns_to_iso(current["atime"]),
            }
        return {
            "path": full,
            "exists": current is not None,
            "current": result_current,
            "history": timeline,
            "recent_ops": recent_ops,
            "snapshots_checked": len(checked),
            "snapshots_available": len(snaps),
            "oldest_snapshot": snaps[0].iso if snaps else None,
            **self._meta(t0, current_epoch),
        }

    def report(self, user: str, days: float = 10, path: str = "/") -> dict:
        """Composite per-user report: activity + deletions of their files."""
        if not user:
            raise QueryError("user is required")
        t0 = time.monotonic()
        activity = self.user_activity(user, days=days, path=path)
        try:
            deleted = self.deleted(days=days, user=user, path=path, limit=25)
        except QueryError as e:
            deleted = {"error": str(e)}
        return {
            "user": user,
            "days": days,
            "path": normalize_prefix(path),
            "activity": activity,
            "deleted": deleted,
            **self._meta(t0, activity.get("catalog_snapshot")),
        }

    # -- autocomplete -------------------------------------------------------------

    def suggest_users(self, q: str = "") -> dict:
        now = time.monotonic()
        with self._owners_lock:
            owners, fresh = self._owners, now - self._owners_at < self.cfg.owners_cache_ttl
        if owners is None or not fresh:
            owners = self.backend.distinct_owners(self.cfg.owner_sample_rows)
            with self._owners_lock:
                self._owners, self._owners_at = owners, now
        ql = q.lower()
        matches = [o for o in owners if ql in o.lower()] if ql else list(owners)
        # prefix matches first, then substring matches, both alphabetical
        matches.sort(key=lambda o: (not o.lower().startswith(ql), o.lower()))
        return {"kind": "user", "q": q, "suggestions": matches[: self.cfg.suggest_limit]}

    def suggest_paths(self, q: str = "/") -> dict:
        q = q or "/"
        if not q.startswith("/"):
            q = "/" + q
        parent, _, partial = q.rpartition("/")
        parent = (parent + "/") if parent else "/"
        children = self.backend.list_child_dirs(
            parent, name_prefix=partial or None, limit=self.cfg.suggest_limit
        )
        return {
            "kind": "path",
            "q": q,
            "suggestions": [parent + c + "/" for c in children],
        }
