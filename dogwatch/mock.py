"""Synthetic VAST Catalog with snapshot history (DOGWATCH_MOCK=1).

Unlike a plain fake listing, dogwatch's mock models each file as an *event
timeline* — created at some instant, modified zero or more times, possibly
deleted — and derives the catalog state at any snapshot from that timeline.
That makes every time-travel feature (deleted-file diffs, per-file history)
exercisable and exactly verifiable in tests: the ground truth is the
timeline, the query result must match it.

Everything is deterministic (seeded RNG keyed per directory path), so results
are reproducible run to run within a process. Namespace:

  /projects/<proj>/{src,data,docs,results,logs}/   five projects, mixed owners
  /home/<user>/{code,notes}/                       per-user dirs, mostly-own files
  /data/{raw,archive}/                             bulk data
  /foo/bar.dat                                     demo file with a rich history

Owners include both "blake" and "bgolliher" so username autocomplete has
something to disambiguate.
"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Iterator
from zlib import crc32

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from .core import (
    DAY_S,
    NS,
    OPS_SCHEMA,
    SCHEMA,
    Snapshot,
    category_mask,
    first_row,
    make_snapshot_name,
    match_login,
)

LOGIN_DOMAIN = "lab.mock"  # audit logins are full identities: owner@lab.mock
CLIENT_IPS = [f"172.16.0.{10 + i}" for i in range(8)]

SEED = 0xD06
BATCH_ROWS = 65_536
_TABLE_MEMO_MAX = 64

EXTS = ["", "txt", "log", "dat", "h5", "csv", "py", "bin", "parquet", "tar"]
STEMS = ["data", "frame", "chunk", "log", "img", "sample", "model", "trace"]
OWNERS = ["blake", "bgolliher", "alice", "bob", "carol", "dave", "root"]
PROJECTS = ["foo", "bar", "baz", "ml-pipeline", "ingest"]
HISTORY_DAYS = 120  # oldest snapshot; file timelines start up to 180d back
DELETE_FRACTION = 0.08


def _dir_seed(path: str) -> int:
    return crc32(path.encode()) ^ SEED


class _FileSpec:
    """One file's ground-truth timeline."""

    __slots__ = ("atime_lag_s", "deleted_ts", "event_ts", "ext", "name", "owner", "sizes")

    def __init__(self, name, ext, owner, event_ts, sizes, atime_lag_s):
        self.name = name
        self.ext = ext
        self.owner = owner
        self.event_ts = event_ts  # ascending epoch seconds; [0] = creation
        self.sizes = sizes  # size after each event; len == len(event_ts)
        self.atime_lag_s = atime_lag_s
        self.deleted_ts: float | None = None  # None = still alive

    def exists_at(self, ts: float) -> bool:
        return self.event_ts[0] <= ts and (self.deleted_ts is None or self.deleted_ts > ts)

    def state_at(self, ts: float) -> tuple[int, int] | None:
        """(size, mtime_ns) as of ts, or None if not present."""
        if not self.exists_at(ts):
            return None
        i = int(np.searchsorted(self.event_ts, ts, side="right")) - 1
        return int(self.sizes[i]), int(self.event_ts[i] * NS)


class MockCatalog:
    """Deterministic namespace with lazy per-directory timeline generation."""

    def __init__(self, now: float | None = None):
        self.now = now if now is not None else time.time()
        self.tree: dict[str, dict] = {}
        self._specs: dict[str, list[_FileSpec]] = {}
        self._memo: OrderedDict[tuple[str, float], pa.Table] = OrderedDict()
        self._ops_memo: OrderedDict[str, pa.Table] = OrderedDict()
        self._lock = threading.Lock()
        self._build_tree()
        self.snapshots = self._build_snapshots()

    # -- namespace layout -----------------------------------------------------

    def _add(self, path: str, files: int = 0, primary: str | None = None):
        self.tree[path] = {"files": files, "dirs": [], "primary": primary}
        if path != "/":
            parent = path.rstrip("/").rsplit("/", 1)[0] + "/"
            name = path.rstrip("/").rsplit("/", 1)[1]
            self.tree[parent]["dirs"].append(name)

    def _build_tree(self):
        self._add("/")
        self._add("/projects/")
        for i, proj in enumerate(PROJECTS):
            primary = OWNERS[i % (len(OWNERS) - 1)]  # skip root as primary
            p = f"/projects/{proj}/"
            self._add(p, files=10 + _dir_seed(p) % 30, primary=primary)
            for sub in ("src", "data", "docs", "results", "logs"):
                sp = f"{p}{sub}/"
                self._add(sp, files=80 + _dir_seed(sp) % 320, primary=primary)
        self._add("/home/")
        for user in OWNERS[:-1]:  # no /home/root
            h = f"/home/{user}/"
            self._add(h, files=10 + _dir_seed(h) % 25, primary=user)
            self._add(f"{h}code/", files=60 + _dir_seed(h + "c") % 240, primary=user)
            self._add(f"{h}notes/", files=15 + _dir_seed(h + "n") % 60, primary=user)
        self._add("/data/")
        self._add("/data/raw/", files=500 + _dir_seed("/data/raw/") % 1500)
        self._add("/data/archive/", files=400 + _dir_seed("/data/archive/") % 1100)
        self._add("/foo/", files=6, primary="blake")

    def _build_snapshots(self) -> list[Snapshot]:
        """Every 6h for 14 days, then daily back to HISTORY_DAYS. Oldest first."""
        ts_list = []
        for d in range(HISTORY_DAYS, 14, -1):
            ts_list.append(self.now - d * DAY_S)
        h = 14 * 24
        while h >= 0:
            ts_list.append(self.now - h * 3600)
            h -= 6
        return [Snapshot(make_snapshot_name("big_catalog", ts), ts) for ts in ts_list]

    # -- per-directory timelines ----------------------------------------------

    def dir_specs(self, path: str) -> list[_FileSpec]:
        with self._lock:
            specs = self._specs.get(path)
        if specs is not None:
            return specs
        specs = self._generate(path)
        with self._lock:
            return self._specs.setdefault(path, specs)

    def _generate(self, path: str) -> list[_FileSpec]:
        spec = self.tree[path]
        rng = np.random.default_rng(_dir_seed(path))
        n = spec["files"]
        stem = STEMS[_dir_seed(path + "s") % len(STEMS)]
        primary = spec["primary"]

        created = self.now - rng.uniform(0.5 * DAY_S, 180 * DAY_S, n)
        n_mods = rng.integers(0, 5, n)
        base_size = np.clip(rng.lognormal(10.5, 2.2, n), 16, 2**40)
        atime_lag = rng.uniform(0, 30 * DAY_S, n)
        del_roll = rng.uniform(0, 1, n)
        ext_idx = rng.integers(0, len(EXTS), n)

        specs: list[_FileSpec] = []
        for i in range(n):
            e = EXTS[ext_idx[i]]
            name = f"{stem}-{i:05d}.{e}" if e else f"{stem}-{i:05d}"
            if primary is not None and rng.uniform() < 0.8:
                owner = primary
            else:
                owner = OWNERS[rng.integers(0, len(OWNERS))]
            mods = np.sort(rng.uniform(created[i], self.now, int(n_mods[i])))
            event_ts = np.concatenate(([created[i]], mods))
            sizes = base_size[i] * np.cumprod(
                np.concatenate(([1.0], rng.uniform(0.7, 1.7, len(mods))))
            )
            fs = _FileSpec(name, e, owner, event_ts, sizes.astype(np.int64), float(atime_lag[i]))
            if del_roll[i] < DELETE_FRACTION:
                last = float(event_ts[-1])
                fs.deleted_ts = last + rng.uniform(0.01, 1.0) * max(self.now - last, 3600)
                if fs.deleted_ts >= self.now:  # keep some deletions in-window
                    fs.deleted_ts = min(fs.deleted_ts, self.now - rng.uniform(600, 6 * 3600))
                if fs.deleted_ts <= float(event_ts[-1]):
                    fs.deleted_ts = None  # deletion would predate last write; keep alive
            else:
                fs.deleted_ts = None
            specs.append(fs)

        if path == "/foo/":
            specs.append(self._bar_dat())
        return specs

    def _bar_dat(self) -> _FileSpec:
        """/foo/bar.dat: a hand-built rich history for demos and tests."""
        t = [
            self.now - 90 * DAY_S,
            self.now - 45 * DAY_S,
            self.now - 20 * DAY_S,
            self.now - 6 * DAY_S,
            self.now - 1.2 * DAY_S,
        ]
        sizes = np.array([2 * 1024**2, 9 * 1024**2, 7 * 1024**2, 22 * 1024**2, 24 * 1024**2])
        fs = _FileSpec("bar.dat", "dat", "blake", np.array(t), sizes, 3600.0)
        fs.deleted_ts = None
        return fs

    # -- catalog state at a snapshot -------------------------------------------

    def dir_table(self, path: str, ts: float) -> pa.Table:
        key = (path, round(ts))
        with self._lock:
            memo = self._memo.get(key)
            if memo is not None:
                self._memo.move_to_end(key)
                return memo
        table = self._table_at(path, ts)
        with self._lock:
            self._memo[key] = table
            while len(self._memo) > _TABLE_MEMO_MAX:
                self._memo.popitem(last=False)
        return table

    def _table_at(self, path: str, ts: float) -> pa.Table:
        names, sizes, mtimes, atimes, owners, exts = [], [], [], [], [], []
        for fs in self.dir_specs(path):
            state = fs.state_at(ts)
            if state is None:
                continue
            size, mtime_ns = state
            names.append(fs.name)
            sizes.append(size)
            mtimes.append(mtime_ns)
            atimes.append(min(int(ts * NS), mtime_ns + int(fs.atime_lag_s * NS)))
            owners.append(fs.owner)
            exts.append(fs.ext)
        n = len(names)
        used = [((s + 4095) // 4096) * 4096 for s in sizes]
        return pa.table(
            {
                "parent_path": pa.array([path] * n, pa.string()),
                "name": pa.array(names, pa.string()),
                "element_type": pa.array(["FILE"] * n, pa.string()),
                "size": pa.array(sizes, pa.int64()),
                "used": pa.array(used, pa.int64()),
                "mtime": pa.array(mtimes, pa.int64()).cast(pa.timestamp("ns")),
                "atime": pa.array(atimes, pa.int64()).cast(pa.timestamp("ns")),
                "owner_name": pa.array(owners, pa.string()),
                "extension": pa.array(exts, pa.string()),
            },
            schema=SCHEMA,
        )


    # -- audit ops derived from the same timelines ------------------------------

    def dir_ops(self, path: str) -> pa.Table:
        """Every audit event a real cluster would have logged for this
        directory's files, across all history: the create/modify/delete
        events straight from the timelines, plus deterministic synthetic
        reads. Ground truth for ops tests, sorted by time."""
        with self._lock:
            memo = self._ops_memo.get(path)
            if memo is not None:
                self._ops_memo.move_to_end(path)
                return memo
        table = self._ops_table(path)
        with self._lock:
            self._ops_memo[path] = table
            while len(self._ops_memo) > _TABLE_MEMO_MAX:
                self._ops_memo.popitem(last=False)
        return table

    def _ops_table(self, path: str) -> pa.Table:
        rng = np.random.default_rng(_dir_seed(path + "ops"))
        times, ips, protos, rpcs, paths, logins, nbytes, otypes = (
            [], [], [], [], [], [], [], [],
        )

        def emit(ts, rpc, fs, size, proto):
            times.append(int(ts * NS))
            ips.append(CLIENT_IPS[int(rng.integers(0, len(CLIENT_IPS)))])
            protos.append(proto)
            rpcs.append(rpc)
            paths.append(path + fs.name)
            logins.append(f"{fs.owner}@{LOGIN_DOMAIN}")
            nbytes.append(int(size))
            otypes.append("OBJECT" if proto == "S3" else "FILE")

        for fs in self.dir_specs(path):
            proto = "S3" if rng.uniform() < 0.4 else "NFSv3"
            create_rpc = "PUT_OBJECT" if proto == "S3" else "CREATE"
            write_rpc = "PUT_OBJECT" if proto == "S3" else "WRITE"
            delete_rpc = "DELETE_OBJECT" if proto == "S3" else "REMOVE"
            read_rpc = "GET_OBJECT" if proto == "S3" else "READ"

            emit(fs.event_ts[0], create_rpc, fs, fs.sizes[0], proto)
            for i in range(1, len(fs.event_ts)):
                emit(fs.event_ts[i], write_rpc, fs, fs.sizes[i], proto)
            end = fs.deleted_ts if fs.deleted_ts is not None else self.now
            for _i in range(int(rng.integers(0, 3))):
                ts = float(rng.uniform(fs.event_ts[0], end))
                emit(ts, read_rpc, fs, fs.sizes[-1], proto)
            if fs.deleted_ts is not None:
                emit(fs.deleted_ts, delete_rpc, fs, 0, proto)

        n = len(times)
        table = pa.table(
            {
                "time": pa.array(times, pa.int64()).cast(pa.timestamp("ns")),
                "client_ip": pa.array(ips, pa.string()),
                "protocol": pa.array(protos, pa.string()),
                "rpc_type": pa.array(rpcs, pa.string()),
                "path": pa.array(paths, pa.string()),
                "view_path": pa.array(["/" + path.split("/")[1] if path != "/" else "/"] * n),
                "login_name": pa.array(logins, pa.string()),
                "status": pa.array(["Success"] * n, pa.string()),
                "num_ops": pa.array([1] * n, pa.int64()),
                "num_bytes": pa.array(nbytes, pa.int64()),
                "object_type": pa.array(otypes, pa.string()),
            },
            schema=OPS_SCHEMA,
        )
        return table.sort_by([("time", "ascending")])


class MockBackend:
    """Same interface as the real vastdb backend, over MockCatalog."""

    mode = "mock"

    def __init__(self, now: float | None = None):
        self.catalog = MockCatalog(now)
        self._by_name = {s.name: s for s in self.catalog.snapshots}

    # -- snapshots --------------------------------------------------------------

    def snapshots(self) -> list[Snapshot]:
        return list(self.catalog.snapshots)

    def current_epoch(self) -> str | None:
        return self.catalog.snapshots[-1].name

    def _resolve_ts(self, epoch: str | None) -> float:
        if epoch is None:
            return self.catalog.now
        snap = self._by_name.get(epoch)
        if snap is None:
            raise ValueError(f"unknown catalog snapshot: {epoch}")
        return snap.ts

    # -- scans --------------------------------------------------------------------

    def scan_files(
        self,
        prefix: str,
        columns: list[str],
        *,
        owner: str | None = None,
        since_ns: int | None = None,
        until_ns: int | None = None,
        name_contains: str | None = None,
        ext: str | None = None,
        epoch: str | None = None,
    ) -> Iterator[pa.RecordBatch]:
        ts = self._resolve_ts(epoch)
        for path in sorted(self.catalog.tree):
            if not path.startswith(prefix):
                continue
            tbl = self.catalog.dir_table(path, ts)
            if owner is not None:
                tbl = tbl.filter(pc.equal(tbl.column("owner_name"), owner))
            if since_ns is not None:
                tbl = tbl.filter(
                    pc.greater_equal(tbl.column("mtime").cast(pa.int64()), since_ns)
                )
            if until_ns is not None:
                tbl = tbl.filter(pc.less(tbl.column("mtime").cast(pa.int64()), until_ns))
            if name_contains:
                tbl = tbl.filter(pc.match_substring(tbl.column("name"), name_contains))
            if ext is not None:
                tbl = tbl.filter(pc.equal(tbl.column("extension"), ext))
            if tbl.num_rows:
                yield from tbl.select(columns).to_batches(max_chunksize=BATCH_ROWS)

    def lookup(
        self,
        parent_path: str,
        name: str,
        epoch: str | None = None,
        columns: list[str] | None = None,
    ) -> dict | None:
        ts = self._resolve_ts(epoch)
        if parent_path not in self.catalog.tree:
            return None
        tbl = self.catalog.dir_table(parent_path, ts)
        tbl = tbl.filter(pc.equal(tbl.column("name"), name))
        if tbl.num_rows == 0:
            return None
        if columns:
            tbl = tbl.select(columns)
        return first_row(tbl)

    def list_child_dirs(
        self,
        parent: str,
        name_prefix: str | None = None,
        limit: int | None = None,
        epoch: str | None = None,
    ) -> list[str]:
        spec = self.catalog.tree.get(parent)
        dirs = sorted(spec["dirs"]) if spec else []
        if name_prefix:
            dirs = [d for d in dirs if d.startswith(name_prefix)]
        return dirs[:limit] if limit is not None else dirs

    def distinct_owners(self, sample_rows: int = 0) -> list[str]:
        return sorted(OWNERS)

    # -- audit ops -----------------------------------------------------------------

    def audit_status(self) -> dict:
        return {"available": True, "error": None}

    def scan_ops(
        self,
        since_ns: int,
        until_ns: int | None = None,
        *,
        user: str | None = None,
        path_prefix: str | None = None,
        categories: set[str] | None = None,
    ) -> Iterator[pa.RecordBatch]:
        prefix = path_prefix or "/"
        for path in sorted(self.catalog.tree):
            # A dir contributes if it lies under the prefix, or the prefix
            # points below it (e.g. a full file path like /foo/bar.dat).
            if not (path.startswith(prefix) or prefix.startswith(path)):
                continue
            tbl = self.catalog.dir_ops(path)
            t_ns = tbl.column("time").cast(pa.int64())
            mask = pc.greater_equal(t_ns, since_ns)
            if until_ns is not None:
                mask = pc.and_(mask, pc.less(t_ns, until_ns))
            if prefix != "/":
                mask = pc.and_(mask, pc.starts_with(tbl.column("path"), prefix))
            tbl = tbl.filter(mask)
            if user is not None and tbl.num_rows:
                keep = [match_login(v, user) for v in tbl.column("login_name").to_pylist()]
                tbl = tbl.filter(pa.array(keep, pa.bool_()))
            if categories and tbl.num_rows:
                tbl = tbl.filter(category_mask(tbl.column("rpc_type"), categories))
            if tbl.num_rows:
                yield from tbl.to_batches(max_chunksize=BATCH_ROWS)

    def health(self) -> dict:
        return {
            "vastdb": "ok",
            "catalog_reachable": True,
            "mode": "mock",
            "snapshots": len(self.catalog.snapshots),
        }
