"""Real catalog backend: vastdb SDK over data VIPs (never the VMS address).

Query patterns follow Catwalk's proven usage of the SDK; what dogwatch adds
is *snapshot enumeration* — every catalog snapshot is listed (not just the
newest) so queries can be pointed at any moment the catalog retains, which is
how deleted-file diffs and per-file history work.

Filter pushdown: owner/mtime/name filters are expressed as ibis predicates
and pushed into the catalog scan. If the SDK rejects a predicate shape
(NotImplementedError and friends), the scan retries with only the always-safe
predicates (element_type + parent_path prefix) and applies the rest
client-side per batch — decided on the first batch, so a fallback can never
duplicate rows already yielded.
"""

from __future__ import annotations

import itertools
import logging
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.compute as pc

from .config import Config
from .core import (
    FILE_COLUMNS,
    NS,
    OPS_COLUMNS,
    Snapshot,
    absolutize_paths,
    audit_path_root,
    category_mask,
    first_row,
    parse_snapshot_ts,
    rpcs_for_categories,
    split_bucket_prefix,
)

CATALOG_BUCKET = "vast-big-catalog-bucket"

AUDIT_BUCKET = "vast-audit-log-bucket"
AUDIT_SCHEMA = "vast_audit_log_schema"
AUDIT_TABLE = "vast_audit_log_table"

_PUSHDOWN_ERRORS = (NotImplementedError, ValueError, TypeError)

log = logging.getLogger("dogwatch.backend")


def _drop_sdk_concurrency_notice(record: logging.LogRecord) -> bool:
    return "heuristic for concurrency" not in record.getMessage()


def _drop_sorted_columns_rpc_noise(record: logging.LogRecord) -> bool:
    """The SDK probes ?sorted-columns on every table handle; the special DB
    buckets (catalog, audit log) reject that RPC by design and the SDK logs
    the rejection as a warning on every query. Benign — drop it."""
    return "Can't list sorted columns" not in record.getMessage()


def _drop_expected_rollback_noise(record: logging.LogRecord) -> bool:
    """The SDK logs a full traceback whenever a transaction exits on an
    exception. Two exception families are dogwatch control flow, not
    failures — an early consumer exit (row cap / time budget) and a pushdown
    rejection about to be retried without the rich predicate — and both are
    already handled (or re-raised) by dogwatch itself."""
    exc = record.exc_info[1] if record.exc_info else None
    return not isinstance(exc, (GeneratorExit, *_PUSHDOWN_ERRORS))


def _silence_sdk_noise():
    sdk_log = logging.getLogger("vastdb.table")
    if _drop_sdk_concurrency_notice not in sdk_log.filters:
        sdk_log.addFilter(_drop_sdk_concurrency_notice)
    err_log = logging.getLogger("vastdb.errors")
    if _drop_sorted_columns_rpc_noise not in err_log.filters:
        err_log.addFilter(_drop_sorted_columns_rpc_noise)
    tx_log = logging.getLogger("vastdb.transaction")
    if _drop_expected_rollback_noise not in tx_log.filters:
        tx_log.addFilter(_drop_expected_rollback_noise)


def _graceful_batches(table, columns, predicate, config):
    """Iterate a table scan, cancelling server-side work on early close.

    Abandoning the SDK's reader mid-scan (row cap, time budget, first-match
    lookup) leaves its worker threads fetching splits for a transaction that
    is about to roll back — every one then fails loudly with
    TabularTxNotFound. The SDK has a cooperative stop signal, but only on the
    private single-table entry point; when available, an early close sets the
    signal and drains the workers while the transaction is still alive, so
    the scan winds down silently. Falls back to the public select() (and the
    noisy abandon) if the SDK shape changes.
    """
    stop = None
    try:
        stop = threading.Event()
        _schema, batches = table._select_single_table(
            table.arrow_schema,
            columns=columns,
            predicate=predicate,
            config=config,
            external_stop_event=stop,
        )
    except (AttributeError, TypeError):
        # AttributeError/TypeError = the private API moved; anything the
        # predicate itself raises re-raises identically from select().
        stop = None
        batches = iter(table.select(columns=columns, predicate=predicate, config=config))
    try:
        # NOT `yield from`: delegation would close `batches` before the
        # handler below sets the stop signal, and an unsignalled close
        # drains the entire remaining scan.
        for batch in batches:  # noqa: UP028
            yield batch
    except GeneratorExit:
        if stop is not None:
            stop.set()
            try:
                for _ in batches:  # workers exit on the signal; drain is short
                    pass
            except Exception:
                pass
        raise


def list_catalog_snapshots(api, prefix: str) -> list[Snapshot]:
    """All catalog snapshots, oldest -> newest.

    One (paged) S3 LIST against the catalog bucket — no transaction, no data
    scan. Snapshot names embed a zero-padded UTC timestamp, so lexicographic
    order within one naming prefix is chronological; names whose timestamp
    cannot be parsed are skipped.
    """
    names: list[str] = []
    token = None
    while True:
        kwargs = {"name_prefix": prefix} if prefix else {}
        page, truncated, token = api.list_snapshots(
            bucket=CATALOG_BUCKET, next_token=token, **kwargs
        )
        names.extend(page)
        if not truncated or not page:
            break
    by_ts: dict[float, Snapshot] = {}
    for raw in names:
        name = raw.strip("/").removeprefix(".snapshot/")
        ts = parse_snapshot_ts(name)
        # Manual snapshots can coincide with the indexer's own; one per instant.
        if ts is not None and ts not in by_ts:
            by_ts[ts] = Snapshot(name, ts)
    return sorted(by_ts.values(), key=lambda s: s.ts)


def _merge_streams(started):
    """Consume several pre-flighted batch streams concurrently, yielding
    (batch, flag) as each producer delivers. Wall time becomes the slowest
    single scan instead of their sum. Early consumer exit (row cap / time
    budget upstream) sets a stop flag that producers poll, so no thread
    blocks forever on a queue nobody drains."""
    import queue as queue_mod

    q: queue_mod.Queue = queue_mod.Queue(maxsize=8)
    stop = threading.Event()
    done = object()
    error = object()

    def offer(item) -> bool:
        while not stop.is_set():
            try:
                q.put(item, timeout=0.2)
                return True
            except queue_mod.Full:
                continue
        return False

    def pump(gen, first, flag):
        try:
            for batch in itertools.chain([first] if first is not None else [], gen):
                if not offer((batch, flag)):
                    gen.close()
                    return
        except Exception as e:  # surfaced to the consumer
            offer((error, e))
        finally:
            if not stop.is_set():
                offer(done)

    threads = [
        threading.Thread(target=pump, args=item, name=f"ops-scan-{i}", daemon=True)
        for i, item in enumerate(started)
    ]
    for t in threads:
        t.start()
    remaining = len(threads)
    try:
        while remaining:
            item = q.get()
            if item is done:
                remaining -= 1
            elif item[0] is error:
                raise item[1]
            else:
                yield item
    finally:
        stop.set()


def _client_filter(
    batch: pa.RecordBatch,
    owner: str | None,
    since_ns: int | None,
    until_ns: int | None,
    name_contains: str | None,
    ext: str | None,
) -> pa.RecordBatch:
    """Apply the residual (non-pushed) filters to one batch."""
    mask = None

    def conj(m):
        nonlocal mask
        mask = m if mask is None else pc.and_(mask, m)

    if owner is not None:
        conj(pc.equal(batch.column("owner_name"), owner))
    if since_ns is not None:
        conj(pc.greater_equal(batch.column("mtime").cast(pa.int64()), since_ns))
    if until_ns is not None:
        conj(pc.less(batch.column("mtime").cast(pa.int64()), until_ns))
    if name_contains:
        conj(pc.match_substring(batch.column("name"), name_contains))
    if ext is not None:
        conj(pc.equal(batch.column("extension"), ext))
    return batch.filter(mask) if mask is not None else batch


class VastBackend:
    """Catalog queries via the vastdb SDK. One session per process.

    Tenant scoping is automatic and server-side: the catalog only returns
    rows belonging to the tenant of the S3 identity used to connect.
    """

    mode = "vastdb"

    def __init__(self, cfg: Config):
        import vastdb  # deferred so mock mode never needs the SDK

        _silence_sdk_noise()
        if not (cfg.endpoint and cfg.access_key and cfg.secret_key):
            raise RuntimeError(
                "VASTDB_ENDPOINT / VASTDB_ACCESS_KEY / VASTDB_SECRET_KEY must be "
                "set (or run with DOGWATCH_MOCK=1)"
            )
        self.cfg = cfg
        self.fanout = cfg.fanout_endpoints()
        # Without a timeout the SDK's requests block forever on a black-holed
        # VIP. The timeout is per socket read, so long streaming scans that
        # keep delivering batches are unaffected.
        self.session = vastdb.connect(
            endpoint=cfg.endpoint,
            access=cfg.access_key,
            secret=cfg.secret_key,
            timeout=cfg.query_timeout or None,
        )
        self._snaps: list[Snapshot] = []
        self._snaps_checked = float("-inf")
        self._snaps_lock = threading.Lock()

    def _query_config(self):
        from vastdb.config import QueryConfig

        return QueryConfig(data_endpoints=self.fanout, num_splits=self.cfg.num_splits)

    # -- snapshots ---------------------------------------------------------------

    def snapshots(self) -> list[Snapshot]:
        """All catalog snapshots, refreshed at most every cfg.snapshot_poll
        seconds; the previous list is kept when a refresh fails."""
        now = time.monotonic()
        with self._snaps_lock:
            if now - self._snaps_checked < self.cfg.snapshot_poll:
                return list(self._snaps)
            self._snaps_checked = now
            previous = list(self._snaps)
        try:
            fresh = list_catalog_snapshots(self.session.api, self.cfg.snapshot_prefix)
        except Exception as e:
            log.warning("catalog snapshot listing failed (%s); keeping %d known", e, len(previous))
            return previous
        with self._snaps_lock:
            self._snaps = fresh
        return list(fresh)

    def current_epoch(self) -> str | None:
        snaps = self.snapshots()
        return snaps[-1].name if snaps else None

    def _catalog(self, tx, epoch: str | None):
        """Catalog table pinned to a snapshot, or live when epoch is None.

        A pinned lookup that fails (snapshot aged out) falls back to the live
        table rather than erroring the request.
        """
        if epoch:
            from vastdb.bucket import Bucket

            try:
                snap = Bucket(name=f"{CATALOG_BUCKET}/.snapshot/{epoch}", tx=tx)
                return tx.catalog(snapshot=snap)
            except Exception as e:
                log.warning("catalog snapshot %s unusable (%s); querying live", epoch, e)
        return tx.catalog()

    # -- scans ---------------------------------------------------------------------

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
        """Yield RecordBatches of FILE rows under prefix with filters applied."""
        from ibis import _

        base = _.element_type == "FILE"
        if prefix != "/":
            base = base & _.parent_path.startswith(prefix)
        rich = base
        if owner is not None:
            rich = rich & (_.owner_name == owner)
        if since_ns is not None:
            rich = rich & (_.mtime >= datetime.fromtimestamp(since_ns / NS, tz=timezone.utc))
        if until_ns is not None:
            rich = rich & (_.mtime < datetime.fromtimestamp(until_ns / NS, tz=timezone.utc))
        if name_contains:
            rich = rich & _.name.contains(name_contains)
        if ext is not None:
            rich = rich & (_.extension == ext)

        # Try full pushdown; decide fallback on the FIRST batch so a retry
        # can never duplicate rows already yielded.
        gen = self._run(rich, columns, epoch)
        try:
            first = next(gen)
        except StopIteration:
            return
        except _PUSHDOWN_ERRORS:
            gen.close()
            for batch in self._run(base, columns, epoch):
                batch = _client_filter(batch, owner, since_ns, until_ns, name_contains, ext)
                if batch.num_rows:
                    yield batch
            return
        yield first
        yield from gen

    def _run(self, predicate, columns: list[str], epoch: str | None) -> Iterator[pa.RecordBatch]:
        with self.session.transaction() as tx:
            scan = _graceful_batches(
                self._catalog(tx, epoch), columns, predicate, self._query_config()
            )
            try:
                for batch in scan:
                    if batch.num_rows:
                        yield batch
            except GeneratorExit:
                # Early consumer exit: cancel the scan while the transaction
                # is still alive, then let it commit like any finished read.
                scan.close()
                return

    def lookup(
        self,
        parent_path: str,
        name: str,
        epoch: str | None = None,
        columns: list[str] | None = None,
    ) -> dict | None:
        """One file's row (as a dict, timestamps in epoch ns) or None.

        A lookup is a predicate scan of the whole catalog, so its cost scales
        with the columns fetched — callers that need only a few (snapshot
        history) should say so.
        """
        from ibis import _

        predicate = (_.parent_path == parent_path) & (_.name == name)
        for batch in self._run(predicate, columns or FILE_COLUMNS, epoch):
            return first_row(pa.Table.from_batches([batch]).slice(0, 1))
        return None

    def list_child_dirs(
        self,
        parent: str,
        name_prefix: str | None = None,
        limit: int | None = None,
        epoch: str | None = None,
    ) -> list[str]:
        from ibis import _

        base = (_.parent_path == parent) & (_.element_type == "DIR")
        rich = base & _.name.startswith(name_prefix) if name_prefix else base
        names: set[str] = set()

        def consume(gen, client_prefix: str | None):
            for batch in gen:
                col = batch.column("name")
                if client_prefix:
                    batch_names = [n for n in col.to_pylist() if n.startswith(client_prefix)]
                else:
                    batch_names = col.to_pylist()
                names.update(batch_names)
                if limit is not None and len(names) >= limit * 5:
                    return  # plenty to sort/cap below

        gen = self._run(rich, ["name"], epoch)
        try:
            first = next(gen)
        except StopIteration:
            first = None
        except _PUSHDOWN_ERRORS:
            gen.close()
            consume(self._run(base, ["name"], epoch), name_prefix)
        else:
            if first is not None:
                names.update(first.column("name").to_pylist())
                consume(gen, None)
        out = sorted(names)
        return out[:limit] if limit is not None else out

    # -- audit DB (operations plane) ----------------------------------------------

    def _audit_table(self, tx):
        """The audit table handle. Built via Bucket() directly — the SDK's
        tx.bucket() runs a HEAD preflight, and special DB buckets (catalog,
        audit) answer 404 to HEAD while serving real queries fine."""
        from vastdb.bucket import Bucket

        return Bucket(name=AUDIT_BUCKET, tx=tx).schema(AUDIT_SCHEMA).table(AUDIT_TABLE)

    def audit_status(self) -> dict:
        """{"available": bool, "error": str|None}, cached after first probe."""
        cached = getattr(self, "_audit_status", None)
        if cached is not None:
            return cached
        try:
            with self.session.transaction() as tx:
                fields = {f.name for f in self._audit_table(tx).arrow_schema}
            missing = {"time", "rpc_type", "login_name", "path"} - fields
            if missing:
                status = {"available": False, "error": f"audit table lacks columns {missing}"}
            else:
                status = {"available": True, "error": None}
        except Exception as e:
            status = {"available": False, "error": str(e)}
        self._audit_status = status
        return status

    def scan_ops(
        self,
        since_ns: int,
        until_ns: int | None = None,
        *,
        user: str | None = None,
        path_prefix: str | None = None,
        categories: set[str] | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """Yield normalized audit batches (OPS_SCHEMA shape) for a window.

        Server-side prefilters — without them the cluster streams every row
        in the window (millions/day) and dogwatch discards nearly all of
        them: the time bounds; login_name (exact, or an equality|prefix pair
        for short names); rpc_type isin for category filters; and the path
        prefix as TWO disjoint pushed scans, because audit paths live in two
        namespaces (NFS logs absolute paths, S3 logs bucket-relative keys)
        and the SDK cannot push the cross-column OR that would unify them:

          scan A:  path startswith '/comp/rest'   -> absolute-path rows only
                   (relative keys never start with '/')
          scan B:  s3_bucket_name == 'comp' AND path startswith 'rest'
                   -> relative-key rows; when rest is '' this would also
                   match absolute-path rows already seen in A, so B keeps
                   only raw-relative rows client-side.

        The client-side filters in normalize() re-check everything on
        whatever arrives, so a prefilter can only prune, never mis-include;
        if the SDK rejects any pushed shape, one time-bounds-only scan runs
        and normalize() does all the filtering.
        """
        from ibis import _

        predicate = _.time >= datetime.fromtimestamp(since_ns / NS, tz=timezone.utc)
        if until_ns is not None:
            until_dt = datetime.fromtimestamp(until_ns / NS, tz=timezone.utc)
            predicate = predicate & (_.time < until_dt)
        rich = predicate
        if user:
            if "@" in user:
                rich = rich & (_.login_name == user)
            else:  # short name == the login's local part
                rich = rich & ((_.login_name == user) | _.login_name.startswith(user + "@"))
        if categories and self.cfg.ops_rpc_pushdown:
            rich = rich & _.rpc_type.isin(rpcs_for_categories(categories))

        plans: list[tuple[object, bool]] = [(rich, False)]  # (predicate, relative_only)
        if path_prefix and path_prefix != "/":
            comp, rest = split_bucket_prefix(path_prefix)
            scan_a = rich & _.path.path.startswith(path_prefix)
            scan_b = rich & (_.s3_bucket_name == comp)
            if rest:
                scan_b = scan_b & _.path.path.startswith(rest)
            plans = [(scan_a, False), (scan_b, True)]

        def normalize(batch: pa.RecordBatch, relative_only: bool) -> pa.RecordBatch:
            cols = {}
            for i, field in enumerate(batch.schema):
                col = batch.column(i)
                if field.name == "path" and pa.types.is_struct(field.type):
                    col = pc.struct_field(col, "path")
                cols[field.name] = col
            if relative_only:  # keep only raw-relative rows (scan A owns the rest)
                keep = pc.invert(pc.starts_with(pc.coalesce(cols["path"], ""), "/"))
                cols = {k: v.filter(keep) for k, v in cols.items()}
            root = audit_path_root(cols.get("view_path"), cols.pop("s3_bucket_name", None))
            cols["path"] = absolutize_paths(cols["path"], root)
            names = list(OPS_COLUMNS)  # drop the helper column from the output
            out = pa.RecordBatch.from_arrays([cols[n] for n in names], names=names)
            if user:
                logins = out.column(names.index("login_name"))
                mask = pc.equal(logins, user)
                if "@" not in user:  # short name: also match the login's local part
                    local = pc.list_element(pc.split_pattern(logins, "@", max_splits=1), 0)
                    mask = pc.or_(mask, pc.equal(local, user))
                out = out.filter(mask)
            if path_prefix and path_prefix != "/":
                out = out.filter(pc.starts_with(out.column(names.index("path")), path_prefix))
            if categories and out.num_rows:
                out = out.filter(category_mask(out.column(names.index("rpc_type")), categories))
            return out

        def stream(pred):
            # s3_bucket_name rides along solely to absolutize S3 event paths
            # (their view_path is null); normalize() drops it again.
            with self.session.transaction() as tx:
                scan = _graceful_batches(
                    self._audit_table(tx),
                    [*OPS_COLUMNS, "s3_bucket_name"],
                    pred,
                    self._query_config(),
                )
                try:
                    for batch in scan:
                        if batch.num_rows:
                            yield batch
                except GeneratorExit:
                    scan.close()  # cancel in-tx, then commit normally
                    return

        # Pre-flight every plan's first batch BEFORE yielding anything: a
        # pushdown rejection discovered after scan A's rows were already
        # yielded could not fall back without duplicating them. Preflights
        # run in parallel — first-batch latency is most of a select's cost,
        # so serializing them would forfeit the two-scan overlap.
        def preflight(plan):
            pred, relative_only = plan
            gen = stream(pred)
            try:
                first = next(gen, None)
            except BaseException:
                gen.close()
                raise
            return gen, first, relative_only

        started: list[tuple[Iterator, pa.RecordBatch | None, bool]] = []
        failure: BaseException | None = None
        with ThreadPoolExecutor(
            max_workers=len(plans), thread_name_prefix="ops-preflight"
        ) as pool:
            for future in [pool.submit(preflight, p) for p in plans]:
                try:
                    started.append(future.result())
                except _PUSHDOWN_ERRORS as e:
                    failure = e
        if failure is not None:
            for gen, _first, _flag in started:
                gen.close()
            started = [(stream(predicate), None, False)]

        if len(started) == 1:
            gen, first, relative_only = started[0]
            for batch in itertools.chain([first] if first is not None else [], gen):
                batch = normalize(batch, relative_only)
                if batch.num_rows:
                    yield batch
            return
        for batch, relative_only in _merge_streams(started):
            batch = normalize(batch, relative_only)
            if batch.num_rows:
                yield batch

    def distinct_owners(self, sample_rows: int = 200_000) -> list[str]:
        """Distinct owner_name values from a bounded sample scan.

        The catalog has no DISTINCT pushdown; sampling the first N rows is
        cheap and in practice covers every active owner. Cached upstream.
        """
        from ibis import _

        owners: set[str] = set()
        seen = 0
        gen = self._run(_.element_type == "FILE", ["owner_name"], None)
        for batch in gen:
            owners.update(pc.unique(batch.column("owner_name")).to_pylist())
            seen += batch.num_rows
            if seen >= sample_rows:
                gen.close()
                break
        return sorted(o for o in owners if o)

    def health(self) -> dict:
        try:
            snaps = self.snapshots()
            return {
                "vastdb": "ok",
                "catalog_reachable": True,
                "mode": "vastdb",
                "snapshots": len(snaps),
            }
        except Exception as e:
            return {"vastdb": f"error: {e}", "catalog_reachable": False, "mode": "vastdb"}


def make_backend(cfg: Config):
    if cfg.mock:
        from .mock import MockBackend

        return MockBackend()
    return VastBackend(cfg)
