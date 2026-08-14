"""Shared schema, snapshot naming, and time helpers.

The catalog is snapshot-indexed: every query runs against a named catalog
snapshot ("epoch"), and dogwatch's time-travel features (deleted files, file
history) work by querying *older* snapshots and diffing. Snapshot names embed
a zero-padded UTC timestamp (big_catalog_2026-08-12_19_01_25_UTC), so
lexicographic order is chronological order within one naming prefix.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

import pyarrow as pa

# The catalog columns dogwatch uses (the real table has more). The mock
# backend generates tables with exactly this schema.
SCHEMA = pa.schema(
    [
        ("parent_path", pa.string()),
        ("name", pa.string()),
        ("element_type", pa.string()),
        ("size", pa.int64()),
        ("used", pa.int64()),
        ("mtime", pa.timestamp("ns")),
        ("atime", pa.timestamp("ns")),
        ("owner_name", pa.string()),
        ("extension", pa.string()),
    ]
)

FILE_COLUMNS = [
    "parent_path",
    "name",
    "element_type",
    "size",
    "used",
    "mtime",
    "atime",
    "owner_name",
    "extension",
]
KEY_COLUMNS = ["parent_path", "name"]

SNAPSHOT_HINT = (
    "Catalog data is snapshot-based (typically ≤30 min behind the live filesystem); "
    "time-travel queries are bounded by snapshot retention."
)

# The audit-DB columns dogwatch uses, in the *normalized* shape both backends
# yield: the real table's `path` struct is flattened to its string member.
OPS_SCHEMA = pa.schema(
    [
        ("time", pa.timestamp("ns")),
        ("client_ip", pa.string()),
        ("protocol", pa.string()),
        ("rpc_type", pa.string()),
        ("path", pa.string()),
        ("view_path", pa.string()),
        ("login_name", pa.string()),
        ("status", pa.string()),
        ("num_ops", pa.int64()),
        ("num_bytes", pa.int64()),
        ("object_type", pa.string()),
    ]
)
OPS_COLUMNS = [f.name for f in OPS_SCHEMA]

OP_CATEGORIES = ("read", "write", "delete", "other")

# Known audit rpc_type values, used ONLY as a server-side prefilter when a
# category filter is requested: shipping every row in the window and
# discarding client-side costs seconds-per-day-scanned on a busy cluster.
# op_category() (keyword-based, open-ended) remains the source of truth for
# classification; an exotic rpc_type missing here is only at risk when the
# prefilter is on (DOGWATCH_OPS_RPC_PUSHDOWN=0 disables it).
KNOWN_RPC_TYPES = [
    # S3
    "GET_OBJECT", "HEAD_OBJECT", "HEAD_BUCKET", "LIST_OBJECTS", "LIST_BUCKETS",
    "PUT_OBJECT", "COPY_OBJECT", "CREATE_BUCKET",
    "INITIATE_MULTI_PART_UPLOAD", "COMPLETE_MULTI_PART_UPLOAD",
    "ABORT_MULTI_PART_UPLOAD", "UPLOAD_PART",
    "DELETE_OBJECT", "DELETE_OBJECTS", "DELETE_MULTIPLE_OBJECTS", "DELETE_BUCKET",
    "GET_OBJECT_TAGGING", "PUT_OBJECT_TAGGING", "DELETE_OBJECT_TAGGING",
    "GET_BUCKET_TAGGING", "PUT_BUCKET_TAGGING", "DELETE_BUCKET_TAGGING",
    "GET_OBJECT_ACL", "PUT_OBJECT_ACL",
    # NFS v3/v4
    "NULL", "GETATTR", "SETATTR", "LOOKUP", "ACCESS", "READLINK", "READ",
    "WRITE", "CREATE", "MKDIR", "SYMLINK", "MKNOD", "REMOVE", "RMDIR",
    "RENAME", "LINK", "READDIR", "READDIRPLUS", "FSSTAT", "FSINFO",
    "PATHCONF", "COMMIT", "OPEN", "CLOSE", "OPEN_DOWNGRADE", "DELEGRETURN",
    "LOCK", "LOCKT", "LOCKU", "ALLOCATE",
    # SMB
    "SMB_CREATE", "SMB_CLOSE", "SMB_READ", "SMB_WRITE", "SMB_DELETE",
    "SMB_RENAME", "SMB_SET_INFO", "SMB_QUERY_INFO", "SMB_QUERY_DIRECTORY",
    "SMB_FLUSH",
]


def rpcs_for_categories(categories: set[str]) -> list[str]:
    """The known rpc_type values classified into the wanted categories."""
    return [r for r in KNOWN_RPC_TYPES if op_category(r) in categories]


def op_category(rpc_type: str | None) -> str:
    """Classify an audit rpc_type (NFS ops, S3 verbs, SMB ops) into
    read / write / delete / other. Keyword-based so unseen types from other
    protocols or newer releases still land in a sensible bucket."""
    r = (rpc_type or "").upper()
    if any(k in r for k in ("SESSION", "MOUNT", "CONNECT", "AUTH", "NEGOTIATE")):
        return "other"
    if "ABORT" in r:  # ABORT_MULTI_PART_UPLOAD mutates state, not a delete
        return "write"
    if any(k in r for k in ("DELETE", "REMOVE", "RMDIR", "UNLINK")):
        return "delete"
    if any(
        k in r
        for k in (
            "WRITE", "PUT", "CREATE", "MKDIR", "MKNOD", "RENAME", "SETATTR",
            "LINK", "SYMLINK", "MULTI_PART", "COPY", "TRUNCATE", "COMMIT",
            "ALLOCATE", "SET_", "TAGGING", "APPEND",
        )
    ):
        return "write"
    if any(
        k in r
        for k in (
            "READ", "GET", "LOOKUP", "ACCESS", "LIST", "HEAD", "STAT",
            "FSINFO", "PATHCONF", "NULL", "OPEN", "CLOSE",
        )
    ):
        return "read"
    return "other"


def split_bucket_prefix(prefix: str) -> tuple[str, str]:
    """'/clickhouse/wikistat/x' -> ('clickhouse', 'wikistat/x').

    Used to push a path filter down to S3 audit rows, which log
    bucket-relative keys: the first component matches s3_bucket_name, the
    rest matches the key prefix.
    """
    trimmed = prefix.lstrip("/")
    comp, _, rest = trimmed.partition("/")
    return comp, rest


def audit_path_root(view_path_col, bucket_col):
    """Per-row root for absolutizing audit paths: view_path when the event
    carries one, else '/<s3_bucket_name>' (S3 delete events log a null
    view_path), else ''."""
    import pyarrow.compute as pc

    vp = pc.coalesce(view_path_col, "")
    bucket = pc.coalesce(bucket_col, "")
    bucket_root = pc.binary_join_element_wise(pa.scalar(""), bucket, "/")
    root = pc.if_else(pc.equal(vp, ""), bucket_root, vp)
    return pc.if_else(pc.equal(root, "/"), pa.scalar(""), root)


def absolutize_paths(path_col, root_col):
    """Make audit paths absolute.

    The audit log is inconsistent across protocols: NFS events carry absolute
    paths (/view/dir/file) while S3 events carry bucket-relative keys
    (dir/file). Rows whose path lacks a leading '/' get their root (see
    audit_path_root) prepended, so path-prefix filtering and catalog joins
    see one namespace.
    """
    import pyarrow.compute as pc

    path_col = pc.coalesce(path_col, "")
    relative = pc.invert(pc.starts_with(path_col, "/"))
    if not pc.any(relative).as_py():
        return path_col
    joined = pc.binary_join_element_wise(pc.coalesce(root_col, ""), path_col, "/")
    return pc.if_else(relative, joined, path_col)


def category_mask(rpc_col, categories: set[str]):
    """Boolean mask: which rows' rpc_type falls in the wanted categories.
    Classification runs once per distinct rpc_type, not per row."""
    import pyarrow.compute as pc

    allowed = [v for v in pc.unique(rpc_col).to_pylist() if op_category(v) in categories]
    return pc.is_in(rpc_col, value_set=pa.array(allowed, pa.string()))


def match_login(login: str | None, user: str) -> bool:
    """Does an audit login_name refer to `user`?

    Catalog owners are short names (blake.golliher) while audit logins are
    full identities (blake.golliher@selab.vastdata.com); accept an exact
    match or a matching local part. A `user` given with '@' must match
    exactly.
    """
    if not login:
        return False
    if login == user:
        return True
    if "@" in user:
        return False
    return login.split("@", 1)[0] == user

# Catalog snapshot names embed a UTC timestamp but the surrounding convention
# varies by release: big_catalog_2026-08-12_10_30_00_UTC, bc_table_2026-08-13_17_31_46,
# and manual snapshots like <name>-2026-08-14_14_16_36.
_SNAP_TS_RE = re.compile(r"[-_](\d{4})-(\d{2})-(\d{2})_(\d{2})_(\d{2})_(\d{2})(?:_UTC)?$")


@dataclass(frozen=True)
class Snapshot:
    """One catalog snapshot: its bucket-relative name and its UTC timestamp."""

    name: str
    ts: float  # epoch seconds

    @property
    def iso(self) -> str:
        return datetime.fromtimestamp(self.ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def parse_snapshot_ts(name: str) -> float | None:
    """Epoch seconds embedded in a catalog snapshot name, or None."""
    m = _SNAP_TS_RE.search(name)
    if not m:
        return None
    y, mo, d, h, mi, s = (int(g) for g in m.groups())
    try:
        return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


def make_snapshot_name(prefix: str, ts: float) -> str:
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    return f"{prefix}_{dt.strftime('%Y-%m-%d_%H_%M_%S')}_UTC"


def pick_baseline(snapshots: list[Snapshot], target_ts: float) -> Snapshot | None:
    """The snapshot closest to target_ts (snapshots oldest -> newest).

    Prefers the newest snapshot at-or-before the target so a "--days 30" diff
    never silently covers less than 30 days; falls back to the oldest
    available snapshot when retention is shorter than the request.
    """
    if not snapshots:
        return None
    before = [s for s in snapshots if s.ts <= target_ts]
    return before[-1] if before else snapshots[0]


def sample_snapshots(snapshots: list[Snapshot], limit: int) -> list[Snapshot]:
    """Evenly spaced subset, always keeping the oldest and newest."""
    n = len(snapshots)
    if n <= limit:
        return list(snapshots)
    step = (n - 1) / (limit - 1)
    idx = sorted({round(i * step) for i in range(limit)})
    return [snapshots[i] for i in idx]


# ---- time helpers -----------------------------------------------------------

NS = 10**9
DAY_S = 86_400


def now_s() -> float:
    return datetime.now(tz=timezone.utc).timestamp()


def days_ago_ns(days: float, now: float | None = None) -> int:
    return int(((now if now is not None else now_s()) - days * DAY_S) * NS)


def parse_when(value: str) -> int:
    """Parse a date/time string to epoch nanoseconds (UTC).

    Accepts YYYY-MM-DD, YYYY-MM-DD HH:MM[:SS], ISO-8601 with T/offset, or a
    bare epoch-seconds integer.
    """
    v = value.strip()
    if re.fullmatch(r"\d{9,}", v):
        return int(v) * NS
    candidates = [v, v.replace(" ", "T")]
    for c in candidates:
        try:
            dt = datetime.fromisoformat(c)
        except ValueError:
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * NS)
    raise ValueError(f"unrecognized date/time: {value!r} (use YYYY-MM-DD or ISO-8601)")


def ns_to_iso(ns: int | None) -> str:
    if ns is None:
        return ""
    return (
        datetime.fromtimestamp(ns / NS, tz=timezone.utc)
        .replace(tzinfo=None)
        .isoformat(sep=" ", timespec="seconds")
    )


def human_bytes(n: int | None) -> str:
    if n is None:
        return ""
    size = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if size < 1024 or unit == "PiB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{n} B"


def first_row(tbl: pa.Table) -> dict:
    """First row as a dict; timestamp columns become epoch-ns ints (a plain
    as_py() on ns timestamps raises without pandas installed)."""
    row = {}
    for field in tbl.schema:
        col = tbl.column(field.name)
        if pa.types.is_timestamp(field.type):
            row[field.name] = int(col.cast(pa.int64())[0].as_py())
        else:
            row[field.name] = col[0].as_py()
    return row


def normalize_prefix(path: str) -> str:
    """Ensure a directory prefix ends with '/' so /admin cannot match
    /administrator."""
    path = "/" + path.strip("/")
    return path if path == "/" else path + "/"


def split_path(path: str) -> tuple[str, str]:
    """Full file path -> (parent_path with trailing slash, name)."""
    path = "/" + path.strip("/")
    if path == "/":
        raise ValueError("a file path is required, got '/'")
    parent, _, name = path.rpartition("/")
    return (parent + "/" if parent else "/"), name
