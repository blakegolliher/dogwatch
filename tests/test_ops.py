"""Audit-plane correctness against the mock's ground-truth timelines."""

import pytest

from dogwatch.core import DAY_S, NS, match_login, op_category
from dogwatch.mock import LOGIN_DOMAIN
from dogwatch.queries import QueryError

# ---- unit: classification and login matching --------------------------------


@pytest.mark.parametrize(
    ("rpc", "cat"),
    [
        ("GET_OBJECT", "read"),
        ("READ", "read"),
        ("READDIR", "read"),
        ("GETATTR", "read"),
        ("LOOKUP", "read"),
        ("WRITE", "write"),
        ("PUT_OBJECT", "write"),
        ("CREATE", "write"),
        ("SETATTR", "write"),
        ("RENAME", "write"),
        ("INITIATE_MULTI_PART_UPLOAD", "write"),
        ("ABORT_MULTI_PART_UPLOAD", "write"),
        ("REMOVE", "delete"),
        ("DELETE_OBJECT", "delete"),
        ("RMDIR", "delete"),
        ("UNLINK", "delete"),
        ("MOUNT", "other"),
        ("SESSION_CREATE", "other"),
        (None, "other"),
    ],
)
def test_op_category(rpc, cat):
    assert op_category(rpc) == cat


def test_absolutize_paths():
    import pyarrow as pa

    from dogwatch.core import absolutize_paths, audit_path_root

    # NFS logs absolute paths + view_path; S3 logs bucket-relative keys and a
    # null view_path but a bucket name — mixed batches must come out
    # uniformly absolute (real-cluster quirk).
    paths = pa.array(["/nfs-view/dir/f1", "wikistat/abc/obj", "key/obj", None])
    views = pa.array(["/nfs-view", "/clickhouse", None, None])
    buckets = pa.array([None, "clickhouse", "mybucket", "b"])
    root = audit_path_root(views, buckets)
    assert root.to_pylist() == ["/nfs-view", "/clickhouse", "/mybucket", "/b"]
    fixed = absolutize_paths(paths, root).to_pylist()
    assert fixed == [
        "/nfs-view/dir/f1",
        "/clickhouse/wikistat/abc/obj",
        "/mybucket/key/obj",
        "/b/",
    ]

    all_absolute = pa.array(["/a/b", "/c/d"])
    assert absolutize_paths(all_absolute, pa.array(["/a", "/c"])).to_pylist() == ["/a/b", "/c/d"]


def test_split_bucket_prefix():
    from dogwatch.core import split_bucket_prefix

    assert split_bucket_prefix("/clickhouse/wikistat/x") == ("clickhouse", "wikistat/x")
    assert split_bucket_prefix("/clickhouse/") == ("clickhouse", "")
    assert split_bucket_prefix("/foo/bar.dat") == ("foo", "bar.dat")


def test_rpcs_for_categories():
    from dogwatch.core import KNOWN_RPC_TYPES, rpcs_for_categories

    deletes = rpcs_for_categories({"delete"})
    assert {"REMOVE", "RMDIR", "DELETE_OBJECT", "SMB_DELETE"} <= set(deletes)
    assert "GET_OBJECT" not in deletes and "WRITE" not in deletes
    # every known rpc lands in exactly the category the classifier assigns
    for rpc in KNOWN_RPC_TYPES:
        assert (rpc in rpcs_for_categories({op_category(rpc)}))


def test_match_login():
    assert match_login("blake@lab.mock", "blake")
    assert match_login("blake.golliher@selab.vastdata.com", "blake.golliher")
    assert match_login("blake@lab.mock", "blake@lab.mock")
    assert not match_login("blake@lab.mock", "blake@other.dom")
    assert not match_login("blakex@lab.mock", "blake")
    assert not match_login(None, "blake")


# ---- ground truth helpers ----------------------------------------------------


def truth_deletes(backend, since_ts, prefix="/"):
    """(path, deleted_ts, owner) for every timeline deletion in the window."""
    out = []
    cat = backend.catalog
    for path in cat.tree:
        if not path.startswith(prefix):
            continue
        for fs in cat.dir_specs(path):
            if fs.deleted_ts is not None and since_ts <= fs.deleted_ts < cat.now:
                out.append((path + fs.name, fs.deleted_ts, fs.owner))
    return out


# ---- service.ops -------------------------------------------------------------


def test_ops_delete_counts_match_truth(backend, service):
    days = 30
    result = service.ops(days=days, path="/projects", op="delete", limit=10_000)
    since_ts = backend.catalog.now - days * DAY_S
    expected = truth_deletes(backend, since_ts, "/projects/")
    assert result["summary"]["by_category"]["delete"] == len(expected)
    assert {r["path"] for r in result["rows"]} == {p for p, _, _ in expected}
    assert all(r["category"] == "delete" for r in result["rows"])


def test_ops_user_filter_matches_short_and_full_names(backend, service):
    short = service.ops(user="blake", days=15, limit=10_000)
    full = service.ops(user=f"blake@{LOGIN_DOMAIN}", days=15, limit=10_000)
    assert short["summary"]["events"] == full["summary"]["events"]
    assert short["summary"]["events"] > 0
    assert all(r["user"] == f"blake@{LOGIN_DOMAIN}" for r in short["rows"])


def test_ops_rows_sorted_and_windowed(backend, service):
    days = 5
    result = service.ops(days=days, path="/projects/foo")
    since_ns = int((backend.catalog.now - days * DAY_S) * NS)
    ts = [r["time_ns"] for r in result["rows"]]
    assert ts == sorted(ts, reverse=True)
    assert all(t >= since_ns for t in ts)
    assert all(r["path"].startswith("/projects/foo/") for r in result["rows"])


def test_ops_rejects_bad_category(service):
    with pytest.raises(QueryError):
        service.ops(op="frobnicate")


# ---- enrichment --------------------------------------------------------------


def test_deleted_attribution(backend, service):
    result = service.deleted(days=30, path="/projects", limit=10_000)
    attr = result["attribution"]
    assert attr["available"] is True
    # Mock retention is unbounded, so every shown row must be attributed,
    # and the deleter is the file's owner in the mock's op model.
    assert attr["matched"] == attr["of"] == len(result["rows"])
    for r in result["rows"]:
        assert r["deleted_by"].split("@")[0] == r["owner"]
        assert r["deleted_at"] >= result["baseline_time"][:10]


def test_user_activity_has_ops_section(service):
    act = service.user_activity("blake", days=10)
    ops = act["ops"]
    assert ops["available"] is True
    assert ops["total_ops"] > 0
    # every audited op in the section belongs to blake
    assert all(u["value"] == f"blake@{LOGIN_DOMAIN}" for u in ops["top_users"])


def test_file_info_recent_ops_exact_path(backend, service):
    info = service.file_info("/foo/bar.dat")
    ops = info["recent_ops"]
    assert ops["available"] is True
    assert all(r["path"] == "/foo/bar.dat" for r in ops["rows"])


def test_deleted_source_audit_matches_truth(backend, service):
    days = 30
    result = service.deleted(days=days, path="/projects", source="audit", limit=10_000)
    assert result["source"] == "audit"
    since_ts = backend.catalog.now - days * DAY_S
    expected = {p for p, _, _ in truth_deletes(backend, since_ts, "/projects/")}
    assert result["deleted_count"] == len(expected)
    assert {r["path"] for r in result["rows"]} == expected
    ts = [r["deleted_at_ns"] for r in result["rows"]]
    assert ts == sorted(ts, reverse=True)


def test_deleted_auto_falls_back_to_audit(backend):
    from dogwatch.config import Config
    from dogwatch.queries import QueryService

    tiny = Config(mock=True, scan_row_cap=10).validate()
    svc = QueryService(backend, tiny)
    result = svc.deleted(days=30, path="/", source="auto", limit=5)
    assert result["source"] == "audit"
    assert result["fallback_reason"]


def test_deleted_audit_user_filters_deleter(service):
    result = service.deleted(days=45, user="blake", path="/", source="audit", limit=10_000)
    assert result["rows"], "blake deletes files in the mock timelines"
    assert all(r["deleted_by"] == f"blake@{LOGIN_DOMAIN}" for r in result["rows"])


def test_deleted_rejects_bad_source(service):
    with pytest.raises(QueryError):
        service.deleted(source="psychic")


# ---- query language -----------------------------------------------------------


def test_querylang_ops_mode(service):
    from dogwatch.querylang import parse, run

    assert parse("ops AND user=blake AND days=2")["mode"] == "ops"
    assert parse("who AND user=blake")["mode"] == "ops"
    assert parse("op=delete AND days=7")["mode"] == "ops"

    out = run(service, "ops AND user=blake AND days=2 AND path=/projects")
    assert out["result"]["source"] == "audit"
    assert out["result"]["user"] == "blake"
