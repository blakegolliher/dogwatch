"""Service correctness against the mock's ground-truth timelines."""

import pytest

from dogwatch.core import DAY_S, NS
from dogwatch.queries import TooBroadError
from tests.conftest import ground_truth_files


def test_owners_matches_brute_force(backend, service):
    result = service.owners(path="/projects/foo")
    now = backend.catalog.now
    truth = ground_truth_files(backend, now, "/projects/foo/")

    by_owner = {}
    for meta in truth.values():
        agg = by_owner.setdefault(meta["owner"], {"files": 0, "bytes": 0})
        agg["files"] += 1
        agg["bytes"] += meta["size"]

    assert result["total_files"] == len(truth)
    got = {o["owner"]: o for o in result["owners"]}
    assert set(got) == set(by_owner)
    for owner, agg in by_owner.items():
        assert got[owner]["files"] == agg["files"]
        assert got[owner]["bytes"] == agg["bytes"]
    # sorted by bytes descending
    sizes = [o["bytes"] for o in result["owners"]]
    assert sizes == sorted(sizes, reverse=True)


def test_modified_filters_and_counts(backend, service):
    days = 10
    result = service.modified(user="blake", days=days, path="/projects")
    now = backend.catalog.now
    since_ns = int((now - days * DAY_S) * NS)

    truth = ground_truth_files(backend, now, "/projects/")
    expected = {
        parent + name
        for (parent, name), m in truth.items()
        if m["owner"] == "blake" and m["mtime_ns"] >= since_ns
    }
    assert result["matched"] == len(expected)
    assert {r["path"] for r in result["rows"]} <= expected
    # newest first
    ns = [r["mtime_ns"] for r in result["rows"]]
    assert ns == sorted(ns, reverse=True)
    for r in result["rows"]:
        assert r["owner"] == "blake"
        assert r["mtime_ns"] >= since_ns


def test_user_activity_consistent_with_modified(service):
    act = service.user_activity("blake", days=10, path="/projects")
    mod = service.modified(user="blake", days=10, path="/projects", limit=10_000)
    assert act["files_modified"] == mod["matched"]
    assert act["bytes"] == mod["bytes"]
    assert len(act["recent"]) <= 20
    assert all(d["files"] > 0 for d in act["dirs"])


def test_deleted_matches_brute_force(backend, service):
    days = 30
    result = service.deleted(days=days, path="/projects")
    base_ts = next(
        s.ts for s in backend.snapshots() if s.name == result["baseline_snapshot"]
    )
    cur_ts = next(
        s.ts for s in backend.snapshots() if s.name == result["current_snapshot"]
    )
    base = ground_truth_files(backend, base_ts, "/projects/")
    cur = ground_truth_files(backend, cur_ts, "/projects/")
    expected = {parent + name for (parent, name) in base if (parent, name) not in cur}

    assert result["deleted_count"] == len(expected)
    assert {r["path"] for r in result["rows"]} <= expected
    assert expected, "mock should contain deletions in a 30-day window"


def test_deleted_owner_scope(backend, service):
    result = service.deleted(days=45, user="blake", path="/")
    for r in result["rows"]:
        assert r["owner"] == "blake"


def test_deleted_too_broad_raises(backend, cfg, service):
    from dogwatch.config import Config
    from dogwatch.queries import QueryService

    tiny = Config(mock=True, scan_row_cap=10).validate()
    svc = QueryService(backend, tiny)
    # source=catalog surfaces the guard; source=auto falls back to the audit
    # DB instead (covered in test_ops.py).
    with pytest.raises(TooBroadError):
        svc.deleted(days=30, path="/", source="catalog")


def test_file_history_bar_dat(service):
    info = service.file_info("/foo/bar.dat")
    assert info["exists"] is True
    assert info["current"]["owner"] == "blake"
    events = [e["event"] for e in info["history"]]
    assert events[0] in ("first_seen", "absent")
    assert "changed" in events  # bar.dat has several size revisions
    assert "deleted" not in events


def test_file_history_deleted_file(backend, service):
    # find a ground-truth deleted file under /projects
    cat = backend.catalog
    target = None
    for path in sorted(cat.tree):
        if not path.startswith("/projects/"):
            continue
        for fs in cat.dir_specs(path):
            if fs.deleted_ts is not None and fs.deleted_ts < cat.now:
                target = (path, fs)
                break
        if target:
            break
    assert target, "mock should contain a deleted file under /projects"
    path, fs = target
    info = service.file_info(path + fs.name)
    assert info["exists"] is False
    # history must not claim it currently exists
    if info["history"]:
        assert info["history"][-1]["event"] in ("deleted", "absent")


def test_file_info_missing_file(service):
    info = service.file_info("/no/such/file.xyz")
    assert info["exists"] is False


def test_report_composes(service):
    rep = service.report("blake", days=10)
    assert rep["activity"]["user"] == "blake"
    assert "deleted_count" in rep["deleted"] or "error" in rep["deleted"]


def test_suggest_users(service):
    got = service.suggest_users("bgo")["suggestions"]
    assert got == ["bgolliher"]
    got = service.suggest_users("b")["suggestions"]
    assert got[0] in ("bgolliher", "blake", "bob")  # prefix matches first
    assert "blake" in got


def test_suggest_paths(service):
    got = service.suggest_paths("/proj")["suggestions"]
    assert got == ["/projects/"]
    got = service.suggest_paths("/projects/")["suggestions"]
    assert "/projects/foo/" in got
    got = service.suggest_paths("/projects/f")["suggestions"]
    assert got == ["/projects/foo/"]


def test_owners_days_filter(service):
    all_time = service.owners(path="/projects/foo")
    recent = service.owners(path="/projects/foo", days=10)
    assert recent["total_files"] <= all_time["total_files"]
