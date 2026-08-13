import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="module")
def client(monkeypatch_module):
    monkeypatch_module.setenv("DOGWATCH_MOCK", "1")
    monkeypatch_module.setenv("DOGWATCH_STATE_DIR", "/nonexistent-dogwatch-test")
    from dogwatch.app import app

    with TestClient(app) as c:
        yield c


@pytest.fixture(scope="module")
def monkeypatch_module():
    from _pytest.monkeypatch import MonkeyPatch

    mp = MonkeyPatch()
    yield mp
    mp.undo()


def test_health(client):
    h = client.get("/api/health").json()
    assert h["mode"] == "mock"
    assert h["catalog_reachable"] is True
    assert h["snapshots"] > 100
    assert h["catalog_snapshot"].startswith("big_catalog_")


def test_user(client):
    r = client.get("/api/user", params={"user": "blake", "days": 10})
    assert r.status_code == 200
    body = r.json()
    assert body["user"] == "blake"
    assert body["files_modified"] == len(
        client.get(
            "/api/modified",
            params={"user": "blake", "days": 10, "limit": 10_000},
        ).json()["rows"]
    )


def test_modified_since(client):
    r = client.get("/api/modified", params={"since": "2026-01-01", "path": "/projects"})
    assert r.status_code == 200
    assert all(row["mtime"] >= "2026-01-01" for row in r.json()["rows"])


def test_modified_bad_since_is_400(client):
    r = client.get("/api/modified", params={"since": "whenever"})
    assert r.status_code == 400
    assert "since" in r.json()["detail"]


def test_owners(client):
    r = client.get("/api/owners", params={"path": "/projects/foo"})
    assert r.status_code == 200
    body = r.json()
    assert body["path"] == "/projects/foo/"
    assert body["owners"] and body["owners"][0]["bytes"] >= body["owners"][-1]["bytes"]


def test_deleted(client):
    r = client.get("/api/deleted", params={"days": 30, "path": "/projects"})
    assert r.status_code == 200
    body = r.json()
    assert body["baseline_snapshot"] != body["current_snapshot"]
    assert body["deleted_count"] == len(body["rows"]) or body["deleted_count"] > body["limit"]


def test_file(client):
    r = client.get("/api/file", params={"path": "/foo/bar.dat"})
    assert r.status_code == 200
    assert r.json()["exists"] is True


def test_report(client):
    r = client.get("/api/report", params={"user": "blake", "days": 10})
    assert r.status_code == 200
    assert r.json()["activity"]["user"] == "blake"


def test_query_endpoint(client):
    r = client.get("/api/query", params={"q": "deleted AND user=blake"})
    assert r.status_code == 200
    assert r.json()["spec"]["mode"] == "deleted"

    r = client.get("/api/query", params={"q": "gibberish AND nonsense"})
    assert r.status_code == 400


def test_suggest(client):
    r = client.get("/api/suggest", params={"kind": "user", "q": "bgo"})
    assert r.json()["suggestions"] == ["bgolliher"]
    r = client.get("/api/suggest", params={"kind": "path", "q": "/proj"})
    assert r.json()["suggestions"] == ["/projects/"]
    r = client.get("/api/suggest", params={"kind": "nope", "q": ""})
    assert r.status_code == 400


def test_static_index(client):
    r = client.get("/")
    assert r.status_code == 200
    assert "Dogwatch" in r.text
