import json

import pytest

from dogwatch.cli import main


@pytest.fixture(autouse=True)
def _isolate_env(monkeypatch, tmp_path):
    monkeypatch.setenv("DOGWATCH_STATE_DIR", str(tmp_path))
    monkeypatch.delenv("DOGWATCH_MOCK", raising=False)


def run_json(capsys, *argv):
    rc = main([*argv, "--mock", "--json"])
    assert rc == 0
    return json.loads(capsys.readouterr().out)


def test_user(capsys):
    out = run_json(capsys, "user", "blake", "--days", "10")
    assert out["user"] == "blake"
    assert out["mode"] == "mock"


def test_modified_since(capsys):
    out = run_json(capsys, "modified", "--user", "blake", "--since", "2026-08-01")
    assert out["since"].startswith("2026-08-01")
    assert all(r["owner"] == "blake" for r in out["rows"])


def test_owners(capsys):
    out = run_json(capsys, "owners", "--path", "/projects/foo")
    assert out["path"] == "/projects/foo/"
    assert out["owners"]


def test_deleted(capsys):
    out = run_json(capsys, "deleted", "--days", "30", "--path", "/projects")
    assert "baseline_snapshot" in out


def test_report(capsys):
    out = run_json(capsys, "report", "--user", "blake", "--days", "10")
    assert out["activity"]["files_modified"] >= 0


def test_file(capsys):
    out = run_json(capsys, "file", "/foo/bar.dat")
    assert out["exists"] is True


def test_query(capsys):
    out = run_json(capsys, "query", "deleted AND user=blake")
    assert out["spec"]["mode"] == "deleted"


def test_query_error_is_exit_2(capsys):
    rc = main(["query", "frobnicate", "--mock"])
    assert rc == 2
    assert "unrecognized term" in capsys.readouterr().err


def test_bad_since_is_exit_2(capsys):
    rc = main(["modified", "--since", "whenever", "--mock"])
    assert rc == 2


def test_human_output(capsys):
    rc = main(["owners", "--path", "/projects/foo", "--mock"])
    assert rc == 0
    text = capsys.readouterr().out
    assert "OWNER" in text and "BYTES" in text


def test_status_not_running(capsys):
    rc = main(["status"])
    assert rc == 3
    assert "not running" in capsys.readouterr().out
