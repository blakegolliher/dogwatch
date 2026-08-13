import pytest

from dogwatch.queries import QueryError
from dogwatch.querylang import parse, run


def test_mode_and_key():
    spec = parse("deleted AND user=blake")
    assert spec["mode"] == "deleted"
    assert spec["user"] == "blake"


def test_case_insensitive_and_is_optional():
    assert parse("deleted user=blake") == parse("deleted AND user=blake")
    assert parse("DELETED and USER=blake")["mode"] == "deleted"


def test_owner_alias():
    assert parse("owner=blake")["user"] == "blake"


def test_bare_user_means_activity():
    assert parse("user=blake")["mode"] == "activity"


def test_user_plus_filter_means_modified():
    assert parse("user=blake AND ext=log")["mode"] == "modified"


def test_since_parses_to_ns():
    spec = parse("modified AND since=2026-08-01")
    assert spec["since"] == 1785542400 * 10**9  # 2026-08-01 00:00 UTC


def test_days_and_limit_numeric():
    spec = parse("deleted AND days=30 AND limit=5")
    assert spec["days"] == 30.0
    assert spec["limit"] == 5


def test_quoted_values():
    assert parse('modified AND name="annual report"')["name"] == "annual report"


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "deleted OR modified",
        "NOT deleted",
        "frobnicate",
        "color=blue",
        "days=soon",
        "user=",
        "user=a user=b",
        "deleted AND owners",
        "since=whenever",
    ],
)
def test_rejects_nonsense(bad):
    with pytest.raises(QueryError):
        parse(bad)


def test_run_dispatches(service):
    out = run(service, "deleted AND user=blake AND days=30")
    assert out["spec"]["mode"] == "deleted"
    assert out["result"]["user"] == "blake"

    out = run(service, "user=blake")
    assert out["result"]["files_modified"] >= 0

    out = run(service, "owners AND path=/projects/foo")
    assert out["result"]["path"] == "/projects/foo/"

    with pytest.raises(QueryError):
        run(service, "report AND days=3")  # report needs user=
