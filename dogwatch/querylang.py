"""Dogwatch's mini query language.

    dogwatch query "deleted AND user=blake"
    dogwatch query "modified AND path=/projects AND days=7"
    dogwatch query "user=blake AND ext=log AND since=2026-08-01"
    dogwatch query "owners AND path=/projects/foo"

Grammar (deliberately tiny — a conjunction, nothing else):

    query  := term (AND term)*
    term   := MODE | KEY=VALUE
    MODE   := deleted | modified | files | owners | user | activity | report | ops
    KEY    := user | owner | path | since | until | days | ext | name | limit | op

Values may be quoted ("name=annual report.txt"). OR/NOT are rejected with a
clear message rather than silently misparsed. Without an explicit mode:
user=... alone means user activity; anything else means a modified listing.
"""

from __future__ import annotations

import shlex

from .core import parse_when
from .queries import QueryError, QueryService

MODES = {
    "deleted": "deleted",
    "modified": "modified",
    "files": "modified",
    "owners": "owners",
    "user": "activity",
    "activity": "activity",
    "report": "report",
    "ops": "ops",
    "who": "ops",
}
KEYS = {"user", "owner", "path", "since", "until", "days", "ext", "name", "limit", "op", "source"}
_KEY_ALIASES = {"owner": "user", "contains": "name"}


def parse(q: str) -> dict:
    """Parse a query string into a spec dict; raises QueryError on nonsense."""
    if not q or not q.strip():
        raise QueryError("empty query")
    try:
        tokens = shlex.split(q)
    except ValueError as e:
        raise QueryError(f"unbalanced quotes: {e}") from e

    spec: dict = {"mode": None}
    for tok in tokens:
        if tok.upper() == "AND":
            continue
        if tok.upper() in ("OR", "NOT"):
            raise QueryError(f"{tok.upper()} is not supported — terms are AND-ed together")
        low = tok.lower()
        if "=" not in tok:
            if low in MODES:
                if spec["mode"] and spec["mode"] != MODES[low]:
                    raise QueryError(f"conflicting modes: {spec['mode']} and {MODES[low]}")
                spec["mode"] = MODES[low]
                continue
            raise QueryError(
                f"unrecognized term {tok!r} — expected a mode "
                f"({', '.join(sorted(set(MODES)))}) or key=value ({', '.join(sorted(KEYS))})"
            )
        key, _, value = tok.partition("=")
        key = _KEY_ALIASES.get(key.lower(), key.lower())
        if key not in KEYS:
            raise QueryError(f"unknown key {key!r} — valid keys: {', '.join(sorted(KEYS))}")
        if not value:
            raise QueryError(f"{key}= needs a value")
        if key in spec:
            raise QueryError(f"duplicate key {key!r}")
        if key == "days":
            try:
                spec["days"] = float(value)
            except ValueError as e:
                raise QueryError(f"days must be a number, got {value!r}") from e
        elif key == "limit":
            try:
                spec["limit"] = int(value)
            except ValueError as e:
                raise QueryError(f"limit must be an integer, got {value!r}") from e
        elif key in ("since", "until"):
            try:
                spec[key] = parse_when(value)
            except ValueError as e:
                raise QueryError(str(e)) from e
        else:
            spec[key] = value

    if spec["mode"] is None:
        if "op" in spec:
            spec["mode"] = "ops"
        else:
            filterish = {"since", "until", "days", "ext", "name", "path"} & spec.keys()
            spec["mode"] = "activity" if ("user" in spec and not filterish) else "modified"
    return spec


def run(service: QueryService, q: str) -> dict:
    """Parse and dispatch a query; the result carries the parsed spec."""
    spec = parse(q)
    mode = spec["mode"]
    user = spec.get("user")
    path = spec.get("path", "/")

    if mode == "activity":
        if not user:
            raise QueryError("user activity queries need user=<name>")
        result = service.user_activity(user, days=spec.get("days", 10), path=path)
    elif mode == "report":
        if not user:
            raise QueryError("report queries need user=<name>")
        result = service.report(user, days=spec.get("days", 10), path=path)
    elif mode == "owners":
        result = service.owners(path=path, days=spec.get("days"))
    elif mode == "ops":
        result = service.ops(
            user=user,
            path=path,
            days=spec.get("days"),
            since_ns=spec.get("since"),
            until_ns=spec.get("until"),
            op=spec.get("op"),
            limit=spec.get("limit"),
        )
    elif mode == "deleted":
        result = service.deleted(
            days=spec.get("days", 30),
            user=user,
            path=path,
            limit=spec.get("limit"),
            source=spec.get("source", "auto"),
        )
    else:  # modified
        result = service.modified(
            user=user,
            since_ns=spec.get("since"),
            until_ns=spec.get("until"),
            days=spec.get("days"),
            path=path,
            name_contains=spec.get("name"),
            ext=spec.get("ext"),
            limit=spec.get("limit"),
        )
    return {"query": q, "spec": spec, "result": result}
