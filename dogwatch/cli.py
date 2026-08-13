"""Dogwatch CLI.

Query commands (run direct catalog queries, no server needed):

    dogwatch user blake --days 10
    dogwatch modified --user blake --since 2026-08-01
    dogwatch owners --path /projects/foo
    dogwatch deleted --days 30
    dogwatch report --user blake --days 10
    dogwatch file /foo/bar.dat
    dogwatch query "deleted AND user=blake"

Server commands (web frontend): serve (foreground), start / stop / status.
Add --mock anywhere to run against the synthetic demo catalog.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from .config import load_config, state_dir
from .core import human_bytes, parse_when
from .queries import QueryError, QueryService

# ---- formatting ---------------------------------------------------------------


def _table(rows: list[dict], columns: list[tuple[str, str]]) -> str:
    """columns: [(dict_key, header)]. Right-aligns numeric-looking cells."""
    if not rows:
        return "  (none)"
    headers = [h for _, h in columns]
    cells = [[("" if r.get(k) is None else str(r.get(k))) for k, _ in columns] for r in rows]
    widths = [max(len(h), *(len(c[i]) for c in cells)) for i, h in enumerate(headers)]
    numeric = [all(not c[i] or c[i].replace(".", "", 1).replace(",", "").isdigit() for c in cells)
               for i in range(len(headers))]

    def fmt(vals):
        return "  ".join(
            v.rjust(widths[i]) if numeric[i] else v.ljust(widths[i]) for i, v in enumerate(vals)
        ).rstrip()

    lines = [fmt(headers), fmt(["-" * w for w in widths])]
    lines.extend(fmt(c) for c in cells)
    return "\n".join("  " + line for line in lines)


def _file_rows(rows: list[dict]) -> list[dict]:
    return [
        {
            "mtime": r.get("mtime", ""),
            "size": human_bytes(r.get("size")),
            "owner": r.get("owner", ""),
            "path": r.get("path", ""),
        }
        for r in rows
    ]

_FILE_COLS = [("mtime", "MODIFIED (UTC)"), ("size", "SIZE"), ("owner", "OWNER"), ("path", "PATH")]


def _footer(result: dict) -> str:
    bits = []
    if result.get("truncated"):
        bits.append("TRUNCATED at scan cap — results are a lower bound")
    snap = result.get("catalog_snapshot")
    if snap:
        bits.append(f"snapshot {snap}")
    if result.get("elapsed_s") is not None:
        bits.append(f"{result['elapsed_s']}s")
    if result.get("mode") == "mock":
        bits.append("MOCK DATA")
    return ("  [" + ", ".join(bits) + "]") if bits else ""


def _print_activity(r: dict) -> None:
    print(f"User {r['user']} — files owned & modified in the last {r['days']:g} days"
          f" under {r['path']}")
    print(f"  {r['files_modified']:,} files, {human_bytes(r['bytes'])}"
          f" (used {human_bytes(r['used'])}), since {r['since']} UTC")
    if r["dirs"]:
        print("\nTop directories:")
        print(_table(
            [{"dir": d["dir"], "files": f"{d['files']:,}", "bytes": human_bytes(d["bytes"])}
             for d in r["dirs"]],
            [("dir", "DIRECTORY"), ("files", "FILES"), ("bytes", "BYTES")],
        ))
    if r["extensions"]:
        exts = ", ".join(f"{e['ext']} ({e['files']})" for e in r["extensions"])
        print(f"\nExtensions: {exts}")
    ops = r.get("ops") or {}
    if ops.get("available"):
        print("\nAudited operations by this user in the window:")
        _print_ops_summary(ops)
    if r["recent"]:
        print("\nMost recently modified:")
        print(_table(_file_rows(r["recent"]), _FILE_COLS))
    print(_footer(r))


def _print_ops_summary(s: dict, indent: str = "  ") -> None:
    cat = s["by_category"]
    byt = s["bytes_by_category"]
    print(f"{indent}{s['total_ops']:,} ops — "
          f"read {cat['read']:,} ({human_bytes(byt['read'])}), "
          f"write {cat['write']:,} ({human_bytes(byt['write'])}), "
          f"delete {cat['delete']:,}, other {cat['other']:,}"
          + (f", {s['errors']:,} errors" if s["errors"] else ""))
    if s["top_rpc"]:
        print(f"{indent}top ops: " + ", ".join(f"{t['value']} ({t['ops']:,})"
                                               for t in s["top_rpc"][:5]))
    if s["top_users"]:
        print(f"{indent}top users: " + ", ".join(f"{t['value']} ({t['ops']:,})"
                                                 for t in s["top_users"][:5]))
    if s["top_clients"]:
        print(f"{indent}top clients: " + ", ".join(f"{t['value']} ({t['ops']:,})"
                                                   for t in s["top_clients"][:5]))


def _print_ops(r: dict) -> None:
    scope = [f"user {r['user']}" if r.get("user") else None,
             f"op={r['op']}" if r.get("op") else None,
             f"under {r['path']}",
             f"since {r['since']}" + (f" until {r['until']}" if r.get("until") else "")]
    print("Audit activity (" + ", ".join(b for b in scope if b) + " UTC)")
    _print_ops_summary(r["summary"])
    if r["rows"]:
        print("\nMost recent events:")
        print(_table(
            [
                {
                    "time": e["time"],
                    "cat": e["category"],
                    "rpc": e["rpc_type"],
                    "user": e["user"],
                    "ip": e["client_ip"],
                    "bytes": human_bytes(e["bytes"]),
                    "path": e["path"],
                }
                for e in r["rows"]
            ],
            [("time", "TIME (UTC)"), ("cat", "CAT"), ("rpc", "RPC"), ("user", "USER"),
             ("ip", "CLIENT"), ("bytes", "BYTES"), ("path", "PATH")],
        ))
    print(_footer(r))


def _print_modified(r: dict) -> None:
    scope = f"owner {r['user']}, " if r.get("user") else ""
    until = f" until {r['until']}" if r.get("until") else ""
    print(f"Modified files ({scope}under {r['path']}, since {r['since']}{until} UTC)")
    print(f"  {r['matched']:,} matched, {human_bytes(r['bytes'])}"
          + (f" — showing {min(r['limit'], r['matched'])}" if r["matched"] > r["limit"] else ""))
    print(_table(_file_rows(r["rows"]), _FILE_COLS))
    print(_footer(r))


def _print_owners(r: dict) -> None:
    window = f" modified in last {r['days']:g} days," if r.get("days") is not None else ""
    print(f"Owners under {r['path']} ({r['total_files']:,} files,{window}"
          f" {human_bytes(r['total_bytes'])})")
    print(_table(
        [
            {
                "owner": o["owner"],
                "files": f"{o['files']:,}",
                "bytes": human_bytes(o["bytes"]),
                "used": human_bytes(o["used"]),
                "last": o["last_modified"],
            }
            for o in r["owners"]
        ],
        [("owner", "OWNER"), ("files", "FILES"), ("bytes", "BYTES"),
         ("used", "USED"), ("last", "LAST MODIFIED (UTC)")],
    ))
    print(_footer(r))


def _print_deleted(r: dict) -> None:
    if r.get("source") == "audit":
        scope = f"deleter {r['user']}, " if r.get("user") else ""
        print(f"Deleted files — audit DB ({scope}under {r['path']}, since {r['since']} UTC)")
        if r.get("fallback_reason"):
            print(f"  (catalog snapshot diff unavailable: {r['fallback_reason']})")
        print(f"  {r['deleted_count']:,} files deleted ({r['events']:,} delete events)"
              + (f" — showing {min(r['limit'], r['deleted_count'])}"
                 if r["deleted_count"] > r["limit"] else ""))
        print(_table(
            [
                {
                    "when": e["deleted_at"],
                    "by": e["deleted_by"],
                    "via": e["deleted_via"],
                    "path": e["path"],
                }
                for e in r["rows"]
            ],
            [("when", "DELETED AT (UTC)"), ("by", "DELETED BY"),
             ("via", "VIA"), ("path", "PATH")],
        ))
        print(f"  note: {r['note']}")
        print(_footer(r))
        return
    scope = f"owner {r['user']}, " if r.get("user") else ""
    print(f"Deleted files ({scope}under {r['path']}, last {r['days']:g} days)")
    print(f"  baseline {r['baseline_time']}  ->  current {r['current_time']}")
    print(f"  {r['deleted_count']:,} files deleted, {human_bytes(r['bytes'])} freed"
          + (f" — showing {min(r['limit'], r['deleted_count'])}"
             if r["deleted_count"] > r["limit"] else ""))
    attr = r.get("attribution") or {}
    attributed = attr.get("matched", 0) > 0
    rows = [
        {
            "mtime": e.get("mtime", ""),
            "size": human_bytes(e.get("size")),
            "owner": e.get("owner", ""),
            "path": e.get("path", ""),
            "when": e.get("deleted_at", ""),
            "by": e.get("deleted_by", ""),
        }
        for e in r["rows"]
    ]
    cols = [("mtime", "LAST MODIFIED (UTC)"), ("size", "SIZE"), ("owner", "OWNER"),
            ("path", "PATH")]
    if attributed:
        cols += [("when", "DELETED AT (UTC)"), ("by", "DELETED BY")]
    print(_table(rows, cols))
    if attr.get("available") and "matched" in attr:
        print(f"  audit attribution: {attr['matched']} of {attr['of']} shown rows matched"
              f" a delete event ({attr['note']})")
    elif not attr.get("available"):
        print("  note: " + r["note"])
    print(_footer(r))


def _print_file(r: dict) -> None:
    print(f"File {r['path']}")
    cur = r["current"]
    if cur:
        print(f"  exists: yes — {human_bytes(cur['size'])} (used {human_bytes(cur['used'])}),"
              f" owner {cur['owner']}")
        print(f"  mtime {cur['mtime']} UTC, atime {cur['atime']} UTC")
    else:
        print("  exists: no (not in the newest catalog snapshot)")
    print(f"\nHistory across {r['snapshots_checked']} of {r['snapshots_available']}"
          f" catalog snapshots (oldest {r['oldest_snapshot']}):")
    if not r["history"]:
        print("  (no snapshots available)")
    for ev in r["history"]:
        kind = ev["event"]
        if kind in ("first_seen", "appeared", "changed"):
            print(f"  {ev['time']:>23}  {kind:<10} size {human_bytes(ev['size']):>10}"
                  f"  owner {ev['owner']}  mtime {ev['mtime']}")
        elif kind == "deleted":
            seen = f" (last seen {ev['last_seen']})" if ev.get("last_seen") else ""
            print(f"  {ev['time']:>23}  deleted{seen}")
        else:
            print(f"  {ev['time']:>23}  {kind}")
    ops = r.get("recent_ops") or {}
    if ops.get("available") and ops.get("rows"):
        print(f"\nAudited operations on this file (last {ops.get('days', 7):g} days,"
              f" {ops['events']:,} events):")
        print(_table(
            [
                {
                    "time": e["time"],
                    "cat": e["category"],
                    "rpc": e["rpc_type"],
                    "user": e["user"],
                    "ip": e["client_ip"],
                    "bytes": human_bytes(e["bytes"]),
                }
                for e in ops["rows"]
            ],
            [("time", "TIME (UTC)"), ("cat", "CAT"), ("rpc", "RPC"),
             ("user", "USER"), ("ip", "CLIENT"), ("bytes", "BYTES")],
        ))
    print(_footer(r))


def _print_report(r: dict) -> None:
    print("=" * 72)
    print(f"DOGWATCH REPORT — user {r['user']}, last {r['days']:g} days, under {r['path']}")
    print("=" * 72 + "\n")
    _print_activity(r["activity"])
    print()
    if "error" in r["deleted"]:
        print(f"Deleted files: (unavailable: {r['deleted']['error']})")
    else:
        _print_deleted(r["deleted"])


def _print_query(out: dict) -> None:
    mode = out["spec"]["mode"]
    printer = {
        "activity": _print_activity,
        "report": _print_report,
        "owners": _print_owners,
        "deleted": _print_deleted,
        "modified": _print_modified,
        "ops": _print_ops,
    }[mode]
    printer(out["result"])


# ---- service construction -------------------------------------------------------


def _service(args) -> QueryService:
    if getattr(args, "mock", False):
        os.environ["DOGWATCH_MOCK"] = "1"
    cfg = load_config(getattr(args, "env_file", None))
    from .backend import make_backend

    return QueryService(make_backend(cfg), cfg)


def _emit(args, result: dict, printer) -> int:
    if args.json:
        json.dump(result, sys.stdout, indent=2, default=str)
        print()
    else:
        printer(result)
    return 0


# ---- server management ------------------------------------------------------------


def _state_file() -> Path:
    return state_dir() / "dogwatch.json"


def _read_state() -> dict | None:
    try:
        return json.loads(_state_file().read_text())
    except (OSError, ValueError):
        return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _health(port: int, host: str = "127.0.0.1") -> dict | None:
    try:
        with urllib.request.urlopen(f"http://{host}:{port}/api/health", timeout=5) as resp:
            return json.loads(resp.read())
    except Exception:
        return None


def cmd_serve(args) -> int:
    if args.mock:
        os.environ["DOGWATCH_MOCK"] = "1"
    if args.port is not None:
        os.environ["DOGWATCH_PORT"] = str(args.port)
    if args.host:
        os.environ["DOGWATCH_HOST"] = args.host
    cfg = load_config(args.env_file)
    import uvicorn

    uvicorn.run("dogwatch.app:app", host=cfg.host, port=cfg.port, access_log=False)
    return 0


def cmd_start(args) -> int:
    state = _read_state()
    if state and _pid_alive(state.get("pid", -1)):
        print(f"already running: pid {state['pid']}, port {state['port']} "
              f"(state in {state_dir()})", file=sys.stderr)
        return 1
    if args.mock:
        os.environ["DOGWATCH_MOCK"] = "1"
    if args.port is not None:
        os.environ["DOGWATCH_PORT"] = str(args.port)
    if args.host:
        os.environ["DOGWATCH_HOST"] = args.host
    cfg = load_config(args.env_file)
    if cfg.port == 0:
        print("error: dogwatch start needs a fixed --port (not 0)", file=sys.stderr)
        return 2

    sdir = state_dir()
    sdir.mkdir(parents=True, exist_ok=True)
    log_path = sdir / "dogwatch.log"
    with open(log_path, "ab") as log_f:
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "dogwatch.app:app",
             "--host", cfg.host, "--port", str(cfg.port), "--no-access-log"],
            stdout=log_f,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            env=os.environ.copy(),
        )
    _state_file().write_text(json.dumps({
        "pid": proc.pid, "host": cfg.host, "port": cfg.port,
        "log": str(log_path), "started": time.time(), "mock": cfg.mock,
    }))

    deadline = time.time() + 30
    while time.time() < deadline:
        if proc.poll() is not None:
            print(f"server exited immediately — see {log_path}", file=sys.stderr)
            return 1
        if _health(cfg.port):
            display = "localhost" if cfg.host in ("0.0.0.0", "::") else cfg.host
            mode = " (mock data)" if cfg.mock else ""
            print(f"dogwatch running{mode}: http://{display}:{cfg.port}  (pid {proc.pid},"
                  f" log {log_path})")
            return 0
        time.sleep(0.3)
    print(f"server did not answer /api/health within 30s — see {log_path}", file=sys.stderr)
    return 1


def cmd_stop(args) -> int:
    state = _read_state()
    if not state or not _pid_alive(state.get("pid", -1)):
        print("not running")
        _state_file().unlink(missing_ok=True)
        return 0
    pid = state["pid"]
    os.kill(pid, signal.SIGKILL if args.force else signal.SIGTERM)
    deadline = time.time() + 10
    while time.time() < deadline and _pid_alive(pid):
        time.sleep(0.2)
    if _pid_alive(pid):
        print(f"pid {pid} did not exit; retry with --force", file=sys.stderr)
        return 1
    _state_file().unlink(missing_ok=True)
    print(f"stopped pid {pid}")
    return 0


def cmd_status(args) -> int:
    state = _read_state()
    if not state or not _pid_alive(state.get("pid", -1)):
        print("not running")
        return 3
    health = _health(state["port"])
    up = health is not None
    uptime = int(time.time() - state.get("started", time.time()))
    print(f"pid {state['pid']}, port {state['port']}, up {uptime // 3600}h{(uptime % 3600) // 60}m,"
          f" health: {'ok' if up else 'NOT ANSWERING'}")
    if health:
        print(f"  mode={health.get('mode')} snapshot={health.get('catalog_snapshot')}"
              f" reachable={health.get('catalog_reachable')}")
    return 0 if up else 3


# ---- argument parsing ---------------------------------------------------------------


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--mock", action="store_true", help="use the synthetic demo catalog")
    p.add_argument("--json", action="store_true", help="print the raw JSON result")
    p.add_argument("--env-file", type=Path, default=None,
                   help="KEY=VALUE settings file (default ~/.dogwatch/dogwatch.env)")


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="dogwatch",
        description="Audit-style queries over the VAST Catalog: who owns what, "
                    "what changed, what was deleted.",
    )
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("user", help="a user's recent activity (files they own, by mtime)")
    p.add_argument("username")
    p.add_argument("--days", type=float, default=10)
    p.add_argument("--path", default="/")
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(
        a, _service(a).user_activity(a.username, days=a.days, path=a.path), _print_activity))

    p = sub.add_parser("modified", help="files modified in a window")
    p.add_argument("--user", default=None, help="restrict to files owned by this user")
    p.add_argument("--since", default=None, help="YYYY-MM-DD or ISO-8601 (UTC)")
    p.add_argument("--until", default=None)
    p.add_argument("--days", type=float, default=None, help="window size (ignored with --since)")
    p.add_argument("--path", default="/")
    p.add_argument("--ext", default=None)
    p.add_argument("--name", default=None, help="substring filter on file name")
    p.add_argument("--limit", type=int, default=None)
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(a, _service(a).modified(
        user=a.user,
        since_ns=parse_when(a.since) if a.since else None,
        until_ns=parse_when(a.until) if a.until else None,
        days=a.days, path=a.path, name_contains=a.name, ext=a.ext, limit=a.limit,
    ), _print_modified))

    p = sub.add_parser("owners", help="who owns the data under a path")
    p.add_argument("--path", default="/")
    p.add_argument("--days", type=float, default=None,
                   help="only count files modified in the last N days")
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(
        a, _service(a).owners(path=a.path, days=a.days), _print_owners))

    p = sub.add_parser("deleted", help="files deleted in a window (snapshot diff or audit DB)")
    p.add_argument("--days", type=float, default=30)
    p.add_argument("--user", default=None,
                   help="file owner (catalog source) / deleter login (audit source)")
    p.add_argument("--path", default="/")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--source", default="auto", choices=["auto", "catalog", "audit"],
                   help="catalog = snapshot diff; audit = delete events; "
                        "auto falls back to audit when the diff cannot work")
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(a, _service(a).deleted(
        days=a.days, user=a.user, path=a.path, limit=a.limit, source=a.source),
        _print_deleted))

    p = sub.add_parser("ops", help="audit-DB activity: who did what, when, from where")
    p.add_argument("--user", default=None, help="audit login or short name")
    p.add_argument("--path", default="/")
    p.add_argument("--days", type=float, default=None, help="window size (default 1)")
    p.add_argument("--since", default=None, help="YYYY-MM-DD or ISO-8601 (UTC)")
    p.add_argument("--until", default=None)
    p.add_argument("--op", default=None, choices=["read", "write", "delete", "other"])
    p.add_argument("--limit", type=int, default=None)
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(a, _service(a).ops(
        user=a.user, path=a.path, days=a.days,
        since_ns=parse_when(a.since) if a.since else None,
        until_ns=parse_when(a.until) if a.until else None,
        op=a.op, limit=a.limit,
    ), _print_ops))

    p = sub.add_parser("report", help="composite per-user report")
    p.add_argument("--user", required=True)
    p.add_argument("--days", type=float, default=10)
    p.add_argument("--path", default="/")
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(
        a, _service(a).report(a.user, days=a.days, path=a.path), _print_report))

    p = sub.add_parser("file", help="one file's current state and snapshot history")
    p.add_argument("path")
    _add_common(p)
    p.set_defaults(fn=lambda a: _emit(a, _service(a).file_info(a.path), _print_file))

    p = sub.add_parser("query", help='mini query language, e.g. "deleted AND user=blake"')
    p.add_argument("q")
    _add_common(p)

    def _run_query(a):
        from .querylang import run

        return _emit(a, run(_service(a), a.q), _print_query)

    p.set_defaults(fn=_run_query)

    for name, fn, help_ in (
        ("serve", cmd_serve, "run the web frontend in the foreground"),
        ("start", cmd_start, "start the web frontend in the background"),
    ):
        p = sub.add_parser(name, help=help_)
        p.add_argument("--port", type=int, default=None)
        p.add_argument("--host", default=None)
        p.add_argument("--mock", action="store_true")
        p.add_argument("--env-file", type=Path, default=None)
        p.set_defaults(fn=fn)

    p = sub.add_parser("stop", help="stop the background server")
    p.add_argument("--force", action="store_true", help="SIGKILL instead of SIGTERM")
    p.set_defaults(fn=cmd_stop)

    p = sub.add_parser("status", help="pid/port/health of the background server")
    p.set_defaults(fn=cmd_status)

    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.fn(args)
    except QueryError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
