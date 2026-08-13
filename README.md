# Dogwatch 🐕 — audit-style queries over the VAST Catalog

Dogwatch answers "who owns what, what changed, and what was deleted" from the
**VAST Catalog** — the queryable, snapshot-indexed metadata table of every
file, directory, and object on a VAST cluster. Where Catwalk is a *browser*
(walk the tree, page through directories), Dogwatch is an *investigator*: ask
about a user, a time window, or a single file, from a CLI or a web frontend
with username/path autocomplete. Like Catwalk it is a single Python process
for a jump host — `pip install`, one command, no build step, no database
server, no Trino.

Because the catalog retains a history of snapshots, dogwatch can also look
*backwards*: deleted files are found by diffing an older catalog snapshot
against the newest, and any file's size/owner/mtime history can be replayed
across snapshots.

Dogwatch reads **two planes** and labels which one answered: the catalog
(state: what exists, who owns it) and the **audit DB** (operations: who did
what, when, from where) when the cluster has `enable_vast_db_audit` on.

## The CLI

```bash
dogwatch user blake --days 10             # a user's recent activity
dogwatch modified --user blake --since 2026-08-01
dogwatch owners --path /projects/foo      # who owns the data under a path
dogwatch deleted --days 30                # snapshot diff, or audit events (--source)
dogwatch ops --user blake --days 1        # audit DB: operations by user
dogwatch ops --op delete --days 7         # audit DB: every audited delete
dogwatch report --user blake --days 10    # composite per-user report
dogwatch file /foo/bar.dat                # snapshot history + audited ops
dogwatch query "deleted AND user=blake"   # mini query language
```

Every command takes `--mock` (synthetic demo catalog, no cluster) and
`--json` (raw result for scripting). `dogwatch query` accepts AND-ed terms:
modes `deleted | modified | owners | user | report | ops` and keys
`user path since until days ext name limit op` — e.g.
`"op=delete AND days=7 AND path=/projects"`.

## The web frontend

```bash
dogwatch start --mock --port 8300    # background; detaches from the terminal
# open http://localhost:8300
dogwatch status                      # pid, port, /api/health probe
dogwatch stop
```

One tab per question (user activity, modified, owners, deleted, file
history, report, free-form query). The **User** fields autocomplete from the
catalog's distinct owners (type `bgo` → `bgolliher`), and **Path** fields
autocomplete directory-by-directory. Results cross-link: click an owner to
pivot to their activity, a directory to see its owners, a file to see its
snapshot history. `dogwatch serve` runs the same server in the foreground.

## Quickstart (real cluster)

Same two-plane convention as Catwalk — the vastdb SDK talks to **data VIPs**,
never the VMS address:

```bash
pip install -e .

mkdir -p ~/.dogwatch
(umask 077; cat > ~/.dogwatch/dogwatch.env <<'EOF'
VASTDB_ENDPOINT=http://pool1.lab.vast.com
VASTDB_ACCESS_KEY=...
VASTDB_SECRET_KEY=...
DOGWATCH_AUTO_ENDPOINTS=1     # fan out across every VIP in the pool
EOF
)

dogwatch owners --path /projects/foo     # CLI queries work immediately
dogwatch start --port 8300               # ...and so does the web UI
```

The S3 identity needs `s3:Tabular*` (same requirement as Catwalk / the audit
DB). Tenant scoping is server-side and automatic: a tenant's key sees exactly
its own namespace.

## The audit-DB plane

When the cluster's audit database is enabled (VMS: cluster → auditing →
`enable_vast_db_audit`), dogwatch also queries
`vast-audit-log-bucket/vast_audit_log_schema/vast_audit_log_table` with the
same S3 identity — the user must be on the audit DB's read-access list.
`/api/health` reports whether the plane is reachable. It powers:

- `dogwatch ops` — raw operation streams with per-category summaries
  (read / write / delete / other, classified from `rpc_type`);
- **`deleted --source audit|catalog|auto`** — `auto` (default) uses the
  catalog snapshot diff and falls back to audited delete events whenever the
  diff cannot work (path too broad for the existence check, or snapshot
  retention shorter than the window — some clusters keep only hours). The
  audit source reports exact deletion times and deleters, but no file
  size/owner, and its `--user` filter matches the *deleter's login*;
- **deletion attribution** — catalog-sourced `deleted` rows gain
  `deleted_at` / `deleted_by` / client IP when a matching audited delete
  event is still in retention;
- the **ops section** of `user` / `report` — what the user actually *did*
  (operations by login), next to what they own;
- the **audited-operations tail** of `file` — recent reads/writes on that
  exact path.

Audit caveats: retention is short (often a week or less) and set in VMS;
filters the server cannot push down (short usernames, path prefixes, op
categories) stream every row in the window, so those scans stop at
`DOGWATCH_OPS_TIME_BUDGET` seconds (default 30) and flag the result
truncated. Catalog owners are display names (`James McCarrick`) while audit
logins are identities (`james@corp.com`) — dogwatch matches a short `--user`
against the login's local part, but the two namespaces don't always line up;
pass the full login for exact audit matching.

## What the answers mean (read this once)

- **The catalog records state, not operations.** "Modified in the last 10
  days" means the file's mtime falls in the window; byte counts are current
  logical size, not bytes written. "User" means *owner* in catalog queries
  and *login* in audit queries.
- **"Deleted" is a snapshot diff**: present in the baseline snapshot closest
  to `now - days`, absent from the newest. The diff alone brackets the
  deletion between two snapshots; audit attribution (above) pins down who
  and exactly when, for whatever retention still holds. Files created *and*
  deleted between two snapshots are invisible to the diff, and the window is
  bounded by snapshot retention (`/api/health` reports the oldest available
  snapshot — some clusters keep only a few hours).
- **Freshness**: the catalog is re-indexed from periodic snapshots (typically
  every 30 min). A file deleted five minutes ago is still "present" — but
  its delete event is already in the audit DB.

## Configuration

Settings come from `<DOGWATCH_STATE_DIR>/dogwatch.env` (default
`~/.dogwatch/dogwatch.env`, keep it `chmod 600`), then real environment
variables, then CLI flags. Core variables:

| Variable | Default | Meaning |
|---|---|---|
| `VASTDB_ENDPOINT` | — | Data VIP pool URL. **Never** the VMS address. |
| `VASTDB_ACCESS_KEY` / `VASTDB_SECRET_KEY` | — | S3 keys for the data plane |
| `VASTDB_DATA_ENDPOINTS` | — | Explicit comma-separated VIP URLs |
| `DOGWATCH_AUTO_ENDPOINTS` | off | Resolve the endpoint's A records, query across every VIP |
| `DOGWATCH_HOST` / `DOGWATCH_PORT` | `0.0.0.0` / `8300` | Bind address for the web UI |
| `DOGWATCH_STATE_DIR` | `~/.dogwatch` | env-file / pid / log location |
| `DOGWATCH_MOCK` | off | Synthetic catalog instead of a cluster |
| `DOGWATCH_SCAN_ROW_CAP` | 500000 | Rows materialized per scan before truncation |
| `DOGWATCH_RESULT_LIMIT_DEFAULT` / `_MAX` | 100 / 10000 | Listing sizes |
| `DOGWATCH_HISTORY_MAX_SNAPSHOTS` | 24 | Snapshot lookups per `file` history |
| `DOGWATCH_OPS_TIME_BUDGET` | 30 | Wall-clock cap (s) per audit scan; 0 disables |
| `DOGWATCH_OPS_RPC_PUSHDOWN` | on | Server-side prefilter (known rpc_type list, login prefix, path prefix) for audit scans; disable if a workload logs operation names missing from `core.KNOWN_RPC_TYPES` |
| `DOGWATCH_FILE_OPS_DAYS` | 7 | Lookback for the audited-ops tail of `dogwatch file` |
| `DOGWATCH_QUERY_CONCURRENCY` / `_THREADS` / `_TIMEOUT` | 24 / 8 / 60 | SDK fan-out and worker pool |

Results that hit the row cap are flagged `truncated` (a lower bound, never
silently wrong); a deleted-diff whose *existence check* would truncate
refuses with 413 instead of misreporting live files as deleted.

## API

| Endpoint | Purpose |
|---|---|
| `GET /api/user?user=&days=&path=` | Activity summary for one owner |
| `GET /api/modified?user=&since=&until=&days=&path=&ext=&name=&limit=` | Window listing, newest first |
| `GET /api/owners?path=&days=` | Per-owner rollup under a path |
| `GET /api/deleted?days=&user=&path=&limit=` | Snapshot-diff deletions + audit attribution |
| `GET /api/ops?user=&path=&days=&since=&until=&op=&limit=` | Audit-DB operations |
| `GET /api/file?path=` | Current state + snapshot history + audited ops |
| `GET /api/report?user=&days=&path=` | Composite report |
| `GET /api/query?q=` | Mini query language |
| `GET /api/suggest?kind=user\|path&q=` | Autocomplete |
| `GET /api/health` | Backend reachability, snapshot count/age |

Every response carries an `X-Dogwatch-Elapsed` header and a
`catalog_snapshot` field naming the snapshot it was answered from.

## Tests

```bash
pip install -e .[dev]
pytest
```

All tests run against the mock catalog — no cluster or secrets. The mock
models every file as a deterministic create/modify/delete *timeline* and
derives catalog snapshots from it, so the time-travel paths are verified
against ground truth: the owners rollup, modified listings, and deleted
diffs are recomputed brute-force from the timelines and compared exactly.
