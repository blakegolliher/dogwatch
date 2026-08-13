/* Dogwatch frontend: tabs, typeahead, renderers. No build step, no deps. */
"use strict";

const $ = (s, el) => (el || document).querySelector(s);
const $$ = (s, el) => Array.from((el || document).querySelectorAll(s));

// ---------- utilities --------------------------------------------------------

function fmtBytes(n) {
  if (n == null) return "";
  let size = Number(n);
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  for (const u of units) {
    if (size < 1024 || u === "PiB") return u === "B" ? `${size.toFixed(0)} B` : `${size.toFixed(1)} ${u}`;
    size /= 1024;
  }
}
const fmtInt = (n) => (n == null ? "" : Number(n).toLocaleString());
const esc = (s) =>
  String(s ?? "").replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function el(html) {
  const t = document.createElement("template");
  t.innerHTML = html.trim();
  return t.content.firstChild;
}

async function api(path, params) {
  const url = new URL(path, location.origin);
  for (const [k, v] of Object.entries(params || {}))
    if (v !== "" && v != null) url.searchParams.set(k, v);
  const resp = await fetch(url);
  const body = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(body.detail || `${resp.status} ${resp.statusText}`);
  return body;
}

// ---------- typeahead --------------------------------------------------------

function attachSuggest(input) {
  const kind = input.dataset.suggest;
  const box = el(`<div class="suggest-box" hidden></div>`);
  input.parentElement.appendChild(box);
  let items = [], sel = -1, timer = null, seq = 0;

  const hide = () => { box.hidden = true; sel = -1; };
  const show = () => { box.hidden = items.length === 0; };

  function render() {
    box.innerHTML = "";
    items.forEach((it, i) => {
      const d = el(`<div class="${i === sel ? "sel" : ""}">${esc(it)}</div>`);
      d.addEventListener("mousedown", (e) => { e.preventDefault(); pick(i); });
      box.appendChild(d);
    });
    show();
  }

  function pick(i) {
    input.value = items[i];
    hide();
    if (kind === "path") refresh();   // picking a dir immediately offers its children
    input.focus();
  }

  function refresh() {
    const mySeq = ++seq;
    api("/api/suggest", { kind, q: input.value })
      .then((r) => {
        if (mySeq !== seq) return;              // stale response
        items = r.suggestions || [];
        sel = -1;
        render();
      })
      .catch(() => {});
  }

  input.addEventListener("input", () => { clearTimeout(timer); timer = setTimeout(refresh, 150); });
  input.addEventListener("focus", refresh);
  input.addEventListener("blur", () => setTimeout(hide, 120));
  input.addEventListener("keydown", (e) => {
    if (box.hidden) return;
    if (e.key === "ArrowDown") { sel = Math.min(sel + 1, items.length - 1); render(); e.preventDefault(); }
    else if (e.key === "ArrowUp") { sel = Math.max(sel - 1, 0); render(); e.preventDefault(); }
    else if (e.key === "Enter" && sel >= 0) { pick(sel); e.preventDefault(); }
    else if (e.key === "Escape") hide();
  });
}

// ---------- shared render pieces --------------------------------------------

function chips(pairs) {
  return `<div class="summary">` + pairs
    .filter(([, v]) => v !== null && v !== undefined && v !== "")
    .map(([k, v]) => `<div class="chip"><div class="v">${v}</div><div class="k">${esc(k)}</div></div>`)
    .join("") + `</div>`;
}

function fileTable(rows, mtimeHeader) {
  if (!rows || !rows.length) return `<div class="note">(none)</div>`;
  const body = rows.map((r) => `
    <tr>
      <td class="mono">${esc(r.mtime || "")}</td>
      <td class="num">${fmtBytes(r.size)}</td>
      <td>${esc(r.owner || "")}</td>
      <td class="mono"><a class="clicky" data-file="${esc(r.path)}">${esc(r.path)}</a></td>
    </tr>`).join("");
  return `<div class="tablewrap"><table class="grid">
    <thead><tr><th>${esc(mtimeHeader || "Modified (UTC)")}</th><th class="num">Size</th><th>Owner</th><th>Path</th></tr></thead>
    <tbody>${body}</tbody></table></div>`;
}

function truncWarn(r) {
  return r.truncated
    ? `<div class="warn">Scan hit the row cap — counts and listings are a lower bound. Narrow the path or window.</div>`
    : "";
}

function footer(r) {
  const bits = [];
  if (r.catalog_snapshot) bits.push(`snapshot ${r.catalog_snapshot}`);
  if (r.elapsed_s != null) bits.push(`${r.elapsed_s}s`);
  $("#foot").textContent = bits.join(" · ");
}

// ---------- renderers ---------------------------------------------------------

const catBadge = (c) => `<span class="cat cat-${esc(c)}">${esc(c)}</span>`;

function opsSummaryHtml(s) {
  const cat = s.by_category, byt = s.bytes_by_category;
  const tops = (title, arr) => arr && arr.length
    ? `<div class="note"><b>${title}:</b> ${arr.slice(0, 5)
        .map((t) => `${esc(t.value)} (${fmtInt(t.ops)})`).join(" · ")}</div>`
    : "";
  return chips([
      ["total ops", fmtInt(s.total_ops)],
      ["reads", `${fmtInt(cat.read)} · ${fmtBytes(byt.read)}`],
      ["writes", `${fmtInt(cat.write)} · ${fmtBytes(byt.write)}`],
      ["deletes", fmtInt(cat.delete)],
      ["errors", s.errors ? fmtInt(s.errors) : null],
    ])
    + tops("Top ops", s.top_rpc) + tops("Top users", s.top_users)
    + tops("Top clients", s.top_clients);
}

function opsTable(rows, opts) {
  if (!rows || !rows.length) return `<div class="note">(no events)</div>`;
  const showPath = !(opts && opts.hidePath);
  const body = rows.map((e) => `
    <tr>
      <td class="mono">${esc(e.time)}</td>
      <td>${catBadge(e.category)}</td>
      <td class="mono">${esc(e.rpc_type)}</td>
      <td>${esc(e.user)}</td>
      <td class="mono">${esc(e.client_ip)}</td>
      <td class="num">${fmtBytes(e.bytes)}</td>
      ${showPath ? `<td class="mono"><a class="clicky" data-file="${esc(e.path)}">${esc(e.path)}</a></td>` : ""}
    </tr>`).join("");
  return `<div class="tablewrap"><table class="grid">
    <thead><tr><th>Time (UTC)</th><th>Cat</th><th>RPC</th><th>User</th><th>Client</th>
      <th class="num">Bytes</th>${showPath ? "<th>Path</th>" : ""}</tr></thead>
    <tbody>${body}</tbody></table></div>`;
}

function renderOps(r) {
  const scope = [r.user ? `user <b>${esc(r.user)}</b>` : null,
                 r.op ? `op <b>${esc(r.op)}</b>` : null,
                 `under <span class="mono">${esc(r.path)}</span>`,
                 `since ${esc(r.since)}${r.until ? " until " + esc(r.until) : ""} UTC`]
                .filter(Boolean).join(", ");
  return `
    <h2 class="rtitle">Audit activity — ${scope}</h2>
    ${truncWarn(r)}
    ${opsSummaryHtml(r.summary)}
    <h3 class="rsub">Most recent events</h3>
    ${opsTable(r.rows)}`;
}

function renderActivity(r) {
  return `
    <h2 class="rtitle">User <b>${esc(r.user)}</b> — files owned &amp; modified in the last
      ${r.days} days under <span class="mono">${esc(r.path)}</span></h2>
    ${truncWarn(r)}
    ${chips([["files modified", fmtInt(r.files_modified)], ["logical bytes", fmtBytes(r.bytes)],
             ["used (reduced)", fmtBytes(r.used)], ["since (UTC)", esc(r.since)]])}
    ${r.dirs.length ? `<h3 class="rsub">Top directories</h3>
      <div class="tablewrap"><table class="grid">
      <thead><tr><th>Directory</th><th class="num">Files</th><th class="num">Bytes</th></tr></thead>
      <tbody>${r.dirs.map((d) => `<tr><td class="mono"><a class="clicky" data-path="${esc(d.dir)}">${esc(d.dir)}</a></td>
        <td class="num">${fmtInt(d.files)}</td><td class="num">${fmtBytes(d.bytes)}</td></tr>`).join("")}</tbody>
      </table></div>` : ""}
    ${r.extensions.length ? `<h3 class="rsub">Extensions</h3>
      <div class="note">${r.extensions.map((e) => `${esc(e.ext)} (${fmtInt(e.files)})`).join(" · ")}</div>` : ""}
    ${r.ops && r.ops.available ? `<h3 class="rsub">Audited operations by this user (audit DB)</h3>
      ${opsSummaryHtml(r.ops)}` : ""}
    <h3 class="rsub">Most recently modified</h3>
    ${fileTable(r.recent)}
    <h3 class="rsub">Largest touched</h3>
    ${fileTable(r.largest)}`;
}

function renderModified(r) {
  const scope = [r.user ? `owner <b>${esc(r.user)}</b>` : null,
                 `under <span class="mono">${esc(r.path)}</span>`,
                 `since ${esc(r.since)}${r.until ? " until " + esc(r.until) : ""} UTC`]
                .filter(Boolean).join(", ");
  return `
    <h2 class="rtitle">Modified files — ${scope}</h2>
    ${truncWarn(r)}
    ${chips([["matched", fmtInt(r.matched)], ["logical bytes", fmtBytes(r.bytes)],
             ["showing", fmtInt(Math.min(r.limit, r.rows.length))]])}
    ${fileTable(r.rows)}`;
}

function renderOwners(r) {
  const rows = r.owners.map((o) => `
    <tr>
      <td><a class="clicky" data-user="${esc(o.owner)}">${esc(o.owner)}</a></td>
      <td class="num">${fmtInt(o.files)}</td>
      <td class="num">${fmtBytes(o.bytes)}</td>
      <td class="num">${fmtBytes(o.used)}</td>
      <td class="mono">${esc(o.last_modified)}</td>
    </tr>`).join("");
  return `
    <h2 class="rtitle">Owners under <span class="mono">${esc(r.path)}</span>
      ${r.days != null ? `(files modified in last ${r.days} days)` : ""}</h2>
    ${truncWarn(r)}
    ${chips([["files", fmtInt(r.total_files)], ["logical bytes", fmtBytes(r.total_bytes)],
             ["owners", fmtInt(r.owners.length)]])}
    <div class="tablewrap"><table class="grid">
      <thead><tr><th>Owner</th><th class="num">Files</th><th class="num">Bytes</th>
        <th class="num">Used</th><th>Last modified (UTC)</th></tr></thead>
      <tbody>${rows}</tbody></table></div>`;
}

function deletedTable(rows) {
  if (!rows || !rows.length) return `<div class="note">(none)</div>`;
  const attributed = rows.some((e) => e.deleted_at);
  const body = rows.map((e) => `
    <tr>
      <td class="mono">${esc(e.mtime || "")}</td>
      <td class="num">${fmtBytes(e.size)}</td>
      <td>${esc(e.owner || "")}</td>
      <td class="mono"><a class="clicky" data-file="${esc(e.path)}">${esc(e.path)}</a></td>
      ${attributed ? `<td class="mono">${esc(e.deleted_at || "?")}</td>
        <td>${esc(e.deleted_by || "?")}${e.deleted_via ? ` <span class="note">(${esc(e.deleted_via)})</span>` : ""}</td>` : ""}
    </tr>`).join("");
  return `<div class="tablewrap"><table class="grid">
    <thead><tr><th>Last modified (UTC)</th><th class="num">Size</th><th>Owner</th><th>Path</th>
    ${attributed ? "<th>Deleted at (UTC)</th><th>Deleted by</th>" : ""}</tr></thead>
    <tbody>${body}</tbody></table></div>`;
}

function renderDeletedAudit(r) {
  const body = (r.rows || []).map((e) => `
    <tr>
      <td class="mono">${esc(e.deleted_at)}</td>
      <td>${esc(e.deleted_by)}</td>
      <td class="mono">${esc(e.deleted_via)}</td>
      <td class="mono"><a class="clicky" data-file="${esc(e.path)}">${esc(e.path)}</a></td>
    </tr>`).join("");
  return `
    <h2 class="rtitle">Deleted files <span class="cat cat-delete">audit DB</span> —
      ${r.user ? `deleter <b>${esc(r.user)}</b>, ` : ""}under
      <span class="mono">${esc(r.path)}</span>, since ${esc(r.since)} UTC</h2>
    ${r.fallback_reason ? `<div class="warn">Catalog snapshot diff unavailable
      (${esc(r.fallback_reason)}) — showing audited delete events instead.</div>` : ""}
    ${truncWarn(r)}
    ${chips([["files deleted", fmtInt(r.deleted_count)], ["delete events", fmtInt(r.events)],
             ["since (UTC)", esc(r.since)]])}
    ${body ? `<div class="tablewrap"><table class="grid">
      <thead><tr><th>Deleted at (UTC)</th><th>Deleted by</th><th>Via</th><th>Path</th></tr></thead>
      <tbody>${body}</tbody></table></div>` : `<div class="note">(no audited deletions)</div>`}
    <div class="note">${esc(r.note)}</div>`;
}

function renderDeleted(r) {
  if (r.source === "audit") return renderDeletedAudit(r);
  const attr = r.attribution || {};
  return `
    <h2 class="rtitle">Deleted files — ${r.user ? `owner <b>${esc(r.user)}</b>, ` : ""}under
      <span class="mono">${esc(r.path)}</span>, last ${r.days} days</h2>
    ${truncWarn(r)}
    ${chips([["deleted", fmtInt(r.deleted_count)], ["bytes freed", fmtBytes(r.bytes)],
             ["baseline (UTC)", esc(r.baseline_time)], ["current (UTC)", esc(r.current_time)],
             ["audit-attributed", attr.available && attr.of ? `${attr.matched}/${attr.of}` : null]])}
    ${deletedTable(r.rows)}
    <div class="note">${esc(r.note)}${attr.available && attr.note ? " — " + esc(attr.note) : ""}</div>`;
}

function renderFile(r) {
  const cur = r.current;
  const evs = r.history.map((ev) => {
    let detail = "";
    if (ev.size != null)
      detail = `size ${fmtBytes(ev.size)}, owner ${esc(ev.owner)}, mtime ${esc(ev.mtime)}`;
    else if (ev.event === "deleted" && ev.last_seen)
      detail = `last seen ${esc(ev.last_seen)}`;
    return `<li class="ev-${esc(ev.event)}"><span class="when">${esc(ev.time)}</span>
      <span class="what">${esc(ev.event.replace("_", " "))}</span> ${detail}</li>`;
  }).join("");
  return `
    <h2 class="rtitle">File <span class="mono">${esc(r.path)}</span></h2>
    ${cur ? chips([["size", fmtBytes(cur.size)], ["used", fmtBytes(cur.used)],
                   ["owner", esc(cur.owner)], ["mtime (UTC)", esc(cur.mtime)],
                   ["atime (UTC)", esc(cur.atime)]])
          : `<div class="warn">Not present in the newest catalog snapshot${r.history.some(e => e.event === "deleted") ? " — see deletion below" : ""}.</div>`}
    <h3 class="rsub">History across ${r.snapshots_checked} of ${r.snapshots_available}
      catalog snapshots (oldest ${esc(r.oldest_snapshot || "n/a")})</h3>
    <ul class="timeline">${evs || "<li>(no snapshots)</li>"}</ul>
    ${r.recent_ops && r.recent_ops.available ? `
      <h3 class="rsub">Audited operations on this file
        (last ${r.recent_ops.days ?? 7} days · ${fmtInt(r.recent_ops.events)} events)</h3>
      ${opsTable(r.recent_ops.rows, { hidePath: true })}` : ""}`;
}

function renderReport(r) {
  const del = r.deleted;
  return `
    <h2 class="rtitle">Report — user <b>${esc(r.user)}</b>, last ${r.days} days,
      under <span class="mono">${esc(r.path)}</span></h2>
    <div class="panel">${renderActivity(r.activity)}</div>
    <div class="panel">
      ${del.error
        ? `<h3 class="rsub">Deleted files</h3>
           <div class="note">unavailable: ${esc(del.error)}</div>`
        : renderDeleted(del)}
    </div>`;
}

const RENDERERS = {
  activity: renderActivity, modified: renderModified, owners: renderOwners,
  deleted: renderDeleted, report: renderReport, ops: renderOps,
};

// ---------- wiring -------------------------------------------------------------

const RESULTS = $("#results");

function setResult(html) { RESULTS.innerHTML = html; }

function showError(e) {
  setResult(`<div class="error">${esc(e.message || e)}</div>`);
  $("#foot").textContent = "";
}

async function runTab(tab, form) {
  const data = Object.fromEntries(new FormData(form).entries());
  setResult(`<div class="spinner">querying</div>`);
  try {
    let r, html;
    switch (tab) {
      case "user":
        r = await api("/api/user", data); html = renderActivity(r); break;
      case "modified":
        r = await api("/api/modified", data); html = renderModified(r); break;
      case "owners":
        r = await api("/api/owners", data); html = renderOwners(r); break;
      case "deleted":
        r = await api("/api/deleted", data); html = renderDeleted(r); break;
      case "ops":
        r = await api("/api/ops", data); html = renderOps(r); break;
      case "file":
        r = await api("/api/file", data); html = renderFile(r); break;
      case "report":
        r = await api("/api/report", data); html = renderReport(r); break;
      case "query": {
        const out = await api("/api/query", data);
        r = out.result;
        html = (RENDERERS[out.spec.mode] || renderModified)(r);
        break;
      }
    }
    setResult(html);
    footer(r);
  } catch (e) {
    showError(e);
  }
}

function activateTab(name) {
  $$("#tabs button").forEach((b) => b.classList.toggle("active", b.dataset.tab === name));
  $$(".tabform").forEach((f) => f.classList.toggle("active", f.id === `form-${name}`));
}

$$("#tabs button").forEach((b) =>
  b.addEventListener("click", () => activateTab(b.dataset.tab)));

$$(".tabform").forEach((form) => {
  form.addEventListener("submit", (e) => {
    e.preventDefault();
    runTab(form.id.replace("form-", ""), form);
  });
});

$$("input[data-suggest]").forEach(attachSuggest);

// Cross-links inside results: click a path -> owners of it; a user -> their
// activity; a file -> its history.
RESULTS.addEventListener("click", (e) => {
  const t = e.target.closest("a.clicky");
  if (!t) return;
  e.preventDefault();
  if (t.dataset.file) {
    activateTab("file");
    $("#form-file input[name=path]").value = t.dataset.file;
    runTab("file", $("#form-file"));
  } else if (t.dataset.path) {
    activateTab("owners");
    $("#form-owners input[name=path]").value = t.dataset.path;
    runTab("owners", $("#form-owners"));
  } else if (t.dataset.user) {
    activateTab("user");
    $("#form-user input[name=user]").value = t.dataset.user;
    runTab("user", $("#form-user"));
  }
});

// Placeholder example links.
$$("#results [data-example]").forEach((a) =>
  a.addEventListener("click", (e) => {
    e.preventDefault();
    const kind = a.dataset.example;
    if (kind === "user") {
      activateTab("user"); $("#form-user input[name=user]").value = "blake";
      runTab("user", $("#form-user"));
    } else if (kind === "deleted") {
      activateTab("deleted"); runTab("deleted", $("#form-deleted"));
    } else {
      activateTab("file"); $("#form-file input[name=path]").value = "/foo/bar.dat";
      runTab("file", $("#form-file"));
    }
  }));

// Health banner.
api("/api/health").then((h) => {
  const mode = h.mode === "mock" ? `<span class="mock">MOCK</span>` : esc(h.mode);
  const ok = h.catalog_reachable ? "" : ` <span class="down">catalog unreachable</span>`;
  const snaps = h.snapshots ? ` · ${h.snapshots} snapshots (oldest ${esc(h.oldest_snapshot || "?")})` : "";
  const audit = h.audit ? (h.audit.available ? " · audit DB ✓"
    : ` · <span class="down" title="${esc(h.audit.error || "")}">audit DB unavailable</span>`) : "";
  $("#health").innerHTML = `${mode}${ok}${snaps}${audit}`;
  $("#health").title = h.snapshot_hint || "";
}).catch(() => { $("#health").innerHTML = `<span class="down">server unreachable</span>`; });
