# ruff: noqa: E501
"""Self-contained HTML for the read-only queue health dashboard."""

from __future__ import annotations

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>postgres-queue · Queue health</title>
<style>
:root {
  color-scheme: light dark;
  --bg: #f4f6f9;
  --panel: #ffffff;
  --text: #17212b;
  --muted: #64707d;
  --border: #dce3ea;
  --row-hover: #f8fafc;
  --available: #2563eb;
  --in-flight: #d97706;
  --delayed: #7c3aed;
  --danger: #dc2626;
  --danger-bg: #fee2e2;
  --warn-bg: #fef3c7;
  --warn-text: #92400e;
  --ok: #16a34a;
  --track: #e8edf2;
  --shadow: 0 1px 2px rgba(16, 24, 40, 0.05);
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0f141a;
    --panel: #171e26;
    --text: #e6edf3;
    --muted: #96a2ae;
    --border: #2a3440;
    --row-hover: #1c252f;
    --available: #60a5fa;
    --in-flight: #f59e0b;
    --delayed: #a78bfa;
    --danger: #f87171;
    --danger-bg: #3b1d1d;
    --warn-bg: #3a2c12;
    --warn-text: #fbbf24;
    --ok: #4ade80;
    --track: #222c37;
    --shadow: none;
  }
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font: 14px/1.45 ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
}
header.topbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 18px 24px;
  background: var(--panel);
  border-bottom: 1px solid var(--border);
}
h1 { margin: 0; font-size: 18px; letter-spacing: -0.01em; }
.subtitle { margin: 2px 0 0; color: var(--muted); font-size: 13px; }
.controls { display: flex; flex-wrap: wrap; align-items: center; gap: 14px; }
.status { display: inline-flex; align-items: center; gap: 6px; font-size: 13px; color: var(--muted); }
.dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); display: inline-block; }
.status.ok .dot { background: var(--ok); }
.status.warn .dot { background: var(--in-flight); }
.updated { color: var(--muted); font-size: 13px; font-variant-numeric: tabular-nums; }
.toggle { display: inline-flex; align-items: center; gap: 6px; font-size: 13px; color: var(--muted); cursor: pointer; }
button {
  font: inherit;
  font-size: 13px;
  color: var(--text);
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 5px 11px;
  cursor: pointer;
}
button:hover { background: var(--row-hover); }
button:disabled { opacity: 0.55; cursor: default; }
button:focus-visible, input:focus-visible { outline: 2px solid var(--available); outline-offset: 2px; }
main { max-width: 1400px; margin: 0 auto; padding: 20px 24px 40px; }
.banner {
  margin-bottom: 16px;
  padding: 10px 14px;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: var(--warn-bg);
  color: var(--warn-text);
  font-size: 13px;
}
.hidden { display: none; }
.cards {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
  gap: 12px;
  margin-bottom: 18px;
}
.card {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 14px 16px;
  box-shadow: var(--shadow);
}
.card .label { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.04em; }
.card .value { margin-top: 4px; font-size: 26px; font-weight: 650; font-variant-numeric: tabular-nums; }
.card.available .value { color: var(--available); }
.card.inflight .value { color: var(--in-flight); }
.card.delayed .value { color: var(--delayed); }
.card.alert .value { color: var(--danger); }
.panel {
  background: var(--panel);
  border: 1px solid var(--border);
  border-radius: 10px;
  box-shadow: var(--shadow);
  overflow: hidden;
}
.toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 12px 16px;
  border-bottom: 1px solid var(--border);
}
input[type="search"] {
  font: inherit;
  font-size: 13px;
  color: var(--text);
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 6px 10px;
  min-width: 240px;
}
.muted { color: var(--muted); font-size: 13px; }
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; min-width: 900px; }
th, td { padding: 10px 14px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
th { font-size: 12px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.03em; background: var(--bg); }
tbody tr:last-child td { border-bottom: none; }
tbody tr:hover { background: var(--row-hover); }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
td.zero { color: var(--muted); }
.queue-name { font-weight: 600; }
.cell-sub { color: var(--muted); font-size: 12px; margin-left: 6px; }
.bar { display: flex; width: 130px; height: 8px; border-radius: 999px; overflow: hidden; background: var(--track); }
.bar-seg { display: block; height: 100%; }
.bar-seg.available { background: var(--available); }
.bar-seg.in-flight { background: var(--in-flight); }
.bar-seg.delayed { background: var(--delayed); }
.badge {
  display: inline-block;
  padding: 2px 8px;
  border-radius: 999px;
  font-size: 12px;
  border: 1px solid var(--border);
  background: var(--bg);
  color: var(--text);
  margin-right: 4px;
}
.badge.dlq-alert { background: var(--danger-bg); border-color: var(--danger); color: var(--danger); font-weight: 600; }
.empty { text-align: center; color: var(--muted); padding: 32px 16px; }
.sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0; }
@media (max-width: 720px) {
  header.topbar { padding: 14px 16px; }
  main { padding: 16px 12px 32px; }
  input[type="search"] { min-width: 160px; }
}
</style>
</head>
<body>
<header class="topbar">
  <div>
    <h1>postgres-queue</h1>
    <p class="subtitle">Queue health</p>
  </div>
  <div class="controls">
    <span id="status" class="status"><span class="dot"></span><span id="status-text">Loading…</span></span>
    <span id="updated" class="updated">Updated —</span>
    <label class="toggle"><input type="checkbox" id="auto-refresh" checked> Auto-refresh</label>
    <button id="refresh" type="button">Refresh</button>
  </div>
</header>
<main>
  <div id="error-banner" class="banner hidden" role="alert"></div>
  <section class="cards" aria-label="Summary">
    <div class="card"><div class="label">Queues</div><div class="value" id="total-queues">—</div></div>
    <div class="card available"><div class="label">Available</div><div class="value" id="total-available">—</div></div>
    <div class="card inflight"><div class="label">In flight</div><div class="value" id="total-inflight">—</div></div>
    <div class="card delayed"><div class="label">Delayed</div><div class="value" id="total-delayed">—</div></div>
    <div class="card alert"><div class="label">DLQs with messages</div><div class="value" id="total-dlq">—</div></div>
  </section>
  <section class="panel" aria-label="Queues">
    <div class="toolbar">
      <label><span class="sr-only">Filter queues</span><input id="filter" type="search" placeholder="Filter queues…" autocomplete="off"></label>
      <span id="queue-count" class="muted"></span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Queue</th>
            <th class="num">Available</th>
            <th class="num">In flight</th>
            <th class="num">Delayed</th>
            <th class="num">Total</th>
            <th>Distribution</th>
            <th>Oldest available</th>
            <th>Visibility</th>
            <th>Redrive</th>
          </tr>
        </thead>
        <tbody id="rows">
          <tr><td colspan="9" class="empty">Loading…</td></tr>
        </tbody>
      </table>
    </div>
  </section>
</main>
<script>
(function () {
  "use strict";
  const REFRESH_MS = 5000;
  const COLSPAN = 9;
  const els = {
    status: document.getElementById("status"),
    statusText: document.getElementById("status-text"),
    updated: document.getElementById("updated"),
    auto: document.getElementById("auto-refresh"),
    refresh: document.getElementById("refresh"),
    banner: document.getElementById("error-banner"),
    totalQueues: document.getElementById("total-queues"),
    totalAvailable: document.getElementById("total-available"),
    totalInflight: document.getElementById("total-inflight"),
    totalDelayed: document.getElementById("total-delayed"),
    totalDlq: document.getElementById("total-dlq"),
    filter: document.getElementById("filter"),
    queueCount: document.getElementById("queue-count"),
    rows: document.getElementById("rows")
  };
  const state = { lastGood: null, loading: false };

  function formatTime(iso) {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleTimeString([], { hour12: false });
  }

  function formatAge(seconds) {
    if (seconds === null || seconds === undefined) return "—";
    if (seconds < 60) return seconds + "s";
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return minutes + "m " + String(seconds % 60).padStart(2, "0") + "s";
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return hours + "h " + String(minutes % 60).padStart(2, "0") + "m";
    const days = Math.floor(hours / 24);
    return days + "d " + String(hours % 24).padStart(2, "0") + "h";
  }

  function formatCount(value) {
    return Number(value).toLocaleString();
  }

  function setStatus(text, mode) {
    els.statusText.textContent = text;
    els.status.className = "status" + (mode ? " " + mode : "");
  }

  function cell(text, className) {
    const td = document.createElement("td");
    td.textContent = text;
    if (className) td.className = className;
    return td;
  }

  function countCell(value) {
    return cell(formatCount(value), value === 0 ? "num zero" : "num");
  }

  function distributionCell(counts, total) {
    const td = document.createElement("td");
    const bar = document.createElement("div");
    bar.className = "bar";
    bar.title = counts.available + " available, " + counts.in_flight + " in flight, " + counts.delayed + " delayed";
    const parts = [
      ["available", counts.available],
      ["in-flight", counts.in_flight],
      ["delayed", counts.delayed]
    ];
    for (const [name, value] of parts) {
      if (value <= 0 || total <= 0) continue;
      const segment = document.createElement("span");
      segment.className = "bar-seg " + name;
      segment.style.width = ((value / total) * 100) + "%";
      bar.appendChild(segment);
    }
    td.appendChild(bar);
    return td;
  }

  function redriveCell(queue) {
    const td = document.createElement("td");
    let hasBadge = false;
    if (queue.redrive_target) {
      const badge = document.createElement("span");
      badge.className = "badge";
      badge.textContent = "→ " + queue.redrive_target + (queue.max_receive_count != null ? " (max " + queue.max_receive_count + ")" : "");
      badge.title = "Messages are redriven to this queue after " + queue.max_receive_count + " receives";
      td.appendChild(badge);
      hasBadge = true;
    }
    if (queue.dead_letter_sources && queue.dead_letter_sources.length > 0) {
      const badge = document.createElement("span");
      const isAlert = queue.counts.available > 0;
      badge.className = "badge" + (isAlert ? " dlq-alert" : "");
      const names = queue.dead_letter_sources;
      badge.textContent = "DLQ ← " + (names.length === 1 ? names[0] : names.length + " sources");
      badge.title = "Dead-letter target for: " + names.join(", ");
      td.appendChild(badge);
      hasBadge = true;
    }
    if (!hasBadge) {
      td.textContent = "—";
      td.className = "muted";
    }
    return td;
  }

  function buildRow(queue) {
    const tr = document.createElement("tr");
    const name = cell(queue.name, "queue-name");
    name.title = queue.queue_url || queue.name;
    tr.appendChild(name);
    tr.appendChild(countCell(queue.counts.available));
    tr.appendChild(countCell(queue.counts.in_flight));
    tr.appendChild(countCell(queue.counts.delayed));
    tr.appendChild(countCell(queue.total));
    tr.appendChild(distributionCell(queue.counts, queue.total));
    tr.appendChild(cell(formatAge(queue.oldest_available_age_seconds)));
    tr.appendChild(cell(queue.visibility_timeout + "s"));
    tr.appendChild(redriveCell(queue));
    return tr;
  }

  function renderEmpty(text) {
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = COLSPAN;
    td.className = "empty";
    td.textContent = text;
    tr.appendChild(td);
    els.rows.replaceChildren(tr);
    els.queueCount.textContent = "";
  }

  function render(data) {
    els.totalQueues.textContent = formatCount(data.totals.queues);
    els.totalAvailable.textContent = formatCount(data.totals.available);
    els.totalInflight.textContent = formatCount(data.totals.in_flight);
    els.totalDelayed.textContent = formatCount(data.totals.delayed);
    els.totalDlq.textContent = formatCount(data.totals.dead_letter_queues_with_messages);
    renderRows();
  }

  function renderRows() {
    if (!state.lastGood) return;
    const all = state.lastGood.queues;
    const needle = els.filter.value.trim().toLowerCase();
    const visible = needle ? all.filter(function (q) { return q.name.toLowerCase().includes(needle); }) : all;
    els.queueCount.textContent = visible.length === all.length
      ? all.length + (all.length === 1 ? " queue" : " queues")
      : "Showing " + visible.length + " of " + all.length + " queues";
    if (all.length === 0) {
      renderEmpty("No queues yet. Create one with CreateQueue.");
      return;
    }
    if (visible.length === 0) {
      renderEmpty("No queues match this filter.");
      return;
    }
    const fragment = document.createDocumentFragment();
    for (const queue of visible) fragment.appendChild(buildRow(queue));
    els.rows.replaceChildren(fragment);
  }

  function showError(message) {
    els.banner.textContent = message;
    els.banner.classList.remove("hidden");
  }

  function clearError() {
    els.banner.classList.add("hidden");
    els.banner.textContent = "";
  }

  async function refreshData() {
    if (state.loading) return;
    state.loading = true;
    els.refresh.disabled = true;
    try {
      const response = await fetch("/admin/api/overview", {
        method: "GET",
        cache: "no-store",
        credentials: "same-origin",
        headers: { "Accept": "application/json" }
      });
      if (!response.ok) {
        const reason = response.status === 401
          ? "Authentication required — reload the page to sign in."
          : "Service returned HTTP " + response.status + ".";
        throw new Error(reason);
      }
      const data = await response.json();
      state.lastGood = data;
      els.updated.textContent = "Updated " + formatTime(data.generated_at);
      clearError();
      render(data);
      setStatus(els.auto.checked ? "Live" : "Paused", els.auto.checked ? "ok" : "");
    } catch (error) {
      const reason = error && error.message ? error.message : "Request failed.";
      if (state.lastGood) {
        showError("Unable to refresh — showing last successful snapshot from " + formatTime(state.lastGood.generated_at) + ". " + reason);
        setStatus("Stale", "warn");
      } else {
        showError("Unable to load queue overview: " + reason);
        renderEmpty("Unable to load queue data. Check that the service is reachable, then retry.");
        setStatus("Unavailable", "warn");
      }
    } finally {
      state.loading = false;
      els.refresh.disabled = false;
    }
  }

  els.refresh.addEventListener("click", function () { refreshData(); });
  els.filter.addEventListener("input", function () { renderRows(); });
  els.auto.addEventListener("change", function () {
    if (els.auto.checked) {
      refreshData();
    } else {
      setStatus("Paused", "");
    }
  });
  document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible" && els.auto.checked) refreshData();
  });
  window.setInterval(function () {
    if (els.auto.checked && document.visibilityState === "visible") refreshData();
  }, REFRESH_MS);
  refreshData();
})();
</script>
</body>
</html>
"""
