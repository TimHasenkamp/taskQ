// taskq dashboard — progressive enhancement. Pages are fully
// server-rendered; this script only layers live updates on top via SSE.
// No framework: targeted textContent updates + small row builders.
"use strict";

(function () {
  var conn = document.getElementById("conn");
  var prev = null; // previous snapshot, for throughput calculation

  function fmtDur(ms) {
    if (!ms || ms <= 0) return "–";
    if (ms < 1000) return ms + "ms";
    if (ms < 60000) return (ms / 1000).toFixed(1) + "s";
    var s = Math.round(ms / 1000);
    return Math.floor(s / 60) + "m" + (s % 60) + "s";
  }

  function setStat(name, value) {
    var el = document.querySelector('[data-stat="' + name + '"]');
    if (el) el.textContent = value;
  }

  // el(tag, className, text) — tiny element builder.
  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text !== undefined && text !== null) e.textContent = String(text);
    return e;
  }

  function row(cells) {
    var tr = document.createElement("tr");
    cells.forEach(function (c) { tr.appendChild(c); });
    return tr;
  }

  function emptyRow(cols, text) {
    var td = el("td", "empty", text);
    td.colSpan = cols;
    return row([td]);
  }

  // replaceRows swaps a tbody's content in one operation to avoid flicker.
  function replaceRows(tbody, rows, cols, emptyText) {
    var frag = document.createDocumentFragment();
    if (rows.length === 0) {
      frag.appendChild(emptyRow(cols, emptyText));
    } else {
      rows.forEach(function (r) { frag.appendChild(r); });
    }
    tbody.replaceChildren(frag);
  }

  function badge(state) {
    var td = document.createElement("td");
    td.appendChild(el("span", "badge st-" + state, state));
    return td;
  }

  function updateOverview(snap) {
    var t = snap.totals;
    setStat("pending", t.pending);
    setStat("scheduled", t.scheduled);
    setStat("retry", t.retry);
    setStat("active", t.active);
    setStat("processed", t.processed);
    setStat("failed", t.failed);
    setStat("dead", t.dead);
    setStat("workers", snap.workers.length);
    setStat("avg", t.avg_ms > 0 ? fmtDur(t.avg_ms) : "–");

    if (prev && snap.at > prev.at) {
      var rate = (t.processed - prev.totals.processed) * 1000 / (snap.at - prev.at);
      setStat("throughput", rate < 0 ? "–" : rate.toFixed(1));
    }

    var queues = document.getElementById("queues-body");
    if (queues) {
      replaceRows(queues, snap.queues.map(function (q) {
        return row([
          el("td", null, q.queue),
          el("td", "num", q.pending),
          el("td", "num", q.scheduled),
          el("td", "num", q.retry),
          el("td", "num", q.active),
          el("td", "num", q.dead),
          el("td", "num", q.processed),
          el("td", "num", q.failed),
          el("td", "num", q.avg_ms > 0 ? fmtDur(q.avg_ms) : "–"),
        ]);
      }), 9, "no queues yet — enqueue a task to get started");
    }

    var workers = document.getElementById("workers-body");
    if (workers) {
      replaceRows(workers, snap.workers.map(function (w) {
        return row([
          el("td", null, w.id.length > 8 ? w.id.slice(0, 8) : w.id),
          el("td", null, w.host),
          el("td", null, w.queues),
          el("td", "num", w.active + " / " + w.concurrency),
        ]);
      }), 4, "no workers online");
    }
  }

  function updateJobs(snap) {
    var active = document.getElementById("active-body");
    if (active) {
      var count = document.querySelector('[data-stat="active-count"]');
      if (count) count.textContent = "(" + snap.active.length + ")";
      replaceRows(active, snap.active.map(function (j) {
        return row([
          el("td", "mono", j.id.slice(0, 8)),
          el("td", null, j.type),
          el("td", null, j.queue),
          el("td", "num", j.retried + "/" + j.max_retry),
          el("td", "num", fmtDur(j.dur_ms)),
        ]);
      }), 5, "nothing running right now");
    }

    var recent = document.getElementById("recent-body");
    if (recent) {
      replaceRows(recent, snap.recent.map(function (j) {
        return row([
          el("td", "mono", j.id.slice(0, 8)),
          el("td", null, j.type),
          el("td", null, j.queue),
          badge(j.state),
          el("td", "num", j.retried + "/" + j.max_retry),
          el("td", "num", fmtDur(j.dur_ms)),
          el("td", "err", j.err || ""),
        ]);
      }), 7, "no recent jobs");
    }
  }

  function connect() {
    var es = new EventSource("/events");
    es.onopen = function () { conn.classList.remove("off"); conn.classList.add("on"); };
    es.onerror = function () { conn.classList.remove("on"); conn.classList.add("off"); };
    es.onmessage = function (ev) {
      var snap;
      try { snap = JSON.parse(ev.data); } catch (e) { return; }
      updateOverview(snap);
      updateJobs(snap);
      prev = snap;
    };
    // EventSource reconnects on its own; nothing else to do.
  }

  if (window.EventSource && conn) connect();
})();
