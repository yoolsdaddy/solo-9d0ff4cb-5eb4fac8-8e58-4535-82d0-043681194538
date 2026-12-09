/* Pipe hand-off inspector: front-end. */
(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  let sessionId = null;
  let busy = false;
  let pollTimer = null;

  const OVERALL_LABELS = {
    ready: ["就绪", "idle"],
    in_flight: ["在途：写端在套接字队列中，尚无进程持有", "inflight"],
    held: ["辅助进程持有写端，入库端仍在等 EOF", "held"],
    complete: ["完成（已读到 EOF）", "ok"],
    waiting: ["等待", "idle"],
    error: ["出错", "danger"],
  };

  const STATE_LABELS = {
    not_created: "写端未创建",
    in_flight: "在途（套接字队列中，尚无进程持有）",
    held: "辅助进程持有写端",
    sender_open: "发送方仍持有写端",
    closed_unread: "写端已关闭，正文未读",
    closed: "写端已关闭，已读到 EOF",
  };

  async function api(method, path, body) {
    const res = await fetch(path, {
      method,
      headers: body ? { "Content-Type": "application/json" } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    let data = {};
    try { data = await res.json(); } catch (_) { /* empty */ }
    if (!res.ok) {
      const err = new Error(data.error || `HTTP ${res.status}`);
      err.data = data;
      throw err;
    }
    return data;
  }

  function setBusy(on) {
    busy = on;
    ["btn-new", "btn-release", "btn-claim", "btn-close", "btn-run", "btn-reset"]
      .forEach((id) => { $(id).disabled = on; });
  }

  function badge(text, kind) {
    const b = $("overall");
    b.textContent = text;
    b.className = "badge " + kind;
  }

  function describeOverall(session) {
    if (!session || !session.id) return ["就绪", "idle"];
    if (session.error) return ["出错", "danger"];
    return OVERALL_LABELS[session.overall] || [session.overall || "等待", "idle"];
  }

  function renderSession(session) {
    const snap = session.snapshot || {};
    $("session-id").textContent = session.id ? `实验 ${session.id}` : "未开始";
    if (session.id) sessionId = session.id;

    const [text, kind] = describeOverall(session);
    badge(text, kind);

    // Ingress
    const ingress = snap.ingress || {
      body: session.body || "",
      bytes: session.bytes ?? 0,
      eof: session.eof,
      has_complete_line: session.has_complete_line,
    };
    $("ingress-body").textContent = snapshotBodyText(ingress);
    $("ingress-bytes").textContent = ingress.bytes ?? 0;
    $("ingress-line").textContent = ingress.has_complete_line ? "是" : "否";
    $("ingress-eof").textContent = ingress.eof ? "是" : "否";
    const ib = $("ingress-badge");
    if (ingress.eof) { ib.textContent = "完成"; ib.className = "badge ok"; }
    else { ib.textContent = "等待"; ib.className = "badge idle"; }

    // Pipe / process state
    const inode = snap.pipe_inode;
    $("pipe-inode").textContent = inode != null ? `pipe:[${inode}]` : "—";
    const w = snap.writer || {};
    $("writer").textContent = w.pid
      ? `pid ${w.pid} · ${w.alive ? "仍在运行" : `已退出（${w.exit_code}）`}`
      : "—";
    const h = snap.helper || {};
    $("helper").textContent = h.pid ? `pid ${h.pid}` : "—";
    const q = h.queued;
    $("queued").textContent = q == null ? "—" : (q ? "有（未领取）" : "无");

    const tbody = $("holders-table").querySelector("tbody");
    const holders = snap.write_holders || [];
    if (!holders.length) {
      tbody.innerHTML = `<tr class="empty"><td colspan="4">${emptyHolderText(snap)}</td></tr>`;
    } else {
      tbody.innerHTML = holders.map((it) =>
        `<tr><td class="mono">${it.pid}</td><td class="mono">${it.fd}</td>` +
        `<td>${esc(it.comm)}</td><td>${esc(it.access)}</td></tr>`).join("");
    }

    const readers = snap.read_holders_excluded || [];
    const rlist = $("readers-list");
    rlist.innerHTML = readers.length
      ? readers.map((it) => `<li class="mono">pid ${it.pid} · fd ${it.fd} · ${esc(it.comm)} <span class="muted">（只读端，不计）</span></li>`).join("")
      : `<li class="muted">无</li>`;

    renderSteps(session);
  }

  function snapshotBodyText(ingress) {
    if (!ingress || ingress.bytes === 0) return "（尚未读取）";
    const body = ingress.body ?? "";
    return body === "" ? "（空）" : body;
  }

  function emptyHolderText(snap) {
    if (!snap.pipe_inode) return "尚未创建管道";
    if (snap.helper && snap.helper.queued) return "在途：写端在套接字接收队列中，尚无进程持有";
    return "无进程持有写端";
  }

  function renderSteps(session) {
    const steps = session.steps || [];
    $("steps").innerHTML = steps.map((st, i) => {
      const status = st.status === "done" ? "done" : "pending";
      const statusText = st.status === "done" ? "已完成" : "未执行";
      const when = st.at ? new Date(st.at * 1000).toLocaleTimeString() : "";
      let details = `<div class="muted">${statusText}${when ? " · " + when : ""}</div>`;
      if (st.snapshot) {
        const sn = st.snapshot;
        const ingress = sn.ingress || {};
        const holders = sn.write_holders || [];
        const holderTxt = holders.length
          ? holders.map((it) => `pid ${it.pid}/fd ${it.fd}`).join("，")
          : "无";
        details = `
          <dl class="step-snap">
            <dt>写端状态</dt><dd>${esc(STATE_LABELS[sn.writer_state] || sn.writer_state)}</dd>
            <dt>持有写端的进程</dt><dd class="mono">${esc(holderTxt)}</dd>
            <dt>套接字中在途</dt><dd>${sn.helper && sn.helper.queued ? "有" : "无"}</dd>
            <dt>入库端正文</dt><dd class="mono">${esc(JSON.stringify(ingress.body ?? ""))}</dd>
            <dt>入库端 EOF</dt><dd>${ingress.eof ? "已读到" : "等待中"}</dd>
          </dl>`;
      }
      return `<div class="step ${status}">` +
        `<div class="step-no">${i + 1}</div>` +
        `<div class="step-body"><div class="step-title">${esc(st.label)}</div>${details}</div>` +
        `</div>`;
    }).join("");
  }

  function esc(s) {
    return String(s).replace(/[&<>"']/g, (c) => (
      { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  function showError(msg) {
    const el = $("error");
    if (!msg) { el.hidden = true; el.textContent = ""; return; }
    el.hidden = false;
    el.textContent = msg;
  }

  async function attempt(fn) {
    if (busy) return;
    setBusy(true);
    showError("");
    try {
      await fn();
    } catch (e) {
      showError(e.message);
      if (e.data && e.data.session) renderSession(e.data.session);
      // A retired session can never be driven from this tab again: stop
      // polling the dead id and flag the experiment as ended.
      if (e.message && /已结束|not found/.test(e.message)) {
        stopPolling();
        badge("原实验已结束", "danger");
      }
    } finally {
      setBusy(false);
    }
  }

  async function refresh() {
    if (!sessionId) return;
    try {
      const data = await api("GET", `/api/sessions/${sessionId}`);
      renderSession(data.session);
    } catch (e) {
      // The experiment this tab was driving has been replaced or deleted:
      // stop polling this dead id and show the server's reason instead of
      // silently keeping a stale view.  Other errors are transient.
      if (e.message && /已结束|not found/.test(e.message)) {
        stopPolling();
        showError(e.message);
        badge("原实验已结束", "danger");
      }
    }
  }

  $("btn-new").addEventListener("click", () => attempt(async () => {
    const data = await api("POST", "/api/sessions");
    sessionId = data.session.id;
    renderSession(data.session);
    startPolling();
  }));

  $("btn-release").addEventListener("click", () => attempt(async () => {
    if (!sessionId) throw new Error("请先新建实验");
    const data = await api("POST", `/api/sessions/${sessionId}/steps/release`);
    renderSession(data.session);
  }));

  $("btn-claim").addEventListener("click", () => attempt(async () => {
    if (!sessionId) throw new Error("请先新建实验");
    const data = await api("POST", `/api/sessions/${sessionId}/steps/claim`);
    renderSession(data.session);
  }));

  $("btn-close").addEventListener("click", () => attempt(async () => {
    if (!sessionId) throw new Error("请先新建实验");
    const data = await api("POST", `/api/sessions/${sessionId}/steps/close`);
    renderSession(data.session);
  }));

  $("btn-run").addEventListener("click", () => attempt(async () => {
    if (!sessionId) {
      const created = await api("POST", "/api/sessions");
      sessionId = created.session.id;
    }
    const data = await api("POST", `/api/sessions/${sessionId}/run`, { delay: 0.15 });
    renderSession(data.session);
    startPolling();
  }));

  $("btn-reset").addEventListener("click", () => attempt(async () => {
    if (sessionId) {
      try { await api("DELETE", `/api/sessions/${sessionId}`); } catch (_) { /* gone */ }
    }
    sessionId = null;
    stopPolling();
    $("session-id").textContent = "未开始";
    badge("就绪", "idle");
    showError("");
    renderSession({
      id: null,
      snapshot: { ingress: { bytes: 0 }, pipe_inode: null, write_holders: [], read_holders_excluded: [] },
      steps: [],
    });
  }));

  function startPolling() {
    stopPolling();
    pollTimer = setInterval(refresh, 1500);
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
  }

  // Initial empty view
  renderSession({
    id: null,
    snapshot: { ingress: { bytes: 0 }, pipe_inode: null, write_holders: [], read_holders_excluded: [] },
    steps: [{ label: "放行并交出写端", status: "pending" },
            { label: "辅助进程领取写端", status: "pending" },
            { label: "关闭持有的写端", status: "pending" }],
  });
})();
