/* ============================================================
   mock-stream-dock.js —— 模拟数据流 · 全局右侧停靠控件
   所有页面常驻、可折叠：随时启动/停止数据流，停止后改配置。
   自注入样式 + DOM（不依赖页面 CSS，IDE 深色页也可用）。
   逻辑：载入/保存配置、字段 schema CRUD、真实启停、SSE 实时输出、
   吞吐 sparkline、NDJSON 导出；后端不可达时本地回退。
   依赖：window.API、window.UI（页面需在本脚本前引入 ui.js / api.js）。
   ============================================================ */
(function () {
  "use strict";
  if (window.MockDock) return;                 // 单例，避免重复注入
  if (!window.API || !window.UI) return;       // 缺依赖则跳过（如未引入 api.js 的页面）

  var OPEN_KEY = "dwh_dock_open";

  var cfg = { topic: "ods_user_event", rate: 50, format: "JSON", schema: [] };
  var running = false, ready = false;
  var es = null, pollTimer = null, localTimer = null, localOffset = 0;
  var rateHist = [];
  var root;

  /* ---------- 样式（自包含，带变量回退） ---------- */
  function injectStyle() {
    if (document.getElementById("msdock-style")) return;
    var css =
      ".msdock{position:fixed;top:0;right:0;z-index:900;" +
      "font-family:var(--font-sans,-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif)}" +
      ".msdock__tab{position:fixed;right:0;top:50%;transform:translateY(-50%);display:flex;flex-direction:column;" +
      "align-items:center;gap:8px;background:var(--accent,#0a84ff);color:#fff;border:0;cursor:pointer;padding:14px 8px;" +
      "border-radius:10px 0 0 10px;box-shadow:-2px 0 12px rgba(0,0,0,.12);writing-mode:vertical-rl;font-size:12px;" +
      "letter-spacing:2px;transition:opacity .2s;z-index:901}" +
      ".msdock__tab:hover{opacity:.92}" +
      ".msdock__dot{writing-mode:horizontal-tb;width:8px;height:8px;border-radius:50%;background:#9aa0a6}" +
      ".msdock__dot.on{background:#34c759;box-shadow:0 0 0 3px rgba(52,199,89,.25)}" +
      ".msdock__panel{position:fixed;right:0;top:0;height:100vh;width:380px;max-width:92vw;" +
      "background:var(--bg-elevated,#fff);color:var(--text,#1d1d1f);" +
      "border-left:1px solid var(--divider,#e5e5ea);box-shadow:-8px 0 28px rgba(0,0,0,.16);display:flex;flex-direction:column;" +
      "transform:translateX(100%);transition:transform .28s cubic-bezier(.32,.72,0,1);z-index:902}" +
      ".msdock[data-open='true'] .msdock__panel{transform:translateX(0)}" +
      ".msdock[data-open='true'] .msdock__tab{display:none}" +
      ".msdock__head{display:flex;align-items:center;gap:8px;padding:12px 14px;border-bottom:1px solid var(--divider,#e5e5ea)}" +
      ".msdock__title{font-weight:600;font-size:14px;flex:1}" +
      ".msdock__badge{font-size:12px;padding:2px 8px;border-radius:999px;display:inline-flex;align-items:center;gap:6px;" +
      "background:var(--bg-sunken,#ececed);color:var(--text-secondary,#6e6e73)}" +
      ".msdock__badge.on{background:rgba(52,199,89,.15);color:#1f9d49}" +
      ".msdock__sdot{width:7px;height:7px;border-radius:50%;background:#9aa0a6}" +
      ".msdock__badge.on .msdock__sdot{background:#34c759}" +
      ".msdock__iconbtn{border:0;background:transparent;cursor:pointer;color:var(--text-secondary,#6e6e73);" +
      "font-size:18px;line-height:1;padding:4px 8px;border-radius:6px}" +
      ".msdock__iconbtn:hover{background:var(--bg-sunken,#ececed)}" +
      ".msdock__body{flex:1;overflow-y:auto;padding:14px;display:flex;flex-direction:column;gap:14px}" +
      ".msdock__row{display:flex;gap:8px}" +
      ".msdock__row .msdock__field{flex:1}" +
      ".msdock__field label{display:block;font-size:12px;color:var(--text-secondary,#6e6e73);margin-bottom:4px}" +
      ".msdock__input{width:100%;box-sizing:border-box;padding:7px 9px;border:1px solid var(--divider,#d2d2d7);" +
      "border-radius:8px;background:var(--bg,#fff);color:var(--text,#1d1d1f);font-size:13px;font-family:inherit}" +
      ".msdock__input:disabled{opacity:.55;cursor:not-allowed}" +
      ".msdock__btn{border:0;border-radius:8px;padding:7px 12px;font-size:13px;cursor:pointer;font-family:inherit;" +
      "background:var(--bg-sunken,#ececed);color:var(--text,#1d1d1f)}" +
      ".msdock__btn:hover{filter:brightness(.97)}" +
      ".msdock__btn--primary{background:var(--accent,#0a84ff);color:#fff}" +
      ".msdock__btn--danger{background:var(--red,#ff3b30);color:#fff}" +
      ".msdock__btn:disabled{opacity:.5;cursor:not-allowed}" +
      ".msdock__seg{display:flex;border:1px solid var(--divider,#d2d2d7);border-radius:8px;overflow:hidden}" +
      ".msdock__seg button{flex:1;border:0;background:transparent;padding:7px;font-size:13px;cursor:pointer;color:var(--text-secondary,#6e6e73)}" +
      ".msdock__seg button.active{background:var(--accent,#0a84ff);color:#fff}" +
      ".msdock__count{font-size:22px;font-weight:700;font-variant-numeric:tabular-nums}" +
      ".msdock__muted{color:var(--text-tertiary,#9a9aa0);font-size:12px}" +
      ".msdock__sec{border-top:1px solid var(--divider,#e5e5ea);padding-top:12px}" +
      ".msdock__sechead{display:flex;align-items:center;justify-content:space-between;margin-bottom:8px}" +
      ".msdock__sechead h4{margin:0;font-size:13px;font-weight:600}" +
      ".msdock__schema{display:flex;flex-direction:column;gap:6px}" +
      ".msdock__srow{display:flex;gap:5px;align-items:center}" +
      ".msdock__srow .msdock__input{font-size:12px;padding:5px 7px}" +
      ".msdock__srow .f-field{flex:1.1}.msdock__srow .f-type{flex:.9}.msdock__srow .f-faker{flex:1.4}" +
      ".msdock__del{border:0;background:transparent;color:var(--red,#ff3b30);cursor:pointer;font-size:16px;padding:0 4px}" +
      ".msdock__console{background:#0b0f17;color:#cdd6e4;border-radius:8px;padding:8px;height:170px;overflow-y:auto;" +
      "font-family:var(--font-mono,ui-monospace,SFMono-Regular,Menlo,monospace);font-size:11px;line-height:1.5}" +
      ".msdock__console .ln{display:block;white-space:pre-wrap;word-break:break-all}" +
      ".msdock__console .off{color:#5b6677;margin-right:6px}" +
      ".msdock__console .k{color:#7aa2f7}.msdock__console .s{color:#9ece6a}.msdock__console .n{color:#e0af68}" +
      ".msdock__console .empty{color:#5b6677}" +
      ".msdock__spark{height:54px}";
    var st = document.createElement("style");
    st.id = "msdock-style";
    st.textContent = css;
    document.head.appendChild(st);
  }

  /* ---------- DOM ---------- */
  function buildDOM() {
    root = document.createElement("div");
    root.className = "msdock";
    root.id = "msDock";
    root.setAttribute("data-open", "false");
    root.innerHTML =
      '<button class="msdock__tab" id="msTab"><span class="msdock__dot" id="msTabDot"></span><span>模拟数据流</span></button>' +
      '<div class="msdock__panel">' +
        '<div class="msdock__head">' +
          '<span class="msdock__title">模拟数据流</span>' +
          '<span class="msdock__badge" id="msState"><span class="msdock__sdot"></span><span id="msStateText">未运行</span></span>' +
          '<button class="msdock__iconbtn" id="msClose" title="收起">&times;</button>' +
        "</div>" +
        '<div class="msdock__body">' +
          '<div class="msdock__row">' +
            '<div class="msdock__field" style="flex:1.4"><label>目标 Topic</label><input class="msdock__input" id="msTopic"></div>' +
            '<div class="msdock__field"><label>速率(条/秒)</label><input class="msdock__input" id="msRate" type="number" min="1" max="5000"></div>' +
          "</div>" +
          '<div class="msdock__field"><label>输出格式</label><div class="msdock__seg" id="msFormat">' +
            '<button data-value="JSON" class="active">JSON</button><button data-value="Avro">Avro</button>' +
            '<button data-value="Debezium">Debezium</button></div></div>' +
          '<div class="msdock__row" style="align-items:flex-end">' +
            '<div style="flex:1"><div class="msdock__muted">已生成</div><div class="msdock__count" id="msCount">0</div></div>' +
            '<div style="flex:1"><div class="msdock__muted">实时吞吐 <strong id="msRateNow">0</strong></div><div class="msdock__spark" id="msSpark"></div></div>' +
          "</div>" +
          '<div class="msdock__row">' +
            '<button class="msdock__btn msdock__btn--primary" id="msStart" style="flex:1">开始生成</button>' +
            '<button class="msdock__btn msdock__btn--danger" id="msStop" style="flex:1" disabled>停止</button>' +
          "</div>" +
          '<div class="msdock__sec">' +
            '<div class="msdock__sechead"><h4>字段 Schema</h4>' +
              '<div><button class="msdock__btn" id="msAddField">+ 字段</button> ' +
              '<button class="msdock__btn" id="msSave">保存</button></div></div>' +
            '<div class="msdock__schema" id="msSchema"></div>' +
          "</div>" +
          '<div class="msdock__sec">' +
            '<div class="msdock__sechead"><h4>实时输出 (SSE)</h4>' +
              '<button class="msdock__btn" id="msExport">导出 NDJSON</button></div>' +
            '<div class="msdock__console" id="msConsole"><span class="empty">未运行 —— 点「开始生成」后这里实时滚动后端 JSON。</span></div>' +
          "</div>" +
        "</div>" +
      "</div>";
    document.body.appendChild(root);
  }

  function $(id) { return document.getElementById(id); }

  /* ---------- 折叠 ---------- */
  function setOpen(on) {
    root.setAttribute("data-open", on ? "true" : "false");
    try { localStorage.setItem(OPEN_KEY, on ? "1" : "0"); } catch (_) {}
  }

  /* ---------- Schema 表格 ---------- */
  function renderSchema() {
    var box = $("msSchema");
    box.innerHTML = cfg.schema.map(function (f, i) {
      return '<div class="msdock__srow">' +
        '<input class="msdock__input f-field" data-k="field" data-i="' + i + '" value="' + UI.esc(f.field) + '" placeholder="字段">' +
        '<select class="msdock__input f-type" data-k="type" data-i="' + i + '">' +
          ["int", "string", "double", "boolean", "timestamp"].map(function (t) {
            return '<option' + (t === f.type ? " selected" : "") + ">" + t + "</option>";
          }).join("") + "</select>" +
        '<input class="msdock__input f-faker" data-k="faker" data-i="' + i + '" value="' + UI.esc(f.faker) + '" placeholder="faker 规则">' +
        '<button class="msdock__del" data-del="' + i + '" title="删除">&times;</button>' +
        "</div>";
    }).join("");
    box.querySelectorAll("input,select").forEach(function (inp) {
      inp.disabled = running;
      if (inp.dataset.k) inp.addEventListener("input", function () { cfg.schema[+inp.dataset.i][inp.dataset.k] = inp.value; });
    });
    box.querySelectorAll("[data-del]").forEach(function (b) {
      b.disabled = running;
      b.addEventListener("click", function () { if (running) return; cfg.schema.splice(+b.dataset.del, 1); renderSchema(); });
    });
  }

  /* ---------- 控制台 ---------- */
  // 只转义 & < >（保留 " 不动，后续高亮正则按引号匹配），防止字段名/值里的特殊字符破坏 DOM
  function escJson(s) {
    return s.replace(/[&<>]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]; });
  }
  function highlight(obj) {
    return escJson(JSON.stringify(obj))
      .replace(/"([^"]+)":/g, '"<span class="k">$1</span>":')
      .replace(/:"([^"]*)"/g, ':"<span class="s">$1</span>"')
      .replace(/:(\d[\d.]*)/g, ':<span class="n">$1</span>');
  }
  function clearConsole(msg) {
    $("msConsole").innerHTML = msg ? '<span class="empty">' + UI.esc(msg) + "</span>" : "";
  }
  function pushLine(offset, value) {
    var c = $("msConsole");
    if (c.querySelector(".empty")) c.innerHTML = "";
    var line = document.createElement("span");
    line.className = "ln";
    line.innerHTML = '<span class="off">#' + offset + "</span>" + highlight(value);
    c.appendChild(line);
    while (c.childElementCount > 60) c.removeChild(c.firstChild);
    c.scrollTop = c.scrollHeight;
  }

  /* ---------- sparkline ---------- */
  function renderSpark(rate) {
    $("msRateNow").textContent = rate;
    rateHist.push(rate);
    if (rateHist.length > 30) rateHist.shift();
    var pts = rateHist.length > 1 ? rateHist : rateHist.concat(rateHist);
    $("msSpark").innerHTML = UI.svgLine([{ color: "#0a84ff", points: pts }], { height: 54, width: 160 });
  }

  /* ---------- 运行状态 UI ---------- */
  function setRunning(on) {
    running = on;
    $("msState").className = "msdock__badge" + (on ? " on" : "");
    $("msStateText").textContent = on ? "运行中" : "未运行";
    $("msTabDot").className = "msdock__dot" + (on ? " on" : "");
    $("msStart").disabled = on;
    $("msStop").disabled = !on;
    // 运行中锁配置，停止后可改
    ["msTopic", "msRate", "msSave", "msAddField"].forEach(function (id) { $(id).disabled = on; });
    $("msFormat").querySelectorAll("button").forEach(function (b) { b.disabled = on; });
    renderSchema();
  }

  function readInputs() {
    cfg.topic = $("msTopic").value.trim() || "ods_user_event";
    cfg.rate = Math.max(1, Math.min(+$("msRate").value || 50, 5000));
  }

  /* ---------- 后端真实生成 ---------- */
  function openStream() {
    es = API.sse("/mock-stream/preview", function (m) { pushLine(m.offset, m.value); });
    pollTimer = setInterval(pollMetrics, 1000);
  }
  function startBackend() {
    readInputs();
    API.put("/mock-stream/config", { topic: cfg.topic, rate: cfg.rate, format: cfg.format, schema: cfg.schema })
      .then(function () { return API.post("/mock-stream/start"); })
      .then(function () {
        setRunning(true); clearConsole(""); rateHist = [];
        openStream();
        UI.toast("已开始生成 → " + cfg.topic, "success");
      })
      .catch(function () { startLocalFallback(); });
  }
  function pollMetrics() {
    API.get("/mock-stream/metrics").then(function (m) {
      $("msCount").textContent = (m.count || 0).toLocaleString();
      renderSpark(m.rate || 0);
    }).catch(function () {});
  }
  function stopBackend() {
    API.post("/mock-stream/stop").catch(function () {});
    teardown();
    UI.toast("已停止生成", "info");
  }
  function teardown() {
    setRunning(false);
    if (es) { es.close(); es = null; }
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    if (localTimer) { clearInterval(localTimer); localTimer = null; }
    renderSpark(0);
  }

  /* ---------- 离线回退 ---------- */
  function sampleRow() {
    var row = {};
    cfg.schema.forEach(function (f) {
      var v = MOCK.mockStream && MOCK.mockStream.sample ? MOCK.mockStream.sample[f.field] : undefined;
      row[f.field] = v !== undefined ? v
        : f.type === "int" ? Math.floor(Math.random() * 99999)
        : f.type === "double" ? +(Math.random() * 1000).toFixed(2)
        : f.type === "boolean" ? Math.random() > 0.5
        : f.type === "timestamp" ? new Date().toISOString() : "sample";
    });
    return row;
  }
  // 对齐后端 generator.binlog_factory 的 Debezium envelope
  function debeziumWrap(table) {
    var ops = ["c", "u", "u", "d"], op = ops[Math.floor(Math.random() * ops.length)];
    var after = sampleRow(), before = (op === "u" || op === "d") ? sampleRow() : null;
    return {
      source: { db: "mock", table: table, server_id: 1, file: "mysql-bin.000001", pos: Math.floor(Math.random() * 100000) },
      op: op, before: op === "c" ? null : before, after: op === "d" ? null : after, ts_ms: Date.now()
    };
  }
  function localSample() {
    if (cfg.format === "Debezium") {
      return debeziumWrap((cfg.topic || "rows").replace(/^(ods|dwd|dws|ads)_/i, "") || "rows");
    }
    return sampleRow();
  }
  function startLocalFallback() {
    readInputs();
    setRunning(true); clearConsole(""); rateHist = []; localOffset = 0;
    var count = +$("msCount").textContent.replace(/,/g, "") || 0;
    UI.toast("后端未启动，使用本地模拟", "error");
    localTimer = setInterval(function () {
      var n = Math.max(1, Math.round(cfg.rate / 5));
      count += n; localOffset += n;
      $("msCount").textContent = count.toLocaleString();
      renderSpark(cfg.rate);
      pushLine(localOffset, localSample());
    }, 200);
  }

  /* ---------- 初始化 ---------- */
  function applyConfig() {
    $("msTopic").value = cfg.topic;
    $("msRate").value = cfg.rate;
    $("msFormat").querySelectorAll("button").forEach(function (b) {
      b.classList.toggle("active", b.dataset.value === cfg.format);
    });
    renderSchema();
  }

  function bind() {
    $("msTab").addEventListener("click", function () { setOpen(true); });
    $("msClose").addEventListener("click", function () { setOpen(false); });
    $("msStart").addEventListener("click", function () { if (!running) startBackend(); });
    $("msStop").addEventListener("click", function () {
      if (!running) return;
      if (localTimer) { teardown(); UI.toast("已停止（本地模拟）", "info"); }
      else stopBackend();
    });
    $("msAddField").addEventListener("click", function () {
      if (running) return;
      cfg.schema.push({ field: "new_field", type: "string", faker: "word()" });
      renderSchema();
    });
    $("msSave").addEventListener("click", function () {
      readInputs();
      API.put("/mock-stream/config", { topic: cfg.topic, rate: cfg.rate, format: cfg.format, schema: cfg.schema })
        .then(function () { UI.toast("配置已保存", "success"); })
        .catch(function () { UI.toast("后端未启动，无法保存", "error"); });
    });
    $("msExport").addEventListener("click", function () {
      readInputs();
      API.put("/mock-stream/config", { topic: cfg.topic, rate: cfg.rate, format: cfg.format, schema: cfg.schema })
        .then(function () { window.open(API.urlOf("/mock-stream/export?count=200"), "_blank"); UI.toast("已导出 200 条 NDJSON", "success"); })
        .catch(function () { UI.toast("后端未启动，无法导出", "error"); });
    });
    $("msFormat").querySelectorAll("button").forEach(function (b) {
      b.addEventListener("click", function () {
        if (running) return;
        $("msFormat").querySelectorAll("button").forEach(function (x) { x.classList.remove("active"); });
        b.classList.add("active");
        cfg.format = b.dataset.value;
        if (ready) UI.toast("输出格式切换为 " + b.dataset.value, "info");
      });
    });
    window.addEventListener("beforeunload", function () { if (es) es.close(); });
  }

  function init() {
    injectStyle();
    buildDOM();
    bind();
    setRunning(false);

    var wantOpen = false;
    try { wantOpen = localStorage.getItem(OPEN_KEY) === "1"; } catch (_) {}
    setOpen(wantOpen);

    // 载入配置（后端优先，回退 MOCK）
    API.get("/mock-stream/config").then(function (s) {
      cfg = { topic: s.topic, rate: s.rate, format: s.format, schema: s.schema || [] };
    }).catch(function () {
      var m = MOCK.mockStream || cfg;
      cfg = { topic: m.topic, rate: m.rate, format: m.format, schema: (m.schema || []).slice() };
    }).then(function () {
      applyConfig();
      ready = true;
      // 同步运行态：若后端已在生成（可能是别的页面/标签启动的），自动接管显示
      return API.get("/mock-stream/metrics").then(function (m) {
        $("msCount").textContent = (m.count || 0).toLocaleString();
        if (m.running) { setRunning(true); clearConsole(""); rateHist = []; openStream(); }
      }).catch(function () {});
    });
  }

  window.MockDock = {
    open: function () { setOpen(true); },
    close: function () { setOpen(false); },
    toggle: function () { setOpen(root.getAttribute("data-open") !== "true"); }
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
