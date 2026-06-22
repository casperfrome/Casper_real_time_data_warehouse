/* ============================================================
   page-lineage.js —— 数据血缘（数据治理）
   解析 Flink SQL 还原 源 → ODS → DWD → DWS → ADS → StarRocks → BI 的
   表级 / 作业级依赖，手绘分层 SVG DAG（零依赖）。
   - 在线：API.get('/flink/lineage') 真实解析 + 叠加 Flink 作业状态/吞吐
   - 离线：回退 MOCK.lineage 只读
   ============================================================ */
(function () {
  "use strict";
  var I = function (n, s) { return window.UI.icon(n, s); };

  var LAYERS = ["SRC", "ODS", "DWD", "DWS", "ADS", "BI"];
  var LAYER_LABEL = { SRC: "源", ODS: "ODS", DWD: "DWD", DWS: "DWS", ADS: "ADS", BI: "BI" };

  // 画布尺寸常量
  var NODE_W = 158, NODE_H = 52, COL_GAP = 88, ROW_PITCH = 80, PAD = 26;
  var COL_PITCH = NODE_W + COL_GAP;

  var ARROW_DEFS = '<defs>' +
    '<marker id="lnArrow" markerWidth="9" markerHeight="9" refX="7.5" refY="4.5" orient="auto">' +
    '<path d="M0 0L9 4.5L0 9z" fill="var(--border-strong)"/></marker>' +
    '<marker id="lnArrowRun" markerWidth="9" markerHeight="9" refX="7.5" refY="4.5" orient="auto">' +
    '<path d="M0 0L9 4.5L0 9z" fill="var(--accent)"/></marker></defs>';

  var els = {}, data = null, nodeMap = {}, online = null;
  var selectedId = null, hoverId = null, structureKey = "", poll = null;

  /* ---------- 取数 ---------- */
  function normalize(res) {
    res = res || {};
    var nodes = (res.nodes || []).slice();
    var edges = (res.edges || []).slice();
    nodeMap = {};
    nodes.forEach(function (n) { nodeMap[n.id] = n; });
    return { nodes: nodes, edges: edges, degraded: !!res.degraded };
  }

  function fetchData(manual) {
    return API.get("/flink/lineage").then(function (res) {
      online = true;
      data = normalize(res);
      setBanner(res.degraded ? "degraded" : "");
      rebuildIfNeeded();
      if (manual) UI.toast("已刷新血缘", "success");
    }).catch(function () {
      if (!data) {                       // 首次失败：用 MOCK
        online = false;
        data = normalize(MOCK.lineage);
        setBanner("offline");
        rebuildIfNeeded();
      }
      if (manual) UI.toast("后端未启动，展示示例血缘", "error");
    });
  }

  /* ---------- 派生 ---------- */
  function nodeById(id) { return nodeMap[id]; }

  function nodeStatusMap() {        // 作业汇表节点：running/stopped（据入边作业状态）
    var m = {};
    data.edges.forEach(function (e) {
      if (!e.job) return;
      if (e.status === "running") m[e.target] = "running";
      else if (m[e.target] !== "running") m[e.target] = "stopped";
    });
    return m;
  }

  function kindIcon(kind) {
    return { mysql: "database", "kafka-src": "server", cdc: "database", kafka: "server",
      "kafka-sink": "server", starrocks: "database", bi: "layout", table: "table" }[kind] || "table";
  }

  function nodeSub(n) {
    if (n.kind === "mysql") return "MySQL 业务库";
    if (n.kind === "kafka-src") return "Kafka 接入";
    if (n.kind === "bi") return (n.charts || 0) + " 张图表";
    return n.connector || LAYER_LABEL[n.layer] || "";
  }

  function fmtRate(v) {
    v = +v || 0;
    return v >= 1000 ? (v / 1000).toFixed(1) + "k" : String(Math.round(v));
  }

  /* ---------- 布局 ---------- */
  var layoutPos = {};
  function computeLayout() {
    var byLayer = {};
    LAYERS.forEach(function (L) { byLayer[L] = []; });
    data.nodes.forEach(function (n) { (byLayer[n.layer] || (byLayer[n.layer] = [])).push(n); });
    var active = LAYERS.filter(function (L) { return byLayer[L] && byLayer[L].length; });
    var maxRows = active.reduce(function (m, L) { return Math.max(m, byLayer[L].length); }, 1);
    var pos = {};
    active.forEach(function (L, ci) {
      var list = byLayer[L];
      var off = (maxRows - list.length) / 2 * ROW_PITCH;
      list.forEach(function (n, ri) {
        pos[n.id] = { x: PAD + ci * COL_PITCH, y: PAD + off + ri * ROW_PITCH };
      });
    });
    return { pos: pos, cols: active.length,
      w: PAD * 2 + active.length * COL_PITCH - COL_GAP,
      h: PAD * 2 + maxRows * ROW_PITCH - (ROW_PITCH - NODE_H) };
  }

  function edgePath(s, t) {
    var x1 = s.x + NODE_W, y1 = s.y + NODE_H / 2, x2 = t.x, y2 = t.y + NODE_H / 2;
    var dx = Math.max(38, (x2 - x1) * 0.45);
    return "M" + x1 + " " + y1 + " C" + (x1 + dx) + " " + y1 + ", " + (x2 - dx) + " " + y2 + ", " + x2 + " " + y2;
  }

  /* ---------- 渲染 ---------- */
  function build() {
    if (!data.nodes.length) {
      els.canvas.innerHTML = '<div class="lineage-empty">' + I("branch", 28) + "<p>暂无血缘数据</p></div>";
      return;
    }
    var L = computeLayout();
    layoutPos = L.pos;
    var ns = nodeStatusMap();

    var paths = data.edges.map(function (e, i) {
      var s = L.pos[e.source], t = L.pos[e.target];
      if (!s || !t) return "";
      var run = e.status === "running";
      return '<path class="ln-edge' + (run ? " ln-edge--run" : "") + '" data-i="' + i + '" ' +
        'data-s="' + UI.esc(e.source) + '" data-t="' + UI.esc(e.target) + '" ' +
        'd="' + edgePath(s, t) + '" marker-end="url(#lnArrow' + (run ? "Run" : "") + ')"></path>';
    }).join("");
    var svg = '<svg class="ln-edges" width="' + L.w + '" height="' + L.h + '" viewBox="0 0 ' + L.w + " " + L.h + '">' +
      ARROW_DEFS + paths + "</svg>";

    var nodesHtml = data.nodes.map(function (n) {
      var p = L.pos[n.id]; if (!p) return "";
      var st = ns[n.id];
      var dot = st ? '<span class="ln-node__dot ' + (st === "running" ? "green" : "gray") + '"></span>' : "";
      return '<div class="ln-node ln-node--' + n.layer.toLowerCase() + '" data-id="' + UI.esc(n.id) + '" ' +
        'style="left:' + p.x + "px;top:" + p.y + 'px;width:' + NODE_W + "px;height:" + NODE_H + 'px" tabindex="0">' +
        '<span class="ln-node__icon">' + I(kindIcon(n.kind), 16) + "</span>" +
        '<span class="ln-node__body"><span class="ln-node__name">' + UI.esc(n.name) + "</span>" +
        '<span class="ln-node__sub">' + UI.esc(nodeSub(n)) + "</span></span>" + dot + "</div>";
    }).join("");

    els.canvas.innerHTML = '<div class="ln-graph" style="width:' + L.w + "px;height:" + L.h + 'px">' + svg + nodesHtml + "</div>";
    bindNodes();
    applyHighlight();
  }

  function updateLive() {           // 结构不变时只刷状态，避免动画/选中被重建打断
    var ns = nodeStatusMap();
    els.canvas.querySelectorAll(".ln-edge").forEach(function (el) {
      var e = data.edges[+el.dataset.i]; if (!e) return;
      var run = e.status === "running";
      el.classList.toggle("ln-edge--run", run);
      el.setAttribute("marker-end", "url(#lnArrow" + (run ? "Run" : "") + ")");
    });
    els.canvas.querySelectorAll(".ln-node").forEach(function (el) {
      var dot = el.querySelector(".ln-node__dot");
      var st = ns[el.dataset.id];
      if (st && dot) dot.className = "ln-node__dot " + (st === "running" ? "green" : "gray");
    });
  }

  function rebuildIfNeeded() {
    var key = data.nodes.map(function (n) { return n.id; }).sort().join("|") + "##" +
      data.edges.map(function (e) { return e.source + ">" + e.target; }).sort().join("|");
    if (key !== structureKey) {
      structureKey = key;
      if (selectedId && !nodeMap[selectedId]) selectedId = null;
      if (!selectedId) selectedId = nodeMap["dwd_order_enrich"] ? "dwd_order_enrich" : (data.nodes[0] || {}).id || null;
      build();
      renderDetail();
    } else {
      updateLive();
      renderDetail();        // 吞吐/状态变化反映到详情面板
    }
  }

  function bindNodes() {
    els.canvas.querySelectorAll(".ln-node").forEach(function (el) {
      var id = el.dataset.id;
      el.addEventListener("click", function () { select(id); });
      el.addEventListener("mouseenter", function () { hoverId = id; applyHighlight(); });
      el.addEventListener("mouseleave", function () { hoverId = null; applyHighlight(); });
    });
  }

  function select(id) {
    selectedId = id;
    renderDetail();
    applyHighlight();
  }

  function neighbors(id) {
    var set = {}; set[id] = 1;
    data.edges.forEach(function (e) {
      if (e.source === id) set[e.target] = 1;
      if (e.target === id) set[e.source] = 1;
    });
    return set;
  }

  function applyHighlight() {
    var id = hoverId || selectedId;
    var nb = id ? neighbors(id) : null;
    els.canvas.querySelectorAll(".ln-node").forEach(function (n) {
      var nid = n.dataset.id;
      n.classList.toggle("is-sel", nid === selectedId);
      if (nb) { n.classList.toggle("is-active", !!nb[nid]); n.classList.toggle("is-dim", !nb[nid]); }
      else { n.classList.remove("is-active", "is-dim"); }
    });
    els.canvas.querySelectorAll(".ln-edge").forEach(function (e) {
      if (nb) {
        var on = e.dataset.s === id || e.dataset.t === id;
        e.classList.toggle("is-active", on); e.classList.toggle("is-dim", !on);
      } else { e.classList.remove("is-active", "is-dim"); }
    });
  }

  /* ---------- 详情面板 ---------- */
  function statusBadge(run) {
    return '<span class="status-dot ' + (run ? "green" : "gray") + '"></span>' + (run ? "运行中" : "已停止");
  }

  function link(href, icon, text) {
    return '<a class="btn btn--sm btn--ghost" href="' + href + '">' + I(icon, 15) + text + "</a>";
  }

  function renderDetail() {
    var n = selectedId && nodeById(selectedId);
    if (!n) {
      els.detail.innerHTML = '<div class="lineage-detail__empty">' + I("branch", 26) +
        "<p>点选左侧节点<br>查看字段与上下游血缘</p></div>";
      return;
    }
    var ups = data.edges.filter(function (e) { return e.target === n.id; }).map(function (e) { return e.source; });
    var downs = data.edges.filter(function (e) { return e.source === n.id; }).map(function (e) { return e.target; });

    var jobEdges = data.edges.filter(function (e) { return e.target === n.id && e.job; });
    var statusHtml = "";
    if (jobEdges.length) {
      var run = jobEdges.some(function (e) { return e.status === "running"; });
      var rate = jobEdges.reduce(function (a, e) { return Math.max(a, e.rate || 0); }, 0);
      statusHtml = '<div class="ln-detail__status">' + statusBadge(run) +
        (run ? ' · <span class="mono">' + fmtRate(rate) + "</span> 条/秒" : "") + "</div>";
    }

    var colsHtml = (n.columns && n.columns.length)
      ? '<table class="ln-cols">' + n.columns.map(function (c) {
        return "<tr><td>" + UI.esc(c.name) + '</td><td class="muted mono">' + UI.esc(c.type) + "</td></tr>";
      }).join("") + "</table>"
      : '<p class="muted ln-detail__none">无字段信息</p>';

    function chips(ids) {
      if (!ids.length) return '<span class="muted ln-detail__none">—</span>';
      return ids.map(function (id) {
        var nn = nodeById(id);
        return '<button class="ln-chip" data-jump="' + UI.esc(id) + '">' + UI.esc(nn ? nn.name : id) + "</button>";
      }).join("");
    }

    var links = [];
    if (n.file) links.push(link("flink-sql.html?file=" + encodeURIComponent(n.file), "code", "在 Flink SQL 打开"));
    if (n.kind === "starrocks") links.push(link("bi-dataset.html?ds=" + encodeURIComponent(n.name), "table", "在 BI 查看"));
    if (n.kind === "bi") links.push(link("bi-builder.html", "layout", "打开 BI 看板"));
    if (n.kind === "mysql") links.push(link("mysql-config.html", "database", "查看 MySQL 业务库"));
    if (n.kind === "kafka-src" || n.kind === "kafka-sink") links.push(link("kafka-config.html", "server", "查看 Kafka Topic"));

    els.detail.innerHTML =
      '<div class="ln-detail__head">' +
        '<span class="ln-detail__icon ln-icon--' + n.layer.toLowerCase() + '">' + I(kindIcon(n.kind), 18) + "</span>" +
        '<div class="ln-detail__title"><div class="ln-detail__name mono">' + UI.esc(n.name) + "</div>" +
        '<div class="ln-detail__meta"><span class="tag ln-tag--' + n.layer.toLowerCase() + '">' + LAYER_LABEL[n.layer] + "</span> " +
        UI.esc(nodeSub(n)) + "</div></div></div>" +
      statusHtml +
      '<div class="ln-detail__sec"><h4>字段</h4>' + colsHtml + "</div>" +
      '<div class="ln-detail__sec"><h4>上游（' + ups.length + "）</h4>" + chips(ups) + "</div>" +
      '<div class="ln-detail__sec"><h4>下游（' + downs.length + "）</h4>" + chips(downs) + "</div>" +
      (links.length ? '<div class="ln-detail__sec ln-detail__links">' + links.join("") + "</div>" : "");

    els.detail.querySelectorAll("[data-jump]").forEach(function (b) {
      b.addEventListener("click", function () { select(b.dataset.jump); scrollToNode(b.dataset.jump); });
    });
  }

  function scrollToNode(id) {
    var p = layoutPos[id]; if (!p) return;
    els.canvas.scrollTo({ left: Math.max(0, p.x - 120), behavior: "smooth" });
  }

  /* ---------- 图例 / 横幅 ---------- */
  function renderLegend() {
    els.legend.innerHTML = LAYERS.map(function (L) {
      return '<span class="ln-legend__item"><span class="ln-legend__sw ln-sw--' + L.toLowerCase() + '"></span>' +
        LAYER_LABEL[L] + "</span>";
    }).join("") +
      '<span class="ln-legend__item"><span class="ln-legend__line"></span>运行中作业</span>';
  }

  function setBanner(kind) {
    var b = els.banner;
    if (kind === "offline") { b.hidden = false; b.textContent = "后端未启动 · 示例血缘"; b.className = "lineage-banner is-warn"; }
    else if (kind === "degraded") { b.hidden = false; b.textContent = "Flink 底座未就绪 · 作业状态未知"; b.className = "lineage-banner is-info"; }
    else { b.hidden = true; }
  }

  /* ---------- 启动 ---------- */
  window.LAYOUT.ready(function () {
    els = {
      canvas: document.getElementById("lnCanvas"),
      detail: document.getElementById("lnDetail"),
      legend: document.getElementById("lnLegend"),
      banner: document.getElementById("lnBanner"),
      refresh: document.getElementById("btnLnRefresh")
    };
    els.refresh.innerHTML = I("refresh", 15) + "刷新";
    renderLegend();
    renderDetail();

    els.refresh.addEventListener("click", function () { fetchData(true); });

    fetchData(false).then(function () {
      if (online) poll = setInterval(function () { fetchData(false); }, 3000);
    });
    window.addEventListener("beforeunload", function () { if (poll) clearInterval(poll); });
  });
})();
