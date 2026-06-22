/* page-overview.js —— 链路总览仪表盘 */
(function () {
  "use strict";
  var I = function (n, s) { return window.UI.icon(n, s); };
  var layerBox = { src: "box-bi", kafka: "box-ods", flink: "box-dwd", sr: "box-dws", superset: "box-bi" };
  var kpiOverride = {};       // key -> { value, delta }
  var liveStatus = {};        // pipeline 节点 id -> status
  var liveJobs = null;        // 真实 Flink 作业（替换最近作业 mock）

  function renderKpis() {
    var host = document.getElementById("kpiGrid");
    host.innerHTML = MOCK.kpis.map(function (k) {
      var o = kpiOverride[k.key] || {};
      return '<div class="card kpi">' +
        '<div class="kpi__label">' + I(k.icon, 15) + k.label + "</div>" +
        '<div class="kpi__value">' + (o.value != null ? o.value : k.value) + "</div>" +
        '<div class="kpi__delta ' + (k.up ? "up" : "down") + '">' + UI.esc(o.delta != null ? o.delta : k.delta) + "</div>" +
        "</div>";
    }).join("");
  }

  function statusBadge(s) {
    if (s === "running") return '<span class="status-dot green"></span> 运行';
    if (s === "stopped") return '<span class="status-dot red"></span> 停止';
    return '<span class="status-dot gray"></span> 空闲';
  }

  function renderPipeline() {
    var host = document.getElementById("pipeline");
    var html = "";
    MOCK.pipeline.forEach(function (n, i) {
      if (i > 0) html += '<div class="pconn" style="animation-delay:' + (i * .3) + 's"></div>';
      var st = liveStatus[n.id] || n.status;
      html += '<div class="pnode">' +
        '<div class="pnode__icon ' + (layerBox[n.id] || "box-ods") + '">' + I(n.icon, 22) + "</div>" +
        '<div class="pnode__title">' + UI.esc(n.title) + "</div>" +
        '<div class="pnode__sub">' + UI.esc(n.sub) + "</div>" +
        '<div class="pnode__status">' + statusBadge(st) + "</div>" +
        "</div>";
    });
    host.innerHTML = html;
  }

  function renderJobs() {
    var body = document.getElementById("jobsBody");
    var list = liveJobs || MOCK.recentJobs;
    body.innerHTML = list.map(function (j) {
      var cls = "layer-" + String(j.layer || "DWD").toLowerCase();
      return "<tr><td class='mono'>" + UI.esc(j.name) + "</td>" +
        "<td><span class='tag " + cls + "'>" + (j.layer || "DWD") + "</span></td>" +
        "<td>" + statusBadge(j.status) + "</td>" +
        "<td class='mono'>" + j.qps + "</td>" +
        "<td class='muted mono'>" + j.ts + "</td></tr>";
    }).join("");
  }

  function renderAlerts() {
    var host = document.getElementById("alertList");
    var map = { error: ["red", "alert"], warn: ["orange", "alert"], info: ["blue", "activity"] };
    host.innerHTML = MOCK.alerts.map(function (a) {
      var m = map[a.level] || map.info;
      return '<div class="alert-row">' +
        '<span class="badge badge--' + m[0] + '">' + I(m[1], 13) + a.level + "</span>" +
        '<span class="alert-row__text">' + UI.esc(a.text) + "</span>" +
        '<span class="alert-row__ts">' + a.ts + "</span></div>";
    }).join("");
  }

  function nowStr() { return new Date().toLocaleTimeString("zh-CN", { hour12: false }); }

  function liveUpdate() {
    return Promise.all([
      API.get("/topics"),
      API.get("/integration/metrics"),
      API.get("/mock-stream/metrics"),
      API.get("/flink/metrics").catch(function () { return []; })   // 后端无 flink 路由时不拖垮总览
    ]).then(function (r) {
      var topics = r[0].topics, tasks = r[1], stream = r[2], flink = r[3] || [];
      var totalRate = topics.reduce(function (a, t) { return a + (t.rate || 0); }, 0);
      var runningTasks = tasks.filter(function (t) { return t.status === "running"; }).length;
      var srcActive = stream.running || runningTasks > 0;

      kpiOverride.topics = { value: topics.length, delta: totalRate > 0 ? "实时 " + totalRate.toFixed(0) + " 条/秒" : "空闲" };
      kpiOverride.sources = { value: runningTasks + (stream.running ? 1 : 0), delta: "运行中采集" };
      liveStatus.src = srcActive ? "running" : "idle";
      liveStatus.kafka = totalRate > 0 ? "running" : "idle";

      // Flink 联动：作业数/状态、拓扑 Flink·StarRocks·Superset 节点、最近作业表
      var flinkRunning = flink.filter(function (j) { return j.status === "running"; }).length;
      var adsRunning = flink.some(function (j) { return j.status === "running" && (j.layer === "ADS" || j.layer === "DWS"); });
      kpiOverride.jobs = { value: flink.length, delta: flinkRunning + " 运行 / " + (flink.length - flinkRunning) + " 停止" };
      liveStatus.flink = flinkRunning > 0 ? "running" : "idle";
      liveStatus.sr = flinkRunning > 0 ? "running" : "idle";
      liveStatus.superset = adsRunning ? "running" : "idle";
      liveJobs = flink.length ? flink.map(function (j) {
        return { name: j.name, layer: j.layer || "DWD",
          status: j.status === "running" ? "running" : "stopped",
          qps: j.status === "running" ? String(j.rate || 0) : "—", ts: nowStr() };
      }) : null;

      renderKpis();
      renderPipeline();
      renderJobs();
    });
  }

  window.LAYOUT.ready(function () {
    renderKpis();
    renderPipeline();
    renderJobs();
    renderAlerts();

    var poll = null;
    liveUpdate().then(function () {
      poll = setInterval(function () { liveUpdate().catch(function () {}); }, 3000);
    }).catch(function () { /* 后端不可达：保持 MOCK 展示 */ });

    document.getElementById("btnRefresh").addEventListener("click", function () {
      liveUpdate().then(function () { UI.toast("已刷新链路状态", "success"); })
        .catch(function () { UI.toast("后端未启动，展示静态数据", "error"); });
    });
  });
})();
