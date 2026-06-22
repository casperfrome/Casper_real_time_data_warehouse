/* page-bi-builder.js —— BI 搭建（真实 StarRocks 聚合 / 后端不可达回退 mock）
   选 dwh 库表为数据集，拖维度/度量或选维度+度量+聚合 → 对 StarRocks 跑 GROUP BY
   聚合，手写 SVG 图表渲染真实结果；看板（图表配置列表）持久化到后端。
   闭合 ODS → Flink → StarRocks → BI 全链路最后一环。后端/StarRocks 不可达时回退 MOCK。 */
(function () {
  "use strict";

  var online = false;          // 真实表 + StarRocks 可达
  var tables = MOCK.datasets;  // 数据集列表（在线=真实表，离线=MOCK.datasets）
  var current = 0;             // 当前选中数据集下标
  var pendingType = "bar";     // 图表类型（segmented）
  var dashId = "dash_default", dashName = "实时大盘";

  // 离线兜底的预置图表（与旧版一致）
  var charts = [
    { type: "bar", title: "各城市 GMV（万元）" },
    { type: "line", title: "GMV 实时趋势" },
    { type: "pie", title: "支付状态占比" }
  ];

  var _MEASURE = /^(BIGINT|INT|SMALLINT|TINYINT|DECIMAL|DOUBLE|FLOAT|NUMERIC|LARGEINT)/i;
  function roleOf(type) { return _MEASURE.test(type || "") ? "度量" : "维度"; }
  function typeName(t) { return t === "line" ? "折线图" : t === "pie" ? "饼图" : "柱状图"; }

  /* ---------- 载入：真实表 + 已存看板 ---------- */
  function load() {
    return API.get("/flink/starrocks/tables").then(function (res) {
      var list = (res.tables || []).map(function (t) {
        return {
          name: t.name, layer: t.layer, rows: t.rows || 0, real: true,
          fields: (t.columns || []).map(function (c) { return { name: c.name, type: c.type, role: roleOf(c.type) }; })
        };
      });
      if (list.length) { tables = list; online = true; }
    }).catch(function () { online = false; /* 回退 MOCK.datasets */ });
  }

  function loadDashboard() {
    return API.get("/flink/dashboards").then(function (list) {
      var dash = (list || []).filter(function (d) { return d.id === dashId; })[0] || (list || [])[0];
      if (dash) {
        dashId = dash.id || dashId;
        dashName = dash.name || dashName;
        if (dash.charts && dash.charts.length) charts = dash.charts.map(function (c) { return Object.assign({}, c); });
      }
    }).catch(function () { /* 保留预置图表 */ });
  }

  function dataset() { return tables[current] || tables[0] || { name: "", fields: [] }; }

  /* ---------- 聚合取数 ---------- */
  function fetchChart(c) {
    if (!online || !c.table) return;
    c._state = "loading";
    var qs = "?table=" + encodeURIComponent(c.table) +
      "&dimension=" + encodeURIComponent(c.dimension) +
      "&measure=" + encodeURIComponent(c.measure) +
      "&agg=" + encodeURIComponent(c.agg) + "&limit=12";
    API.get("/flink/starrocks/aggregate" + qs).then(function (res) {
      c._rows = res.rows || []; c._state = "ok"; renderCanvas();
    }).catch(function (err) {
      c._rows = []; c._state = "error"; c._err = (err && err.detail) || "查询失败"; renderCanvas();
    });
  }

  function refreshAll() {
    if (!online) { UI.toast("已刷新看板（mock）", "info"); return; }
    charts.forEach(function (c) { if (c.table) { c._rows = undefined; c._state = "loading"; } });
    renderCanvas();
    charts.forEach(fetchChart);
    UI.toast("已从 StarRocks 刷新 " + charts.filter(function (c) { return c.table; }).length + " 个图表", "success");
  }

  /* ---------- 渲染 ---------- */
  function mockChartSvg(type) {
    if (type === "line") return UI.svgLine(MOCK.charts.gmvTrend, { height: 180 });
    if (type === "pie") return '<div class="row" style="gap:var(--sp-4);align-items:center">' +
      UI.svgPie(MOCK.charts.payShare, { size: 150 }) + UI.legend(MOCK.charts.payShare) + "</div>";
    return UI.svgBar(MOCK.charts.gmvByCity, { height: 180 });
  }

  function muted(t) { return '<div class="muted" style="padding:var(--sp-4)">' + t + "</div>"; }

  function chartBody(c) {
    if (!c.table) return mockChartSvg(c.type);          // 离线 / 预置图表
    if (c._state === "loading" || c._rows === undefined) return muted("加载中…");
    if (c._state === "error") return muted("查询失败：" + UI.esc(c._err || ""));
    var rows = c._rows || [];
    if (!rows.length) return muted("暂无数据（运行对应 Flink 作业后产出）");
    if (c.type === "line") return UI.svgLine([{ points: rows.map(function (r) { return r.value; }) }], { height: 180 });
    if (c.type === "pie") return '<div class="row" style="gap:var(--sp-4);align-items:center">' +
      UI.svgPie(rows, { size: 150 }) + UI.legend(rows) + "</div>";
    return UI.svgBar(rows, { height: 180 });
  }

  function renderCanvas() {
    var host = document.getElementById("canvas");
    host.innerHTML = charts.map(function (c, i) {
      return '<div class="chart-card">' +
        '<div class="chart-card__title">' + UI.icon("chart", 15) + UI.esc(c.title || typeName(c.type)) +
        (c.table ? '<span class="badge badge--green" style="margin-left:8px">实时</span>' : "") +
        '<button class="btn btn--icon btn--ghost" data-del="' + i + '" style="margin-left:auto">' + UI.icon("trash", 15) + "</button></div>" +
        chartBody(c) + "</div>";
    }).join("") +
      '<div class="chart-card placeholder" id="dropZone">' + UI.icon("plus", 24) +
      '<div style="margin-top:8px">拖拽维度 / 度量到此处，或在右侧选好后点「添加到画布」</div></div>';

    host.querySelectorAll("[data-del]").forEach(function (b) {
      b.addEventListener("click", function () { charts.splice(+b.dataset.del, 1); renderCanvas(); });
    });
    bindDrop();
  }

  function autoTitle(spec) {
    var m = spec.measure === "*" ? "行数" : spec.measure;
    return spec.agg + "(" + m + ") · 按" + spec.dimension;
  }

  function addChart(spec) {
    charts.push(spec);
    renderCanvas();
    fetchChart(spec);
  }

  // 用拖入的字段即时建图：度量字段→当前维度分组；维度字段→当前度量
  function quickAddFromField(name, role) {
    if (!online) {
      charts.push({ type: pendingType, title: name + " · " + typeName(pendingType) });
      renderCanvas();
      UI.toast("已用「" + name + "」生成" + typeName(pendingType) + "（mock）", "success");
      return;
    }
    var ds = dataset();
    var spec;
    if (role === "度量") {
      var dim = document.getElementById("dimPicker").value;
      spec = { table: ds.name, dimension: dim, measure: name, agg: "SUM", type: pendingType };
    } else {
      var meas = document.getElementById("measurePicker").value;
      spec = { table: ds.name, dimension: name, measure: meas, agg: meas === "*" ? "COUNT" : document.getElementById("aggPicker").value, type: pendingType };
    }
    spec.title = autoTitle(spec);
    addChart(spec);
    UI.toast("已用「" + name + "」生成" + typeName(pendingType), "success");
  }

  function bindDrop() {
    var zone = document.getElementById("dropZone");
    if (!zone) return;
    zone.addEventListener("dragover", function (e) { e.preventDefault(); zone.classList.add("dragover"); });
    zone.addEventListener("dragleave", function () { zone.classList.remove("dragover"); });
    zone.addEventListener("drop", function (e) {
      e.preventDefault(); zone.classList.remove("dragover");
      var p = {};
      try { p = JSON.parse(e.dataTransfer.getData("text/plain") || "{}"); } catch (_) { p = {}; }
      quickAddFromField(p.name || "字段", p.role || "维度");
    });
  }

  /* ---------- 左侧字段面板 + 右侧选择器 ---------- */
  function renderFields() {
    var ds = dataset();
    var dims = [], meas = [];
    (ds.fields || []).forEach(function (f) { (f.role === "度量" ? meas : dims).push(f); });
    function pill(f) {
      return '<div class="drag-field" draggable="true" data-field="' + UI.esc(f.name) + '" data-role="' + f.role + '">' +
        UI.icon(f.role === "度量" ? "activity" : "columns", 15) + UI.esc(f.name) + "</div>";
    }
    document.getElementById("dimList").innerHTML = dims.map(pill).join("") || '<div class="muted">无</div>';
    document.getElementById("meaList").innerHTML = meas.map(pill).join("") || '<div class="muted">无</div>';
    document.querySelectorAll(".drag-field").forEach(function (el) {
      el.addEventListener("dragstart", function (e) {
        e.dataTransfer.setData("text/plain", JSON.stringify({ name: el.dataset.field, role: el.dataset.role }));
        el.classList.add("dragging");
      });
      el.addEventListener("dragend", function () { el.classList.remove("dragging"); });
    });

    // 维度选择器列全部字段（任意列可分组）；度量选择器列数值列 + 计数
    var dimPicker = document.getElementById("dimPicker");
    var meaPicker = document.getElementById("measurePicker");
    dimPicker.innerHTML = (ds.fields || []).map(function (f) { return '<option>' + UI.esc(f.name) + "</option>"; }).join("");
    meaPicker.innerHTML = '<option value="*">* （计数行数）</option>' +
      meas.map(function (f) { return '<option>' + UI.esc(f.name) + "</option>"; }).join("");
    if (dims[0]) dimPicker.value = dims[0].name;
    if (meas[0]) meaPicker.value = meas[0].name;
  }

  function renderPalette() {
    document.getElementById("paletteRow").innerHTML = UI.palette.slice(0, 5).map(function (c) {
      return '<span style="width:22px;height:22px;border-radius:6px;background:' + c + '"></span>';
    }).join("");
  }

  function renderDsPicker() {
    document.getElementById("dsPicker").innerHTML = tables.map(function (d) {
      return "<option>" + UI.esc(d.name) + "</option>";
    }).join("");
    document.getElementById("dsPicker").selectedIndex = current;
  }

  /* ---------- 保存 ---------- */
  function stripRuntime(c) {
    var o = { type: c.type, title: c.title };
    if (c.table) { o.table = c.table; o.dimension = c.dimension; o.measure = c.measure; o.agg = c.agg; }
    return o;
  }

  function saveDashboard() {
    if (!online) { UI.toast("看板已保存 · " + charts.length + " 个图表（mock）", "info"); return; }
    var payload = [{ id: dashId, name: dashName, charts: charts.map(stripRuntime) }];
    API.put("/flink/dashboards", payload).then(function () {
      UI.toast("看板已保存 · " + charts.length + " 个图表（StarRocks 实时）", "success");
    }).catch(function (err) { UI.toast("保存失败：" + ((err && err.detail) || ""), "error"); });
  }

  /* ---------- 入口 ---------- */
  window.LAYOUT.ready(function () {
    load().then(function () { if (online) return loadDashboard(); }).then(function () {
      // 支持深链 ?ds=<表名> 预选数据集
      var ds = new URLSearchParams(location.search).get("ds");
      if (ds) { var i = tables.findIndex(function (t) { return t.name === ds; }); if (i >= 0) current = i; }
      renderDsPicker();
      renderFields();
      renderPalette();
      renderCanvas();
      if (online) charts.forEach(fetchChart);
      else UI.toast("StarRocks 不可达，展示本地 mock 看板", "info");
    });

    document.getElementById("dsPicker").addEventListener("change", function (e) {
      current = e.target.selectedIndex; renderFields();
    });
    document.getElementById("chartType").addEventListener("change", function (e) { pendingType = e.detail.value; });

    document.getElementById("btnAddChart").addEventListener("click", function () {
      if (!online) {
        var t = document.getElementById("chartTitle").value || typeName(pendingType);
        charts.push({ type: pendingType, title: t });
        renderCanvas();
        UI.toast("已添加" + typeName(pendingType) + "到画布（mock）", "success");
        return;
      }
      var measure = document.getElementById("measurePicker").value;
      var spec = {
        table: dataset().name,
        dimension: document.getElementById("dimPicker").value,
        measure: measure,
        agg: measure === "*" ? "COUNT" : document.getElementById("aggPicker").value,
        type: pendingType
      };
      if (!spec.dimension) { UI.toast("请选择维度", "error"); return; }
      spec.title = document.getElementById("chartTitle").value || autoTitle(spec);
      addChart(spec);
      UI.toast("已添加" + typeName(pendingType) + "到画布", "success");
    });

    document.getElementById("btnRefresh").addEventListener("click", refreshAll);
    document.getElementById("btnSave").addEventListener("click", saveDashboard);
    document.getElementById("btnPreview").addEventListener("click", function () { UI.toast("打开看板预览（mock）", "info"); });
  });
})();
