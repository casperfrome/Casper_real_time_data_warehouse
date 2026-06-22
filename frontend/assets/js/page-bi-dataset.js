/* page-bi-dataset.js —— BI 数据集（真实 StarRocks 产出 / 后端不可达回退 mock）
   接 /api/flink/starrocks：列出 Flink 写出的 dwh 库表（ADS/DWS/DWD），字段与样例。
   闭合 ODS → Flink → StarRocks → BI 全链路。StarRocks 不可达时回退 MOCK.datasets。 */
(function () {
  "use strict";
  var datasets = MOCK.datasets;   // 默认 mock，载入成功后替换
  var online = false;
  var sel = 0;

  var _MEASURE = /^(BIGINT|INT|SMALLINT|TINYINT|DECIMAL|DOUBLE|FLOAT|NUMERIC|LARGEINT)/i;
  function roleOf(type) { return _MEASURE.test(type || "") ? "度量" : "维度"; }

  function load() {
    return API.get("/flink/starrocks/tables").then(function (res) {
      var list = (res.tables || []).map(function (t) {
        return {
          name: t.name, layer: t.layer, rows: (t.rows || 0).toLocaleString(), real: true,
          fields: (t.columns || []).map(function (c) { return { name: c.name, type: c.type, role: roleOf(c.type) }; }),
          sample: null
        };
      });
      if (list.length) { datasets = list; online = true; }
    }).catch(function () { online = false; /* 回退 MOCK.datasets */ });
  }

  function renderList() {
    var host = document.getElementById("dsList");
    host.innerHTML = datasets.map(function (d, i) {
      return '<div class="ds-item' + (i === sel ? " active" : "") + '" data-i="' + i + '">' +
        UI.icon("table", 18) +
        '<div><div class="ds-item__name">' + UI.esc(d.name) + "</div>" +
        '<div class="ds-item__meta">' + d.fields.length + " 字段 · " + d.rows + " 行</div></div>" +
        '<span class="tag layer-' + String(d.layer).toLowerCase() + '" style="margin-left:auto">' + d.layer + "</span>" +
        "</div>";
    }).join("");
    host.querySelectorAll(".ds-item").forEach(function (it) {
      it.addEventListener("click", function () { sel = +it.dataset.i; renderList(); renderDetail(); });
    });
  }

  function sampleTable(d) {
    if (d.real && d.sample == null) {
      return '<div class="muted" style="padding:var(--sp-3)">加载样例数据中…</div>';
    }
    var rows = (d.sample || []).map(function (r) {
      return "<tr>" + d.fields.map(function (f) {
        var v = Array.isArray(r) ? r[d.fields.indexOf(f)] : r[f.name];
        return "<td class='mono'>" + UI.esc(v == null ? "" : String(v)) + "</td>";
      }).join("") + "</tr>";
    }).join("");
    var head = "<tr>" + d.fields.map(function (f) { return "<th>" + UI.esc(f.name) + "</th>"; }).join("") + "</tr>";
    var bodyRows = rows || ("<tr><td class='muted' colspan='" + d.fields.length + "'>暂无数据（运行对应 Flink 作业后产出）</td></tr>");
    return '<div class="table-wrap"><table class="table"><thead>' + head + "</thead><tbody>" + bodyRows + "</tbody></table></div>";
  }

  function fetchSample(d) {
    if (!d.real || d.sample != null) return;
    API.get("/flink/starrocks/tables/" + encodeURIComponent(d.name) + "/rows?limit=20").then(function (res) {
      d.sample = (res.rows || []).map(function (row) {
        return d.fields.map(function (f) { return row[f.name]; });
      });
      renderDetail();
    }).catch(function () { d.sample = []; renderDetail(); });
  }

  function renderDetail() {
    var d = datasets[sel];
    if (!d) return;
    var fields = d.fields.map(function (f) {
      return '<span class="field-pill">' + UI.esc(f.name) +
        '<span class="role">' + f.type + " · " + f.role + "</span></span>";
    }).join("");
    document.getElementById("dsDetail").innerHTML =
      '<div class="card__head"><h3 class="card__title">' + UI.esc(d.name) + "</h3>" +
      '<span class="tag layer-' + String(d.layer).toLowerCase() + '">' + d.layer + "</span>" +
      (d.real ? '<span class="badge badge--green" style="margin-left:8px">StarRocks 实时</span>' : "") +
      '<div class="card__actions">' +
        '<button class="btn btn--sm" id="btnPreview">预览数据</button>' +
        '<button class="btn btn--primary btn--sm" id="btnToBuilder">用于看板</button>' +
      "</div></div>" +
      '<div class="card__body">' +
        '<div class="field__label">字段（' + d.fields.length + "）</div>" +
        '<div style="margin-bottom:var(--sp-4)">' + fields + "</div>" +
        '<div class="field__label">样例数据</div>' +
        sampleTable(d) +
      "</div>";
    document.getElementById("btnPreview").addEventListener("click", function () {
      if (d.real) { d.sample = null; renderDetail(); fetchSample(d); UI.toast("已从 StarRocks 拉取 " + d.name + " 样例", "success"); }
      else { UI.toast("已拉取 " + d.name + " 样例数据（mock）", "success"); }
    });
    document.getElementById("btnToBuilder").addEventListener("click", function () { location.href = "bi-builder.html"; });
    if (d.real && d.sample == null) fetchSample(d);
  }

  window.LAYOUT.ready(function () {
    load().then(function () {
      // 支持 Flink「在 BI 查看」深链：?ds=<sink 表名>
      var ds = new URLSearchParams(location.search).get("ds");
      if (ds) { var i = datasets.findIndex(function (d) { return d.name === ds; }); if (i >= 0) sel = i; }
      renderList();
      renderDetail();
      if (!online) UI.toast("StarRocks 不可达，展示本地 mock 数据集", "info");
    });
    document.getElementById("btnNewDs").addEventListener("click", function () {
      UI.drawer({
        title: "新建数据集",
        body:
          '<div class="field"><label class="field__label">数据集名称</label><input class="input mono" placeholder="ads_xxx"></div>' +
          '<div class="field"><label class="field__label">StarRocks 表</label><select class="select">' +
            datasets.map(function (d) { return "<option>" + UI.esc(d.name) + "</option>"; }).join("") + "</select></div>" +
          '<div class="field"><label class="field__label">刷新方式</label><div class="segmented"><button class="segmented__opt active" data-value="实时">实时</button><button class="segmented__opt" data-value="定时">定时</button></div></div>',
        actions: [{ label: "取消" }, { label: "创建", primary: true, onClick: function () { UI.toast("数据集已创建（mock）", "success"); } }]
      });
    });
  });
})();
