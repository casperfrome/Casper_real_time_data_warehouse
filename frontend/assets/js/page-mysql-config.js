/* page-mysql-config.js —— MySQL 配置（接 FastAPI 后端）
   连接管理：真实测试 / 新建 / 编辑 / 删除（落 state.json）。
   数据浏览：连接 → 库 → 表 → 行，支持新增 / 编辑 / 删除行（按主键定位）。
   后端不可达时连接列表回退 MOCK.mysql（只读展示），数据浏览不可用。 */
(function () {
  "use strict";

  var conns = [];          // 已配置连接（后端来）
  var offline = false;

  /* 数据浏览状态 */
  var view = { connId: "", db: "", table: "", limit: 50, offset: 0,
               columns: [], pk: [], rows: [], total: 0 };

  function $(id) { return document.getElementById(id); }

  /* ============================================================
     连接列表
     ============================================================ */
  function statusBadge(s) {
    if (s === "ok") return '<span class="badge badge--green"><span class="dot"></span>正常</span>';
    if (s === "fail") return '<span class="badge badge--red"><span class="dot"></span>失败</span>';
    return '<span class="badge badge--gray"><span class="dot"></span>未测试</span>';
  }

  function renderConns() {
    var body = $("connBody");
    if (!conns.length) {
      body.innerHTML = '<tr><td colspan="6" class="muted" style="text-align:center;padding:var(--sp-4)">暂无连接，请在上方新建</td></tr>';
      return;
    }
    body.innerHTML = conns.map(function (c, i) {
      return "<tr>" +
        "<td class='mono'>" + UI.esc(c.name) + "</td>" +
        "<td class='mono muted'>" + UI.esc(c.host) + ":" + c.port + "</td>" +
        "<td>" + UI.esc(c.db || "—") + "</td>" +
        "<td>" + (c.cdc ? '<span class="badge badge--blue">CDC</span>' : '<span class="muted">—</span>') + "</td>" +
        "<td>" + statusBadge(c._status) + "</td>" +
        "<td class='col-actions'>" +
          (offline ? "" :
            '<button class="btn btn--icon btn--ghost" data-test="' + i + '" title="测试">' + UI.icon("refresh", 16) + "</button>" +
            '<button class="btn btn--icon btn--ghost" data-edit="' + i + '" title="编辑">' + UI.icon("edit", 16) + "</button>" +
            '<button class="btn btn--icon btn--ghost" data-del="' + i + '" title="删除">' + UI.icon("trash", 16) + "</button>") +
        "</td></tr>";
    }).join("");

    body.querySelectorAll("[data-test]").forEach(function (b) {
      b.addEventListener("click", function () { testSaved(conns[+b.dataset.test], b); });
    });
    body.querySelectorAll("[data-edit]").forEach(function (b) {
      b.addEventListener("click", function () { loadIntoForm(conns[+b.dataset.edit]); });
    });
    body.querySelectorAll("[data-del]").forEach(function (b) {
      b.addEventListener("click", function () { delConn(conns[+b.dataset.del]); });
    });
  }

  function loadConns(selectId) {
    return API.get("/mysql/connections").then(function (list) {
      offline = false;
      conns = list || [];
      renderConns();
      fillConnSelect(selectId);
    }).catch(function () {
      offline = true;
      conns = (MOCK.mysql || []).map(function (m) { return { id: "", name: m.name, host: m.host, port: m.port, db: m.db, user: m.user, cdc: m.cdc, _status: "" }; });
      renderConns();
      UI.toast("后端未启动，连接列表为只读 mock", "error");
    });
  }

  /* ============================================================
     表单：新建 / 编辑 / 测试 / 保存
     ============================================================ */
  function formValues() {
    return {
      id: $("mId").value,
      name: $("mName").value.trim() || "new_conn",
      host: $("mHost").value.trim() || "127.0.0.1",
      port: +$("mPort").value || 13306,
      db: $("mDb").value.trim(),
      user: $("mUser").value.trim() || "root",
      password: $("mPass").value,
      cdc: $("mCdc").checked
    };
  }

  function resetForm() {
    $("mId").value = ""; $("mName").value = ""; $("mDb").value = "";
    $("mHost").value = "127.0.0.1"; $("mPort").value = "13306";
    $("mUser").value = "root"; $("mPass").value = ""; $("mPass").placeholder = "••••••";
    $("mCdc").checked = true;
    $("formTitle").textContent = "新建连接";
    $("btnReset").hidden = true; $("passHint").hidden = true;
  }

  function loadIntoForm(c) {
    $("mId").value = c.id; $("mName").value = c.name; $("mDb").value = c.db || "";
    $("mHost").value = c.host; $("mPort").value = c.port;
    $("mUser").value = c.user; $("mPass").value = ""; $("mPass").placeholder = "保持不变";
    $("mCdc").checked = !!c.cdc;
    $("formTitle").textContent = "编辑连接 · " + c.name;
    $("btnReset").hidden = false; $("passHint").hidden = false;
    window.scrollTo({ top: 0, behavior: "smooth" });
  }

  function testAdhoc(btn) {
    var v = formValues();
    btn.disabled = true; var label = btn.textContent; btn.textContent = "测试中…";
    API.post("/mysql/test", v)
      .then(function (r) { UI.toast("连接成功 · " + r.version + " · " + r.latency_ms + "ms", "success"); })
      .catch(function (e) { UI.toast("连接失败：" + msgOf(e), "error"); })
      .then(function () { btn.disabled = false; btn.textContent = label; });
  }

  function testSaved(c, btn) {
    if (!c.id) { UI.toast("mock 连接无法测试", "info"); return; }
    if (btn) btn.disabled = true;
    API.post("/mysql/connections/" + c.id + "/test")
      .then(function (r) { c._status = "ok"; renderConns(); UI.toast(c.name + " 连接成功 · " + r.version + " · " + r.latency_ms + "ms", "success"); })
      .catch(function (e) { c._status = "fail"; renderConns(); UI.toast(c.name + " 连接失败：" + msgOf(e), "error"); });
  }

  function saveConn() {
    if (offline) { UI.toast("后端未启动，无法保存", "error"); return; }
    var v = formValues();
    var p = v.id
      ? API.put("/mysql/connections/" + v.id, v)
      : API.post("/mysql/connections", v);
    p.then(function (saved) {
      UI.toast((v.id ? "已更新连接「" : "已保存连接「") + saved.name + "」", "success");
      resetForm();
      return loadConns(saved.id);
    }).catch(function (e) { UI.toast("保存失败：" + msgOf(e), "error"); });
  }

  function delConn(c) {
    if (!c.id) { UI.toast("mock 连接无法删除", "info"); return; }
    UI.confirm({ title: "删除连接", message: "确定删除连接「" + c.name + "」？", danger: true, okText: "删除",
      onOk: function () {
        API.del("/mysql/connections/" + c.id)
          .then(function () { UI.toast("已删除", "info"); return loadConns(); })
          .catch(function (e) { UI.toast("删除失败：" + msgOf(e), "error"); });
      } });
  }

  /* ============================================================
     数据浏览：连接 → 库 → 表 → 行
     ============================================================ */
  function fillConnSelect(selectId) {
    var sel = $("bConn");
    var real = conns.filter(function (c) { return c.id; });
    sel.innerHTML = '<option value="">选择连接…</option>' + real.map(function (c) {
      return '<option value="' + c.id + '">' + UI.esc(c.name) + " (" + UI.esc(c.host) + ":" + c.port + ")</option>";
    }).join("");
    if (selectId && real.some(function (c) { return c.id === selectId; })) {
      sel.value = selectId; onConnChange();
    }
  }

  function resetBrowser(level) {
    // level: 'db' 清表+行；'table' 清行
    if (level === "conn") { $("bDb").innerHTML = '<option value="">—</option>'; view.db = ""; }
    $("bTable").innerHTML = '<option value="">—</option>'; view.table = "";
    clearRows("选择连接、库、表后浏览数据");
  }

  function onConnChange() {
    view.connId = $("bConn").value;
    resetBrowser("conn");
    if (!view.connId) return;
    API.get("/mysql/connections/" + view.connId + "/databases").then(function (r) {
      var c = conns.filter(function (x) { return x.id === view.connId; })[0];
      $("bDb").innerHTML = '<option value="">选择数据库…</option>' + (r.databases || []).map(function (d) {
        return '<option value="' + UI.esc(d) + '">' + UI.esc(d) + "</option>";
      }).join("");
      if (c && c.db && (r.databases || []).indexOf(c.db) >= 0) { $("bDb").value = c.db; onDbChange(); }
    }).catch(function (e) { UI.toast("读取数据库失败：" + msgOf(e), "error"); });
  }

  function onDbChange() {
    view.db = $("bDb").value;
    $("bTable").innerHTML = '<option value="">—</option>'; view.table = "";
    clearRows("选择表后浏览数据");
    if (!view.db) return;
    API.get("/mysql/connections/" + view.connId + "/tables?db_name=" + encodeURIComponent(view.db)).then(function (r) {
      $("bTable").innerHTML = '<option value="">选择表…</option>' + (r.tables || []).map(function (t) {
        return '<option value="' + UI.esc(t) + '">' + UI.esc(t) + "</option>";
      }).join("");
    }).catch(function (e) { UI.toast("读取表失败：" + msgOf(e), "error"); });
  }

  function onTableChange() {
    view.table = $("bTable").value;
    view.offset = 0;
    if (!view.table) { clearRows("选择表后浏览数据"); return; }
    loadRows();
  }

  function loadRows() {
    var q = "?db_name=" + encodeURIComponent(view.db) + "&table=" + encodeURIComponent(view.table) +
      "&limit=" + view.limit + "&offset=" + view.offset;
    API.get("/mysql/connections/" + view.connId + "/rows" + q).then(function (r) {
      view.columns = r.columns || []; view.pk = r.pk || [];
      view.rows = r.rows || []; view.total = r.total || 0;
      renderRows();
      $("btnAddRow").disabled = false;
    }).catch(function (e) { UI.toast("查询失败：" + msgOf(e), "error"); clearRows("查询失败"); });
  }

  function clearRows(msg) {
    $("rowsHead").innerHTML = ""; $("rowsBody").innerHTML = "";
    $("rowsInfo").textContent = msg || "";
    $("pager").hidden = true; $("btnAddRow").disabled = true;
  }

  function fmt(v) {
    if (v === null || v === undefined) return '<span class="muted">NULL</span>';
    return UI.esc(String(v));
  }

  function renderRows() {
    var cols = view.columns, hasPk = view.pk.length > 0;
    $("rowsHead").innerHTML = "<tr>" + cols.map(function (c) {
      return "<th>" + UI.esc(c.name) + (c.pk ? ' <span class="badge badge--blue">PK</span>' : "") + "</th>";
    }).join("") + '<th class="col-actions">操作</th></tr>';

    if (!view.rows.length) {
      $("rowsBody").innerHTML = '<tr><td colspan="' + (cols.length + 1) + '" class="muted" style="text-align:center;padding:var(--sp-4)">空表</td></tr>';
    } else {
      $("rowsBody").innerHTML = view.rows.map(function (row, i) {
        return "<tr>" + cols.map(function (c) { return "<td class='mono'>" + fmt(row[c.name]) + "</td>"; }).join("") +
          "<td class='col-actions'>" +
            (hasPk
              ? '<button class="btn btn--icon btn--ghost" data-edit="' + i + '" title="编辑">' + UI.icon("edit", 16) + "</button>" +
                '<button class="btn btn--icon btn--ghost" data-del="' + i + '" title="删除">' + UI.icon("trash", 16) + "</button>"
              : '<span class="muted" title="该表无主键，不能编辑/删除">—</span>') +
          "</td></tr>";
      }).join("");
      $("rowsBody").querySelectorAll("[data-edit]").forEach(function (b) {
        b.addEventListener("click", function () { rowDrawer("edit", view.rows[+b.dataset.edit]); });
      });
      $("rowsBody").querySelectorAll("[data-del]").forEach(function (b) {
        b.addEventListener("click", function () { delRow(view.rows[+b.dataset.del]); });
      });
    }

    var from = view.total ? view.offset + 1 : 0;
    var to = Math.min(view.offset + view.limit, view.total);
    $("rowsInfo").textContent = view.db + "." + view.table + " · 共 " + view.total + " 行" + (hasPk ? "" : "（无主键，只读）");
    $("pageInfo").textContent = from + "–" + to + " / " + view.total;
    $("pager").hidden = view.total <= view.limit;
    $("btnPrev").disabled = view.offset <= 0;
    $("btnNext").disabled = to >= view.total;
  }

  function pkOf(row) {
    var pk = {};
    view.pk.forEach(function (k) { pk[k] = row[k]; });
    return pk;
  }

  function rowDrawer(mode, row) {
    var cols = view.columns;
    var bodyHtml = '<div class="grid">' + cols.map(function (c) {
      var val = row ? (row[c.name] === null || row[c.name] === undefined ? "" : String(row[c.name])) : "";
      var hint = [c.type, c.pk ? "PK" : "", c.auto ? "自增" : "", c.nullable ? "可空" : "NOT NULL"].filter(Boolean).join(" · ");
      return '<div class="field"><label class="field__label">' + UI.esc(c.name) +
        '</label><input class="input mono" data-col="' + UI.esc(c.name) + '" value="' + UI.esc(val) + '">' +
        '<span class="field__hint">' + UI.esc(hint) + "</span></div>";
    }).join("") + "</div>";

    UI.drawer({
      title: mode === "edit" ? "编辑行 · " + view.table : "新增行 · " + view.table,
      body: bodyHtml,
      actions: [
        { label: "取消" },
        { label: mode === "edit" ? "保存修改" : "插入", primary: true, onClick: function (d) {
          var values = {};
          d.querySelectorAll("[data-col]").forEach(function (inp) {
            var col = view.columns.filter(function (c) { return c.name === inp.dataset.col; })[0];
            var raw = inp.value;
            if (mode === "add") {
              if (raw === "") return;          // 新增时空值交给默认/自增
              values[inp.dataset.col] = raw;
            } else {
              if (col && col.pk) return;        // 编辑时不改主键列
              values[inp.dataset.col] = raw === "" ? null : raw;
            }
          });
          if (mode === "add") {
            API.post("/mysql/connections/" + view.connId + "/rows", { db: view.db, table: view.table, values: values })
              .then(function () { UI.toast("已插入", "success"); loadRows(); })
              .catch(function (e) { UI.toast("插入失败：" + msgOf(e), "error"); });
          } else {
            API.put("/mysql/connections/" + view.connId + "/rows", { db: view.db, table: view.table, pk: pkOf(row), values: values })
              .then(function (r) { UI.toast("已更新 " + r.affected + " 行", "success"); loadRows(); })
              .catch(function (e) { UI.toast("更新失败：" + msgOf(e), "error"); });
          }
          return true; // 关闭抽屉
        } }
      ]
    });
  }

  function delRow(row) {
    var label = view.pk.map(function (k) { return k + "=" + row[k]; }).join(", ");
    UI.confirm({ title: "删除行", message: "确定删除该行（" + label + "）？", danger: true, okText: "删除",
      onOk: function () {
        API.del("/mysql/connections/" + view.connId + "/rows", { db: view.db, table: view.table, pk: pkOf(row) })
          .then(function (r) { UI.toast("已删除 " + r.affected + " 行", "info"); loadRows(); })
          .catch(function (e) { UI.toast("删除失败：" + msgOf(e), "error"); });
      } });
  }

  function msgOf(e) {
    return (e && e.detail) || (e && e.message) || "请求出错";
  }

  /* ============================================================
     初始化
     ============================================================ */
  window.LAYOUT.ready(function () {
    $("btnTest").addEventListener("click", function () { testAdhoc(this); });
    $("btnSave").addEventListener("click", saveConn);
    $("btnReset").addEventListener("click", resetForm);

    $("bConn").addEventListener("change", onConnChange);
    $("bDb").addEventListener("change", onDbChange);
    $("bTable").addEventListener("change", onTableChange);
    $("btnRefresh").addEventListener("click", function () { if (view.table) loadRows(); });
    $("btnAddRow").addEventListener("click", function () { if (view.table) rowDrawer("add", null); });
    $("btnPrev").addEventListener("click", function () { if (view.offset > 0) { view.offset -= view.limit; loadRows(); } });
    $("btnNext").addEventListener("click", function () { view.offset += view.limit; loadRows(); });

    loadConns();
  });
})();
