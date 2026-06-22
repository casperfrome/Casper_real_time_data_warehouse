/* ============================================================
   page-flink-sql.js —— Flink SQL 数据开发（VS Code 外壳 + 真实 Flink SQL Gateway）
   活动栏 / 文件树 / 数据目录 / 多标签 / 高亮编辑器 / 运行(真实作业) / 校验 / 作业 / 状态栏
   三状态：后端不可达→MOCK 只读；后端在·Gateway 不可达→底座未就绪(执行禁用)；
            Gateway 就绪→真实建表/提交流作业/SELECT 流式结果/EXPLAIN 校验。
   ============================================================ */
(function () {
  "use strict";
  var I = function (n, s) { return window.UI.icon(n, s); };

  /* ---------- 运行态 ---------- */
  var st = { online: false, gateway: false, gatewayVersion: "", flinkRest: false, starrocks: false };
  var FLINK_UI = "http://127.0.0.1:8081";   // docker Flink Web UI（深链用）
  var resultSse = null;                       // 当前 SELECT 结果流
  var runBtnMode = "run";                     // 右上角运行按钮态：run / stop（SELECT 流式中可停）
  var jobsPoll = null;                        // 作业指标轮询
  var resultCols = null, resultRows = [];     // 列名 + 行缓冲（每项 {fields, op}）
  var RESULT_CAP = 500;                        // 结果缓冲 / DOM 行数上限
  var streamStats = { count: 0, startTs: 0, rateHist: [], lastTickCount: 0 };
  var streamState = "idle";                    // idle|live|paused|done|error|stopped
  var streamPaused = false, autoScroll = true; // 暂停查看 / 自动滚动到底
  var rsTick = null;                           // 每秒刷新速率/耗时/曲线
  var rsEls = null;                            // 结果流视图缓存的节点引用

  /* ---------- 编辑器状态 ---------- */
  var tabs = [];           // {name, content, original, dirty, kind, readonly, preview, selStart, selEnd, scrollTop, scrollLeft}
  var active = -1, loaded = -1;
  var folders = [];        // 可编辑文件夹 [{dir, layer, readonly, files:[{name, content, readonly}]}]
  var exampleFolder = null;// 内置「示例」只读文件夹
  var catalogData = null;  // {groups:[{layer, tables:[...]}]}
  var currentView = "explorer";   // explorer | catalog | jobs
  var currentPanel = "result";
  var els = {};
  var lastLineCount = -1;
  var LH = 20, PAD = 10;   // 行高 / 上内边距（对齐 ide.css --ed-lh/--ed-pad）
  var PAIRS = { "(": ")", "[": "]", "{": "}", "'": "'" };

  /* ---------- Flink SQL 语法表 ---------- */
  var KW = toSet("SELECT FROM WHERE INSERT INTO CREATE TABLE VIEW WITH AS JOIN LEFT RIGHT INNER OUTER FULL CROSS ON AND OR NOT NULL IS IN LIKE BETWEEN CASE WHEN THEN ELSE END GROUP BY ORDER HAVING UNION ALL DISTINCT LIMIT OFFSET PRIMARY KEY NOT ENFORCED WATERMARK FOR INTERVAL PARTITION OVER VALUES UPDATE SET DELETE DESC ASC USING EXISTS CAST IF TEMPORARY SECOND MINUTE HOUR DAY TO EXPLAIN PARTITIONED");
  var TY = toSet("INT BIGINT SMALLINT TINYINT STRING VARCHAR CHAR DOUBLE FLOAT DECIMAL NUMERIC BOOLEAN TIMESTAMP TIMESTAMP_LTZ DATE TIME BYTES BINARY ARRAY MAP ROW MULTISET");
  function toSet(str) { var o = {}; str.split(/\s+/).forEach(function (w) { o[w] = 1; }); return o; }

  /* ---------- HTML 转义 + 语法高亮 ---------- */
  function escHtml(s) {
    return String(s).replace(/[&<>]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]; });
  }
  function highlight(code) {
    var out = "", i = 0, n = code.length;
    function idStart(c) { return /[A-Za-z_]/.test(c); }
    function idPart(c) { return /[A-Za-z0-9_]/.test(c); }
    while (i < n) {
      var c = code.charAt(i);
      if (c === "-" && code.charAt(i + 1) === "-") {              // 行注释
        var j = code.indexOf("\n", i); if (j < 0) j = n;
        out += '<span class="c">' + escHtml(code.slice(i, j)) + "</span>"; i = j; continue;
      }
      if (c === "/" && code.charAt(i + 1) === "*") {              // 块注释
        var j2 = code.indexOf("*/", i + 2); j2 = j2 < 0 ? n : j2 + 2;
        out += '<span class="c">' + escHtml(code.slice(i, j2)) + "</span>"; i = j2; continue;
      }
      if (c === "'") {                                            // 字符串
        var j3 = i + 1;
        while (j3 < n) { if (code.charAt(j3) === "'") { if (code.charAt(j3 + 1) === "'") { j3 += 2; continue; } j3++; break; } j3++; }
        out += '<span class="s">' + escHtml(code.slice(i, j3)) + "</span>"; i = j3; continue;
      }
      if (/[0-9]/.test(c)) {                                      // 数字
        var j4 = i + 1; while (j4 < n && /[0-9.]/.test(code.charAt(j4))) j4++;
        out += '<span class="n">' + escHtml(code.slice(i, j4)) + "</span>"; i = j4; continue;
      }
      if (idStart(c)) {                                           // 标识符 / 关键字 / 函数
        var j5 = i + 1; while (j5 < n && idPart(code.charAt(j5))) j5++;
        var w = code.slice(i, j5), u = w.toUpperCase();
        var k = j5; while (k < n && /\s/.test(code.charAt(k))) k++;
        if (KW[u]) out += '<span class="kw">' + escHtml(w) + "</span>";
        else if (TY[u]) out += '<span class="ty">' + escHtml(w) + "</span>";
        else if (code.charAt(k) === "(") out += '<span class="fn">' + escHtml(w) + "</span>";
        else out += escHtml(w);
        i = j5; continue;
      }
      out += escHtml(c); i++;
    }
    return out;
  }

  /* ---------- 轻量 Markdown 渲染（示例「操作指引.md」预览） ---------- */
  function renderMarkdown(md) {
    var lines = md.replace(/\r\n/g, "\n").split("\n");
    var html = "", i = 0;
    function inline(t) {
      t = escHtml(t);
      t = t.replace(/`([^`]+)`/g, function (_, x) { return "<code>" + x + "</code>"; });
      t = t.replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
      t = t.replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>');
      t = t.replace(/(^|[^*])\*([^*]+)\*/g, "$1<em>$2</em>");
      return t;
    }
    while (i < lines.length) {
      var ln = lines[i];
      if (/^```/.test(ln)) {                                   // 代码围栏
        var lang = ln.slice(3).trim(), buf = []; i++;
        while (i < lines.length && !/^```/.test(lines[i])) { buf.push(lines[i]); i++; }
        i++;
        var code = buf.join("\n");
        html += '<pre><code>' + (/sql/i.test(lang) ? highlight(code) : escHtml(code)) + "</code></pre>";
        continue;
      }
      if (/^\s*\|.*\|\s*$/.test(ln) && i + 1 < lines.length && /^\s*\|[\s:|-]+\|\s*$/.test(lines[i + 1])) {
        var rows = [];                                          // 表格
        while (i < lines.length && /^\s*\|.*\|\s*$/.test(lines[i])) { rows.push(lines[i]); i++; }
        var cells = function (r) { return r.replace(/^\s*\|/, "").replace(/\|\s*$/, "").split("|").map(function (c) { return c.trim(); }); };
        var head = cells(rows[0]);
        html += "<table><thead><tr>" + head.map(function (c) { return "<th>" + inline(c) + "</th>"; }).join("") + "</tr></thead><tbody>";
        for (var r = 2; r < rows.length; r++) {
          html += "<tr>" + cells(rows[r]).map(function (c) { return "<td>" + inline(c) + "</td>"; }).join("") + "</tr>";
        }
        html += "</tbody></table>";
        continue;
      }
      var h = ln.match(/^(#{1,6})\s+(.*)$/);
      if (h) { var lvl = h[1].length; html += "<h" + lvl + ">" + inline(h[2]) + "</h" + lvl + ">"; i++; continue; }
      if (/^>\s?/.test(ln)) {
        var qbuf = [];
        while (i < lines.length && /^>\s?/.test(lines[i])) { qbuf.push(lines[i].replace(/^>\s?/, "")); i++; }
        html += "<blockquote>" + inline(qbuf.join(" ")) + "</blockquote>"; continue;
      }
      if (/^(-{3,}|\*{3,})\s*$/.test(ln)) { html += "<hr>"; i++; continue; }
      if (/^\s*[-*]\s+/.test(ln)) {
        html += "<ul>";
        while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) { html += "<li>" + inline(lines[i].replace(/^\s*[-*]\s+/, "")) + "</li>"; i++; }
        html += "</ul>"; continue;
      }
      if (/^\s*\d+\.\s+/.test(ln)) {
        html += "<ol>";
        while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) { html += "<li>" + inline(lines[i].replace(/^\s*\d+\.\s+/, "")) + "</li>"; i++; }
        html += "</ol>"; continue;
      }
      if (ln.trim() === "") { i++; continue; }
      var para = [ln]; i++;
      while (i < lines.length && lines[i].trim() !== "" && !/^(#{1,6}\s|>|```|\s*[-*]\s|\s*\d+\.\s|\|)/.test(lines[i])) { para.push(lines[i]); i++; }
      html += "<p>" + inline(para.join(" ")) + "</p>";
    }
    return html;
  }

  /* ====================================================================
     一、引导 / 状态
     ==================================================================== */
  function init() {
    els = {
      activityBar: document.getElementById("activityBar"),
      sidebarTitle: document.getElementById("sidebarTitle"),
      sidebarBody: document.getElementById("sidebarBody"),
      tabBar: document.getElementById("tabBar"),
      gutter: document.getElementById("gutter"),
      activeLine: document.getElementById("activeLine"),
      search: document.getElementById("codeSearch"),
      hl: document.getElementById("codeHl"),
      input: document.getElementById("codeInput"),
      mdPreview: document.getElementById("mdPreview"),
      panelTabs: document.getElementById("panelTabs"),
      panelBody: document.getElementById("panelBody"),
      statusBar: document.getElementById("statusBar"),
      codeWrap: document.querySelector(".code-wrap"),
      codeArea: document.querySelector(".code-area")
    };
    els.btnRun = document.getElementById("btnRun");

    buildActivityBar();
    initToolbar();
    bindEvents();
    bindResizers();
    renderStatusBar();
    setPanel("result");

    loadTree(function () { openFile("操作指引.md"); });
    loadStatus();
    loadCatalog();
  }

  function loadStatus() {
    API.get("/flink/status").then(function (r) {
      st.online = true;
      st.gateway = !!r.gateway;
      st.gatewayVersion = r.gatewayVersion || "";
      st.flinkRest = !!r.flinkRest;
      st.starrocks = !!r.starrocks;
      renderStatusBar();
      if (currentView === "jobs") { drawJobs(); startJobsPoll(); }
      if (currentPanel === "result" && !resultCols && !resultSse) renderPanel();
    }).catch(function () {
      st.online = false; st.gateway = false;
      renderStatusBar();
      if (currentPanel === "result" && !resultCols && !resultSse) renderPanel();
    });
  }

  /* ====================================================================
     二、文件树模型（API ↔ MOCK 归一）
     ==================================================================== */
  function buildExampleFolder() {
    var ex = MOCK.flinkExamples;
    return {
      dir: ex.folder.dir, layer: ex.folder.layer, readonly: true,
      files: ex.folder.files.map(function (name) { return { name: name, content: ex.files[name] || "", readonly: true }; })
    };
  }
  function mockFolders() {
    return MOCK.flinkTree.map(function (f) {
      return {
        dir: f.dir, layer: f.layer, readonly: false,
        files: f.files.map(function (name) { return { name: name, content: MOCK.flinkFiles[name] || "", readonly: false }; })
      };
    });
  }
  function normalizeApi(list) {
    return (list || []).map(function (f) {
      return {
        dir: f.dir, layer: f.layer || "", readonly: !!f.readonly,
        files: (f.files || []).map(function (x) { return { name: x.name, content: x.content || "", readonly: !!x.readonly }; })
      };
    });
  }
  function loadTree(done) {
    exampleFolder = buildExampleFolder();
    API.get("/flink/tree").then(function (list) {
      folders = normalizeApi(list);
      if (!folders.length) folders = mockFolders();
      renderSidebar(); if (done) done();
    }).catch(function () {
      folders = mockFolders();
      renderSidebar(); if (done) done();
    });
  }
  function persistTree() {
    if (!st.online) return;                       // 离线 MOCK 不落库；示例文件夹不参与持久化
    API.put("/flink/tree", folders.map(function (f) {
      return { dir: f.dir, layer: f.layer, files: f.files.map(function (x) { return { name: x.name, content: x.content }; }) };
    })).catch(function () {});
  }
  function allFolders() { return folders.concat(exampleFolder ? [exampleFolder] : []); }
  function findFile(name) {
    var fs = allFolders();
    for (var i = 0; i < fs.length; i++) {
      for (var j = 0; j < fs[i].files.length; j++) if (fs[i].files[j].name === name) return { folder: fs[i], file: fs[i].files[j] };
    }
    return null;
  }
  function loadCatalog() {
    API.get("/flink/catalog").then(function (r) { catalogData = r; if (currentView === "catalog") renderSidebar(); })
      .catch(function () { catalogData = null; });
  }

  /* ====================================================================
     三、活动栏 + 侧栏（资源管理器 / 数据目录 / 运行作业）
     ==================================================================== */
  var VIEWS = [
    { id: "explorer", icon: "file", title: "资源管理器" },
    { id: "catalog", icon: "database", title: "数据目录" },
    { id: "jobs", icon: "activity", title: "运行作业" }
  ];
  function buildActivityBar() {
    els.activityBar.innerHTML = VIEWS.map(function (v) {
      return '<button class="act-btn' + (v.id === currentView ? " active" : "") + '" data-view="' + v.id + '" title="' + v.title + '">' + I(v.icon, 22) + "</button>";
    }).join("");
    els.activityBar.querySelectorAll(".act-btn").forEach(function (b) {
      b.addEventListener("click", function () { switchView(b.dataset.view); });
    });
  }
  function switchView(view) {
    currentView = view;
    els.activityBar.querySelectorAll(".act-btn").forEach(function (b) { b.classList.toggle("active", b.dataset.view === view); });
    renderSidebar();
    if (view === "jobs" && st.gateway) startJobsPoll(); else stopJobsPoll();
  }
  function renderSidebar() {
    if (currentView === "explorer") return renderTree();
    if (currentView === "catalog") return renderCatalog();
    if (currentView === "jobs") return drawJobs();
  }

  function renderTree() {
    els.sidebarTitle.innerHTML = '<span class="sidebar-head-title">' + I("folder", 13) + " 资源管理器</span>" +
      '<span class="sidebar-actions"><button class="sidebar-action-btn" id="actNewFile" title="新建 SQL 文件">' + I("plus", 15) +
      '</button><button class="sidebar-action-btn" id="actRefreshTree" title="刷新">' + I("refresh", 15) + "</button></span>";
    var html = allFolders().map(function (f, fi) {
      var rows = f.files.map(function (x) {
        var t = tabByName(x.name), dirty = t && t.dirty;
        var icon = /\.md$/.test(x.name) ? "file" : "code";
        return '<div class="tree-row file' + (active >= 0 && tabs[active] && tabs[active].name === x.name ? " active" : "") + '" data-file="' + esc(x.name) + '">' +
          '<span class="ed-tab__icon">' + I(icon, 14) + "</span><span class=\"ed-tab__name\">" + esc(x.name) + "</span>" +
          (dirty ? '<span class="dot-dirty"></span>' : "") + "</div>";
      }).join("");
      return '<div class="tree-folder" data-folder="' + fi + '">' +
        '<div class="tree-row"><span class="chev">' + I("chevron", 14) + "</span>" +
        '<span class="ed-tab__icon">' + I("folder", 14) + "</span><span>" + esc(f.dir) + "</span>" +
        '<span class="badge-layer">' + esc(f.layer) + (f.readonly ? " · 只读" : "") + "</span></div>" +
        '<div class="tree-children">' + rows + "</div></div>";
    }).join("");
    els.sidebarBody.innerHTML = html;

    els.sidebarBody.querySelectorAll(".tree-folder > .tree-row").forEach(function (row) {
      row.addEventListener("click", function () { row.parentElement.classList.toggle("collapsed"); });
    });
    els.sidebarBody.querySelectorAll(".tree-row.file").forEach(function (row) {
      row.addEventListener("click", function () { openFile(row.dataset.file); });
      row.addEventListener("contextmenu", function (e) { e.preventDefault(); fileContextMenu(e, row.dataset.file); });
    });
    var nf = document.getElementById("actNewFile"); if (nf) nf.addEventListener("click", newFileDialog);
    var rf = document.getElementById("actRefreshTree"); if (rf) rf.addEventListener("click", function () { loadTree(); loadCatalog(); UI.toast("已刷新", "info"); });
  }

  function renderCatalog() {
    els.sidebarTitle.innerHTML = '<span class="sidebar-head-title">' + I("database", 13) + " 数据目录</span>" +
      '<span class="sidebar-actions"><button class="sidebar-action-btn" id="actRefreshCat" title="刷新">' + I("refresh", 15) + "</button></span>";
    var groups = catalogData && catalogData.groups ? catalogData.groups : null;
    if (!groups || !groups.length) {
      els.sidebarBody.innerHTML = '<div class="cat-empty">' + (st.online
        ? "未从文件解析到 Flink 表定义。<br>在 ods/dwd 目录写 CREATE TABLE 后刷新。"
        : "后端未连接，数据目录不可用。<br>启动 FastAPI 后端后刷新。") + "</div>";
    } else {
      els.sidebarBody.innerHTML = groups.map(function (g) {
        return '<div class="cat-group"><div class="cat-group__head">' + esc(g.layer) + "</div>" +
          g.tables.map(function (t) {
            return '<div class="cat-table" data-table="' + esc(t.name) + '">' +
              '<div class="cat-table__head"><span class="chev">' + I("chevron", 12) + "</span>" + I("table", 14) +
              '<span class="cat-table__name">' + esc(t.name) + "</span>" +
              '<span class="cat-table__conn">' + esc(t.connector || "") + "</span></div>" +
              '<div class="cat-cols">' + (t.columns || []).map(function (c) {
                return '<div class="cat-col" data-col="' + esc(c.name) + '"><span class="cat-col__name">' + esc(c.name) +
                  '</span><span class="cat-col__type">' + esc(c.type) + "</span></div>";
              }).join("") + "</div></div>";
          }).join("") + "</div>";
      }).join("");
      els.sidebarBody.querySelectorAll(".cat-table__head").forEach(function (hd) {
        hd.addEventListener("click", function (e) {
          if (e.target.closest(".chev")) { hd.parentElement.classList.toggle("collapsed"); return; }
          insertAtCursor(hd.parentElement.dataset.table);
        });
      });
      els.sidebarBody.querySelectorAll(".cat-col").forEach(function (c) {
        c.addEventListener("click", function () { insertAtCursor(c.dataset.col); });
      });
    }
    var rc = document.getElementById("actRefreshCat"); if (rc) rc.addEventListener("click", function () { loadCatalog(); UI.toast("已刷新数据目录", "info"); });
  }

  function drawJobs() {
    els.sidebarTitle.innerHTML = '<span class="sidebar-head-title">' + I("activity", 13) + " 运行作业</span>" +
      '<span class="sidebar-actions"><button class="sidebar-action-btn" id="actRefreshJobs" title="刷新">' + I("refresh", 15) + "</button></span>";
    var rj = function () { var b = document.getElementById("actRefreshJobs"); if (b) b.addEventListener("click", function () { drawJobs(); }); };
    if (!st.online) { els.sidebarBody.innerHTML = '<div class="cat-empty">后端未连接，无法查看作业。</div>'; rj(); return; }
    if (!st.gateway) { els.sidebarBody.innerHTML = '<div class="cat-empty">Flink 底座未就绪。<br>请先 docker compose up。</div>'; rj(); return; }
    API.get("/flink/metrics").then(function (list) {
      if (!list.length) { els.sidebarBody.innerHTML = '<div class="cat-empty">暂无作业。<br>运行 INSERT 语句提交流作业。</div>'; rj(); return; }
      els.sidebarBody.innerHTML = list.map(function (j) {
        var red = j.status !== "running" && j.status !== "finished";
        return '<div class="job-item" data-id="' + esc(j.id) + '">' +
          '<div class="job-item__name">' + esc(j.name) + "</div>" +
          '<div class="job-item__meta"><span><span class="sb-dot' + (red ? " sb-dot--red" : "") + '" style="display:inline-block"></span> ' +
          esc(j.status) + "</span><span>" + esc(j.layer || "") + "</span><span>" + (j.rate || 0) + " 行/s</span></div>" +
          '<div class="job-item__row"><button class="job-btn" data-act="stop">停止</button>' +
          '<a class="job-link" data-act="flinkui">在 Flink UI 查看</a></div></div>';
      }).join("");
      els.sidebarBody.querySelectorAll(".job-item").forEach(function (it) {
        it.querySelector('[data-act="stop"]').addEventListener("click", function () {
          API.post("/flink/jobs/" + encodeURIComponent(it.dataset.id) + "/stop").then(function () {
            UI.toast("作业已停止", "info"); drawJobs();
          }).catch(function (e) { UI.toast("停止失败：" + ((e && e.detail) || ""), "error"); });
        });
        it.querySelector('[data-act="flinkui"]').addEventListener("click", function () { window.open(FLINK_UI, "_blank"); });
      });
      rj();
    }).catch(function () { els.sidebarBody.innerHTML = '<div class="cat-empty">读取作业失败。</div>'; rj(); });
  }
  function startJobsPoll() {
    stopJobsPoll();
    jobsPoll = setInterval(function () { if (currentView === "jobs" && st.gateway) drawJobs(); }, 2000);
  }
  function stopJobsPoll() { if (jobsPoll) { clearInterval(jobsPoll); jobsPoll = null; } }

  /* ====================================================================
     四、标签 / 打开文件
     ==================================================================== */
  function tabByName(name) { for (var i = 0; i < tabs.length; i++) if (tabs[i].name === name) return tabs[i]; return null; }
  function tabIndex(name) { for (var i = 0; i < tabs.length; i++) if (tabs[i].name === name) return i; return -1; }
  function tag() { var hit = active >= 0 && tabs[active] ? findFile(tabs[active].name) : null; return hit ? " · " + hit.folder.layer : ""; }

  function openFile(name) {
    var idx = tabIndex(name);
    if (idx >= 0) { setActive(idx); return; }
    var hit = findFile(name);
    if (!hit) { UI.toast("找不到文件 " + name, "error"); return; }
    var kind = /\.md$/.test(name) ? "md" : "sql";
    tabs.push({
      name: name, content: hit.file.content, original: hit.file.content,
      dirty: false, kind: kind, readonly: !!hit.file.readonly,
      preview: kind === "md", selStart: 0, selEnd: 0, scrollTop: 0, scrollLeft: 0
    });
    setActive(tabs.length - 1);
  }

  function stashLoaded() {
    if (loaded < 0 || !tabs[loaded]) return;
    var t = tabs[loaded];
    t.content = els.input.value;
    t.selStart = els.input.selectionStart;
    t.selEnd = els.input.selectionEnd;
    t.scrollTop = els.input.scrollTop;
    t.scrollLeft = els.input.scrollLeft;
  }
  function setActive(i) {
    stashLoaded();
    active = i; loaded = i;
    var t = tabs[i];
    els.input.value = t.content;
    els.input.readOnly = !!t.readonly;   // 只读示例：可看可选不可改
    renderTabs();
    updatePreviewBtn(t);
    applyEditorView(t);
    markTreeActive();
  }
  function renderTabs() {
    els.tabBar.innerHTML = tabs.map(function (t, i) {
      var icon = t.kind === "md" ? "file" : "code";
      return '<div class="ed-tab' + (i === active ? " active" : "") + (t.dirty ? " dirty" : "") + '" data-i="' + i + '">' +
        '<span class="ed-tab__icon">' + I(icon, 14) + "</span>" +
        '<span class="ed-tab__name">' + esc(t.name) + "</span>" +
        '<span class="dot-dirty"></span>' +
        '<span class="ed-tab__close" data-close="' + i + '">' + I("x", 14) + "</span></div>";
    }).join("");
    els.tabBar.querySelectorAll(".ed-tab").forEach(function (elx) {
      elx.addEventListener("click", function (e) {
        var cl = e.target.closest(".ed-tab__close");
        if (cl) { closeTab(+cl.dataset.close); return; }
        setActive(+elx.dataset.i);
      });
    });
  }
  function closeTab(i) {
    var t = tabs[i];
    if (t && t.dirty) { if (!window.confirm(t.name + " 有未保存改动，确定关闭？")) return; }
    if (loaded === i) loaded = -1;
    else if (loaded > i) loaded--;   // 与 active 同步前移，避免 stashLoaded 写错标签
    tabs.splice(i, 1);
    if (active === i) active = Math.min(i, tabs.length - 1);
    else if (active > i) active--;
    if (active >= 0) setActive(active);
    else {
      els.input.value = ""; loaded = -1; renderTabs(); refreshEditor();
      els.mdPreview.hidden = true; els.codeWrap.classList.remove("md-on");
      updatePreviewBtn({ kind: "sql" });
    }
    renderTree();
  }
  function setActiveTabDirty(dirty) {
    var elx = els.tabBar.children[active];
    if (elx) elx.classList.toggle("dirty", dirty);
  }
  function markTreeActive() { if (currentView === "explorer") renderTree(); }

  /* ====================================================================
     五、编辑器渲染 / 同步
     ==================================================================== */
  function applyEditorView(t) {
    if (t.kind === "md" && t.preview) {
      els.mdPreview.innerHTML = renderMarkdown(t.content);
      els.mdPreview.hidden = false;
      els.mdPreview.scrollTop = 0;
      els.codeWrap.classList.add("md-on");
      els.input.blur();
      return;
    }
    els.mdPreview.hidden = true;
    els.codeWrap.classList.remove("md-on");
    els.input.focus();
    els.input.selectionStart = t.selStart != null ? t.selStart : t.content.length;
    els.input.selectionEnd = t.selEnd != null ? t.selEnd : els.input.selectionStart;
    els.input.scrollTop = t.scrollTop || 0;
    els.input.scrollLeft = t.scrollLeft || 0;
    lastLineCount = -1;          // 切换标签强制重建行号槽
    refreshEditor();             // 内部会 syncScroll + updateCaret
    renderSearch();
  }
  function refreshEditor() {
    var text = els.input.value;
    var hl = highlight(text);
    if (text.charAt(text.length - 1) === "\n") hl += "\n";
    els.hl.innerHTML = hl;
    var lines = text.split("\n").length;
    if (lines !== lastLineCount) {
      var g = "";
      for (var i = 1; i <= lines; i++) g += '<div class="ln" data-ln="' + i + '">' + i + "</div>";
      els.gutter.innerHTML = g;
      lastLineCount = lines;
    }
    syncScroll();
    updateCaret();
  }
  function syncScroll() {
    els.hl.scrollTop = els.input.scrollTop;
    els.hl.scrollLeft = els.input.scrollLeft;
    els.gutter.scrollTop = els.input.scrollTop;
    if (els.search) { els.search.scrollTop = els.input.scrollTop; els.search.scrollLeft = els.input.scrollLeft; }
    positionActiveLine();
  }
  function caretLineCol() {
    var pos = els.input.selectionStart;
    var before = els.input.value.slice(0, pos);
    var lines = before.split("\n");
    return { line: lines.length, col: lines[lines.length - 1].length + 1 };
  }
  function positionActiveLine() {
    var lc = caretLineCol();
    els.activeLine.style.top = (PAD + (lc.line - 1) * LH - els.input.scrollTop) + "px";
    els.gutter.querySelectorAll(".ln").forEach(function (n) { n.classList.toggle("active", +n.dataset.ln === lc.line); });
  }
  function updateCaret() {
    var lc = caretLineCol();
    if (els.sbLn) els.sbLn.textContent = "行 " + lc.line + "，列 " + lc.col;
    positionActiveLine();
  }
  function onInput() {
    if (active >= 0) {
      tabs[active].content = els.input.value;
      var d = els.input.value !== tabs[active].original;
      if (d !== tabs[active].dirty) { tabs[active].dirty = d; setActiveTabDirty(d); if (currentView === "explorer") renderTree(); }
    }
    refreshEditor();
    renderSearch();
  }

  /* ---------- 编辑器按键：缩进 / 成对符号 / 注释 ---------- */
  function replaceRange(from, to, str, caret) {
    var v = els.input.value;
    els.input.value = v.slice(0, from) + str + v.slice(to);
    var c = caret == null ? from + str.length : caret;
    els.input.selectionStart = els.input.selectionEnd = c;
    onInput();
  }
  function insertAtCursor(str) {
    if (active < 0 || tabs[active].readonly || (tabs[active].kind === "md" && tabs[active].preview)) { UI.toast("当前不可编辑", "info"); return; }
    els.input.focus();
    replaceRange(els.input.selectionStart, els.input.selectionEnd, str);
  }
  function handlePairBackspace() {
    var s = els.input.selectionStart, en = els.input.selectionEnd, v = els.input.value;
    if (s !== en) return false;
    var open = v.charAt(s - 1);
    if (PAIRS[open] && v.charAt(s) === PAIRS[open]) { replaceRange(s - 1, s + 1, ""); return true; }
    return false;
  }
  function onEditorKeydown(e) {
    if (els.input.readOnly) return;
    var s = els.input.selectionStart, en = els.input.selectionEnd, v = els.input.value;
    if (e.key === "Tab") {
      e.preventDefault();
      if (s === en) replaceRange(s, en, "    ");
      else {
        var ls = v.lastIndexOf("\n", s - 1) + 1, block = v.slice(ls, en);
        if (e.shiftKey) { var dd = block.replace(/^( {1,4}|\t)/gm, ""); replaceRange(ls, en, dd, ls + dd.length); }
        else { var ii = block.replace(/^/gm, "    "); replaceRange(ls, en, ii, ls + ii.length); }
      }
      return;
    }
    if (e.key === "Enter") {
      e.preventDefault();
      var ls2 = v.lastIndexOf("\n", s - 1) + 1;
      var lead = (v.slice(ls2, s).match(/^[ \t]*/) || [""])[0];
      var extra = /[([{]\s*$/.test(v.slice(0, s)) ? "    " : "";
      replaceRange(s, en, "\n" + lead + extra);
      return;
    }
    if (PAIRS[e.key] && s === en) { e.preventDefault(); replaceRange(s, en, e.key + PAIRS[e.key], s + 1); return; }
    if ((e.key === ")" || e.key === "]" || e.key === "}" || e.key === "'") && s === en && v.charAt(s) === e.key) {
      e.preventDefault(); els.input.selectionStart = els.input.selectionEnd = s + 1; return;
    }
    if (e.key === "Backspace") { if (handlePairBackspace()) e.preventDefault(); return; }
    if ((e.ctrlKey || e.metaKey) && e.key === "/") {
      e.preventDefault();
      var ls3 = v.lastIndexOf("\n", s - 1) + 1, le3 = v.indexOf("\n", en); if (le3 < 0) le3 = v.length;
      var block3 = v.slice(ls3, le3);
      var commented = block3.split("\n").every(function (l) { return /^\s*--/.test(l) || l.trim() === ""; });
      var res = block3.split("\n").map(function (l) {
        return commented ? l.replace(/^(\s*)-- ?/, "$1") : (l.trim() === "" ? l : l.replace(/^(\s*)/, "$1-- "));
      }).join("\n");
      replaceRange(ls3, le3, res, ls3 + res.length);
      return;
    }
  }

  /* ====================================================================
     六、编辑器内查找（Ctrl+F）
     ==================================================================== */
  var findActive = false, findQuery = "", findMatches = [], findCur = -1;
  var findBox = null, findInput = null, findCountEl = null;

  function openFind() {
    if (active < 0 || (tabs[active].kind === "md" && tabs[active].preview)) return;
    if (findBox) { findInput.focus(); findInput.select(); return; }
    findActive = true;
    findBox = UI.el("div", "ed-find");
    findBox.innerHTML = '<input type="text" placeholder="查找" /><span class="ed-find__count"></span>' +
      '<button class="ed-find__btn ed-find__btn--prev" title="上一个">' + I("chevron", 15) + "</button>" +
      '<button class="ed-find__btn ed-find__btn--next" title="下一个">' + I("chevron", 15) + "</button>" +
      '<button class="ed-find__btn ed-find__btn--close" title="关闭">' + I("x", 15) + "</button>";
    els.codeArea.appendChild(findBox);
    findInput = findBox.querySelector("input");
    findCountEl = findBox.querySelector(".ed-find__count");
    findInput.addEventListener("input", function () { findQuery = findInput.value; findCur = 0; renderSearch(); gotoMatch(); });
    findInput.addEventListener("keydown", function (e) {
      if (e.key === "Enter") { e.preventDefault(); e.shiftKey ? findPrev() : findNext(); }
      else if (e.key === "Escape") { e.preventDefault(); closeFind(); }
    });
    findBox.querySelector(".ed-find__btn--prev").addEventListener("click", findPrev);
    findBox.querySelector(".ed-find__btn--next").addEventListener("click", findNext);
    findBox.querySelector(".ed-find__btn--close").addEventListener("click", closeFind);
    findInput.focus();
  }
  function closeFind() {
    if (findBox) findBox.remove();
    findBox = findInput = findCountEl = null;
    findActive = false; findQuery = ""; findMatches = []; findCur = -1;
    renderSearch(); els.input.focus();
  }
  function renderSearch() {
    if (!els.search) return;
    var text = els.input.value;
    findMatches = [];
    if (findActive && findQuery) {
      var low = text.toLowerCase(), q = findQuery.toLowerCase(), i = 0, idx;
      while ((idx = low.indexOf(q, i)) >= 0) { findMatches.push(idx); i = idx + q.length; }
    }
    if (findCur >= findMatches.length) findCur = findMatches.length - 1;
    if (findCur < 0 && findMatches.length) findCur = 0;
    var qlen = findQuery.length, out = "", last = 0;
    findMatches.forEach(function (start, k) {
      out += escHtml(text.slice(last, start));
      out += '<mark' + (k === findCur ? ' class="cur"' : "") + ">" + escHtml(text.slice(start, start + qlen)) + "</mark>";
      last = start + qlen;
    });
    out += escHtml(text.slice(last));
    if (text.charAt(text.length - 1) === "\n") out += "\n";
    els.search.innerHTML = (findActive && findQuery) ? out : "";
    updateFindCount();
  }
  function updateFindCount() {
    if (!findCountEl) return;
    if (!findQuery) { findCountEl.textContent = ""; findCountEl.classList.remove("none"); return; }
    if (!findMatches.length) { findCountEl.textContent = "无结果"; findCountEl.classList.add("none"); return; }
    findCountEl.classList.remove("none");
    findCountEl.textContent = (findCur + 1) + " / " + findMatches.length;
  }
  function gotoMatch() {
    if (!findMatches.length) return;
    var pos = findMatches[findCur], qlen = findQuery.length;
    els.input.setSelectionRange(pos, pos + qlen);
    var line = els.input.value.slice(0, pos).split("\n").length;
    els.input.scrollTop = Math.max(0, (line - 4) * LH);
    syncScroll(); updateFindCount();
  }
  function findNext() { if (findMatches.length) { findCur = (findCur + 1) % findMatches.length; renderSearch(); gotoMatch(); } }
  function findPrev() { if (findMatches.length) { findCur = (findCur - 1 + findMatches.length) % findMatches.length; renderSearch(); gotoMatch(); } }

  /* ====================================================================
     七、快速打开（Ctrl+P）
     ==================================================================== */
  function quickOpen() {
    var allFiles = [];
    allFolders().forEach(function (f) { f.files.forEach(function (x) { allFiles.push({ name: x.name, dir: f.dir }); }); });
    var ov = UI.el("div", "qopen-overlay");
    ov.innerHTML = '<div class="qopen"><input type="text" placeholder="按文件名快速打开…" /><div class="qopen__list"></div></div>';
    document.body.appendChild(ov);
    var input = ov.querySelector("input"), list = ov.querySelector(".qopen__list");
    var shown = allFiles.slice(), sel = 0;
    function draw() {
      list.innerHTML = shown.map(function (f, i) {
        return '<div class="qopen__item' + (i === sel ? " sel" : "") + '" data-i="' + i + '">' +
          I(/\.md$/.test(f.name) ? "file" : "code", 15) + "<span>" + esc(f.name) + '</span><span class="path">' + esc(f.dir) + "</span></div>";
      }).join("");
      list.querySelectorAll(".qopen__item").forEach(function (it) {
        it.addEventListener("click", function () { openFile(shown[+it.dataset.i].name); close(); });
      });
    }
    function close() { document.removeEventListener("keydown", onKey, true); ov.remove(); }
    function onKey(e) {
      if (e.key === "Escape") { e.preventDefault(); close(); }
      else if (e.key === "ArrowDown") { e.preventDefault(); sel = Math.min(sel + 1, shown.length - 1); draw(); }
      else if (e.key === "ArrowUp") { e.preventDefault(); sel = Math.max(sel - 1, 0); draw(); }
      else if (e.key === "Enter") { e.preventDefault(); if (shown[sel]) { openFile(shown[sel].name); close(); } }
    }
    input.addEventListener("input", function () {
      var q = input.value.toLowerCase();
      shown = allFiles.filter(function (f) { return f.name.toLowerCase().indexOf(q) >= 0; });
      sel = 0; draw();
    });
    document.addEventListener("keydown", onKey, true);
    ov.addEventListener("click", function (e) { if (e.target === ov) close(); });
    draw(); input.focus();
  }

  /* ====================================================================
     八、右键菜单 / 新建 / 重命名 / 删除（仅可写文件夹）
     ==================================================================== */
  function closeCtx() { var m = document.querySelector(".ctx-menu"); if (m) m.remove(); }
  function fileContextMenu(e, name) {
    closeCtx();
    var hit = findFile(name);
    var ro = hit && (hit.file.readonly || hit.folder.readonly);
    var m = UI.el("div", "ctx-menu");
    m.innerHTML =
      '<div class="ctx-menu__item" data-a="open">' + I("file", 14) + " 打开</div>" +
      '<div class="ctx-menu__item" data-a="copypath">' + I("link", 14) + " 复制路径</div>" +
      (ro ? "" : '<div class="ctx-menu__sep"></div><div class="ctx-menu__item" data-a="rename">' + I("edit", 14) + " 重命名</div>" +
        '<div class="ctx-menu__item danger" data-a="del">' + I("trash", 14) + " 删除</div>");
    m.style.left = e.clientX + "px"; m.style.top = e.clientY + "px";
    document.body.appendChild(m);
    m.querySelectorAll(".ctx-menu__item").forEach(function (it) {
      it.addEventListener("click", function () {
        var a = it.dataset.a; closeCtx();
        if (a === "open") openFile(name);
        else if (a === "copypath") {
          var hh = findFile(name), path = hh ? hh.folder.dir + "/" + name : name;
          if (navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(path);
          UI.toast("已复制路径 " + path, "success");
        }
        else if (a === "rename") renameFile(name);
        else if (a === "del") deleteFile(name);
      });
    });
  }
  document.addEventListener("click", closeCtx);

  function ideDialog(opts) {
    var ov = UI.el("div", "ide-dialog-overlay");
    ov.innerHTML = '<div class="ide-dialog"><div class="ide-dialog__title">' + esc(opts.title) + "</div>" +
      '<div class="ide-dialog__body"><div class="ide-dialog__field"><label>' + esc(opts.label || "名称") + "</label>" +
      '<input type="text" /></div></div>' +
      '<div class="ide-dialog__foot"><button class="ide-dialog__btn" data-x>取消</button>' +
      '<button class="ide-dialog__btn primary" data-ok>确定</button></div></div>';
    document.body.appendChild(ov);
    var input = ov.querySelector("input"); input.value = opts.value || "";
    function close() { ov.remove(); }
    function ok() { var val = input.value.trim(); if (val) { opts.onOk(val); close(); } }
    ov.querySelector("[data-x]").addEventListener("click", close);
    ov.addEventListener("click", function (e) { if (e.target === ov) close(); });
    ov.querySelector("[data-ok]").addEventListener("click", ok);
    input.addEventListener("keydown", function (e) { if (e.key === "Enter") ok(); else if (e.key === "Escape") close(); });
    input.focus(); input.select();
  }
  function editableFolder() { for (var i = 0; i < folders.length; i++) if (!folders[i].readonly) return folders[i]; return folders[0]; }
  function newFileDialog() {
    var f = editableFolder();
    if (!f) { UI.toast("没有可写文件夹", "info"); return; }
    ideDialog({ title: "新建 SQL 文件", label: "文件名（" + f.dir + " 目录）", value: "new_query.sql", onOk: function (name) {
      if (!/\.(sql|md)$/.test(name)) name += ".sql";
      if (findFile(name)) { UI.toast("已存在同名文件", "error"); return; }
      f.files.push({ name: name, content: "-- " + name + "\n", readonly: false });
      persistTree(); renderTree(); openFile(name);
      UI.toast("已新建 " + name, "success");
    } });
  }
  function renameFile(name) {
    var hit = findFile(name); if (!hit || hit.file.readonly || hit.folder.readonly) return;
    ideDialog({ title: "重命名", value: name, onOk: function (nn) {
      if (nn === name) return;
      if (findFile(nn)) { UI.toast("已存在同名文件", "error"); return; }
      hit.file.name = nn;
      var t = tabByName(name); if (t) t.name = nn;
      persistTree(); renderTabs(); renderTree();
      UI.toast("已重命名为 " + nn, "success");
    } });
  }
  function deleteFile(name) {
    var hit = findFile(name); if (!hit || hit.file.readonly || hit.folder.readonly) return;
    if (!window.confirm("删除文件 " + name + "？")) return;
    hit.folder.files = hit.folder.files.filter(function (x) { return x.name !== name; });
    var ti = tabIndex(name); if (ti >= 0) closeTab(ti);
    persistTree(); renderTree();
    UI.toast("已删除 " + name, "info");
  }

  /* ====================================================================
     九、工具栏动作：运行 / 校验 / 保存 / 格式化 / 预览
     ==================================================================== */
  function initToolbar() {
    setRunBtn("run");
    setBtn("btnValidate", "check", "校验", "校验 (EXPLAIN)");
    setBtn("btnSave", "save", "保存", "保存 (Ctrl+S)");
    setBtn("btnFormat", "sliders", "格式化", "格式化 SQL");
    setBtn("btnPreview", "eye", "预览", "Markdown 预览 / 源码");
  }
  function setBtn(id, icon, label, title) {
    var b = document.getElementById(id); if (!b) return;
    b.innerHTML = I(icon, 14) + " " + label; if (title) b.title = title;
  }

  function gatewayGuard() {
    if (!st.online) { UI.toast("后端未启动，无法运行（请启动 FastAPI 后端）", "error"); return false; }
    if (!st.gateway) { UI.toast("Flink 底座未就绪：请先 docker compose up（SQL Gateway :8083）", "error"); renderGatewayDown(); return false; }
    return true;
  }

  function runQuery() {
    if (active < 0) { UI.toast("请先打开一个文件", "info"); return; }
    if (tabs[active].kind === "md") { UI.toast("Markdown 文件请用「预览」查看，不能运行", "info"); return; }
    if (!gatewayGuard()) return;
    var name = tabs[active].name, sql = tabs[active].content;
    setPanel("result");
    els.panelBody.innerHTML = '<div class="log-view"><span class="ts">提交作业中…</span></div>';
    closeResultSse();
    API.post("/flink/run", { file: name, sql: sql }).then(function (r) {
      if (r.kind === "select") {
        startResultStream(r.sessionHandle, r.operationHandle);
        UI.toast("查询已提交 · 实时返回结果", "success");
      } else if (r.kind === "insert") {
        appendOutput("作业已提交：" + r.name + " (jobID=" + (r.jobID || "?") + ") → sink " + r.sink);
        UI.toast("作业已提交 · " + r.name + " → " + r.sink, "success");
        switchView("jobs");
        setPanel("output");
      } else {
        els.panelBody.innerHTML = '<div class="problem-row ok">' + I("check", 14) + " 已执行（" + r.kind + "）</div>";
        UI.toast("已执行" + (r.kind === "ddl" ? "（建表/DDL）" : ""), "success");
      }
    }).catch(function (e) {
      var msg = (e && e.detail) || "运行失败";
      els.panelBody.innerHTML = '<div class="problem-row warn">' + I("alert", 14) + " " + UI.esc(msg) + "</div>";
      setPanel("problems");
      showProblems([{ line: 1, severity: "error", message: msg }]);
      UI.toast("运行失败：" + msg, "error");
    });
  }

  function runValidate() {
    if (active < 0) { UI.toast("请先打开一个文件", "info"); return; }
    if (tabs[active].kind === "md") { UI.toast("Markdown 文件无需校验，点「预览」查看", "info"); return; }
    if (!gatewayGuard()) { setPanel("problems"); return; }
    setPanel("problems");
    els.panelBody.innerHTML = '<div class="log-view"><span class="ts">校验中…</span></div>';
    API.post("/flink/validate", { sql: tabs[active].content }).then(function (r) {
      var probs = r.problems || [];
      showProblems(probs);
      var errs = probs.filter(function (p) { return p.severity === "error"; }).length;
      if (errs) UI.toast("校验未通过 · " + errs + " 个错误", "error");
      else UI.toast("语法校验通过 · 0 个错误", "success");
    }).catch(function (e) {
      var msg = (e && e.detail) || "校验失败";
      showProblems([{ line: 1, severity: "error", message: msg }]);
      UI.toast("校验失败：" + msg, "error");
    });
  }

  function saveFile() {
    if (active < 0) return;
    if (tabs[active].readonly) { UI.toast("示例为只读文件，复制内容到自己的目录后再编辑", "info"); return; }
    tabs[active].original = tabs[active].content;
    tabs[active].dirty = false;
    var hit = findFile(tabs[active].name); if (hit) hit.file.content = tabs[active].content;
    if (MOCK.flinkFiles[tabs[active].name] !== undefined) MOCK.flinkFiles[tabs[active].name] = tabs[active].content;
    persistTree();
    renderTabs(); renderTree();
    UI.toast("已保存 " + tabs[active].name + tag(), "success");
  }

  function formatSql() {
    if (active < 0) { UI.toast("请先打开一个文件", "info"); return; }
    if (tabs[active].kind === "md") { UI.toast("Markdown 文件无需格式化", "info"); return; }
    if (tabs[active].readonly) { UI.toast("示例为只读文件，复制到自己的目录后再格式化", "info"); return; }
    var src = tabs[active].content;
    var out = formatSqlText(src);
    if (out === src) { UI.toast("SQL 已是规范格式", "info"); return; }
    els.input.value = out;
    onInput();                                  // 复用编辑器同步路径：重高亮 + 行号 + 脏标记
    UI.toast("已格式化 SQL", "success");
  }
  // 轻量 SQL 美化：关键字大写 + 主子句换行缩进；先占位保护字符串/标识符/注释，避免被破坏
  function formatSqlText(sql) {
    if (!sql || !sql.trim()) return sql;
    var stash = [];
    // 占位符 @@K<n>@@ 不含关键字/逗号/空白，能安全穿过下面所有变换，且不与真实数字冲突
    function keep(s) { stash.push(s); return "@@K" + (stash.length - 1) + "@@"; }
    var t = sql.replace(/\/\*[\s\S]*?\*\/|--[^\n]*|'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`/g, keep);
    t = t.replace(/[ \t]+/g, " ").replace(/ *\n */g, "\n").replace(/\n{2,}/g, "\n").trim();
    t = t.replace(/\s*,\s*/g, ", ");
    t = t.replace(/[A-Za-z_][A-Za-z0-9_]*/g, function (w) { var u = w.toUpperCase(); return (KW[u] || TY[u]) ? u : w; });
    var BREAK = ["SELECT", "FROM", "WHERE", "GROUP BY", "ORDER BY", "HAVING", "LIMIT",
      "UNION ALL", "UNION", "LEFT JOIN", "RIGHT JOIN", "INNER JOIN", "FULL JOIN", "CROSS JOIN",
      "JOIN", "ON", "INSERT INTO", "VALUES", "CREATE TABLE", "CREATE TEMPORARY TABLE",
      "CREATE VIEW", "WITH", "PARTITIONED BY"];
    BREAK.forEach(function (kw) { t = t.replace(new RegExp("\\s*\\b" + kw.replace(/ /g, "\\s+") + "\\b\\s*", "g"), "\n" + kw + " "); });
    // 复合 JOIN 被独立的 JOIN 断行拆开了，这里把前缀并回去（LEFT\nJOIN → LEFT JOIN）
    t = t.replace(/\n(LEFT|RIGHT|INNER|FULL|CROSS)\s*\nJOIN\b/gi, "\n$1 JOIN");
    t = t.replace(/\n{2,}/g, "\n").replace(/^\n/, "");
    var TOP = /^(SELECT|FROM|WHERE|GROUP BY|ORDER BY|HAVING|LIMIT|UNION|LEFT JOIN|RIGHT JOIN|INNER JOIN|FULL JOIN|CROSS JOIN|JOIN|ON|INSERT INTO|VALUES|CREATE|WITH|PARTITIONED BY)\b/;
    t = t.split("\n").map(function (ln) { ln = ln.replace(/\s+$/, ""); return (!ln || TOP.test(ln)) ? ln : "  " + ln.replace(/^\s+/, ""); }).join("\n");
    t = t.replace(/\s*;\s*/g, ";\n").replace(/\n{3,}/g, "\n\n").trim() + "\n";
    return t.replace(/@@K(\d+)@@/g, function (_, i) { return stash[+i]; });
  }

  function togglePreview() {
    if (active < 0) return;
    var t = tabs[active];
    if (t.kind !== "md") { UI.toast("仅 Markdown 文件支持预览", "info"); return; }
    t.preview = !t.preview;
    updatePreviewBtn(t);
    applyEditorView(t);
  }
  function updatePreviewBtn(t) {
    var b = document.getElementById("btnPreview"); if (!b) return;
    if (t.kind === "md") {
      b.style.display = "";
      b.classList.toggle("on", !!t.preview);
      b.innerHTML = I(t.preview ? "code" : "eye", 14) + " " + (t.preview ? "源码" : "预览");
    } else { b.style.display = "none"; }
  }

  /* ====================================================================
     十、底部面板 + 实时数据流视图
     ==================================================================== */
  function setPanel(id) {
    currentPanel = id;
    els.panelTabs.querySelectorAll(".panel-tab").forEach(function (t) { t.classList.toggle("active", t.dataset.panel === id); });
    renderPanel();
  }

  // changelog 操作标准化：兼容后端可能发的 op/kind/rowKind/changeFlag，缺省视作 +I（向后兼容只发 fields 的后端）
  function opOf(m) {
    var raw = m && (m.op || m.kind || m.rowKind || m.changeFlag || m.rowtype);
    if (raw == null) return "+I";
    var s = String(raw).toUpperCase();
    if (s === "-U" || s === "UPDATE_BEFORE" || s === "UB") return "-U";
    if (s === "+U" || s === "UPDATE_AFTER" || s === "UA" || s === "U") return "+U";
    if (s === "-D" || s === "DELETE" || s === "D") return "-D";
    return "+I";
  }
  var OP_META = {
    "+I": { cls: "i",  title: "INSERT 插入" },
    "+U": { cls: "ua", title: "UPDATE_AFTER 更新后" },
    "-U": { cls: "ub", title: "UPDATE_BEFORE 更新前" },
    "-D": { cls: "d",  title: "DELETE 删除" }
  };
  var STREAM_STATE_META = {
    live:    { cls: "live",    label: "LIVE" },
    paused:  { cls: "paused",  label: "已暂停" },
    done:    { cls: "done",    label: "已完成" },
    error:   { cls: "error",   label: "出错" },
    stopped: { cls: "stopped", label: "已停止" },
    idle:    { cls: "idle",    label: "就绪" }
  };
  function fmtElapsed(ms) {
    var s = Math.floor(ms / 1000);
    if (s < 60) return s + "s";
    var m = Math.floor(s / 60); s = s % 60;
    if (m < 60) return m + "m" + (s < 10 ? "0" : "") + s + "s";
    var h = Math.floor(m / 60); m = m % 60;
    return h + "h" + (m < 10 ? "0" : "") + m + "m";
  }
  // 紧凑 sparkline（UI.svgLine 留白/网格偏重，这里手绘小图更贴合 30px 统计条）
  function sparkSvg(points, w, h) {
    w = w || 120; h = h || 22;
    if (!points || !points.length) return '<svg width="' + w + '" height="' + h + '"></svg>';
    var max = Math.max.apply(null, points) || 1, n = points.length, pad = 1.5, d = "", area = "";
    points.forEach(function (v, i) {
      var x = (n > 1 ? (w * i / (n - 1)) : w);
      var y = pad + (h - pad * 2) * (1 - v / max);
      d += (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1) + " ";
      area += (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1) + " ";
    });
    area = "M0 " + h + " " + area.replace(/^M/, "L") + "L" + w + " " + h + " Z";
    return '<svg width="' + w + '" height="' + h + '" viewBox="0 0 ' + w + ' ' + h + '" preserveAspectRatio="none">' +
      '<path d="' + area + '" fill="var(--ide-accent)" opacity=".12"/>' +
      '<path d="' + d + '" fill="none" stroke="var(--ide-accent)" stroke-width="1.5"/></svg>';
  }

  function buildResultView() {
    var headCols = resultCols || [];
    var ths = '<th class="rs-op-h" title="changelog 操作">OP</th>' +
      headCols.map(function (c) { return "<th>" + UI.esc(c) + "</th>"; }).join("");
    els.panelBody.innerHTML =
      '<div class="rs">' +
        '<div class="rs__bar">' +
          '<span class="rs__status" id="rsStatus"></span>' +
          '<span class="rs__stat">行数 <b id="rsCount">0</b></span>' +
          '<span class="rs__stat">速率 <b id="rsRate">0</b>/s</span>' +
          '<span class="rs__stat">耗时 <b id="rsElapsed">0s</b></span>' +
          '<span class="rs__spark" id="rsSpark" title="每秒到达行数"></span>' +
          '<span class="rs__sp"></span>' +
          '<button class="rs__ctrl" id="rsPause" title="暂停/继续刷新表格">' + I("square", 12) + ' 暂停</button>' +
          '<button class="rs__ctrl rs__ctrl--on" id="rsAuto" title="自动滚动到底部">' + I("chevron", 12) + ' 自动滚动</button>' +
          '<button class="rs__ctrl" id="rsCopy" title="复制为 TSV">' + I("file", 12) + ' 复制</button>' +
          '<button class="rs__ctrl" id="rsExport" title="导出为 CSV">' + I("download", 12) + ' 导出</button>' +
          '<button class="rs__ctrl" id="rsClear" title="清空结果">' + I("trash", 12) + ' 清空</button>' +
        '</div>' +
        '<div class="rs__tablewrap" id="rsWrap">' +
          '<table class="result-table"><thead><tr>' + ths + '</tr></thead><tbody id="rsTbody"></tbody></table>' +
        '</div>' +
      '</div>';
    rsEls = {
      wrap: document.getElementById("rsWrap"), tbody: document.getElementById("rsTbody"),
      status: document.getElementById("rsStatus"), count: document.getElementById("rsCount"),
      rate: document.getElementById("rsRate"), elapsed: document.getElementById("rsElapsed"),
      spark: document.getElementById("rsSpark"), pause: document.getElementById("rsPause"),
      auto: document.getElementById("rsAuto")
    };
    rsEls.pause.addEventListener("click", togglePause);
    rsEls.auto.addEventListener("click", toggleAutoScroll);
    document.getElementById("rsCopy").addEventListener("click", copyResult);
    document.getElementById("rsExport").addEventListener("click", exportResultCsv);
    document.getElementById("rsClear").addEventListener("click", clearResult);
    applyStreamState(); applyAutoBtn(); applyPauseBtn(); updateStreamStatsUI();
  }
  function rowTr(item) {
    var tr = document.createElement("tr");
    var meta = OP_META[item.op] || OP_META["+I"];
    var html = '<td class="rs-op-c"><span class="rs-op rs-op--' + meta.cls + '" title="' + meta.title + '">' + item.op + '</span></td>';
    html += item.fields.map(function (c) { return "<td>" + UI.esc(c == null ? "" : String(c)) + "</td>"; }).join("");
    tr.innerHTML = html;
    return tr;
  }
  function rebuildResultRows() {
    if (!rsEls || !rsEls.tbody) return;
    var frag = document.createDocumentFragment();
    resultRows.forEach(function (item) { frag.appendChild(rowTr(item)); });
    rsEls.tbody.innerHTML = "";
    rsEls.tbody.appendChild(frag);
    if (autoScroll && rsEls.wrap) rsEls.wrap.scrollTop = rsEls.wrap.scrollHeight;
  }
  function appendResultRow(fields, op) {
    var item = { fields: fields, op: op };
    resultRows.push(item);
    var over = resultRows.length - RESULT_CAP;
    if (over > 0) resultRows.splice(0, over);
    if (streamPaused || currentPanel !== "result" || !rsEls || !rsEls.tbody) return;
    var tr = rowTr(item);
    tr.classList.add("rs-row--new");
    tr.addEventListener("animationend", function () { tr.classList.remove("rs-row--new"); });
    rsEls.tbody.appendChild(tr);
    while (rsEls.tbody.childElementCount > RESULT_CAP) rsEls.tbody.removeChild(rsEls.tbody.firstChild);
    if (autoScroll) rsEls.wrap.scrollTop = rsEls.wrap.scrollHeight;
  }
  // 名称保留：供 renderPanel 等「整体重渲染」调用（切回面板/流结束后重绘）
  function renderResultTable() {
    if (!resultCols && !resultSse) { els.panelBody.innerHTML = '<div class="log-view"><span class="ts">等待数据…</span></div>'; return; }
    buildResultView();
    rebuildResultRows();
  }
  function updateStreamStatsUI() {
    if (!rsEls || !rsEls.count) return;
    rsEls.count.textContent = streamStats.count.toLocaleString();
    rsEls.rate.textContent = streamStats.rateHist.length ? streamStats.rateHist[streamStats.rateHist.length - 1] : 0;
    rsEls.elapsed.textContent = streamStats.startTs ? fmtElapsed(Date.now() - streamStats.startTs) : "0s";
    rsEls.spark.innerHTML = sparkSvg(streamStats.rateHist);
  }
  function applyStreamState() {
    if (!rsEls || !rsEls.status) return;
    var meta = STREAM_STATE_META[streamState] || STREAM_STATE_META.idle;
    rsEls.status.className = "rs__status rs__status--" + meta.cls;
    rsEls.status.innerHTML = '<span class="rs__dot"></span>' + meta.label;
  }
  function setStreamState(s) { streamState = s; applyStreamState(); }
  function applyAutoBtn() { if (rsEls && rsEls.auto) rsEls.auto.classList.toggle("rs__ctrl--on", autoScroll); }
  function applyPauseBtn() {
    if (!rsEls || !rsEls.pause) return;
    rsEls.pause.classList.toggle("rs__ctrl--on", streamPaused);
    rsEls.pause.innerHTML = streamPaused ? (I("play", 12) + " 继续") : (I("square", 12) + " 暂停");
  }
  function toggleAutoScroll() {
    autoScroll = !autoScroll; applyAutoBtn();
    if (autoScroll && rsEls && rsEls.wrap) rsEls.wrap.scrollTop = rsEls.wrap.scrollHeight;
  }
  function togglePause() {
    streamPaused = !streamPaused; applyPauseBtn();
    if (streamState === "live" || streamState === "paused") setStreamState(streamPaused ? "paused" : "live");
    if (!streamPaused) rebuildResultRows();      // 恢复时补齐暂停期间到达的行
  }
  function clearResult() {
    resultRows = [];
    streamStats.count = 0; streamStats.rateHist = []; streamStats.lastTickCount = 0;
    streamStats.startTs = (streamState === "live" || streamState === "paused") ? Date.now() : 0;
    rebuildResultRows(); updateStreamStatsUI();
    UI.toast("已清空结果", "info");
  }
  function currentResultMatrix() {
    var cols = ["op"].concat(resultCols || []);
    var rows = resultRows.map(function (it) { return [it.op].concat(it.fields.map(function (c) { return c == null ? "" : String(c); })); });
    return { cols: cols, rows: rows };
  }
  function copyResult() {
    if (!resultRows.length) { UI.toast("暂无结果可复制", "info"); return; }
    var m = currentResultMatrix();
    var tsv = [m.cols.join("\t")].concat(m.rows.map(function (r) { return r.join("\t"); })).join("\n");
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(tsv).then(
        function () { UI.toast("已复制 " + m.rows.length + " 行到剪贴板", "success"); },
        function () { UI.toast("复制失败（剪贴板不可用）", "error"); }
      );
    } else { UI.toast("当前环境不支持剪贴板", "error"); }
  }
  function csvCell(v) { v = v == null ? "" : String(v); return /[",\n\r]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; }
  function exportResultCsv() {
    if (!resultRows.length) { UI.toast("暂无结果可导出", "info"); return; }
    var m = currentResultMatrix();
    var csv = [m.cols.map(csvCell).join(",")].concat(m.rows.map(function (r) { return r.map(csvCell).join(","); })).join("\r\n");
    var blob = new Blob(["﻿" + csv], { type: "text/csv;charset=utf-8" });
    var t = new Date(), p = function (n) { return (n < 10 ? "0" : "") + n; };
    var fname = "flink-result-" + t.getFullYear() + p(t.getMonth() + 1) + p(t.getDate()) +
      "-" + p(t.getHours()) + p(t.getMinutes()) + p(t.getSeconds()) + ".csv";
    var a = document.createElement("a");
    a.href = URL.createObjectURL(blob); a.download = fname;
    document.body.appendChild(a); a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); document.body.removeChild(a); }, 0);
    UI.toast("已导出 " + m.rows.length + " 行 CSV", "success");
  }
  function startStreamTick() {
    stopStreamTick();
    rsTick = setInterval(function () {
      var rate = streamStats.count - streamStats.lastTickCount;
      streamStats.lastTickCount = streamStats.count;
      streamStats.rateHist.push(rate);
      if (streamStats.rateHist.length > 40) streamStats.rateHist.shift();
      updateStreamStatsUI();
    }, 1000);
  }
  function stopStreamTick() { if (rsTick) { clearInterval(rsTick); rsTick = null; } }

  function startResultStream(sh, oh) {
    resultCols = null; resultRows = [];
    streamStats = { count: 0, startTs: Date.now(), rateHist: [], lastTickCount: 0 };
    streamPaused = false; autoScroll = true; streamState = "live";
    buildResultView();
    startStreamTick();
    var path = "/flink/result?sh=" + encodeURIComponent(sh) + "&oh=" + encodeURIComponent(oh);
    resultSse = API.sse(path, function (m) {
      if (m.type === "columns") {
        resultCols = m.columns.map(function (c) { return c.name; });
        if (currentPanel === "result") { buildResultView(); rebuildResultRows(); }
      } else if (m.type === "row") {
        streamStats.count++;
        appendResultRow(m.fields, opOf(m));
        if (currentPanel === "result" && rsEls && rsEls.count) rsEls.count.textContent = streamStats.count.toLocaleString();
      } else if (m.type === "eos") {
        setStreamState("done"); updateStreamStatsUI(); closeResultSse();
      } else if (m.type === "error") {
        setStreamState("error");
        showProblems([{ line: 1, severity: "error", message: m.message }]);
        UI.toast("运行出错：" + m.message, "error");
        closeResultSse();
      }
    });
    setRunBtn("stop");                          // 流式查询启动后，运行按钮变「停止」
  }
  function closeResultSse() {
    if (resultSse) { resultSse.close(); resultSse = null; }
    stopStreamTick();
    if (streamState === "live" || streamState === "paused") setStreamState("stopped");
    setRunBtn("run");
  }

  // 右上角运行/停止切换：仅 SELECT 流式查询进行中显示「停止」
  function setRunBtn(mode) {
    runBtnMode = mode;
    var b = document.getElementById("btnRun");
    if (!b) return;
    if (mode === "stop") {
      b.innerHTML = I("square", 14) + " 停止";
      b.classList.remove("tool-btn--run"); b.classList.add("tool-btn--stop");
      b.title = "停止当前查询";
    } else {
      b.innerHTML = I("play", 14) + " 运行";
      b.classList.remove("tool-btn--stop"); b.classList.add("tool-btn--run");
      b.title = "运行 (Ctrl+Enter)";
    }
  }
  function onRunBtn() { if (runBtnMode === "stop") stopCurrentRun(); else runQuery(); }
  function stopCurrentRun() { closeResultSse(); appendOutput("已停止查询"); UI.toast("已停止查询", "info"); }

  var outputLines = [];
  function appendOutput(line) {
    var ts = new Date().toLocaleTimeString("zh-CN", { hour12: false });
    outputLines.push(ts + "  " + line);
    if (outputLines.length > 100) outputLines.shift();
    if (currentPanel === "output") renderPanel();
  }
  function showProblems(probs) {
    setPanel("problems");
    if (!probs || !probs.length) { els.panelBody.innerHTML = '<div class="problem-row ok">' + I("check", 14) + " 当前文件无语法错误</div>"; return; }
    els.panelBody.innerHTML = probs.map(function (p) {
      var cls = p.severity === "error" ? "" : (p.severity === "warning" ? "warn" : "ok");
      var ic = p.severity === "error" ? "alert" : (p.severity === "warning" ? "alert" : "check");
      return '<div class="problem-row ' + cls + '">' + I(ic, 14) + " 行 " + (p.line || 1) + "：" + UI.esc(p.message) + "</div>";
    }).join("");
  }
  function renderGatewayDown() {
    els.panelBody.innerHTML =
      '<div class="gw-down">' +
        '<div class="gw-down__title">' + I("alert", 18) + " Flink 底座未就绪</div>" +
        '<div class="gw-down__sub">运行 / 校验 / 提交作业需要真实 Flink SQL Gateway（:8083）。请先启动 docker 底座：</div>' +
        '<pre class="gw-down__cmd">cd docker\ndocker compose up -d</pre>' +
        '<div class="gw-down__sub">就绪后点「刷新」或重开本页即可。文件编辑与数据目录浏览不受影响。</div>' +
      "</div>";
  }

  function renderPanel() {
    if (currentPanel === "result") {
      if (resultCols || resultSse) { renderResultTable(); }
      else if (st.online && !st.gateway) { renderGatewayDown(); }
      else { els.panelBody.innerHTML = '<div class="log-view"><span class="ts">点「运行」执行 SELECT 看实时结果，或运行 INSERT 提交流作业。</span></div>'; }
      return;
    }
    if (currentPanel === "output") {
      els.panelBody.innerHTML = '<div class="log-view">' + (outputLines.length ? outputLines.map(function (l) {
        return l.replace(/^(\d\d:\d\d:\d\d)/, '<span class="ts">$1</span>');
      }).join("\n") : '<span class="ts">作业提交日志将显示在这里。</span>') + "</div>";
      return;
    }
    if (currentPanel === "problems") {
      if (st.online && !st.gateway) { renderGatewayDown(); return; }
      els.panelBody.innerHTML = '<div class="problem-row ok">' + I("check", 14) + " 点「校验」对当前文件做 EXPLAIN 语法/计划校验</div>";
      return;
    }
    if (currentPanel === "terminal") {
      var line = st.gateway
        ? "Flink SQL Gateway " + (st.gatewayVersion || "") + " 已连接 — 用上方运行按钮提交 SQL。"
        : "Flink SQL Gateway 未连接（请先 docker compose up）。";
      els.panelBody.innerHTML = '<div class="term"><span class="prompt">flink@casper</span>:~$ ./sql-client.sh<br>' + line + '<br><span class="prompt">Flink SQL ></span> _</div>';
      return;
    }
  }

  /* ====================================================================
     十一、状态栏
     ==================================================================== */
  function renderStatusBar() {
    var conn;
    if (st.gateway) conn = '<span class="sb-item"><span class="sb-dot"></span>Flink ' + (st.gatewayVersion || "") + " Gateway 已连接</span>";
    else if (st.online) conn = '<span class="sb-item sb-item--warn"><span class="sb-dot sb-dot--red"></span>Flink 底座未就绪 · docker compose up</span>';
    else conn = '<span class="sb-item sb-item--warn"><span class="sb-dot sb-dot--gray"></span>未连接后端</span>';
    els.statusBar.innerHTML =
      conn +
      '<span class="sb-item btn-like" id="sbFlinkUi">' + I("link", 13) + " Flink UI</span>" +
      '<span class="sb-right">' +
        '<span class="sb-item" id="sbLn">行 1，列 1</span>' +
        '<span class="sb-item">Flink SQL</span>' +
        '<span class="sb-item">UTF-8</span>' +
      "</span>";
    els.sbLn = document.getElementById("sbLn");
    var fu = document.getElementById("sbFlinkUi"); if (fu) fu.addEventListener("click", function () { window.open(FLINK_UI, "_blank"); });
    updateCaret();
  }

  /* ====================================================================
     十二、事件绑定 / 拖拽分隔条 / 全局快捷键
     ==================================================================== */
  function bindEvents() {
    document.getElementById("btnRun").addEventListener("click", onRunBtn);
    document.getElementById("btnValidate").addEventListener("click", runValidate);
    document.getElementById("btnSave").addEventListener("click", saveFile);
    document.getElementById("btnFormat").addEventListener("click", formatSql);
    document.getElementById("btnPreview").addEventListener("click", togglePreview);

    els.panelTabs.querySelectorAll(".panel-tab").forEach(function (t) {
      t.addEventListener("click", function () { setPanel(t.dataset.panel); });
    });

    els.input.addEventListener("input", onInput);
    els.input.addEventListener("scroll", syncScroll);
    els.input.addEventListener("keydown", onEditorKeydown);
    els.input.addEventListener("click", updateCaret);
    els.input.addEventListener("keyup", function (e) {
      if (["ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Home", "End"].indexOf(e.key) >= 0) updateCaret();
    });

    document.addEventListener("keydown", function (e) {
      var mod = e.ctrlKey || e.metaKey;
      if (mod && e.key === "Enter") { e.preventDefault(); runQuery(); }
      else if (mod && (e.key === "s" || e.key === "S")) { e.preventDefault(); saveFile(); }
      else if (mod && (e.key === "p" || e.key === "P")) { e.preventDefault(); quickOpen(); }
      else if (mod && (e.key === "f" || e.key === "F")) { e.preventDefault(); openFind(); }
    });

    window.addEventListener("beforeunload", function () { closeResultSse(); stopJobsPoll(); });
  }

  function bindResizers() {
    dragResize(document.getElementById("sidebarResize"), "x", function (dx, startW) {
      var w = Math.max(160, Math.min(520, startW + dx));
      document.documentElement.style.setProperty("--ide-sidebar-width", w + "px");
    }, function () { return parseInt(getComputedStyle(document.documentElement).getPropertyValue("--ide-sidebar-width")) || 240; }, "sidebar");
    dragResize(document.getElementById("panelResize"), "y", function (dy, startH) {
      var h = Math.max(80, Math.min(window.innerHeight - 200, startH - dy));
      document.documentElement.style.setProperty("--ide-panel-height", h + "px");
    }, function () { return parseInt(getComputedStyle(document.documentElement).getPropertyValue("--ide-panel-height")) || 200; }, "panel");
  }
  function dragResize(handle, axis, apply, readStart, name) {
    if (!handle) return;
    handle.addEventListener("pointerdown", function (e) {
      e.preventDefault(); handle.classList.add("active");
      document.body.classList.add("ide-resizing", "ide-resizing-" + name);
      var start = axis === "x" ? e.clientX : e.clientY, startVal = readStart();
      function move(ev) { apply((axis === "x" ? ev.clientX : ev.clientY) - start, startVal); syncScroll(); }
      function up() {
        handle.classList.remove("active");
        document.body.classList.remove("ide-resizing", "ide-resizing-" + name);
        window.removeEventListener("pointermove", move); window.removeEventListener("pointerup", up);
      }
      window.addEventListener("pointermove", move); window.addEventListener("pointerup", up);
    });
  }

  function esc(s) { return UI.esc(s); }

  /* ---------- 启动 ---------- */
  if (window.LAYOUT && window.LAYOUT.ready) window.LAYOUT.ready(init);
  else document.addEventListener("DOMContentLoaded", init);
})();
