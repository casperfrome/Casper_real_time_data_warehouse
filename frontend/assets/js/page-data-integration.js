/* page-data-integration.js —— 数据集成（流转方式卡片化版）
   每个集成任务渲染成一条可视化链路卡片（源 → Kafka → Flink，复用 .pnode/.pconn 流动动画）。
   新建走「流转模板画廊 → 引导表单」；启停真实驱动「源→Kafka」采集段，
   Flink 阶段读取 /flink/jobs 下游作业状态并可跳转 IDE。
   任务详情抽屉：链路图 + 改 schema / 启停 / SSE 实时预览 / 吞吐 sparkline / 导出 NDJSON。
   后端不可达时全程本地模拟回退。复用 window.API / window.UI / window.FLOW。 */
(function () {
  "use strict";

  var tasks = [];
  var metrics = {};      // id -> { status, count, rate }
  var flinkJobs = {};    // sourceTopic -> flink job
  var online = false;
  var poll = null;

  var TYPES = ["int", "string", "double", "boolean", "timestamp"];
  var FLOW = window.FLOW;

  function patternOf(t) { return FLOW.fromTask(t); }

  /* ---------- 状态 / 指标小工具 ---------- */
  function statusCell(s) {
    return s === "running"
      ? '<span class="badge badge--green"><span class="dot"></span>运行中</span>'
      : '<span class="badge badge--gray"><span class="dot"></span>已停止</span>';
  }
  function curStatus(t) {
    return online && metrics[t.id] ? metrics[t.id].status : t.status;
  }
  function flinkStatusHTML(t) {
    var link = "flink-sql.html?topic=" + encodeURIComponent(t.target || "") + "&tpl=create";
    var job = flinkJobs[t.target];
    if (job) {
      var run = job.status === "running";
      return '<span class="status-dot ' + (run ? "green" : "gray") + '"></span>' +
        '<a class="di-flink-mini" href="' + link + '">' + UI.esc(job.name || job.file || "下游作业") + "</a>";
    }
    return '<a class="di-flink-mini" href="' + link + '">去 Flink 开发 →</a>';
  }

  /* ---------- 链路渲染（卡片用，带 data-stage 占位供 refreshLive 填充） ---------- */
  function cardChain(p, task) {
    var running = curStatus(task) === "running";
    var out = "";
    p.stages.forEach(function (s, i) {
      if (i) out += '<div class="pconn' + (running ? "" : " is-idle") + '"></div>';
      var sub = s.topicStage ? (task.target || "—") : s.sub;
      var live = "";
      if (s.topicStage) live = '<div class="pnode__status" data-stage="kafka"><span class="muted">—</span></div>';
      else if (s.flinkStage) live = '<div class="pnode__status" data-stage="flink"><span class="muted">—</span></div>';
      out += '<div class="pnode"><div class="pnode__icon box-' + s.layer + '">' + UI.icon(s.icon, 20) + "</div>" +
        '<div class="pnode__title">' + UI.esc(s.title) + "</div>" +
        '<div class="pnode__sub' + (s.topicStage ? " mono" : "") + '">' + UI.esc(sub) + "</div>" + live + "</div>";
    });
    return '<div class="pipeline pipeline--compact">' + out + "</div>";
  }
  // 抽屉 / 表单用：一次性把 Flink 状态写死，不依赖 refreshLive
  function chainHTML(p, task) {
    var running = task && curStatus(task) === "running";
    var out = "";
    p.stages.forEach(function (s, i) {
      if (i) out += '<div class="pconn' + (running ? "" : " is-idle") + '"></div>';
      var sub = s.topicStage ? ((task && task.target) || "目标 Topic") : s.sub;
      var status = (s.flinkStage && task) ? '<div class="pnode__status">' + flinkStatusHTML(task) + "</div>" : "";
      out += '<div class="pnode"><div class="pnode__icon box-' + s.layer + '">' + UI.icon(s.icon, 20) + "</div>" +
        '<div class="pnode__title">' + UI.esc(s.title) + "</div>" +
        '<div class="pnode__sub' + (s.topicStage ? " mono" : "") + '">' + UI.esc(sub) + "</div>" + status + "</div>";
    });
    return '<div class="pipeline pipeline--compact">' + out + "</div>";
  }

  /* ---------- 卡片列表渲染 ---------- */
  function cardHTML(t, i) {
    var p = patternOf(t);
    var running = curStatus(t) === "running";
    return '<div class="card flow-card" data-i="' + i + '">' +
      '<div class="flow-card__head">' +
        '<div class="flow-card__id">' +
          '<span class="flow-card__name mono">' + UI.esc(t.name) + "</span>" +
          '<span class="badge badge--gray flow-card__pattern">' + UI.esc(p.name) + "</span>" +
        "</div>" +
        '<span class="flow-card__status" data-live="status">' + statusCell(running ? "running" : "stopped") + "</span>" +
        '<div class="flow-card__actions">' +
          '<button class="btn btn--icon btn--ghost" data-toggle="' + i + '" title="' + (running ? "停止" : "启动") + '">' + UI.icon(running ? "square" : "play", 16) + "</button>" +
          '<button class="btn btn--icon btn--ghost" data-config="' + i + '" title="配置 / 详情">' + UI.icon("sliders", 16) + "</button>" +
          '<button class="btn btn--icon btn--ghost" data-del="' + i + '" title="删除">' + UI.icon("trash", 16) + "</button>" +
        "</div>" +
      "</div>" +
      '<div class="flow-card__body">' + cardChain(p, t) + "</div>" +
    "</div>";
  }

  function render() {
    var list = document.getElementById("flowList");
    if (!list) return;
    if (!tasks.length) {
      list.innerHTML = '<div class="card"><div class="empty">' + UI.icon("flow", 30) +
        "<p>还没有数据流转任务</p>" +
        '<button class="btn btn--primary btn--sm" id="emptyNew">+ 新建流转</button></div></div>';
      var b = list.querySelector("#emptyNew");
      if (b) b.addEventListener("click", newFlowDrawer);
      return;
    }
    list.innerHTML = tasks.map(function (t, i) { return cardHTML(t, i); }).join("");
    list.querySelectorAll("[data-config]").forEach(function (b) {
      b.addEventListener("click", function () { detailDrawer(+b.dataset.config); });
    });
    list.querySelectorAll("[data-toggle]").forEach(function (b) {
      b.addEventListener("click", function () { toggle(+b.dataset.toggle); });
    });
    list.querySelectorAll("[data-del]").forEach(function (b) {
      b.addEventListener("click", function () { del(+b.dataset.del); });
    });
    refreshLive();
  }

  // 仅原地更新动态部分（状态 / 吞吐 / 动画 / Flink 下游），不重建 DOM（避免流动动画重启）
  function refreshLive() {
    var list = document.getElementById("flowList");
    if (!list) return;
    tasks.forEach(function (t, i) {
      var card = list.querySelector('.flow-card[data-i="' + i + '"]');
      if (!card) return;
      var running = curStatus(t) === "running";
      var sEl = card.querySelector('[data-live="status"]');
      if (sEl) sEl.innerHTML = statusCell(running ? "running" : "stopped");
      var tg = card.querySelector("[data-toggle]");
      if (tg) { tg.title = running ? "停止" : "启动"; tg.innerHTML = UI.icon(running ? "square" : "play", 16); }
      card.querySelectorAll(".pconn").forEach(function (c) { c.classList.toggle("is-idle", !running); });
      var k = card.querySelector('[data-stage="kafka"]');
      if (k) {
        var m = online ? metrics[t.id] : null;
        if (m && running) {
          k.innerHTML = '<span class="mono">' + (m.rate || 0) + "</span> 条/秒 · <span class='mono'>" +
            (m.count || 0).toLocaleString() + "</span>";
        } else {
          k.innerHTML = '<span class="muted">' + (running ? "运行中" : "已停止") + "</span>";
        }
      }
      var f = card.querySelector('[data-stage="flink"]');
      if (f) f.innerHTML = flinkStatusHTML(t);
    });
  }

  /* ---------- 数据加载 ---------- */
  function load() {
    return API.get("/integration/tasks").then(function (list) {
      tasks = list; online = true;
    }).catch(function () {
      online = false;
      tasks = MOCK.integrations.map(function (t, i) {
        return { id: "m" + i, name: t.name, source: t.source, target: t.target,
          source_type: t.mode === "CDC" ? "MySQL CDC" : "Faker JSON", mode: t.mode,
          pattern: t.pattern || "", status: t.status, rate: 30,
          schema: (t.schema || []).map(function (f) { return { field: f.field, type: f.type, faker: f.faker }; }) };
      });
    });
  }
  function loadFlinkJobs() {
    if (!online) { flinkJobs = {}; return Promise.resolve(); }
    return API.get("/flink/jobs").then(function (arr) {
      flinkJobs = {};
      (arr || []).forEach(function (j) { if (j.source && !flinkJobs[j.source]) flinkJobs[j.source] = j; });
    }).catch(function () { flinkJobs = {}; });
  }
  function refresh() { return load().then(render); }

  /* ---------- 启停 / 删除 ---------- */
  function toggle(i) {
    var t = tasks[i];
    var run = curStatus(t) === "running";
    if (!online) {
      t.status = run ? "stopped" : "running"; render();
      UI.toast("流转「" + t.name + "」已" + (run ? "停止" : "启动") + "（本地模拟）", "info");
      return;
    }
    var p = run ? API.post("/integration/tasks/" + t.id + "/stop")
                : API.post("/integration/tasks/" + t.id + "/start");
    p.then(refresh).then(function () {
      UI.toast("流转「" + t.name + "」已" + (run ? "停止" : "启动"), "info");
    }).catch(function () { UI.toast("操作失败：后端未启动", "error"); });
  }

  function del(i) {
    var t = tasks[i];
    UI.confirm({ title: "删除流转", message: "确定删除流转任务「" + t.name + "」？", danger: true, okText: "删除",
      onOk: function () {
        if (!online) { tasks.splice(i, 1); render(); UI.toast("已删除（本地模拟）", "info"); return; }
        API.del("/integration/tasks/" + t.id).then(refresh).then(function () {
          UI.toast("已删除流转「" + t.name + "」", "info");
        }).catch(function () { UI.toast("删除失败：后端未启动", "error"); });
      } });
  }

  /* ---------- 共享：引导表单字段（pattern 驱动，无源类型下拉） ---------- */
  function fieldHTML(label, inner) {
    return '<div class="field"><label class="field__label">' + label + "</label>" + inner + "</div>";
  }
  function srcForInput(cfg, p) {
    var s = cfg.source || "";
    if (p.config && p.config.needsMysqlConn) return s.replace(/^MySQL\s*·\s*/, "");
    return s === p.source_type ? "" : s;   // 避免把 "Faker JSON" 当源回显
  }
  function configFieldsHTML(cfg, p) {
    p = p || FLOW.fromTask(cfg);
    var c = p.config || {};
    var nameph = p.source_type === "MySQL CDC" ? "order_cdc" : "user_event_faker";
    var html = fieldHTML("任务名称", '<input class="input mono" id="cfgName" placeholder="' + nameph + '" value="' + UI.esc(cfg.name || "") + '">');
    if (c.needsMysqlConn) {
      html += fieldHTML("MySQL 连接", '<select class="select" id="cfgConn"><option value="">加载中…</option></select>');
    }
    html += fieldHTML(c.srcLabel || "源 / 描述",
      '<input class="input mono" id="cfgSrc" placeholder="' + UI.esc(c.srcPlaceholder || "") + '" value="' + UI.esc(srcForInput(cfg, p)) + '">');
    html += fieldHTML("目标 Topic", '<input class="input mono" id="cfgTopic" placeholder="ods_xxx" value="' + UI.esc(cfg.target || "") + '">');
    html += fieldHTML("生成速率 (条/秒)", '<input class="input" id="cfgRate" type="number" min="1" max="5000" value="' + (cfg.rate || c.defaultRate || 30) + '">');
    return html;
  }
  function readConfig(root, p) {
    var q = function (id) { var e = root.querySelector("#" + id); return e ? e.value : ""; };
    var src = (q("cfgSrc") || "").trim();
    var c = {
      name: (q("cfgName") || "").trim(),
      source_type: p.source_type,
      pattern: p.pattern,
      target: (q("cfgTopic") || "").trim(),
      rate: Math.max(1, Math.min(+q("cfgRate") || (p.config.defaultRate || 30), 5000))
    };
    c.source = p.config.needsMysqlConn ? (src ? "MySQL · " + src : "") : src;
    return c;
  }
  function loadConns(root) {
    var sel = root.querySelector("#cfgConn");
    if (!sel) return;
    function fill(listv) {
      if (!listv || !listv.length) { sel.innerHTML = '<option value="">（无连接，可手填 库.表）</option>'; return; }
      sel.innerHTML = listv.map(function (c) {
        var label = c.name + " — " + c.host + ":" + c.port + (c.db ? "/" + c.db : "");
        return '<option data-db="' + UI.esc(c.db || "") + '">' + UI.esc(label) + "</option>";
      }).join("");
      sel.addEventListener("change", function () {
        var opt = sel.options[sel.selectedIndex];
        var db = opt && opt.getAttribute("data-db");
        var srcIn = root.querySelector("#cfgSrc");
        if (db && srcIn && !srcIn.value) srcIn.value = db + ".";
      });
    }
    if (!online) { fill(MOCK.mysql); return; }
    API.get("/mysql/connections").then(fill).catch(function () { fill(MOCK.mysql); });
  }

  /* ---------- 共享：字段 schema 编辑器 ---------- */
  function renderSchema(box, schema, locked) {
    box.innerHTML = schema.map(function (f, i) {
      return '<div class="schema-row">' +
        '<input class="input mono" data-i="' + i + '" data-k="field" value="' + UI.esc(f.field) + '" placeholder="字段">' +
        '<select class="select" data-i="' + i + '" data-k="type">' +
          TYPES.map(function (t) { return "<option" + (t === f.type ? " selected" : "") + ">" + t + "</option>"; }).join("") +
        "</select>" +
        '<input class="input mono" data-i="' + i + '" data-k="faker" value="' + UI.esc(f.faker) + '" placeholder="faker 规则">' +
        '<button class="schema-row__del" data-del="' + i + '" title="删除">&times;</button>' +
        "</div>";
    }).join("");
    box.querySelectorAll("input,select").forEach(function (inp) {
      inp.disabled = locked;
      if (inp.dataset.k) inp.addEventListener("input", function () { schema[+inp.dataset.i][inp.dataset.k] = inp.value; });
    });
    box.querySelectorAll("[data-del]").forEach(function (b) {
      b.disabled = locked;
      b.addEventListener("click", function () { if (locked) return; schema.splice(+b.dataset.del, 1); renderSchema(box, schema, locked); });
    });
  }

  /* ---------- 共享：控制台 / sparkline / 本地合成 ---------- */
  function escJson(s) {
    return s.replace(/[&<>]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]; });
  }
  function highlight(obj) {
    return escJson(JSON.stringify(obj))
      .replace(/"([^"]+)":/g, '"<span class="k">$1</span>":')
      .replace(/:"([^"]*)"/g, ':"<span class="s">$1</span>"')
      .replace(/:(\d[\d.]*)/g, ':<span class="n">$1</span>');
  }
  function pushLine(cons, offset, value) {
    var empty = cons.querySelector(".stream-empty");
    if (empty) cons.innerHTML = "";
    var line = document.createElement("span");
    line.className = "stream-line";
    line.innerHTML = '<span class="off">#' + offset + "</span>" + highlight(value);
    cons.appendChild(line);
    while (cons.childElementCount > 60) cons.removeChild(cons.firstChild);
    cons.scrollTop = cons.scrollHeight;
  }
  function synth(schema) {
    var o = {};
    schema.forEach(function (f) {
      o[f.field] = f.type === "int" ? Math.floor(Math.random() * 99999)
        : f.type === "double" ? +(Math.random() * 1000).toFixed(2)
        : f.type === "boolean" ? Math.random() > 0.5
        : f.type === "timestamp" ? Math.floor(Date.now() / 1000)
        : "sample_" + Math.floor(Math.random() * 1000);
    });
    return o;
  }
  function synthBinlog(schema, src, style) {
    var ops = ["c", "u", "u", "d"], op = ops[Math.floor(Math.random() * ops.length)];
    var after = synth(schema), before = (op === "u" || op === "d") ? synth(schema) : null;
    var m = (src || "").match(/([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)/);
    var db = m ? m[1] : "cdc", table = m ? m[2] : "rows";
    var pos = Math.floor(Math.random() * 100000), now = Date.now();
    if (style === "debezium") {
      return {
        op: op, ts_ms: now,
        before: op === "c" ? null : before, after: op === "d" ? null : after,
        source: { version: "2.5.0.Final", connector: "mysql", name: "dbserver1." + db, ts_ms: now,
          snapshot: "false", db: db, table: table, server_id: 1, file: "mysql-bin.000001", pos: pos, row: 0 },
        transaction: null
      };
    }
    return {
      source: { db: db, table: table, server_id: 1, file: "mysql-bin.000001", pos: pos },
      op: op, before: op === "c" ? null : before, after: op === "d" ? null : after, ts_ms: now
    };
  }

  /* ---------- 新建流转：画廊 → 引导表单 ---------- */
  function defaultSchema(p) {
    if (p.source_type === "MySQL CDC") {
      return [
        { field: "id", type: "int", faker: "pyint(1,1000000)" },
        { field: "user_id", type: "int", faker: "pyint(1,100000)" },
        { field: "amount", type: "double", faker: "pyfloat(2)" },
        { field: "status", type: "string", faker: "random_element([CREATED,PAID,CANCELLED])" }
      ];
    }
    return [
      { field: "id", type: "int", faker: "pyint(1,100000)" },
      { field: "name", type: "string", faker: "name()" },
      { field: "amount", type: "double", faker: "pyfloat(2)" }
    ];
  }
  function miniChain(p) {
    return p.stages.map(function (s, i) {
      return (i ? '<span class="pipe-arrow">→</span>' : "") +
        '<span class="pipe-chip"><span class="flow-chip-ico box-' + s.layer + '">' + UI.icon(s.icon, 12) + "</span>" + UI.esc(s.title) + "</span>";
    }).join("");
  }
  function newFlowDrawer() {
    var dref;
    function gallery(root) {
      root.querySelector(".drawer__title").textContent = "新建流转 · 选择流转方式";
      var wrap = root.querySelector("#flowWizard");
      wrap.innerHTML = '<p class="flow-wizard__hint">选择一种数据流转方式，下一步填写该模板的接入配置。</p>' +
        '<div class="flow-gallery">' + FLOW.list().map(function (p) {
          return '<button class="flow-gallery__card" data-pid="' + p.id + '">' +
            '<div class="flow-gallery__name">' + UI.esc(p.name) + "</div>" +
            '<div class="flow-gallery__chain pipe-mini">' + miniChain(p) + "</div>" +
            '<div class="flow-gallery__desc">' + UI.esc(p.desc) + "</div>" +
          "</button>";
        }).join("") + "</div>";
      wrap.querySelectorAll(".flow-gallery__card").forEach(function (c) {
        c.addEventListener("click", function () { form(root, FLOW.byId(c.dataset.pid)); });
      });
    }
    function form(root, p) {
      var schema = p.config.needsSchema ? defaultSchema(p) : [];
      root.querySelector(".drawer__title").textContent = "新建流转 · " + p.name;
      var wrap = root.querySelector("#flowWizard");
      wrap.innerHTML =
        '<div class="flow-form__chain">' + chainHTML(p, null) + "</div>" +
        configFieldsHTML({ rate: p.config.defaultRate }, p) +
        (p.config.needsSchema ?
          ('<div class="di-sec"><div class="di-sec__head"><h4>字段 Schema' + (p.source_type === "MySQL CDC" ? "（CDC 行镜像）" : "") + "</h4>" +
            '<div class="di-tools"><button class="btn btn--sm" id="ntAdd">+ 字段</button></div></div>' +
            '<div class="schema-rows" id="ntSchema"></div></div>') : "") +
        '<div class="di-btnrow flow-form__foot">' +
          '<button class="btn" id="ntBack">返回</button>' +
          '<button class="btn" id="ntCreate">创建</button>' +
          '<button class="btn btn--primary" id="ntStart">创建并启动</button>' +
        "</div>";
      if (p.config.needsMysqlConn) loadConns(root);
      if (p.config.needsSchema) {
        var box = wrap.querySelector("#ntSchema");
        renderSchema(box, schema, false);
        wrap.querySelector("#ntAdd").addEventListener("click", function () {
          schema.push({ field: "new_field", type: "string", faker: "word()" });
          renderSchema(box, schema, false);
        });
      }
      wrap.querySelector("#ntBack").addEventListener("click", function () { gallery(root); });
      wrap.querySelector("#ntCreate").addEventListener("click", function () { submitCreate(root, p, schema, false, dref); });
      wrap.querySelector("#ntStart").addEventListener("click", function () { submitCreate(root, p, schema, true, dref); });
    }
    dref = UI.drawer({
      title: "新建流转",
      body: '<div id="flowWizard"></div>',
      onOpen: function (root) {
        var foot = root.querySelector(".drawer__foot");
        if (foot) foot.remove();
        gallery(root);
      }
    });
  }
  function submitCreate(root, p, schema, andStart, dref) {
    var c = readConfig(root, p);
    if (!c.name) { UI.toast("请填写任务名称", "error"); return; }
    var body = {
      name: c.name, source: c.source || c.source_type, target: c.target || "ods_new",
      source_type: c.source_type, pattern: c.pattern, rate: c.rate,
      schema: schema, status: andStart ? "running" : "stopped"
    };
    if (!online) {
      body.id = "m" + Date.now(); body.mode = c.source_type === "MySQL CDC" ? "CDC" : "实时";
      tasks.push(body); render();
      UI.toast("已创建" + (andStart ? "并启动" : "") + "（本地模拟）", "success");
      dref.close(); return;
    }
    API.post("/integration/tasks", body).then(refresh).then(function () {
      UI.toast("已创建" + (andStart ? "并启动" : "") + "「" + c.name + "」", "success");
      dref.close();
    }).catch(function () { UI.toast("创建失败：后端未启动", "error"); });
  }

  /* ---------- 任务详情 / 编辑抽屉 ---------- */
  function detailDrawer(idx) {
    var task = tasks[idx];
    var p = patternOf(task);
    var schema = (task.schema || []).map(function (f) { return { field: f.field, type: f.type, faker: f.faker }; });
    var isCDC = p.source_type === "MySQL CDC";
    var dbzStyle = task.pattern === "binlog-debezium-kafka-flink" ? "debezium" : "cdc";
    var running = curStatus(task) === "running";
    var panel = null, es = null, dpoll = null, localTimer = null;
    var rateHist = [], localOffset = 0, localCount = 0;

    function $(id) { return panel.querySelector("#" + id); }

    var body = '<div class="flow-form__chain">' + chainHTML(p, task) + "</div>" +
      configFieldsHTML(task, p) +
      '<div class="di-link-row"><a class="di-flink-link" href="flink-sql.html?topic=' + encodeURIComponent(task.target || "") + '&tpl=create">' +
        UI.icon("code", 14) + " 在 Flink SQL 中开发下游（" + UI.esc(task.target || "") + "）</a></div>" +
      '<div class="di-sec"><div class="di-sec__head"><h4>字段 Schema' + (isCDC ? "（CDC 行镜像）" : "") + "</h4>" +
        '<div class="di-tools"><button class="btn btn--sm" id="diAddField">+ 字段</button>' +
        '<button class="btn btn--sm btn--primary" id="diSave">保存配置</button></div></div>' +
        '<div class="schema-rows" id="diSchema"></div></div>' +
      '<div class="di-sec"><div class="di-sec__head"><h4>运行</h4></div>' +
        '<div class="di-live"><div class="di-live__col"><div class="di-muted">已生成</div>' +
          '<div class="di-live__num" id="diCount">0</div></div>' +
        '<div class="di-live__col"><div class="di-muted">实时吞吐 <strong id="diRateNow">0</strong> 条/秒</div>' +
          '<div class="spark" id="diSpark"></div></div></div>' +
        '<div class="di-btnrow"><button class="btn btn--primary" id="diStart">启动</button>' +
        '<button class="btn btn--danger" id="diStop" disabled>停止</button></div></div>' +
      '<div class="di-sec"><div class="di-sec__head"><h4>实时输出 (SSE)</h4>' +
        '<div class="di-tools"><button class="btn btn--sm" id="diExport">导出 NDJSON</button></div></div>' +
        '<div class="stream-console stream-console--drawer" id="diConsole"></div></div>';

    function clearConsole() { $("diConsole").innerHTML = '<span class="stream-empty">点「启动」后这里实时滚动后端记录…</span>'; }
    function renderSpark(rate) {
      $("diRateNow").textContent = rate;
      rateHist.push(rate); if (rateHist.length > 30) rateHist.shift();
      var pts = rateHist.length > 1 ? rateHist : rateHist.concat(rateHist);
      $("diSpark").innerHTML = UI.svgLine([{ color: "#0a84ff", points: pts }], { height: 54, width: 170 });
    }
    function setRunning(on) {
      running = on;
      $("diStart").disabled = on;
      $("diStop").disabled = !on;
      ["cfgName", "cfgConn", "cfgSrc", "cfgTopic", "cfgRate", "diSave", "diAddField"].forEach(function (id) {
        var e = $(id); if (e) e.disabled = on;
      });
      renderSchema($("diSchema"), schema, on);
    }

    function attachLive() {
      es = API.sse("/integration/tasks/" + task.id + "/preview", function (m) { pushLine($("diConsole"), m.offset, m.value); });
      dpoll = setInterval(function () {
        API.get("/integration/metrics").then(function (arr) {
          var m = null; arr.forEach(function (x) { if (x.id === task.id) m = x; });
          if (m) { $("diCount").textContent = (m.count || 0).toLocaleString(); renderSpark(m.rate || 0); }
        }).catch(function () {});
      }, 1000);
    }
    function startLocal() {
      $("diConsole").innerHTML = ""; rateHist = []; localOffset = 0;
      var rate = readConfig(panel, p).rate;
      localTimer = setInterval(function () {
        var n = Math.max(1, Math.round(rate / 5)); localCount += n; localOffset += n;
        $("diCount").textContent = localCount.toLocaleString();
        renderSpark(rate);
        var src = $("cfgSrc").value;
        pushLine($("diConsole"), localOffset, isCDC ? synthBinlog(schema, src, dbzStyle) : synth(schema));
      }, 200);
    }
    function teardownLive() {
      if (es) { es.close(); es = null; }
      if (dpoll) { clearInterval(dpoll); dpoll = null; }
      if (localTimer) { clearInterval(localTimer); localTimer = null; }
    }

    function payload() {
      var c = readConfig(panel, p);
      return { c: c, body: {
        name: c.name, source: c.source || c.source_type, target: c.target || "ods_new",
        source_type: c.source_type, pattern: c.pattern, rate: c.rate, schema: schema
      } };
    }
    function save() {
      var pl = payload();
      if (!pl.c.name) { UI.toast("请填写任务名称", "error"); return; }
      if (!online) {
        var m = pl.c.source_type === "MySQL CDC" ? "CDC" : "实时";
        tasks[idx] = Object.assign({}, task, pl.body, { id: task.id, mode: m, status: task.status });
        task = tasks[idx]; render(); UI.toast("已保存（本地模拟）", "info"); return;
      }
      API.put("/integration/tasks/" + task.id, pl.body).then(function (u) {
        tasks[idx] = u; task = u; render(); UI.toast("配置已保存", "success");
      }).catch(function () { UI.toast("保存失败：后端未启动", "error"); });
    }
    function start() {
      var pl = payload();
      if (!pl.c.name) { UI.toast("请填写任务名称", "error"); return; }
      if (!online) {
        setRunning(true); clearConsole(); startLocal();
        tasks[idx].status = "running"; render(); UI.toast("已启动（本地模拟）", "info"); return;
      }
      API.put("/integration/tasks/" + task.id, pl.body).then(function (u) {
        tasks[idx] = u; task = u;
        return API.post("/integration/tasks/" + task.id + "/start");
      }).then(function () {
        setRunning(true); clearConsole(); $("diConsole").innerHTML = ""; rateHist = []; attachLive();
        render(); UI.toast("已启动「" + task.name + "」", "success");
      }).catch(function () { UI.toast("启动失败：后端未启动", "error"); });
    }
    function stop() {
      if (!online) {
        teardownLive(); setRunning(false); tasks[idx].status = "stopped"; render();
        UI.toast("已停止（本地模拟）", "info"); return;
      }
      API.post("/integration/tasks/" + task.id + "/stop").then(function () {
        teardownLive(); setRunning(false); task.status = "stopped"; tasks[idx] = task; render();
        UI.toast("已停止", "info");
      }).catch(function () { UI.toast("停止失败：后端未启动", "error"); });
    }
    function exportNd() {
      if (!online) { UI.toast("后端未启动，无法导出", "error"); return; }
      var go = function () {
        window.open(API.urlOf("/integration/tasks/" + task.id + "/export?count=200"), "_blank");
        UI.toast("已导出 200 条 NDJSON", "success");
      };
      if (running) { go(); return; }
      API.put("/integration/tasks/" + task.id, payload().body)
        .then(function (u) { tasks[idx] = u; task = u; render(); }).then(go).catch(go);
    }

    UI.drawer({
      title: "流转 · " + task.name,
      body: body,
      onOpen: function (root) {
        panel = root;
        clearConsole();
        $("diAddField").addEventListener("click", function () {
          if (running) return;
          schema.push({ field: "new_field", type: "string", faker: "word()" });
          renderSchema($("diSchema"), schema, running);
        });
        $("diSave").addEventListener("click", function () { if (!running) save(); });
        $("diStart").addEventListener("click", function () { if (!running) start(); });
        $("diStop").addEventListener("click", function () { if (running) stop(); });
        $("diExport").addEventListener("click", function () { exportNd(); });
        if (task.pattern && task.pattern.indexOf("binlog") === 0 && $("cfgConn")) loadConns(root);
        setRunning(running);
        if (running) { if (online) attachLive(); else startLocal(); }
      },
      onClose: function () { teardownLive(); },
      actions: [{ label: "关闭" }]
    });
  }

  /* ---------- 指标 / 下游作业轮询 ---------- */
  function startPoll() {
    if (poll) return;
    poll = setInterval(function () {
      if (!online) return;
      Promise.all([
        API.get("/integration/metrics").catch(function () { return null; }),
        API.get("/flink/jobs").catch(function () { return null; })
      ]).then(function (res) {
        if (res[0]) { metrics = {}; res[0].forEach(function (m) { metrics[m.id] = m; }); }
        if (res[1]) { flinkJobs = {}; res[1].forEach(function (j) { if (j.source && !flinkJobs[j.source]) flinkJobs[j.source] = j; }); }
        refreshLive();
      });
    }, 1500);
  }

  window.LAYOUT.ready(function () {
    refresh().then(function () {
      if (!online) UI.toast("后端未启动，展示本地数据（启停 / 预览为模拟）", "error");
      return loadFlinkJobs();
    }).then(function () { refreshLive(); startPoll(); });
    document.getElementById("btnNew").addEventListener("click", newFlowDrawer);
  });
})();
