/* page-kafka-config.js —— Kafka 配置（topic 计数与总线联动） */
(function () {
  "use strict";
  var topics = [];
  var removed = {};   // 本地删除的 topic 名（避免轮询又拉回来）
  var online = false;
  var poll = null;

  function lagBadge(lag) {
    if (lag === 0) return '<span class="badge badge--green">0</span>';
    if (lag < 100) return '<span class="badge badge--orange">' + lag + "</span>";
    return '<span class="badge badge--red">' + lag + "</span>";
  }

  function render() {
    var body = document.getElementById("topicBody");
    body.innerHTML = topics.filter(function (t) { return !removed[t.name]; }).map(function (t) {
      var i = topics.indexOf(t);
      return "<tr>" +
        "<td class='mono'>" + UI.esc(t.name) + "</td>" +
        "<td><span class='tag layer-" + String(t.layer).toLowerCase() + "'>" + t.layer + "</span></td>" +
        "<td class='mono'>" + t.partitions + "</td>" +
        "<td class='mono'>" + t.replicas + "</td>" +
        "<td class='mono'>" + (t.count || 0).toLocaleString() + "</td>" +
        "<td>" + lagBadge(t.lag || 0) + "</td>" +
        "<td class='col-actions'>" +
          '<a class="btn btn--icon btn--ghost" href="flink-sql.html?topic=' + encodeURIComponent(t.name) + '&tpl=create" title="用 Flink 开发">' + UI.icon("code", 16) + "</a>" +
          '<button class="btn btn--icon btn--ghost" data-del="' + i + '" title="删除">' + UI.icon("trash", 16) + "</button>" +
        "</td></tr>";
    }).join("");
    body.querySelectorAll("[data-del]").forEach(function (b) {
      b.addEventListener("click", function () {
        var t = topics[+b.dataset.del];
        UI.confirm({ title: "删除 Topic", message: "确定删除 Topic「" + t.name + "」？（仅前端视图）", danger: true, okText: "删除",
          onOk: function () { removed[t.name] = true; render(); UI.toast("已从视图移除", "info"); } });
      });
    });
  }

  function load() {
    return API.get("/topics").then(function (res) {
      online = true; topics = res.topics;
    }).catch(function () {
      online = false;
      topics = MOCK.kafka.topics.map(function (t) {
        return { name: t.name, layer: t.layer, partitions: t.partitions, replicas: t.replicas, lag: t.lag, count: 0 };
      });
    });
  }

  function applyLive(apiList) {
    var byName = {};
    topics.forEach(function (t) { byName[t.name] = t; });
    apiList.forEach(function (a) {
      if (byName[a.name]) { var t = byName[a.name]; t.count = a.count; t.rate = a.rate; t.lag = a.lag; }
      else { topics.push(a); }
    });
    render();
  }

  function startPoll() {
    if (poll) return;
    poll = setInterval(function () {
      if (!online) return;
      API.get("/topics").then(function (res) { applyLive(res.topics); }).catch(function () {});
    }, 2000);
  }

  function addTopicDrawer() {
    UI.drawer({
      title: "新建 Topic",
      body:
        '<div class="field"><label class="field__label">Topic 名称</label><input class="input mono" id="ntName" placeholder="ods_new_topic"></div>' +
        '<div class="field"><label class="field__label">所属层级</label><select class="select" id="ntLayer"><option>ODS</option><option>DWD</option><option>DWS</option><option>ADS</option></select></div>' +
        '<div class="grid grid--2">' +
          '<div class="field"><label class="field__label">分区数</label><input class="input" id="ntPart" type="number" value="3"></div>' +
          '<div class="field"><label class="field__label">副本数</label><input class="input" id="ntRep" type="number" value="1"></div>' +
        "</div>",
      actions: [
        { label: "取消" },
        { label: "创建", primary: true, onClick: function () {
            var name = document.getElementById("ntName").value.trim();
            if (!name) { UI.toast("请填写 Topic 名称", "error"); return false; }
            delete removed[name];
            topics.push({ name: name, layer: document.getElementById("ntLayer").value,
              partitions: +document.getElementById("ntPart").value, replicas: +document.getElementById("ntRep").value, lag: 0, count: 0 });
            render(); UI.toast("已创建 Topic「" + name + "」（生成数据后将显示消息量）", "success");
          } }
      ]
    });
  }

  window.LAYOUT.ready(function () {
    load().then(function () {
      render(); startPoll();
    });
    document.getElementById("btnAddTopic").addEventListener("click", addTopicDrawer);
    document.getElementById("btnTest").addEventListener("click", function () {
      API.get("/topics").then(function (res) {
        UI.toast("集群可达 · 总线模式 " + res.bus + " · " + res.topics.length + " 个 Topic", "success");
      }).catch(function () { UI.toast("后端未启动，无法测试连接", "error"); });
    });
  });
})();
