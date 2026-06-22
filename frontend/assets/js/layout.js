/* ============================================================
   layout.js —— 注入应用外壳
   读取 body[data-page] / body[data-title]，构建 .app 栅格：
   sidebar(品牌+导航占位) | main(topbar + 页面已有的 .content)
   再调用 NAV.mount 渲染侧边栏并高亮当前页。
   Flink SQL 等整屏页可用 body[data-shell="bare"] 跳过外壳。
   ============================================================ */
(function () {
  "use strict";

  function build() {
    var body = document.body;
    var page = body.dataset.page || "";
    var title = body.dataset.title || document.title || "";
    var crumb = body.dataset.crumb || "";

    // 整屏页（如 IDE）自带布局，跳过通用外壳，仅渲染导航若存在
    if (body.dataset.shell === "bare") {
      if (window.NAV) window.NAV.mount(page);
      document.dispatchEvent(new Event("shell:ready"));
      return;
    }

    // 取出页面正文（<main class="content">）
    var content = body.querySelector("main.content");
    if (!content) { content = document.createElement("main"); content.className = "content"; }
    content.remove();

    var app = document.createElement("div");
    app.className = "app";
    app.innerHTML =
      '<aside class="sidebar">' +
        '<div class="sidebar__brand">' +
          '<div class="sidebar__logo">C</div>' +
          '<div class="sidebar__title">实时数仓<small>Casper · 2.0</small></div>' +
        "</div>" +
        '<nav class="sidebar__nav"></nav>' +
      "</aside>" +
      '<div class="main">' +
        '<header class="topbar">' +
          (crumb ? '<span class="topbar__crumb">' + crumb + "</span>" : "") +
          '<span class="topbar__title">' + title + "</span>" +
          '<div class="topbar__actions" id="topbarActions"></div>' +
        "</header>" +
      "</div>";

    app.querySelector(".main").appendChild(content);

    // 用 app 替换 body 内容（保留脚本标签：脚本在 body 末尾，已执行/将执行）
    body.insertBefore(app, body.firstChild);

    if (title) document.title = title + " · 实时数仓";
    if (window.NAV) window.NAV.mount(page);

    // 通知页面脚本：外壳已就绪，可安全操作 .content / topbar
    document.dispatchEvent(new Event("shell:ready"));
  }

  // 提供给页面：往 topbar 右侧塞动作按钮 + 就绪回调
  window.LAYOUT = {
    addAction: function (node) {
      var host = document.getElementById("topbarActions");
      if (host) host.appendChild(node);
      return node;
    },
    ready: function (fn) {
      if (window.__shellReady) return fn();
      document.addEventListener("shell:ready", function () { fn(); }, { once: true });
    }
  };

  document.addEventListener("shell:ready", function () { window.__shellReady = true; }, { once: true });

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", build);
  } else {
    build();
  }
})();
