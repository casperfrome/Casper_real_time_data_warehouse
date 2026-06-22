/* ============================================================
   nav.js —— 侧边栏导航
   内置导航树 → 渲染 aside.sidebar → 按 body[data-page] 高亮/展开
   分组可折叠（iOS 缓动）。所有页面共用，保证导航一致。
   ============================================================ */
(function () {
  "use strict";

  // 导航结构：单项 or 分组（含 children）
  var NAV = [
    { page: "overview", title: "链路总览", icon: "home", href: "index.html" },
    {
      group: "基础配置", icon: "settings", key: "base",
      children: [
        { page: "mysql-config", title: "MySQL 配置", icon: "database", href: "mysql-config.html" },
        { page: "kafka-config", title: "Kafka 配置", icon: "server", href: "kafka-config.html" }
      ]
    },
    { page: "data-integration", title: "数据集成", icon: "flow", href: "data-integration.html" },
    { page: "flink-sql", title: "Flink SQL 数据开发", icon: "code", href: "flink-sql.html" },
    { page: "lineage", title: "数据血缘", icon: "branch", href: "lineage.html" },
    {
      group: "数据应用", icon: "chart", key: "app",
      children: [
        { page: "bi-dataset", title: "BI 数据集", icon: "table", href: "bi-dataset.html" },
        { page: "bi-builder", title: "BI 搭建", icon: "layout", href: "bi-builder.html" }
      ]
    }
  ];

  function I(name, size) { return window.UI.icon(name, size); }

  function itemHTML(it) {
    return '<a class="nav-item" data-page="' + it.page + '" href="' + it.href + '">' +
      I(it.icon, 18).replace('class="icon"', 'class="icon nav-item__icon"') +
      "<span>" + it.title + "</span></a>";
  }

  function render(current) {
    var html = "";
    NAV.forEach(function (node) {
      if (node.children) {
        var hasActive = node.children.some(function (c) { return c.page === current; });
        html += '<div class="nav-group' + (hasActive ? "" : "") + '" data-key="' + node.key + '">' +
          '<button class="nav-group__header" type="button">' +
          I(node.icon, 16).replace('class="icon"', 'class="icon nav-item__icon"') +
          "<span>" + node.group + "</span>" +
          I("chevron", 14).replace('class="icon"', 'class="icon nav-group__chevron"') +
          "</button>" +
          '<div class="nav-group__items">' +
          node.children.map(itemHTML).join("") +
          "</div></div>";
      } else {
        html += itemHTML(node);
      }
    });
    return html;
  }

  function mount(current) {
    var nav = document.querySelector(".sidebar__nav");
    if (!nav) return;
    nav.innerHTML = render(current);

    // 高亮当前项并展开所属分组
    var active = nav.querySelector('.nav-item[data-page="' + current + '"]');
    if (active) active.classList.add("active");

    nav.querySelectorAll(".nav-group").forEach(function (grp) {
      var hasActive = !!grp.querySelector(".nav-item.active");
      // 默认全部展开；未含当前项的分组也保持展开，体验更顺（可点击折叠）
      grp.querySelector(".nav-group__header").addEventListener("click", function () {
        grp.classList.toggle("collapsed");
      });
    });
  }

  window.NAV = { mount: mount, tree: NAV };
})();
