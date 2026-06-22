/* ============================================================
   ui.js —— window.UI
   纯手写通用交互：icon / toast / modal / confirm / drawer /
   segmented / switch / tabs，以及手写 SVG 图表 svgBar/svgLine/svgPie
   零依赖。所有动画走 theme.css 的 iOS 缓动。
   ============================================================ */
(function () {
  "use strict";

  /* ---------- Feather 风格图标库（24x24，stroke 路径） ---------- */
  var ICONS = {
    home: '<path d="M3 9.5 12 3l9 6.5"/><path d="M5 9.5V21h14V9.5"/>',
    database: '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5"/><path d="M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>',
    server: '<rect x="3" y="4" width="18" height="7" rx="2"/><rect x="3" y="13" width="18" height="7" rx="2"/><circle cx="7" cy="7.5" r="1"/><circle cx="7" cy="16.5" r="1"/>',
    activity: '<path d="M3 12h4l3 8 4-16 3 8h4"/>',
    code: '<polyline points="16 18 22 12 16 6"/><polyline points="8 6 2 12 8 18"/>',
    layout: '<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18M9 21V9"/>',
    chart: '<path d="M3 3v18h18"/><rect x="7" y="11" width="3" height="6"/><rect x="12" y="7" width="3" height="10"/><rect x="17" y="13" width="3" height="4"/>',
    settings: '<circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.9l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-2.9 1.2V23a2 2 0 0 1-4 0v-.1A1.7 1.7 0 0 0 6 21.2a2 2 0 1 1-2.8-2.8l.1-.1A1.7 1.7 0 0 0 3 15a2 2 0 0 1 0-4h.1A1.7 1.7 0 0 0 4.2 8a2 2 0 1 1 2.8-2.8l.1.1A1.7 1.7 0 0 0 10 4.6V4a2 2 0 0 1 4 0v.1A1.7 1.7 0 0 0 18 5.8a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-1.2 2.9H20a2 2 0 0 1 0 4h-.6Z"/>',
    zap: '<polygon points="13 2 3 14 12 14 11 22 21 10 12 10 13 2"/>',
    filter: '<polygon points="22 3 2 3 10 12.5 10 19 14 21 14 12.5 22 3"/>',
    branch: '<line x1="6" y1="3" x2="6" y2="15"/><circle cx="18" cy="6" r="3"/><circle cx="6" cy="18" r="3"/><path d="M18 9a9 9 0 0 1-9 9"/>',
    check: '<polyline points="20 6 9 17 4 12"/>',
    x: '<line x1="18" y1="6" x2="6" y2="18"/><line x1="6" y1="6" x2="18" y2="18"/>',
    play: '<polygon points="6 4 20 12 6 20 6 4"/>',
    square: '<rect x="5" y="5" width="14" height="14" rx="2"/>',
    plus: '<line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/>',
    trash: '<polyline points="3 6 5 6 21 6"/><path d="M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6"/><path d="M10 11v6M14 11v6"/>',
    edit: '<path d="M11 4H4v16h16v-7"/><path d="M18.5 2.5a2.1 2.1 0 0 1 3 3L12 15l-4 1 1-4Z"/>',
    refresh: '<polyline points="23 4 23 10 17 10"/><path d="M20.5 15a9 9 0 1 1-2-9.5L23 10"/>',
    chevron: '<polyline points="9 6 15 12 9 18"/>',
    search: '<circle cx="11" cy="11" r="7"/><line x1="21" y1="21" x2="16.5" y2="16.5"/>',
    table: '<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18M3 15h18M9 3v18M15 3v18"/>',
    columns: '<rect x="3" y="3" width="18" height="18" rx="2"/><line x1="12" y1="3" x2="12" y2="21"/>',
    folder: '<path d="M3 7a2 2 0 0 1 2-2h4l2 2.5h8a2 2 0 0 1 2 2V18a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2Z"/>',
    file: '<path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9Z"/><polyline points="14 3 14 9 20 9"/>',
    terminal: '<polyline points="4 17 10 11 4 5"/><line x1="12" y1="19" x2="20" y2="19"/>',
    alert: '<path d="M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0Z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12" y2="17"/>',
    eye: '<path d="M1 12s4-7 11-7 11 7 11 7-4 7-11 7-11-7-11-7Z"/><circle cx="12" cy="12" r="3"/>',
    save: '<path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2Z"/><polyline points="17 21 17 13 7 13 7 21"/><polyline points="7 3 7 8 15 8"/>',
    link: '<path d="M10 13a5 5 0 0 0 7 0l3-3a5 5 0 0 0-7-7l-1.5 1.5"/><path d="M14 11a5 5 0 0 0-7 0l-3 3a5 5 0 0 0 7 7l1.5-1.5"/>',
    grid: '<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>',
    bell: '<path d="M18 8a6 6 0 0 0-12 0c0 7-3 9-3 9h18s-3-2-3-9"/><path d="M13.7 21a2 2 0 0 1-3.4 0"/>',
    clock: '<circle cx="12" cy="12" r="9"/><polyline points="12 7 12 12 15 14"/>',
    flow: '<rect x="2" y="9" width="6" height="6" rx="1"/><rect x="16" y="3" width="6" height="6" rx="1"/><rect x="16" y="15" width="6" height="6" rx="1"/><path d="M8 12h4M12 12V6h4M12 12v6h4"/>',
    sliders: '<line x1="4" y1="21" x2="4" y2="14"/><line x1="4" y1="10" x2="4" y2="3"/><line x1="12" y1="21" x2="12" y2="12"/><line x1="12" y1="8" x2="12" y2="3"/><line x1="20" y1="21" x2="20" y2="16"/><line x1="20" y1="12" x2="20" y2="3"/><circle cx="4" cy="12" r="2"/><circle cx="12" cy="10" r="2"/><circle cx="20" cy="14" r="2"/>',
    download: '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/>'
  };

  function icon(name, size) {
    var p = ICONS[name] || "";
    var s = size || 18;
    return '<svg class="icon" width="' + s + '" height="' + s + '" viewBox="0 0 24 24" ' +
      'fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" ' +
      'stroke-linejoin="round" aria-hidden="true">' + p + '</svg>';
  }

  /* ---------- 小工具 ---------- */
  function el(tag, cls, html) {
    var n = document.createElement(tag);
    if (cls) n.className = cls;
    if (html != null) n.innerHTML = html;
    return n;
  }
  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }

  /* ---------- Toast ---------- */
  var toastHost = null;
  function ensureToastHost() {
    if (!toastHost) {
      toastHost = el("div", "toast-host");
      document.body.appendChild(toastHost);
    }
    return toastHost;
  }
  function toast(msg, type, ms) {
    type = type || "info";
    var icons = { success: "check", error: "x", info: "activity" };
    var t = el("div", "toast toast--" + type,
      icon(icons[type] || "activity", 18).replace('class="icon"', 'class="icon toast__icon"') +
      "<span>" + esc(msg) + "</span>");
    ensureToastHost().appendChild(t);
    var life = ms || 2600;
    setTimeout(function () {
      t.classList.add("out");
      setTimeout(function () { t.remove(); }, 260);
    }, life);
    return t;
  }

  /* ---------- Modal / Confirm ---------- */
  function closeOverlay(ov) {
    ov.classList.add("out");
    setTimeout(function () { ov.remove(); }, 240);
  }
  function modal(opts) {
    opts = opts || {};
    var ov = el("div", "overlay");
    var m = el("div", "modal");
    m.innerHTML =
      '<div class="modal__head"><h3 class="modal__title">' + esc(opts.title || "提示") + "</h3></div>" +
      '<div class="modal__body">' + (opts.body || "") + "</div>" +
      '<div class="modal__foot"></div>';
    var foot = m.querySelector(".modal__foot");
    (opts.actions || [{ label: "好", primary: true }]).forEach(function (a) {
      var b = el("button", "btn" + (a.primary ? " btn--primary" : "") + (a.danger ? " btn--danger" : ""), esc(a.label));
      b.onclick = function () { if (a.onClick) a.onClick(); if (a.keepOpen) return; closeOverlay(ov); };
      foot.appendChild(b);
    });
    ov.appendChild(m);
    ov.addEventListener("click", function (e) { if (e.target === ov) closeOverlay(ov); });
    document.body.appendChild(ov);
    return ov;
  }
  function confirm(opts) {
    opts = opts || {};
    return modal({
      title: opts.title || "确认操作",
      body: '<p>' + esc(opts.message || "确定要继续吗？") + "</p>",
      actions: [
        { label: opts.cancelText || "取消" },
        { label: opts.okText || "确定", primary: !opts.danger, danger: opts.danger, onClick: opts.onOk }
      ]
    });
  }

  /* ---------- Drawer（右侧抽屉表单） ---------- */
  function drawer(opts) {
    opts = opts || {};
    var ov = el("div", "drawer-overlay");
    var d = el("div", "drawer");
    d.innerHTML =
      '<div class="drawer__head"><h3 class="drawer__title">' + esc(opts.title || "") + "</h3>" +
      '<span class="spacer"></span>' +
      '<button class="btn btn--icon btn--ghost" data-close>' + icon("x", 18) + "</button></div>" +
      '<div class="drawer__body">' + (opts.body || "") + "</div>" +
      '<div class="drawer__foot"></div>';
    var foot = d.querySelector(".drawer__foot");
    (opts.actions || []).forEach(function (a) {
      var b = el("button", "btn" + (a.primary ? " btn--primary" : "") + (a.danger ? " btn--danger" : ""), esc(a.label));
      b.onclick = function () {
        if (a.onClick) { var r = a.onClick(d); if (r === false) return; }
        if (a.keepOpen) return;
        close();
      };
      foot.appendChild(b);
    });
    var closed = false;
    function close() {
      if (closed) return; closed = true;
      ov.classList.add("out"); d.classList.add("out");
      setTimeout(function () { ov.remove(); d.remove(); }, 280);
      if (opts.onClose) opts.onClose();
    }
    d.querySelector("[data-close]").onclick = close;
    ov.addEventListener("click", close);
    document.body.appendChild(ov);
    document.body.appendChild(d);
    if (opts.onOpen) opts.onOpen(d);
    return { el: d, close: close };
  }

  /* ---------- Segmented 控件（自动滑块） ---------- */
  function bindSegmented(root) {
    root = root || document;
    root.querySelectorAll(".segmented").forEach(function (seg) {
      if (seg.__bound) return; seg.__bound = true;
      var thumb = el("span", "segmented__thumb");
      seg.insertBefore(thumb, seg.firstChild);
      var opts = seg.querySelectorAll(".segmented__opt");
      function move(active) {
        thumb.style.width = active.offsetWidth + "px";
        thumb.style.height = active.offsetHeight + "px";
        thumb.style.transform = "translateX(" + (active.offsetLeft - 2) + "px)";
      }
      opts.forEach(function (o) {
        o.addEventListener("click", function () {
          opts.forEach(function (x) { x.classList.remove("active"); });
          o.classList.add("active");
          move(o);
          seg.dispatchEvent(new CustomEvent("change", { detail: { value: o.dataset.value, label: o.textContent } }));
        });
      });
      var act = seg.querySelector(".segmented__opt.active") || opts[0];
      if (act) { act.classList.add("active"); requestAnimationFrame(function () { move(act); }); }
    });
  }

  /* ---------- Tabs（内容切换） ---------- */
  function bindTabs(root) {
    root = root || document;
    root.querySelectorAll("[data-tabs]").forEach(function (bar) {
      if (bar.__bound) return; bar.__bound = true;
      var tabs = bar.querySelectorAll(".tab");
      tabs.forEach(function (t) {
        t.addEventListener("click", function () {
          tabs.forEach(function (x) { x.classList.remove("active"); });
          t.classList.add("active");
          var panes = document.querySelectorAll("[data-pane]");
          panes.forEach(function (p) { p.hidden = (p.dataset.pane !== t.dataset.tab); });
          bar.dispatchEvent(new CustomEvent("change", { detail: { tab: t.dataset.tab } }));
        });
      });
    });
  }

  /* ============================================================
     手写 SVG 图表（零依赖）
     ============================================================ */
  var PALETTE = ["#0a84ff", "#34c759", "#ff9f0a", "#af52de", "#30b0c7", "#ff375f", "#5e5ce6"];

  function svgBar(data, opt) {
    opt = opt || {};
    var w = opt.width || 460, h = opt.height || 220, pad = 28, bottom = 26;
    var max = Math.max.apply(null, data.map(function (d) { return d.value; })) || 1;
    var n = data.length, gap = 14;
    var bw = (w - pad * 2 - gap * (n - 1)) / n;
    var bars = "", labels = "", grid = "";
    for (var g = 0; g <= 4; g++) {
      var gy = pad + (h - pad - bottom) * (g / 4);
      grid += '<line x1="' + pad + '" y1="' + gy + '" x2="' + (w - pad) + '" y2="' + gy + '" stroke="var(--divider)" stroke-width="1"/>';
    }
    data.forEach(function (d, i) {
      var bh = (h - pad - bottom) * (d.value / max);
      var x = pad + i * (bw + gap);
      var y = h - bottom - bh;
      var c = d.color || PALETTE[i % PALETTE.length];
      bars += '<rect x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" width="' + bw.toFixed(1) +
        '" height="' + bh.toFixed(1) + '" rx="4" fill="' + c + '"><title>' + esc(d.label + ": " + d.value) + '</title></rect>';
      labels += '<text x="' + (x + bw / 2).toFixed(1) + '" y="' + (h - 8) + '" text-anchor="middle" font-size="10" fill="var(--text-tertiary)">' + esc(d.label) + "</text>";
    });
    return '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" preserveAspectRatio="xMidYMid meet" font-family="var(--font-sans)">' + grid + bars + labels + "</svg>";
  }

  function svgLine(series, opt) {
    opt = opt || {};
    var w = opt.width || 460, h = opt.height || 220, pad = 30, bottom = 24;
    var all = [];
    series.forEach(function (s) { all = all.concat(s.points); });
    var max = Math.max.apply(null, all) || 1, min = 0;
    var grid = "";
    for (var g = 0; g <= 4; g++) {
      var gy = pad + (h - pad - bottom) * (g / 4);
      grid += '<line x1="' + pad + '" y1="' + gy + '" x2="' + (w - pad) + '" y2="' + gy + '" stroke="var(--divider)"/>';
    }
    var paths = "";
    series.forEach(function (s, si) {
      var pts = s.points, n = pts.length;
      var c = s.color || PALETTE[si % PALETTE.length];
      var d = "", area = "";
      pts.forEach(function (v, i) {
        var x = pad + (w - pad * 2) * (n > 1 ? i / (n - 1) : 0);
        var y = pad + (h - pad - bottom) * (1 - (v - min) / (max - min || 1));
        d += (i ? "L" : "M") + x.toFixed(1) + " " + y.toFixed(1) + " ";
        if (i === 0) area = "M" + x.toFixed(1) + " " + (h - bottom) + " L" + x.toFixed(1) + " " + y.toFixed(1) + " ";
        else area += "L" + x.toFixed(1) + " " + y.toFixed(1) + " ";
        if (i === n - 1) area += "L" + x.toFixed(1) + " " + (h - bottom) + " Z";
      });
      paths += '<path d="' + area + '" fill="' + c + '" opacity="0.08"/>';
      paths += '<path d="' + d + '" fill="none" stroke="' + c + '" stroke-width="2.2"/>';
    });
    return '<svg viewBox="0 0 ' + w + " " + h + '" width="100%" preserveAspectRatio="xMidYMid meet">' + grid + paths + "</svg>";
  }

  function svgPie(data, opt) {
    opt = opt || {};
    var size = opt.size || 200, r = size / 2 - 6, cx = size / 2, cy = size / 2;
    var total = data.reduce(function (a, d) { return a + d.value; }, 0) || 1;
    var ang = -Math.PI / 2, arcs = "";
    var donut = opt.donut !== false;
    data.forEach(function (d, i) {
      var frac = d.value / total, a2 = ang + frac * Math.PI * 2;
      var c = d.color || PALETTE[i % PALETTE.length];
      // 单一扇区占满整圆时弧退化（起止点重合，SVG 不绘制），改用整圆
      if (frac >= 0.9999) {
        arcs += '<circle cx="' + cx + '" cy="' + cy + '" r="' + r + '" fill="' + c +
          '"><title>' + esc(d.label + ": " + d.value) + "</title></circle>";
        ang = a2;
        return;
      }
      var x1 = cx + r * Math.cos(ang), y1 = cy + r * Math.sin(ang);
      var x2 = cx + r * Math.cos(a2), y2 = cy + r * Math.sin(a2);
      var large = frac > 0.5 ? 1 : 0;
      arcs += '<path d="M' + cx + " " + cy + " L" + x1.toFixed(1) + " " + y1.toFixed(1) +
        " A" + r + " " + r + " 0 " + large + " 1 " + x2.toFixed(1) + " " + y2.toFixed(1) +
        ' Z" fill="' + c + '"><title>' + esc(d.label + ": " + d.value) + "</title></path>";
      ang = a2;
    });
    var hole = donut ? '<circle cx="' + cx + '" cy="' + cy + '" r="' + (r * 0.58) + '" fill="var(--bg-elevated)"/>' : "";
    return '<svg viewBox="0 0 ' + size + " " + size + '" width="' + size + '" height="' + size + '">' + arcs + hole + "</svg>";
  }

  function legend(data) {
    return '<div class="legend">' + data.map(function (d, i) {
      var c = d.color || PALETTE[i % PALETTE.length];
      return '<span class="legend__item"><span class="legend__swatch" style="background:' + c + '"></span>' + esc(d.label) + "</span>";
    }).join("") + "</div>";
  }

  /* ---------- 导出 ---------- */
  window.UI = {
    icon: icon, el: el, esc: esc,
    toast: toast, modal: modal, confirm: confirm, drawer: drawer,
    bindSegmented: bindSegmented, bindTabs: bindTabs,
    svgBar: svgBar, svgLine: svgLine, svgPie: svgPie, legend: legend,
    palette: PALETTE
  };

  // 自动绑定页面里的 segmented / tabs
  document.addEventListener("DOMContentLoaded", function () {
    bindSegmented(document);
    bindTabs(document);
  });
})();
