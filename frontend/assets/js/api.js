/* ============================================================
   api.js —— window.API
   后端（FastAPI）调用封装：get/put/post/del + SSE + 可达探测。
   纯原生 fetch / EventSource，零依赖。后端不可达时由各页回退 MOCK。
   base 默认 http://127.0.0.1:8000/api，可用 localStorage.dwh_api_base 覆盖。
   ============================================================ */
(function () {
  "use strict";

  var BASE = (window.localStorage && localStorage.getItem("dwh_api_base")) ||
    "http://127.0.0.1:8000/api";
  var _online = null; // null=未知 true=在线 false=离线

  function url(p) { return BASE + p; }

  function req(method, path, body) {
    var opt = { method: method, headers: {} };
    if (body !== undefined) {
      opt.headers["Content-Type"] = "application/json";
      opt.body = JSON.stringify(body);
    }
    return fetch(url(path), opt).then(function (r) {
      _online = true;
      var ct = r.headers.get("content-type") || "";
      var isJson = ct.indexOf("application/json") >= 0;
      if (!r.ok) {
        // 把后端的 {detail: "中文消息"} 透出来，供页面 toast 展示
        return (isJson ? r.json() : r.text()).then(function (data) {
          var err = new Error("HTTP " + r.status);
          err.status = r.status;
          err.detail = (data && data.detail) || (typeof data === "string" ? data : "");
          throw err;
        });
      }
      return isJson ? r.json() : r.text();
    }).catch(function (e) {
      if (e instanceof TypeError) _online = false; // 网络层失败 = 后端不可达
      throw e;
    });
  }

  function probe() {
    return fetch(url("/health")).then(function (r) {
      _online = r.ok; return r.ok;
    }).catch(function () { _online = false; return false; });
  }

  window.API = {
    base: BASE,
    online: function () { return _online; },
    probe: probe,
    get: function (p) { return req("GET", p); },
    put: function (p, b) { return req("PUT", p, b); },
    post: function (p, b) { return req("POST", p, b === undefined ? {} : b); },
    del: function (p, b) { return req("DELETE", p, b); },
    sse: function (p, onMsg) {
      var es = new EventSource(url(p));
      es.onmessage = function (ev) { try { onMsg(JSON.parse(ev.data)); } catch (_) {} };
      return es;
    },
    urlOf: url
  };
})();
