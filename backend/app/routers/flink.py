"""Flink SQL 数据开发：直连真实 Flink 底座（按设计不做模拟回退）。

- SQL Gateway(:8083)：建表 / 提交 INSERT 流作业 / 跑 SELECT 取结果 / EXPLAIN 校验
- JobManager REST(:8081)：作业状态 / 吞吐 / 取消
- StarRocks(:9030)：BI 数据集读真实 ADS/DWS/DWD 产出
- 文件树持久化到 state.json（与其它板块一致）

Gateway 不可达时执行类接口返回 503，前端据此显示「底座未就绪」。
"""
import asyncio
import json
import re
import time
from typing import List, Optional

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import StreamingResponse

from .. import config, store, flink_gateway, flink_rest, starrocks

router = APIRouter(prefix="/api/flink", tags=["flink"])

_SSE_HEADERS = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"}
_LAYERS = ("ODS", "DWD", "DWS", "ADS")

# 每作业上次计数+时间，用于把 Flink 累计写出数换算成实时吞吐（条/秒）
_rate_cache: dict = {}


# ---------- 状态 ----------
@router.get("/status")
def status():
    """实时探测底座三件套，前端据此渲染三状态（后端在此即 backend=True）。"""
    gw = flink_gateway.info()
    return {
        "backend": True,
        "gateway": gw is not None,
        "gatewayVersion": (gw or {}).get("version", ""),
        "flinkRest": flink_rest.reachable(),
        "starrocks": starrocks.reachable(),
    }


def _require_gateway():
    if not flink_gateway.reachable():
        raise HTTPException(503, "Flink 底座未就绪：请先启动 docker（SQL Gateway :8083 不可达）")


# ---------- 文件树 ----------
@router.get("/tree")
def get_tree():
    return store.get_flink_files()


@router.put("/tree")
def put_tree(tree: list = Body(...)):
    return store.save_flink_files(tree)


def _file_content(name: str) -> Optional[str]:
    for folder in store.get_flink_files():
        for f in folder.get("files", []):
            if f.get("name") == name:
                return f.get("content", "")
    return None


# ---------- 数据目录（解析文件 DDL，不依赖 Gateway） ----------
def _infer_layer(name: str) -> str:
    head = name.split("_", 1)[0].upper()
    return head if head in _LAYERS else "ODS"


def _balanced_block(s: str, start: int) -> str:
    """从 s[start] 处的 '(' 起取出配对括号内的内容（含嵌套，如 DECIMAL(10,2)）。"""
    depth = 0
    out = []
    for i in range(start, len(s)):
        c = s[i]
        if c == "(":
            depth += 1
            if depth == 1:
                continue
        elif c == ")":
            depth -= 1
            if depth == 0:
                return "".join(out)
        if depth >= 1:
            out.append(c)
    return "".join(out)


_CREATE_RE = re.compile(r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([A-Za-z0-9_]+)`?\s*\(", re.I)
_CONN_RE = re.compile(r"'connector'\s*=\s*'([^']+)'", re.I)
_TOPIC_RE = re.compile(r"'topic'\s*=\s*'([^']+)'", re.I)
_TABLENAME_RE = re.compile(r"'table-name'\s*=\s*'([^']+)'", re.I)
_DBNAME_RE = re.compile(r"'database-name'\s*=\s*'([^']+)'", re.I)
_SKIP_COL = re.compile(r"^\s*(PRIMARY\s+KEY|WATERMARK|CONSTRAINT|UNIQUE)\b", re.I)


def _parse_tables(content: str, layer: str) -> List[dict]:
    out = []
    for m in _CREATE_RE.finditer(content):
        name = m.group(1)
        block = _balanced_block(content, m.end() - 1)
        block = re.sub(r"--[^\n]*", "", block)   # 去行注释，避免注释行被当成列
        cols = []
        for raw in _split_top(block):
            part = raw.strip()
            if not part or _SKIP_COL.match(part) or re.search(r"\bAS\b", part, re.I):
                continue
            toks = part.replace("`", "").split()
            if len(toks) >= 2:
                cols.append({"name": toks[0], "type": toks[1].rstrip(",")})
        tail = content[m.end():]
        conn = (_CONN_RE.search(tail) or [None, ""])[1] if _CONN_RE.search(tail) else ""
        topic = (_TOPIC_RE.search(tail).group(1) if _TOPIC_RE.search(tail) else "")
        tbl = (_TABLENAME_RE.search(tail).group(1) if _TABLENAME_RE.search(tail) else "")
        db = (_DBNAME_RE.search(tail).group(1) if _DBNAME_RE.search(tail) else "")
        out.append({"name": name, "layer": layer or _infer_layer(name), "columns": cols,
                    "connector": conn, "topic": topic, "table": tbl, "db": db})
    return out


def _split_top(block: str) -> List[str]:
    """按顶层逗号切分（忽略括号内逗号，如 DECIMAL(10,2)）。"""
    parts, depth, cur = [], 0, []
    for c in block:
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        if c == "," and depth == 0:
            parts.append("".join(cur)); cur = []
        else:
            cur.append(c)
    if cur:
        parts.append("".join(cur))
    return parts


@router.get("/catalog")
def catalog():
    """按层级列出文件里定义的 Flink 表 + 列，供 IDE「数据目录」浏览/插入。"""
    groups = {}
    for folder in store.get_flink_files():
        layer = folder.get("layer", "")
        for f in folder.get("files", []):
            for t in _parse_tables(f.get("content", ""), layer):
                groups.setdefault(t["layer"], []).append(t)
    ordered = [{"layer": L, "tables": groups.get(L, [])} for L in _LAYERS if groups.get(L)]
    return {"groups": ordered}


# ---------- 数据血缘（解析 SQL 出表级依赖图，不依赖 Gateway，离线可用） ----------
_INSERT_BODY_RE = re.compile(r"INSERT\s+INTO\s+`?([A-Za-z0-9_]+)`?(.*?)(?:;|\Z)", re.I | re.S)
_FROM_JOIN_RE = re.compile(r"\b(?:FROM|JOIN)\s+`?([A-Za-z0-9_]+)`?", re.I)


def _strip_sql_comments(sql: str) -> str:
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    return re.sub(r"--[^\n]*", "", sql)


def _kind_of(connector: str) -> str:
    return {"mysql-cdc": "cdc", "upsert-kafka": "kafka-sink",
            "kafka": "kafka", "starrocks": "starrocks"}.get((connector or "").lower(), "table")


def _insert_edges(content: str):
    """从一个文件的 INSERT INTO <sink> … FROM/JOIN <src> 解析 [(sink, [src,...])]。"""
    out = []
    for m in _INSERT_BODY_RE.finditer(_strip_sql_comments(content)):
        sink, srcs = m.group(1), []
        for s in _FROM_JOIN_RE.findall(m.group(2)):
            if s != sink and s not in srcs:
                srcs.append(s)
        out.append((sink, srcs))
    return out


@router.get("/lineage")
def lineage():
    """表/作业级血缘图：解析文件 DDL + INSERT 出 nodes/edges，叠加真实作业状态。

    纯解析存量 SQL，不依赖 Gateway（离线可用）；Flink REST 可达时按文件把运行
    状态/吞吐挂到对应边，闭合 源 → ODS → DWD → DWS → ADS → StarRocks → BI 视图。
    """
    nodes: dict = {}            # id -> node
    edges: dict = {}            # (src, tgt) -> edge

    def _put_node(nid, **kw):
        if nid not in nodes:
            nodes[nid] = {"id": nid, "name": nid, "layer": "ODS", "kind": "table",
                          "columns": [], "file": "", "connector": "", "topic": "",
                          "table": "", "db": "", "charts": 0}
        nodes[nid].update({k: v for k, v in kw.items() if v is not None})
        return nodes[nid]

    def _put_edge(src, tgt, **kw):
        e = edges.setdefault((src, tgt), {"source": src, "target": tgt, "kind": "flink",
                                          "job": "", "status": "", "rate": 0.0})
        e.update({k: v for k, v in kw.items() if v not in (None, "")})

    # 1) 表节点（CREATE TABLE）+ 物理上游源节点（MySQL 业务库 / Kafka 接入 topic）
    for folder in store.get_flink_files():
        layer = folder.get("layer", "")
        for f in folder.get("files", []):
            fname, content = f.get("name", ""), f.get("content", "")
            for t in _parse_tables(content, layer):
                conn = t.get("connector", "")
                _put_node(t["name"], name=t["name"], layer=t["layer"], kind=_kind_of(conn),
                          columns=t.get("columns", []), file=fname, connector=conn,
                          topic=t.get("topic", ""), table=t.get("table", ""), db=t.get("db", ""))
                if conn == "mysql-cdc":
                    db, tbl = t.get("db", ""), t.get("table", "")
                    sid = (db + "." + tbl) if (db and tbl) else (t["name"] + "_src")
                    _put_node(sid, name=sid, layer="SRC", kind="mysql")
                    _put_edge(sid, t["name"], kind="cdc")
                elif conn == "kafka":
                    topic = t.get("topic", "") or t["name"]
                    sid = "topic:" + topic
                    _put_node(sid, name=topic, layer="SRC", kind="kafka-src", topic=topic)
                    _put_edge(sid, t["name"], kind="ingest")
            # 2) INSERT 依赖边（一条边对应一个 Flink 作业文件）
            for sink, srcs in _insert_edges(content):
                for s in srcs:
                    _put_edge(s, sink, kind="flink", job=fname)

    # 3) BI 看板下游节点（闭合到 BI）
    for d in store.get_dashboards():
        did = d.get("id", "")
        if not did:
            continue
        charts = d.get("charts", []) or []
        _put_node(did, name=d.get("name", did), layer="BI", kind="bi", charts=len(charts))
        for c in charts:
            tbl = c.get("table", "")
            if not tbl:
                continue
            if tbl not in nodes:
                _put_node(tbl, name=tbl, layer=_infer_layer(tbl), kind="starrocks")
            _put_edge(tbl, did, kind="bi")

    # 4) 悬空边端点补占位节点，保证前端可绘
    for (s, t) in list(edges.keys()):
        if s not in nodes:
            _put_node(s, name=s, layer=_infer_layer(s), kind="table")
        if t not in nodes:
            _put_node(t, name=t, layer=_infer_layer(t), kind="table")

    # 5) 叠加真实作业状态/吞吐（按文件匹配；Flink 不可达则全为停止）
    file_by_jobid = {j.get("id"): j.get("file", "") for j in store.get_flink_jobs()}
    for m in metrics():
        fn = file_by_jobid.get(m.get("id"), "")
        if not fn:
            continue
        for e in edges.values():
            if e.get("job") == fn:
                e["status"] = m.get("status", "")
                e["rate"] = m.get("rate", 0.0)

    return {"nodes": list(nodes.values()), "edges": list(edges.values()),
            "degraded": not flink_rest.reachable()}


# ---------- 运行 ----------
def _find_job(jobs, file=None, sink=None):
    for j in jobs:
        if file and j.get("file") == file:
            return j
        if sink and j.get("sink") == sink:
            return j
    return None


@router.post("/run")
def run(request: Request, body: dict = Body(...)):
    """运行当前文件 / 临时 SQL：SELECT 回 {sh,oh} 供 SSE 取行；INSERT 回 jobID。"""
    _require_gateway()
    file = body.get("file")
    sql = body.get("sql")
    if not sql and file:
        sql = _file_content(file)
    if not sql or not sql.strip():
        raise HTTPException(400, "没有可运行的 SQL")

    sh = flink_gateway.get_session(request.app)
    flink_gateway.ensure_catalog(request.app, sh)

    stmts = flink_gateway.split_statements(sql)
    if not stmts:
        raise HTTPException(400, "没有可运行的语句")
    main = stmts[-1]
    kind = flink_gateway.classify(main)

    try:
        if kind == "select":
            oh = flink_gateway.execute(sh, main)
            return {"kind": "select", "sessionHandle": sh, "operationHandle": oh}
        if kind == "insert":
            res = flink_gateway.run_sync(sh, main)
            job_id = res.get("jobID") or ""
            jobs = store.get_flink_jobs()
            job = _find_job(jobs, file=file)
            sink = job["sink"] if job else _insert_sink(main)
            if job:
                job["flink_job_id"] = job_id
                job["status"] = "running"
            else:
                job = {"id": "j_" + str(int(time.time())), "name": (file or sink or "adhoc"),
                       "file": file or "", "source": "", "sink": sink, "sink_kind": "kafka",
                       "layer": _infer_layer(sink), "flink_job_id": job_id, "status": "running"}
                jobs.append(job)
            store.save_flink_jobs(jobs)
            return {"kind": "insert", "jobID": job_id, "sink": sink, "name": job["name"]}
        # DDL / EXPLAIN / 其它：同步执行回结果
        res = flink_gateway.run_sync(sh, main)
        return {"kind": kind, "columns": res["columns"], "rows": res["rows"]}
    except flink_gateway.GatewayError as e:
        raise HTTPException(400, str(e))


_INSERT_SINK_RE = re.compile(r"INSERT\s+INTO\s+`?([A-Za-z0-9_]+)`?", re.I)


def _insert_sink(stmt: str) -> str:
    m = _INSERT_SINK_RE.search(stmt)
    return m.group(1) if m else "unknown"


# ---------- SELECT 结果 SSE ----------
@router.get("/result")
async def result(request: Request, sh: str, oh: str):
    async def gen():
        token, sent_cols = 0, False
        try:
            while True:
                if await request.is_disconnected():
                    break
                res = await asyncio.to_thread(flink_gateway.fetch, sh, oh, token)
                if not sent_cols:
                    cols = flink_gateway._columns(res)
                    if cols:
                        yield "data: " + json.dumps({"type": "columns", "columns": cols}, ensure_ascii=False) + "\n\n"
                        sent_cols = True
                rt = res.get("resultType")
                nxt = flink_gateway.next_token(res, token)
                if rt == "EOS":
                    yield "data: " + json.dumps({"type": "eos"}) + "\n\n"
                    break
                if rt == "NOT_READY":
                    await asyncio.sleep(0.3)
                    token = nxt
                    continue
                for fields in flink_gateway._rows(res):
                    yield "data: " + json.dumps({"type": "row", "fields": fields}, ensure_ascii=False) + "\n\n"
                token = nxt
        except flink_gateway.GatewayError as e:
            yield "data: " + json.dumps({"type": "error", "message": str(e)}, ensure_ascii=False) + "\n\n"
        finally:
            await asyncio.to_thread(flink_gateway.close_op, sh, oh)

    return StreamingResponse(gen(), media_type="text/event-stream", headers=_SSE_HEADERS)


# ---------- 作业 ----------
def _live_status(jid: str, overview: dict):
    """把 Flink 状态映射成前端用的简洁状态。"""
    rec = overview.get(jid) if jid else None
    if not rec:
        return "stopped", 0
    state = (rec.get("state") or "").upper()
    cnt = int(rec.get("tasks", {}).get("total", 0)) if isinstance(rec.get("tasks"), dict) else 0
    mp = {"RUNNING": "running", "CREATED": "running", "RESTARTING": "running",
          "FINISHED": "finished", "CANCELED": "stopped", "CANCELLING": "stopped",
          "FAILED": "failed", "FAILING": "failed"}
    return mp.get(state, state.lower() or "stopped"), cnt


@router.get("/jobs")
def jobs():
    overview = flink_rest.overview_by_id()
    out = []
    for j in store.get_flink_jobs():
        jid = j.get("flink_job_id") or ""
        st, _ = _live_status(jid, overview)
        out.append(dict(j, status=st))
    return out


@router.get("/metrics")
def metrics():
    """作业实时指标：状态取自 Flink REST，吞吐由写出数差分换算。"""
    overview = flink_rest.overview_by_id()
    now = time.time()
    out = []
    jobs_list = store.get_flink_jobs()
    # 裁剪速率缓存：剔除已不在作业列表里的旧 jid（取消/重提后残留），避免只增不删
    live_jids = {j.get("flink_job_id") for j in jobs_list if j.get("flink_job_id")}
    for jid in [k for k in _rate_cache if k not in live_jids]:
        _rate_cache.pop(jid, None)
    for j in jobs_list:
        jid = j.get("flink_job_id") or ""
        st, _ = _live_status(jid, overview)
        count = 0
        rate = 0.0
        if jid and st in ("running", "finished"):
            detail = flink_rest.job_detail(jid)
            count = flink_rest.job_throughput(detail)
            prev = _rate_cache.get(jid)
            if prev:
                dt = max(now - prev[1], 1e-6)
                rate = round(max(0, count - prev[0]) / dt, 1)
            _rate_cache[jid] = (count, now)
        out.append({"id": j["id"], "name": j["name"], "status": st, "count": count,
                    "rate": rate, "source": j.get("source", ""), "sink": j.get("sink", ""),
                    "sink_kind": j.get("sink_kind", ""), "layer": j.get("layer", ""),
                    "flink_job_id": jid})
    return out


@router.post("/jobs/{job_id}/stop")
def stop_job(job_id: str):
    jobs = store.get_flink_jobs()
    job = next((j for j in jobs if j["id"] == job_id), None)
    if not job:
        raise HTTPException(404, "作业不存在")
    jid = job.get("flink_job_id") or ""
    if jid:
        flink_rest.cancel(jid)
    job["status"] = "stopped"
    store.save_flink_jobs(jobs)
    return {"ok": True}


# ---------- 校验 ----------
@router.post("/validate")
def validate(request: Request, body: dict = Body(...)):
    _require_gateway()
    sql = body.get("sql") or ""
    try:
        return flink_gateway.validate(request.app, sql)
    except flink_gateway.GatewayError as e:
        raise HTTPException(400, str(e))


# ---------- StarRocks（供 BI 数据集） ----------
def _guard_sr(fn, *args):
    try:
        return fn(*args)
    except starrocks.SRError as e:
        raise HTTPException(503, str(e))


@router.get("/starrocks/tables")
def sr_tables():
    return {"tables": _guard_sr(starrocks.list_tables)}


@router.get("/starrocks/tables/{table}/rows")
def sr_rows(table: str, limit: int = 50):
    return _guard_sr(starrocks.sample_rows, table, limit)


@router.get("/starrocks/aggregate")
def sr_aggregate(table: str, dimension: str, measure: str, agg: str = "SUM", limit: int = 12):
    """按维度对度量做 GROUP BY 聚合，供 BI 搭建出图（闭合 ODS→Flink→StarRocks→BI）。"""
    return _guard_sr(starrocks.aggregate, table, dimension, measure, agg, limit)


# ---------- BI 看板（持久化到 state.json，沿用 StarRocks 挂 flink 路由的约定） ----------
@router.get("/dashboards")
def get_dashboards():
    return store.get_dashboards()


@router.put("/dashboards")
def put_dashboards(dashboards: list = Body(...)):
    return store.save_dashboards(dashboards)
