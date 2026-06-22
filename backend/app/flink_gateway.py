"""Flink SQL Gateway(:8083) REST 客户端（Flink 1.20，REST v1）。

Flink SQL 数据开发板块直连真实 Gateway：建表 / 提交 INSERT 流作业 / 跑 SELECT
取真实结果 / EXPLAIN 校验。全部用 requests 同步调用，由路由层经线程池 /
asyncio.to_thread 调用，避免阻塞事件循环（与 db.py 一致）。

会话语义：Gateway 默认 catalog 是 per-session 内存态，跨文件引用要求源/汇表
都在同一 session。故后端维持一个长生命周期 session，并在执行前用 ensure_catalog
重放所有文件里的 CREATE TABLE（幂等 IF NOT EXISTS），保证 INSERT 能解析到表。
"""
import hashlib
import re
import time
from typing import Dict, List, Optional

import requests

from . import config, store

_BASE_TPL = "http://{host}/v1"

# 流作业 / DML 默认不同步，INSERT 立即返回 jobID；以流模式跑
_SESSION_PROPS = {
    "execution.runtime-mode": "streaming",
    "table.dml-sync": "false",
    "sql-gateway.session.idle-timeout": "30min",
}

_DDL_HEAD = re.compile(r"^\s*(CREATE|DROP|ALTER|USE|SET|ADD|RESET|LOAD|UNLOAD)\b", re.I)
_CREATE_TABLE = re.compile(r"^\s*CREATE\s+TABLE\b", re.I)
_SELECT_HEAD = re.compile(r"^\s*(SELECT|WITH)\b", re.I)
_INSERT_HEAD = re.compile(r"^\s*INSERT\b", re.I)
_EXPLAIN_HEAD = re.compile(r"^\s*EXPLAIN\b", re.I)


class GatewayError(Exception):
    """对外抛出的中文错误，路由层转 HTTP 400/503。"""


def _base() -> str:
    return _BASE_TPL.format(host=config.FLINK_GATEWAY)


def _msg(e: Exception) -> str:
    return getattr(e, "args", [str(e)])[0] if getattr(e, "args", None) else str(e)


# ---------- 探测 ----------
def info(timeout: float = None) -> Optional[dict]:
    """GET /v1/info，可达返回 {productName, version}，否则 None。"""
    try:
        r = requests.get(_base() + "/info", timeout=timeout or config.FLINK_PROBE_TIMEOUT)
        if r.ok:
            return r.json()
    except Exception:
        pass
    return None


def reachable() -> bool:
    return info() is not None


# ---------- 低层 REST ----------
def open_session(props: dict = None) -> str:
    body = {"properties": dict(_SESSION_PROPS, **(props or {}))}
    try:
        r = requests.post(_base() + "/sessions", json=body, timeout=config.FLINK_HTTP_TIMEOUT)
        r.raise_for_status()
        return r.json()["sessionHandle"]
    except requests.RequestException as e:
        raise GatewayError("打开 Flink 会话失败：" + _msg(e))


def session_alive(sh: str) -> bool:
    if not sh:
        return False
    try:
        r = requests.get(_base() + "/sessions/" + sh, timeout=config.FLINK_PROBE_TIMEOUT)
        return r.ok
    except Exception:
        return False


def close_session(sh: str) -> None:
    try:
        requests.delete(_base() + "/sessions/" + sh, timeout=config.FLINK_PROBE_TIMEOUT)
    except Exception:
        pass


def execute(sh: str, statement: str) -> str:
    """提交一条语句，返回 operationHandle。"""
    try:
        r = requests.post(_base() + "/sessions/" + sh + "/statements",
                          json={"statement": statement}, timeout=config.FLINK_HTTP_TIMEOUT)
        r.raise_for_status()
        return r.json()["operationHandle"]
    except requests.RequestException as e:
        raise GatewayError("提交语句失败：" + _detail(e))


def fetch(sh: str, oh: str, token: int) -> dict:
    """取某 operation 的第 token 批结果（rowFormat=JSON）。"""
    try:
        r = requests.get(
            _base() + "/sessions/" + sh + "/operations/" + oh + "/result/" + str(token),
            params={"rowFormat": "JSON"}, timeout=config.FLINK_HTTP_TIMEOUT)
        r.raise_for_status()
        return r.json()
    except requests.RequestException as e:
        raise GatewayError("拉取结果失败：" + _detail(e))


def close_op(sh: str, oh: str) -> None:
    try:
        requests.delete(_base() + "/sessions/" + sh + "/operations/" + oh + "/close",
                        timeout=config.FLINK_PROBE_TIMEOUT)
    except Exception:
        pass


# 从 Gateway 错误堆栈里挑出真正有意义的那一行（异常类 / 校验信息），而非外层包装
_MEANINGFUL = re.compile(
    r"(ValidationException|ParseException|SqlParseException|TableException|"
    r"not found|Cannot|No factory|Unable to|Could not|Encountered)", re.I)


def _detail(e: Exception) -> str:
    """尽量把 Gateway 返回体里最有意义的错误信息透出来。"""
    resp = getattr(e, "response", None)
    if resp is not None:
        try:
            data = resp.json()
            errs = data.get("errors") or []
            for blk in errs:
                for ln in str(blk).splitlines():
                    s = ln.strip()
                    if _MEANINGFUL.search(s):
                        # 去掉 "Caused by:" 与 Java 包名前缀，留可读信息
                        s = re.sub(r"^Caused by:\s*", "", s)
                        return re.sub(r"^[\w.]+Exception:\s*", "", s)[:300]
            if errs:
                return str(errs[0]).strip().splitlines()[0][:300]
        except Exception:
            txt = (resp.text or "").strip().splitlines()
            if txt:
                return txt[0][:300]
    return _msg(e)


# ---------- 列 / 结果解析 ----------
def _columns(res: dict) -> List[dict]:
    cols = ((res.get("results") or {}).get("columns")) or []
    out = []
    for c in cols:
        lt = c.get("logicalType") or {}
        out.append({"name": c.get("name", ""), "type": lt.get("type", "")})
    return out


def _rows(res: dict) -> List[list]:
    data = ((res.get("results") or {}).get("data")) or []
    return [d.get("fields", []) for d in data if d.get("kind", "INSERT") in ("INSERT", "UPDATE_AFTER")]


_TOKEN_RE = re.compile(r"/result/(\d+)")


def next_token(res: dict, fallback: int) -> int:
    """从 nextResultUri 解析下一批 token；PAYLOAD 时 +1，NOT_READY 时常等于当前。"""
    uri = res.get("nextResultUri") or ""
    m = _TOKEN_RE.search(uri)
    return int(m.group(1)) if m else fallback


def classify(statement: str) -> str:
    s = statement.strip()
    if _EXPLAIN_HEAD.match(s):
        return "explain"
    if _INSERT_HEAD.match(s):
        return "insert"
    if _SELECT_HEAD.match(s):
        return "select"
    if _DDL_HEAD.match(s):
        return "ddl"
    return "other"


def split_statements(sql: str) -> List[str]:
    """按分号切分多条语句，剔除整行注释与空白；不处理字符串内分号（seed 无此情形）。"""
    cleaned = "\n".join(ln for ln in sql.splitlines() if not ln.strip().startswith("--"))
    return [s.strip() for s in cleaned.split(";") if s.strip()]


# ---------- 高层：同步执行（DDL / INSERT / EXPLAIN / 有界查询） ----------
def run_sync(sh: str, statement: str, max_rows: int = 200, budget_s: float = 20.0) -> dict:
    """提交并跟 token 收齐结果，返回 {columns, rows, jobID}。

    DDL / INSERT / EXPLAIN 都会很快 EOS；INSERT 的 jobID 即提交的 Flink 作业。
    设行数与时间预算，防误把流式 SELECT 当同步语句拖死。
    """
    oh = execute(sh, statement)
    columns: List[dict] = []
    rows: List[list] = []
    job_id = None
    token = 0
    t0 = time.time()
    try:
        while True:
            res = fetch(sh, oh, token)
            job_id = job_id or res.get("jobID")
            if not columns:
                columns = _columns(res)
            rt = res.get("resultType")
            if rt == "EOS":
                break
            if rt == "NOT_READY":
                if time.time() - t0 > budget_s:
                    break
                time.sleep(0.2)
                continue
            rows.extend(_rows(res))
            if len(rows) >= max_rows or time.time() - t0 > budget_s:
                break
            token += 1
        return {"columns": columns, "rows": rows[:max_rows], "jobID": job_id, "operationHandle": oh}
    finally:
        close_op(sh, oh)


# ---------- 会话 + catalog 引导 ----------
def get_session(app) -> str:
    """返回长生命周期 session handle，失效则重建（重建后强制重灌 catalog）。"""
    st = getattr(app.state, "flink_session", None) or {}
    sh = st.get("handle")
    if sh and session_alive(sh):
        app.state.flink_session = st
        return sh
    sh = open_session()
    app.state.flink_session = {"handle": sh, "ddl_hash": None}
    return sh


def _all_create_tables() -> List[str]:
    """收集所有 flink_files 内容里的 CREATE TABLE 语句（用于 catalog 重放）。"""
    out = []
    for folder in store.get_flink_files():
        for f in folder.get("files", []):
            for stmt in split_statements(f.get("content", "")):
                if _CREATE_TABLE.match(stmt):
                    out.append(stmt)
    return out


def ensure_catalog(app, sh: str) -> None:
    """把所有文件里的 CREATE TABLE（幂等 IF NOT EXISTS）在 session 重放一遍。

    用 DDL 集合的 hash 去重：同一 session 且 DDL 未变则跳过，避免每次执行都重灌。
    """
    ddls = _all_create_tables()
    digest = hashlib.md5("\n".join(ddls).encode("utf-8")).hexdigest()
    st = app.state.flink_session
    if st.get("ddl_hash") == digest:
        return
    for ddl in ddls:
        try:
            run_sync(sh, ddl, max_rows=1, budget_s=10.0)
        except GatewayError:
            # 单条建表失败（如连接器缺参）不阻断其余表注册；运行时具体语句会再报错
            pass
    st["ddl_hash"] = digest


# ---------- 校验（EXPLAIN，不执行） ----------
def validate(app, sql: str) -> dict:
    """对 SELECT/INSERT 跑 EXPLAIN 只解析+优化不执行；DDL 走轻量检查。

    返回 {problems:[{line,severity,message}], plan:{kind,statements}}。
    """
    sh = get_session(app)
    ensure_catalog(app, sh)
    stmts = split_statements(sql)
    problems: List[dict] = []
    kinds: List[str] = []
    if not stmts:
        return {"problems": [{"line": 1, "severity": "warning", "message": "没有可校验的语句"}], "plan": {"kind": "empty"}}

    # 括号配对（整段，给个行号近似）
    if sql.count("(") != sql.count(")"):
        problems.append({"line": 1, "severity": "error", "message": "括号不配对：( 与 ) 数量不一致"})

    for stmt in stmts:
        kind = classify(stmt)
        kinds.append(kind)
        if kind in ("select", "insert"):
            try:
                run_sync(sh, "EXPLAIN " + stmt, max_rows=1, budget_s=12.0)
            except GatewayError as e:
                problems.append({"line": 1, "severity": "error", "message": str(e)})
        elif kind == "ddl":
            if _CREATE_TABLE.match(stmt) and not re.search(r"\bWITH\b", stmt, re.I):
                problems.append({"line": 1, "severity": "warning",
                                 "message": "CREATE TABLE 缺少 WITH 连接器配置"})
    return {"problems": problems, "plan": {"kind": kinds[-1] if kinds else "empty", "statements": len(stmts)}}
