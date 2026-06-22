"""StarRocks(:9030, MySQL 协议) 只读查询（PyMySQL，复用 db.py 思路）。

BI 数据集据此读 Flink 写出的真实 ADS/DWS/DWD 产出（dwh 库），闭合
ODS → Flink → StarRocks → BI 全链路。仅做列表 / 列 / 样例行 / 计数等读操作。
"""
import re
from typing import Any, Dict, List

import pymysql
from pymysql.cursors import DictCursor

from . import config

_IDENT = re.compile(r"^[A-Za-z0-9_]+$")


class SRError(Exception):
    """对外抛出的中文错误，路由层转 HTTP 400/503。"""


def _ident(name: str, what: str = "表名") -> str:
    if not name or not _IDENT.match(str(name)):
        raise SRError("非法的" + what + "：" + str(name))
    return "`" + name + "`"


def _connect():
    try:
        return pymysql.connect(
            host=config.STARROCKS_HOST,
            port=config.STARROCKS_PORT,
            user=config.STARROCKS_USER,
            password=config.STARROCKS_PASSWORD or "",
            database=config.STARROCKS_DB,
            charset="utf8mb4",
            cursorclass=DictCursor,
            connect_timeout=int(config.STARROCKS_PROBE_TIMEOUT) + 2,
            read_timeout=int(config.FLINK_HTTP_TIMEOUT),
        )
    except pymysql.MySQLError as e:
        raise SRError("StarRocks 连接失败：" + _msg(e))


def _msg(e: Exception) -> str:
    args = getattr(e, "args", None)
    if args and len(args) >= 2:
        return str(args[1])
    return str(e)


def reachable() -> bool:
    try:
        conn = _connect()
        conn.close()
        return True
    except Exception:
        return False


def _columns(cur, table: str) -> List[dict]:
    cur.execute(
        "SELECT COLUMN_NAME AS name, DATA_TYPE AS type, COLUMN_KEY AS col_key "
        "FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
        (config.STARROCKS_DB, table),
    )
    out = []
    for r in cur.fetchall():
        out.append({"name": r["name"], "type": (r["type"] or "").upper(), "pk": r["col_key"] == "PRI"})
    return out


def list_tables() -> List[dict]:
    """列出 dwh 库各表及其层级 / 列 / 行数，供 BI 数据集构建列表。"""
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW TABLES")
            names = [list(r.values())[0] for r in cur.fetchall()]
            out = []
            for t in names:
                cols = _columns(cur, t)
                try:
                    cur.execute("SELECT COUNT(*) AS n FROM " + _ident(t))
                    n = (cur.fetchone() or {}).get("n", 0)
                except pymysql.MySQLError:
                    n = 0
                out.append({"name": t, "layer": _infer_layer(t), "columns": cols, "rows": int(n)})
            return out
    except pymysql.MySQLError as e:
        raise SRError("读取 StarRocks 表失败：" + _msg(e))
    finally:
        conn.close()


def sample_rows(table: str, limit: int = 50) -> dict:
    _ident(table)
    limit = max(1, min(int(limit or 50), 500))
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cols = _columns(cur, table)
            if not cols:
                raise SRError("表不存在或无字段：" + table)
            cur.execute("SELECT * FROM " + _ident(table) + " LIMIT %s", (limit,))
            data = cur.fetchall()
        return {"columns": cols, "rows": data, "limit": limit}
    except pymysql.MySQLError as e:
        raise SRError("查询 StarRocks 数据失败：" + _msg(e))
    finally:
        conn.close()


_AGGS = {"SUM", "COUNT", "AVG", "MAX", "MIN"}


def aggregate(table: str, dimension: str, measure: str, agg: str = "SUM", limit: int = 12) -> dict:
    """按维度对度量做 GROUP BY 聚合，供 BI 搭建出图（闭合链路最后一环）。

    注入防护：维度 / 度量必须是该表真实存在的列（白名单），标识符再经 _ident
    反引号包裹；聚合函数限定在 _AGGS。measure 传 "*" 表示 COUNT(*) 按维度计行数。
    """
    agg = (agg or "SUM").upper()
    if agg not in _AGGS:
        raise SRError("不支持的聚合方式：" + str(agg))
    _ident(table)
    _ident(dimension, "维度字段")
    limit = max(1, min(int(limit or 12), 50))
    conn = _connect()
    try:
        with conn.cursor() as cur:
            cols = {c["name"] for c in _columns(cur, table)}
            if not cols:
                raise SRError("表不存在或无字段：" + table)
            if dimension not in cols:
                raise SRError("维度字段不存在：" + dimension)
            if measure == "*":
                if agg != "COUNT":
                    raise SRError("* 仅可用于 COUNT 计数")
                expr = "COUNT(*)"
            else:
                _ident(measure, "度量字段")
                if measure not in cols:
                    raise SRError("度量字段不存在：" + measure)
                expr = agg + "(" + _ident(measure) + ")"
            sql = ("SELECT " + _ident(dimension) + " AS label, " + expr + " AS value "
                   "FROM " + _ident(table) + " GROUP BY " + _ident(dimension) +
                   " ORDER BY value DESC LIMIT %s")
            cur.execute(sql, (limit,))
            rows = []
            for r in cur.fetchall():
                v = r["value"]
                rows.append({"label": "" if r["label"] is None else str(r["label"]),
                             "value": float(v) if v is not None else 0.0})
        return {"rows": rows, "dimension": dimension, "measure": measure, "agg": agg}
    except pymysql.MySQLError as e:
        raise SRError("StarRocks 聚合查询失败：" + _msg(e))
    finally:
        conn.close()


_LAYERS = ("ODS", "DWD", "DWS", "ADS")


def _infer_layer(name: str) -> str:
    head = name.split("_", 1)[0].upper()
    return head if head in _LAYERS else "DWD"
