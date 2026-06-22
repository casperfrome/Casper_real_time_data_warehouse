"""MySQL 操作层（PyMySQL）：连接业务库做测试 / 浏览 / 行级增删改查。

设计取舍：
- 每次请求开一个短连接（建连即用即关），简单稳健，本地开发够用，无需连接池。
- 库 / 表 / 列名一律用反引号包裹并按白名单正则校验，杜绝标识符注入；
  所有「值」用 %s 占位参数化；update / delete 必须带 PK 条件，防止误改全表。
"""
import re
import time
from typing import Any, Dict, List

import pymysql
from pymysql.cursors import DictCursor

from . import config

# 合法标识符（库/表/列）：仅字母数字下划线
_IDENT = re.compile(r"^[A-Za-z0-9_]+$")

# 系统库：浏览时过滤掉，只露业务库
_SYSTEM_DBS = {"information_schema", "mysql", "performance_schema", "sys"}


class DBError(Exception):
    """对外抛出的中文错误，路由层转 HTTP 400。"""


def _ident(name: str) -> str:
    if not name or not _IDENT.match(str(name)):
        raise DBError("非法的库/表/字段名：" + str(name))
    return "`" + name + "`"


def _connect(cfg: dict, db: str = None):
    try:
        return pymysql.connect(
            host=cfg.get("host", "127.0.0.1"),
            port=int(cfg.get("port", 13306)),
            user=cfg.get("user", "root"),
            password=cfg.get("password", "") or "",
            database=db or None,
            charset="utf8mb4",
            cursorclass=DictCursor,
            connect_timeout=config.MYSQL_CONNECT_TIMEOUT,
            read_timeout=config.MYSQL_CONNECT_TIMEOUT * 2,
            write_timeout=config.MYSQL_CONNECT_TIMEOUT * 2,
        )
    except pymysql.MySQLError as e:
        raise DBError("连接失败：" + _msg(e))


def _msg(e: Exception) -> str:
    # pymysql 错误通常是 (errno, "message")
    args = getattr(e, "args", None)
    if args and len(args) >= 2:
        return str(args[1])
    return str(e)


# ---------- 连接测试 ----------
def test(cfg: dict) -> dict:
    t0 = time.time()
    conn = _connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT VERSION() AS v")
            row = cur.fetchone() or {}
        return {"ok": True, "version": row.get("v", "?"),
                "latency_ms": round((time.time() - t0) * 1000, 1)}
    finally:
        conn.close()


# ---------- 库 / 表 / 列 ----------
def list_databases(cfg: dict) -> List[str]:
    conn = _connect(cfg)
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW DATABASES")
            out = []
            for r in cur.fetchall():
                name = list(r.values())[0]
                if name not in _SYSTEM_DBS:
                    out.append(name)
            return out
    except pymysql.MySQLError as e:
        raise DBError("读取数据库列表失败：" + _msg(e))
    finally:
        conn.close()


def list_tables(cfg: dict, db: str) -> List[str]:
    conn = _connect(cfg, db)
    try:
        with conn.cursor() as cur:
            cur.execute("SHOW TABLES")
            return [list(r.values())[0] for r in cur.fetchall()]
    except pymysql.MySQLError as e:
        raise DBError("读取表列表失败：" + _msg(e))
    finally:
        conn.close()


def _columns(cur, db: str, table: str) -> List[dict]:
    cur.execute(
        "SELECT COLUMN_NAME AS name, COLUMN_TYPE AS type, COLUMN_KEY AS col_key, "
        "IS_NULLABLE AS nullable, EXTRA AS extra "
        "FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
        (db, table),
    )
    cols = []
    for r in cur.fetchall():
        cols.append({
            "name": r["name"],
            "type": r["type"],
            "pk": r["col_key"] == "PRI",
            "nullable": r["nullable"] == "YES",
            "auto": "auto_increment" in (r["extra"] or ""),
        })
    return cols


def rows(cfg: dict, db: str, table: str, limit: int, offset: int) -> dict:
    _ident(db); _ident(table)
    limit = max(1, min(int(limit or 50), config.MYSQL_ROW_LIMIT_MAX))
    offset = max(0, int(offset or 0))
    conn = _connect(cfg, db)
    try:
        with conn.cursor() as cur:
            cols = _columns(cur, db, table)
            if not cols:
                raise DBError("表不存在或无字段：" + db + "." + table)
            pk = [c["name"] for c in cols if c["pk"]]
            cur.execute("SELECT COUNT(*) AS n FROM " + _ident(table))
            total = (cur.fetchone() or {}).get("n", 0)
            cur.execute(
                "SELECT * FROM " + _ident(table) + " LIMIT %s OFFSET %s",
                (limit, offset),
            )
            data = cur.fetchall()
        return {"columns": cols, "pk": pk, "rows": data, "total": total,
                "limit": limit, "offset": offset}
    except pymysql.MySQLError as e:
        raise DBError("查询数据失败：" + _msg(e))
    finally:
        conn.close()


# ---------- 行级增删改 ----------
def insert(cfg: dict, db: str, table: str, values: Dict[str, Any]) -> int:
    _ident(db); _ident(table)
    if not values:
        raise DBError("没有要插入的字段值")
    cols = [_ident(k) for k in values.keys()]
    placeholders = ", ".join(["%s"] * len(values))
    sql = ("INSERT INTO " + _ident(table) + " (" + ", ".join(cols) + ") "
           "VALUES (" + placeholders + ")")
    conn = _connect(cfg, db)
    try:
        with conn.cursor() as cur:
            n = cur.execute(sql, list(values.values()))
        conn.commit()
        return n
    except pymysql.MySQLError as e:
        conn.rollback()
        raise DBError("插入失败：" + _msg(e))
    finally:
        conn.close()


def update(cfg: dict, db: str, table: str, pk: Dict[str, Any],
           values: Dict[str, Any]) -> int:
    _ident(db); _ident(table)
    if not pk:
        raise DBError("缺少主键条件，拒绝更新")
    if not values:
        raise DBError("没有要更新的字段值")
    set_clause = ", ".join(_ident(k) + "=%s" for k in values.keys())
    where_clause = " AND ".join(_ident(k) + "=%s" for k in pk.keys())
    sql = ("UPDATE " + _ident(table) + " SET " + set_clause +
           " WHERE " + where_clause)
    params = list(values.values()) + list(pk.values())
    conn = _connect(cfg, db)
    try:
        with conn.cursor() as cur:
            n = cur.execute(sql, params)
        conn.commit()
        return n
    except pymysql.MySQLError as e:
        conn.rollback()
        raise DBError("更新失败：" + _msg(e))
    finally:
        conn.close()


def delete(cfg: dict, db: str, table: str, pk: Dict[str, Any]) -> int:
    _ident(db); _ident(table)
    if not pk:
        raise DBError("缺少主键条件，拒绝删除")
    where_clause = " AND ".join(_ident(k) + "=%s" for k in pk.keys())
    sql = "DELETE FROM " + _ident(table) + " WHERE " + where_clause
    conn = _connect(cfg, db)
    try:
        with conn.cursor() as cur:
            n = cur.execute(sql, list(pk.values()))
        conn.commit()
        return n
    except pymysql.MySQLError as e:
        conn.rollback()
        raise DBError("删除失败：" + _msg(e))
    finally:
        conn.close()
