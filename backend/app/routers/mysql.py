"""MySQL 配置：连接管理（CRUD + 测试）+ 业务库数据浏览与行级增删改查。

连接配置落 store（state.json）；数据操作用 store 里存的真实密码，经 db.py 连真库。
连不上 / SQL 出错统一转 HTTP 400 + 中文消息，前端用 toast 展示。
"""
import re
import time

from fastapi import APIRouter, HTTPException

from .. import store, db
from ..models import MySQLConn, RowOp

router = APIRouter(prefix="/api/mysql", tags=["mysql"])


def _slug(name: str) -> str:
    base = re.sub(r"[^a-zA-Z0-9_]+", "_", name or "").strip("_").lower() or "conn"
    return "c_" + base + "_" + str(int(time.time()))[-5:]


def _mask(conn: dict) -> dict:
    """对外回显时抹掉密码。"""
    out = dict(conn)
    out["password"] = ""
    return out


def _find(conn_id: str) -> dict:
    conn = next((c for c in store.get_conns() if c["id"] == conn_id), None)
    if not conn:
        raise HTTPException(404, "连接不存在")
    return conn


def _guard(fn, *args):
    """把 db.DBError 转成 HTTP 400。"""
    try:
        return fn(*args)
    except db.DBError as e:
        raise HTTPException(400, str(e))


# ---------- 连接管理 ----------
@router.get("/connections")
def list_connections():
    return [_mask(c) for c in store.get_conns()]


@router.post("/connections")
def create_connection(conn: MySQLConn):
    conns = store.get_conns()
    data = conn.model_dump()
    data["id"] = data.get("id") or _slug(data["name"])
    if any(c["id"] == data["id"] for c in conns):
        data["id"] = data["id"] + "x"
    conns.append(data)
    store.save_conns(conns)
    return _mask(data)


@router.put("/connections/{conn_id}")
def update_connection(conn_id: str, conn: MySQLConn):
    conns = store.get_conns()
    existing = next((c for c in conns if c["id"] == conn_id), None)
    if not existing:
        raise HTTPException(404, "连接不存在")
    data = conn.model_dump()
    data["id"] = conn_id
    # 密码留空 = 保留原密码
    if not data.get("password"):
        data["password"] = existing.get("password", "")
    for i, c in enumerate(conns):
        if c["id"] == conn_id:
            conns[i] = data
            break
    store.save_conns(conns)
    return _mask(data)


@router.delete("/connections/{conn_id}")
def delete_connection(conn_id: str):
    conns = store.get_conns()
    if not any(c["id"] == conn_id for c in conns):
        raise HTTPException(404, "连接不存在")
    store.save_conns([c for c in conns if c["id"] != conn_id])
    return {"ok": True}


@router.post("/connections/{conn_id}/test")
def test_saved(conn_id: str):
    return _guard(db.test, _find(conn_id))


@router.post("/test")
def test_adhoc(conn: MySQLConn):
    """用请求体里的临时配置测试（表单未保存时用）。"""
    return _guard(db.test, conn.model_dump())


# ---------- 数据浏览 / 行级 CRUD ----------
@router.get("/connections/{conn_id}/databases")
def databases(conn_id: str):
    return {"databases": _guard(db.list_databases, _find(conn_id))}


@router.get("/connections/{conn_id}/tables")
def tables(conn_id: str, db_name: str):
    return {"tables": _guard(db.list_tables, _find(conn_id), db_name)}


@router.get("/connections/{conn_id}/rows")
def rows(conn_id: str, db_name: str, table: str, limit: int = 50, offset: int = 0):
    cfg = _find(conn_id)
    return _guard(db.rows, cfg, db_name, table, limit, offset)


@router.post("/connections/{conn_id}/rows")
def insert_row(conn_id: str, op: RowOp):
    n = _guard(db.insert, _find(conn_id), op.db, op.table, op.values)
    return {"ok": True, "affected": n}


@router.put("/connections/{conn_id}/rows")
def update_row(conn_id: str, op: RowOp):
    n = _guard(db.update, _find(conn_id), op.db, op.table, op.pk, op.values)
    return {"ok": True, "affected": n}


@router.delete("/connections/{conn_id}/rows")
def delete_row(conn_id: str, op: RowOp):
    n = _guard(db.delete, _find(conn_id), op.db, op.table, op.pk)
    return {"ok": True, "affected": n}
