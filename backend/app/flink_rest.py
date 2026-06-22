"""Flink JobManager(:8081) REST 客户端。

Gateway 提交的 INSERT 流作业归 Flink 集群所有，其状态 / 吞吐 / 取消都从这里取：
作业视图与链路总览的「Flink 作业」据此实时反映真实运行情况。
"""
from typing import Dict, List, Optional

import requests

from . import config

_BASE_TPL = "http://{host}"


def _base() -> str:
    return _BASE_TPL.format(host=config.FLINK_REST)


def reachable() -> bool:
    try:
        r = requests.get(_base() + "/config", timeout=config.FLINK_PROBE_TIMEOUT)
        return r.ok
    except Exception:
        return False


def jobs_overview() -> List[dict]:
    """GET /jobs/overview → [{jid, name, state, ...}]。失败返回空。"""
    try:
        r = requests.get(_base() + "/jobs/overview", timeout=config.FLINK_PROBE_TIMEOUT * 2)
        if r.ok:
            return r.json().get("jobs", [])
    except Exception:
        pass
    return []


def job_detail(jid: str) -> Optional[dict]:
    """GET /jobs/{jid} → 含 vertices（含 metrics: read/write-records）。失败 None。"""
    if not jid:
        return None
    try:
        r = requests.get(_base() + "/jobs/" + jid, timeout=config.FLINK_PROBE_TIMEOUT * 2)
        if r.ok:
            return r.json()
    except Exception:
        pass
    return None


def job_throughput(detail: dict) -> int:
    """从作业详情里把各 sink 顶点的写出记录数累加，作为「产出条数」近似。"""
    if not detail:
        return 0
    total = 0
    for v in detail.get("vertices", []):
        m = v.get("metrics", {}) or {}
        total = max(total, int(m.get("write-records", 0) or 0))
    return total


def cancel(jid: str) -> bool:
    """PATCH /jobs/{jid}?mode=cancel 取消作业。"""
    if not jid:
        return False
    try:
        r = requests.patch(_base() + "/jobs/" + jid, params={"mode": "cancel"},
                           timeout=config.FLINK_HTTP_TIMEOUT)
        return r.ok
    except Exception:
        return False


def overview_by_id() -> Dict[str, dict]:
    """jid -> overview 记录，便于按 flink_job_id 查状态。"""
    return {j.get("jid"): j for j in jobs_overview() if j.get("jid")}
