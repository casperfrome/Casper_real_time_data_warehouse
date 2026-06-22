"""数据集成：任务 CRUD（含每任务 schema 编辑）、启停、按任务指标、
SSE 实时预览、NDJSON 导出。MySQL CDC 源直接生成 binlog 格式变更事件。"""
import json
import re
import time

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response

from .. import store, services, sse
from ..models import IntegrationTask

router = APIRouter(prefix="/api/integration", tags=["integration"])


def _slug(name: str) -> str:
    base = re.sub(r"[^a-zA-Z0-9_]+", "_", name).strip("_").lower() or "task"
    return "t_" + base + "_" + str(int(time.time()))[-5:]


def _normalize(data: dict) -> dict:
    """补全派生字段：源名兜底、按源类型推导 mode、按源类型兜底流转模板。"""
    if not data.get("source"):
        data["source"] = data["source_type"]
    data["mode"] = "CDC" if data["source_type"] == "MySQL CDC" else "实时"
    if not data.get("pattern"):
        data["pattern"] = ("binlog-cdc-kafka-flink"
                           if data["source_type"] == "MySQL CDC"
                           else "json-kafka-flink")
    return data


def _find(task_id: str):
    return next((t for t in store.get_tasks() if t["id"] == task_id), None)


@router.get("/tasks")
def list_tasks():
    return store.get_tasks()


@router.post("/tasks")
async def create_task(task: IntegrationTask, request: Request):
    tasks = store.get_tasks()
    data = _normalize(task.dump())
    data["id"] = data.get("id") or _slug(data["name"])
    if any(t["id"] == data["id"] for t in tasks):
        data["id"] = data["id"] + "x"
    tasks.append(data)
    store.save_tasks(tasks)
    if data.get("status") == "running":
        services.start_task(request.app, data)
    return data


@router.put("/tasks/{task_id}")
async def update_task(task_id: str, task: IntegrationTask, request: Request):
    tasks = store.get_tasks()
    idx = next((i for i, t in enumerate(tasks) if t["id"] == task_id), None)
    if idx is None:
        raise HTTPException(404, "task not found")
    runner = request.app.state.runner
    was_running = runner.is_running(task_id)
    data = _normalize(task.dump())
    data["id"] = task_id
    data["status"] = "running" if was_running else "stopped"
    tasks[idx] = data
    store.save_tasks(tasks)
    # 配置变更：运行中则用新配置重启生成
    if was_running:
        await runner.stop(task_id)
        services.start_task(request.app, data)
    return data


@router.delete("/tasks/{task_id}")
async def delete_task(task_id: str, request: Request):
    tasks = store.get_tasks()
    if not any(t["id"] == task_id for t in tasks):
        raise HTTPException(404, "task not found")
    await request.app.state.runner.stop(task_id)
    store.save_tasks([t for t in tasks if t["id"] != task_id])
    return {"ok": True}


@router.post("/tasks/{task_id}/start")
async def start_task(task_id: str, request: Request):
    tasks = store.get_tasks()
    task = next((t for t in tasks if t["id"] == task_id), None)
    if not task:
        raise HTTPException(404, "task not found")
    task["status"] = "running"
    store.save_tasks(tasks)
    services.start_task(request.app, task)
    return task


@router.post("/tasks/{task_id}/stop")
async def stop_task(task_id: str, request: Request):
    tasks = store.get_tasks()
    task = next((t for t in tasks if t["id"] == task_id), None)
    if not task:
        raise HTTPException(404, "task not found")
    await request.app.state.runner.stop(task_id)
    task["status"] = "stopped"
    store.save_tasks(tasks)
    return task


@router.get("/metrics")
def metrics(request: Request):
    runner = request.app.state.runner
    out = []
    for t in store.get_tasks():
        stat = runner.stat(t["id"])
        out.append({
            "id": t["id"],
            "status": "running" if runner.is_running(t["id"]) else "stopped",
            "count": stat.count,
            "rate": stat.rate(),
        })
    return out


@router.get("/tasks/{task_id}/preview")
async def preview(task_id: str, request: Request):
    """SSE：把该任务目标 topic 里真实流动的记录一条条推给前端。"""
    task = _find(task_id)
    if not task:
        raise HTTPException(404, "task not found")
    return sse.response(request, request.app.state.bus, task["target"])


@router.get("/tasks/{task_id}/export")
def export(task_id: str, count: int = 100):
    """按该任务当前 schema 生成 count 条记录，下载为 NDJSON。"""
    task = _find(task_id)
    if not task:
        raise HTTPException(404, "task not found")
    count = max(1, min(count, 10000))
    factory = services.task_factory(task, store.get_stream())
    lines = "\n".join(json.dumps(factory(), ensure_ascii=False) for _ in range(count))
    fname = task["target"] + ".ndjson"
    return Response(lines, media_type="application/x-ndjson", headers={
        "Content-Disposition": 'attachment; filename="' + fname + '"',
    })
