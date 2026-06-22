"""模拟数据流：配置 CRUD、启停、指标、SSE 实时预览、NDJSON 导出。"""
import json

from fastapi import APIRouter, Request
from fastapi.responses import Response

from .. import store, services, sse
from ..models import StreamConfig

router = APIRouter(prefix="/api/mock-stream", tags=["mock-stream"])


@router.get("/config")
def get_config():
    return store.get_stream()


@router.put("/config")
def put_config(cfg: StreamConfig):
    return store.save_stream(cfg.dump())


@router.post("/start")
async def start(request: Request):
    stream = services.start_stream(request.app)
    return {"running": True, "topic": stream["topic"], "rate": stream.get("rate", 50)}


@router.post("/stop")
async def stop(request: Request):
    await request.app.state.runner.stop(services.STREAM_KEY)
    return {"running": False}


@router.get("/metrics")
def metrics(request: Request):
    runner = request.app.state.runner
    stat = runner.stat(services.STREAM_KEY)
    stream = store.get_stream()
    return {
        "running": runner.is_running(services.STREAM_KEY),
        "count": stat.count,
        "rate": stat.rate(),
        "topic": stream["topic"],
    }


@router.get("/preview")
async def preview(request: Request):
    """SSE：把目标 topic 里真实流动的记录一条条推给前端。"""
    return sse.response(request, request.app.state.bus, store.get_stream()["topic"])


@router.get("/export")
def export(count: int = 100):
    """按当前 schema / 输出格式生成 count 条记录，下载为 NDJSON（Debezium 格式即变更事件）。"""
    count = max(1, min(count, 10000))
    stream = store.get_stream()
    factory = services.stream_factory(stream)
    lines = "\n".join(json.dumps(factory(), ensure_ascii=False) for _ in range(count))
    fname = stream["topic"] + ".ndjson"
    return Response(lines, media_type="application/x-ndjson", headers={
        "Content-Disposition": 'attachment; filename="' + fname + '"',
    })
