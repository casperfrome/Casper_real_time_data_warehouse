"""共享 SSE：把某个 topic 里真实流动的记录一条条推给前端。

模拟数据流的实时预览与数据集成的任务预览复用同一套订阅 / 心跳逻辑，
避免在多个路由里重复。
"""
import asyncio
import json

from fastapi import Request
from fastapi.responses import StreamingResponse

_HEADERS = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
    "Connection": "keep-alive",
}


def _format(env: dict) -> str:
    payload = {"offset": env.get("_offset"), "ts": env.get("_ts"), "value": env.get("value")}
    return "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"


async def _stream(request: Request, bus, topic: str):
    bus.ensure_topics([topic])
    q = bus.subscribe(topic)
    try:
        for env in bus.recent(topic, 20):
            yield _format(env)
        while True:
            if await request.is_disconnected():
                break
            try:
                env = await asyncio.wait_for(q.get(), timeout=15)
                yield _format(env)
            except asyncio.TimeoutError:
                yield ": keep-alive\n\n"
    finally:
        bus.unsubscribe(topic, q)


def response(request: Request, bus, topic: str) -> StreamingResponse:
    return StreamingResponse(_stream(request, bus, topic), media_type="text/event-stream", headers=_HEADERS)
