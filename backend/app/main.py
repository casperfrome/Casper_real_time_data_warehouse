"""FastAPI 入口：CORS + 路由 + 总线/引擎生命周期。

启动：探测 Kafka 选总线实现，预建已知 topic，自动恢复 status=running 的任务。
关闭：停止全部生成任务并关闭总线。
"""
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import config, store, services, flink_gateway
from .bus import create_bus
from .generator import Runner
from .routers import mock_stream, integration, topics, mysql, flink


@asynccontextmanager
async def lifespan(app: FastAPI):
    config.ensure_data_dir()
    app.state.bus = create_bus()
    app.state.runner = Runner(app.state.bus)

    # 预建已知 topic，便于联动页面一开始就能看到（计数为 0）
    meta = store.get_topic_meta()
    app.state.bus.ensure_topics(list(meta.keys()))
    app.state.bus.ensure_topics([store.get_stream()["topic"]])
    app.state.bus.ensure_topics([t["target"] for t in store.get_tasks()])

    # 自动恢复持久化为运行中的集成任务
    for t in store.get_tasks():
        if t.get("status") == "running":
            services.start_task(app, t)

    # Flink 会话句柄占位；探测底座仅打印日志（/api/flink/status 改为实时探测，
    # 以便 docker 在后端之后启动时也能被发现）。Flink 作业归集群所有，不在此恢复。
    app.state.flink_session = {}
    gw = flink_gateway.info()
    print(f"[flink] SQL Gateway {'可达 ' + str(gw.get('version','')) if gw else '不可达（Flink 板块将提示启动 docker 底座）'}")

    yield

    sh = (getattr(app.state, "flink_session", None) or {}).get("handle")
    if sh:
        flink_gateway.close_session(sh)
    await app.state.runner.stop_all()
    app.state.bus.close()


app = FastAPI(title="Casper 实时数仓 2.0 · 后端", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=config.ALLOW_ORIGINS,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(mock_stream.router)
app.include_router(integration.router)
app.include_router(topics.router)
app.include_router(mysql.router)
app.include_router(flink.router)


@app.get("/api/health")
def health():
    return {"ok": True, "bus": app.state.bus.kind}
