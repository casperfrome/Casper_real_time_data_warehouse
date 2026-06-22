"""Topic 联动：合并静态元数据与总线实时计数，供 Kafka 配置页与总览读取。"""
from fastapi import APIRouter, Request

from .. import store

router = APIRouter(prefix="/api", tags=["topics"])

_LAYERS = ["ODS", "DWD", "DWS", "ADS"]


def _infer_layer(name: str) -> str:
    head = name.split("_", 1)[0].upper()
    return head if head in _LAYERS else "ODS"


@router.get("/topics")
def topics(request: Request):
    bus = request.app.state.bus
    meta = store.get_topic_meta()
    live = bus.metrics()

    # 元数据里的 topic + 总线上出现过的 topic + 任务目标 + Flink Kafka 汇，全部纳入
    names = set(meta.keys()) | set(live.keys())
    for t in store.get_tasks():
        names.add(t["target"])
    names.add(store.get_stream()["topic"])
    for j in store.get_flink_jobs():
        if j.get("sink_kind") == "kafka":
            names.add(j["sink"])

    # KafkaBus 在用时取真实 Kafka 端偏移：让 Flink 直写 Kafka 的产出（dwd_order_enrich）
    # 显示真实累计量，而不仅是后端本进程发布过的数。失败回退内存计数。
    real = bus.real_offsets(names)

    out = []
    for name in sorted(names):
        m = meta.get(name, {})
        lv = live.get(name, {})
        count = int(real.get(name, lv.get("count", 0)))
        rate = float(lv.get("rate", 0.0))
        out.append({
            "name": name,
            "layer": m.get("layer", _infer_layer(name)),
            "partitions": m.get("partitions", 3),
            "replicas": m.get("replicas", 1),
            "count": count,
            "rate": rate,
            # 内存总线即时投递，lag 近似为 0；真实 Kafka 下后续接 consumer lag
            "lag": 0,
        })
    return {"bus": bus.kind, "topics": out}
