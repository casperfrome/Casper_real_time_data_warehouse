"""把存储 / 引擎 / 总线粘起来的服务层，供路由与启动逻辑复用。"""
import re

from . import store, faker_rules, generator

STREAM_KEY = "stream"

_SRC_RE = re.compile(r"([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)")
_LAYER_PREFIX = re.compile(r"^(ods|dwd|dws|ads)_", re.I)


def _parse_source(src: str):
    """从源描述里解析 库.表（如 "MySQL · shop.orders" → ("shop","orders")）。"""
    m = _SRC_RE.search(src or "")
    if m:
        return m.group(1), m.group(2)
    return "cdc", "rows"


def _topic_table(topic: str) -> str:
    """把 topic 去掉链路层级前缀当作表名（ods_user_event → user_event）。"""
    return _LAYER_PREFIX.sub("", topic or "rows") or "rows"


def stream_factory(stream: dict):
    base = faker_rules.build_factory(stream.get("schema", []))
    # 输出格式 Debezium：把记录包成 Debezium 风格 binlog 变更事件
    if stream.get("format") == "Debezium":
        return generator.binlog_factory(base, "mock", _topic_table(stream.get("topic", "")))
    return base


def task_factory(task: dict, stream: dict):
    # MySQL CDC：直接生成 binlog 格式变更事件；Faker JSON：按任务 schema 真实造数。
    # 任务 schema 为空时回退（CDC→默认行模板；Faker→全局流 schema）。
    schema = task.get("schema") or []
    if task.get("source_type") == "MySQL CDC":
        rows = schema or generator.default_cdc_schema()
        base = faker_rules.build_factory(rows)
        db_name, table = _parse_source(task.get("source", ""))
        # debezium 模板产出完整 Debezium 信封；flink-cdc 模板产出精简信封
        style = "debezium" if task.get("pattern") == "binlog-debezium-kafka-flink" else "cdc"
        return generator.binlog_factory(base, db_name, table, style)
    return faker_rules.build_factory(schema or stream.get("schema", []))


def start_stream(app) -> dict:
    stream = store.get_stream()
    app.state.runner.start(STREAM_KEY, stream["topic"], stream.get("rate", 50), stream_factory(stream))
    return stream


def start_task(app, task: dict) -> None:
    stream = store.get_stream()
    app.state.runner.start(task["id"], task["target"], task.get("rate", 30), task_factory(task, stream))
