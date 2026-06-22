"""Pydantic 数据模型：schema 字段、流配置、集成任务、指标、MySQL 连接。"""
from typing import Any, Dict, List, Literal, Optional
from pydantic import BaseModel, Field as PField


class SchemaField(BaseModel):
    field: str
    type: Literal["int", "string", "double", "boolean", "timestamp"] = "string"
    faker: str = "word()"


class StreamConfig(BaseModel):
    topic: str = "ods_user_event"
    rate: int = 50
    # Debezium：把每条记录包成 Debezium 风格 binlog 变更事件
    format: Literal["JSON", "Avro", "Debezium"] = "JSON"
    schema_: List[SchemaField] = PField(default_factory=list, alias="schema")

    model_config = {"populate_by_name": True}

    def dump(self) -> dict:
        return self.model_dump(by_alias=True)


class IntegrationTask(BaseModel):
    id: str = ""
    name: str
    source: str = ""
    target: str = "ods_new"
    # 源类型：Faker JSON 真实造数；MySQL CDC 直接生成 binlog 格式变更事件
    source_type: Literal["Faker JSON", "MySQL CDC"] = "Faker JSON"
    mode: str = "实时"
    # 流转方式模板 id（前端 FLOW_PATTERNS）：json-kafka-flink /
    # binlog-cdc-kafka-flink / binlog-debezium-kafka-flink；空则按 source_type 兜底
    pattern: str = ""
    rate: int = 30
    status: Literal["running", "stopped"] = "stopped"
    # 每任务字段 schema（空则回退到全局流 schema / 默认 CDC 行模板）
    schema_: List[SchemaField] = PField(default_factory=list, alias="schema")

    model_config = {"populate_by_name": True}

    def dump(self) -> dict:
        return self.model_dump(by_alias=True)


class TaskMetric(BaseModel):
    id: str
    status: str
    count: int
    rate: float


class TopicMetric(BaseModel):
    name: str
    layer: str = "ODS"
    partitions: int = 3
    replicas: int = 1
    count: int = 0
    rate: float = 0.0
    lag: int = 0


class MySQLConn(BaseModel):
    id: str = ""
    name: str
    host: str = "127.0.0.1"
    port: int = 13306
    db: str = ""                 # 默认数据库（可空，浏览时仍可切其他库）
    user: str = "root"
    password: str = ""           # 列表接口回显时抹空；更新时留空=保留原密码
    cdc: bool = True


class RowOp(BaseModel):
    """对某库某表的行级操作载荷。

    insert 只用 values；update 用 pk 定位 + values 新值；delete 只用 pk。
    """
    db: str
    table: str
    values: Dict[str, Any] = PField(default_factory=dict)
    pk: Dict[str, Any] = PField(default_factory=dict)
