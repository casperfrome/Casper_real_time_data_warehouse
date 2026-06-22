"""JSON 文件持久化：模拟数据流配置 + 集成任务 + topic 元数据。

首次运行落地一份与前端 MOCK 对齐的默认数据，保证开箱即用。
"""
import json
import threading
from typing import List

from . import config

_lock = threading.Lock()

# 默认 schema / 任务 / topic 元数据，与 frontend mock-data.js 对齐
_DEFAULT_STREAM = {
    "topic": "ods_user_event",
    "rate": 50,
    "format": "JSON",
    "schema": [
        {"field": "user_id", "type": "int", "faker": "pyint(1,100000)"},
        {"field": "user_name", "type": "string", "faker": "name()"},
        {"field": "event", "type": "string", "faker": "random_element([view,click,buy])"},
        {"field": "amount", "type": "double", "faker": "pyfloat(2)"},
        {"field": "city", "type": "string", "faker": "city()"},
        {"field": "ts", "type": "timestamp", "faker": "unix_time()"},
    ],
}

# 代表性行模板：CDC 任务的 before/after 行镜像就用这些字段
_ORDER_ROW = [
    {"field": "order_id", "type": "int", "faker": "pyint(1,1000000)"},
    {"field": "user_id", "type": "int", "faker": "pyint(1,100000)"},
    {"field": "amount", "type": "double", "faker": "pyfloat(2)"},
    {"field": "pay_status", "type": "string", "faker": "random_element([CREATED,PAID,CANCELLED])"},
    {"field": "city", "type": "string", "faker": "city()"},
]
_USER_ROW = [
    {"field": "user_id", "type": "int", "faker": "pyint(1,100000)"},
    {"field": "user_name", "type": "string", "faker": "name()"},
    {"field": "email", "type": "string", "faker": "email()"},
    {"field": "city", "type": "string", "faker": "city()"},
]
_STOCK_ROW = [
    {"field": "sku", "type": "int", "faker": "pyint(1,999999)"},
    {"field": "qty", "type": "int", "faker": "pyint(0,5000)"},
    {"field": "warehouse", "type": "string", "faker": "random_element([WH-A,WH-B,WH-C])"},
]

_DEFAULT_TASKS = [
    {"id": "t_user_event_faker", "name": "user_event_faker", "source": "Faker JSON",
     "target": "ods_user_event", "source_type": "Faker JSON", "mode": "实时", "rate": 40, "status": "stopped",
     "schema": [dict(f) for f in _DEFAULT_STREAM["schema"]]},
    {"id": "t_order_cdc", "name": "order_cdc", "source": "MySQL · shop.orders",
     "target": "ods_order_cdc", "source_type": "MySQL CDC", "mode": "CDC", "rate": 20, "status": "stopped",
     "schema": [dict(f) for f in _ORDER_ROW]},
    {"id": "t_user_cdc", "name": "user_cdc", "source": "MySQL · ucenter.users",
     "target": "ods_user_cdc", "source_type": "MySQL CDC", "mode": "CDC", "rate": 15, "status": "stopped",
     "schema": [dict(f) for f in _USER_ROW]},
    {"id": "t_erp_sync", "name": "erp_sync", "source": "MySQL · erp.stock",
     "target": "ods_erp_stock", "source_type": "MySQL CDC", "mode": "CDC", "rate": 10, "status": "stopped",
     "schema": [dict(f) for f in _STOCK_ROW]},
]

# topic 静态元数据（分区/副本/层级），实时计数由 bus 提供
_DEFAULT_TOPIC_META = {
    "ods_user_event": {"layer": "ODS", "partitions": 3, "replicas": 1},
    "ods_user_cdc": {"layer": "ODS", "partitions": 3, "replicas": 1},
    "ods_order_cdc": {"layer": "ODS", "partitions": 6, "replicas": 1},
    "dwd_order_enrich": {"layer": "DWD", "partitions": 3, "replicas": 1},
}

# MySQL 连接：默认种一条指向 Docker MySQL（对齐 docker/.env），开箱即用
_DEFAULT_MYSQL_CONNS = [
    {"id": "c_docker_shop", "name": "docker_shop", "host": "127.0.0.1", "port": 13306,
     "db": "shop", "user": "root", "password": "root123456", "cdc": True},
]

# ---------- Flink SQL 文件树（可在真实 docker 底座直连 Gateway 跑） ----------
# 关键：Flink 在 docker 网络内执行，连接其它组件用服务名（kafka:29092 / mysql:3306 /
# starrocks:9030）。源用 mysql-cdc / kafka，汇用 starrocks（PK upsert）与 kafka。
# 全部 CREATE TABLE IF NOT EXISTS，便于跨文件 catalog 重放幂等。
_F_ODS_ORDER_CDC = (
    "-- ODS 订单，MySQL CDC（shop.orders）\n"
    "CREATE TABLE IF NOT EXISTS ods_order_cdc (\n"
    "    order_id    BIGINT,\n"
    "    user_id     INT,\n"
    "    amount      DECIMAL(10,2),\n"
    "    pay_status  STRING,\n"
    "    event_time  TIMESTAMP(3),\n"
    "    PRIMARY KEY (order_id) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'mysql-cdc',\n"
    "    'hostname' = 'mysql',\n"
    "    'port' = '3306',\n"
    "    'username' = 'flinkcdc',\n"
    "    'password' = 'flinkcdc123',\n"
    "    'database-name' = 'shop',\n"
    "    'table-name' = 'orders',\n"
    "    'server-time-zone' = 'Asia/Shanghai'\n"
    ");\n"
)
_F_ODS_USER_CDC = (
    "-- ODS 用户，MySQL CDC（ucenter.users）\n"
    "CREATE TABLE IF NOT EXISTS ods_user_cdc (\n"
    "    user_id    INT,\n"
    "    user_name  STRING,\n"
    "    city       STRING,\n"
    "    updated_at TIMESTAMP(3),\n"
    "    PRIMARY KEY (user_id) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'mysql-cdc',\n"
    "    'hostname' = 'mysql',\n"
    "    'port' = '3306',\n"
    "    'username' = 'flinkcdc',\n"
    "    'password' = 'flinkcdc123',\n"
    "    'database-name' = 'ucenter',\n"
    "    'table-name' = 'users',\n"
    "    'server-time-zone' = 'Asia/Shanghai'\n"
    ");\n"
)
_F_ODS_USER_EVENT = (
    "-- ODS 用户行为事件，消费 Kafka（由模拟数据流 / 数据集成写入）\n"
    "CREATE TABLE IF NOT EXISTS ods_user_event (\n"
    "    user_id   INT,\n"
    "    user_name STRING,\n"
    "    event     STRING,\n"
    "    amount    DOUBLE,\n"
    "    city      STRING,\n"
    "    ts        BIGINT,\n"
    "    ets AS TO_TIMESTAMP_LTZ(ts, 0),\n"
    "    WATERMARK FOR ets AS ets - INTERVAL '5' SECOND\n"
    ") WITH (\n"
    "    'connector' = 'kafka',\n"
    "    'topic' = 'ods_user_event',\n"
    "    'properties.bootstrap.servers' = 'kafka:29092',\n"
    "    'properties.group.id' = 'flink-ods-user-event',\n"
    "    'format' = 'json',\n"
    "    'json.ignore-parse-errors' = 'true',\n"
    "    'scan.startup.mode' = 'latest-offset'\n"
    ");\n"
)
_F_DWD_ORDER_ENRICH = (
    "-- DWD 订单明细加宽：关联用户维度，写出 StarRocks（PK upsert）\n"
    "CREATE TABLE IF NOT EXISTS dwd_order_enrich (\n"
    "    order_id    BIGINT,\n"
    "    user_id     INT,\n"
    "    user_name   STRING,\n"
    "    city        STRING,\n"
    "    amount      DECIMAL(10,2),\n"
    "    pay_status  STRING,\n"
    "    event_time  TIMESTAMP(3),\n"
    "    PRIMARY KEY (order_id) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'starrocks',\n"
    "    'jdbc-url' = 'jdbc:mysql://starrocks:9030',\n"
    "    'load-url' = 'starrocks:8080',\n"
    "    'database-name' = 'dwh',\n"
    "    'table-name' = 'dwd_order_enrich',\n"
    "    'username' = 'root',\n"
    "    'password' = '',\n"
    "    'sink.properties.format' = 'json',\n"
    "    'sink.properties.strip_outer_array' = 'true'\n"
    ");\n\n"
    "INSERT INTO dwd_order_enrich\n"
    "SELECT\n"
    "    o.order_id,\n"
    "    o.user_id,\n"
    "    u.user_name,\n"
    "    u.city,\n"
    "    o.amount,\n"
    "    o.pay_status,\n"
    "    o.event_time\n"
    "FROM ods_order_cdc AS o\n"
    "LEFT JOIN ods_user_cdc AS u ON o.user_id = u.user_id;\n"
)
_F_DWD_ORDER_KAFKA = (
    "-- DWD 订单加宽 → 写出 Kafka topic dwd_order_enrich（供 Kafka 配置/总览看真实产出）\n"
    "-- 双 CDC 流 JOIN 产生 changelog（含更新/删除），故用 upsert-kafka（带主键）做汇\n"
    "CREATE TABLE IF NOT EXISTS dwd_order_kafka (\n"
    "    order_id    BIGINT,\n"
    "    user_id     INT,\n"
    "    user_name   STRING,\n"
    "    city        STRING,\n"
    "    amount      DECIMAL(10,2),\n"
    "    pay_status  STRING,\n"
    "    event_time  TIMESTAMP(3),\n"
    "    PRIMARY KEY (order_id) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'upsert-kafka',\n"
    "    'topic' = 'dwd_order_enrich',\n"
    "    'properties.bootstrap.servers' = 'kafka:29092',\n"
    "    'key.format' = 'json',\n"
    "    'value.format' = 'json'\n"
    ");\n\n"
    "INSERT INTO dwd_order_kafka\n"
    "SELECT\n"
    "    o.order_id, o.user_id, u.user_name, u.city,\n"
    "    o.amount, o.pay_status, o.event_time\n"
    "FROM ods_order_cdc AS o\n"
    "LEFT JOIN ods_user_cdc AS u ON o.user_id = u.user_id;\n"
)
_F_DWS_USER_TRADE = (
    "-- DWS 用户当日交易汇总，写出 StarRocks\n"
    "CREATE TABLE IF NOT EXISTS dws_user_trade_1d (\n"
    "    user_id    INT,\n"
    "    order_cnt  BIGINT,\n"
    "    gmv        DECIMAL(20,2),\n"
    "    last_time  TIMESTAMP(3),\n"
    "    PRIMARY KEY (user_id) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'starrocks',\n"
    "    'jdbc-url' = 'jdbc:mysql://starrocks:9030',\n"
    "    'load-url' = 'starrocks:8080',\n"
    "    'database-name' = 'dwh',\n"
    "    'table-name' = 'dws_user_trade_1d',\n"
    "    'username' = 'root',\n"
    "    'password' = '',\n"
    "    'sink.properties.format' = 'json',\n"
    "    'sink.properties.strip_outer_array' = 'true'\n"
    ");\n\n"
    "INSERT INTO dws_user_trade_1d\n"
    "SELECT\n"
    "    user_id,\n"
    "    COUNT(*)        AS order_cnt,\n"
    "    SUM(amount)     AS gmv,\n"
    "    MAX(event_time) AS last_time\n"
    "FROM ods_order_cdc\n"
    "GROUP BY user_id;\n"
)
_F_ADS_GMV = (
    "-- ADS 实时 GMV 大盘（按城市），写出 StarRocks\n"
    "CREATE TABLE IF NOT EXISTS ads_gmv_realtime (\n"
    "    city          STRING,\n"
    "    total_gmv     DECIMAL(20,2),\n"
    "    total_orders  BIGINT,\n"
    "    PRIMARY KEY (city) NOT ENFORCED\n"
    ") WITH (\n"
    "    'connector' = 'starrocks',\n"
    "    'jdbc-url' = 'jdbc:mysql://starrocks:9030',\n"
    "    'load-url' = 'starrocks:8080',\n"
    "    'database-name' = 'dwh',\n"
    "    'table-name' = 'ads_gmv_realtime',\n"
    "    'username' = 'root',\n"
    "    'password' = '',\n"
    "    'sink.properties.format' = 'json',\n"
    "    'sink.properties.strip_outer_array' = 'true'\n"
    ");\n\n"
    "INSERT INTO ads_gmv_realtime\n"
    "SELECT\n"
    "    u.city,\n"
    "    SUM(o.amount)  AS total_gmv,\n"
    "    COUNT(*)       AS total_orders\n"
    "FROM ods_order_cdc AS o\n"
    "LEFT JOIN ods_user_cdc AS u ON o.user_id = u.user_id\n"
    "GROUP BY u.city;\n"
)

_DEFAULT_FLINK_FILES = [
    {"dir": "ods", "layer": "ODS", "files": [
        {"name": "ods_order_cdc.sql", "content": _F_ODS_ORDER_CDC},
        {"name": "ods_user_cdc.sql", "content": _F_ODS_USER_CDC},
        {"name": "ods_user_event.sql", "content": _F_ODS_USER_EVENT},
    ]},
    {"dir": "dwd", "layer": "DWD", "files": [
        {"name": "dwd_order_enrich.sql", "content": _F_DWD_ORDER_ENRICH},
        {"name": "dwd_order_kafka.sql", "content": _F_DWD_ORDER_KAFKA},
    ]},
    {"dir": "dws", "layer": "DWS", "files": [
        {"name": "dws_user_trade_1d.sql", "content": _F_DWS_USER_TRADE},
    ]},
    {"dir": "ads", "layer": "ADS", "files": [
        {"name": "ads_gmv_realtime.sql", "content": _F_ADS_GMV},
    ]},
]

# Flink 作业：与文件一一对应；flink_job_id 在提交后回填，状态以 Flink REST 实况为准
_DEFAULT_FLINK_JOBS = [
    {"id": "j_dwd_order_enrich", "name": "dwd_order_enrich", "file": "dwd_order_enrich.sql",
     "source": "ods_order_cdc", "sink": "dwd_order_enrich", "sink_kind": "starrocks",
     "layer": "DWD", "flink_job_id": "", "status": "stopped"},
    {"id": "j_dwd_order_kafka", "name": "dwd_order_kafka", "file": "dwd_order_kafka.sql",
     "source": "ods_order_cdc", "sink": "dwd_order_enrich", "sink_kind": "kafka",
     "layer": "DWD", "flink_job_id": "", "status": "stopped"},
    {"id": "j_dws_user_trade_1d", "name": "dws_user_trade_1d", "file": "dws_user_trade_1d.sql",
     "source": "ods_order_cdc", "sink": "dws_user_trade_1d", "sink_kind": "starrocks",
     "layer": "DWS", "flink_job_id": "", "status": "stopped"},
    {"id": "j_ads_gmv_realtime", "name": "ads_gmv_realtime", "file": "ads_gmv_realtime.sql",
     "source": "ods_order_cdc", "sink": "ads_gmv_realtime", "sink_kind": "starrocks",
     "layer": "ADS", "flink_job_id": "", "status": "stopped"},
]

# Flink 种子版本：改动 seed SQL / 作业定义时 +1，_load 据此把 flink_files 与
# flink_jobs 刷成新默认（flink_jobs 是「哪些文件是作业」的定义，运行态 flink_job_id
# 由 /metrics 实时向 Flink REST 对账，故重置定义无碍）。用户自定义文件在版本不变时不受影响。
_FLINK_SEED_VERSION = 4

# BI 看板：每个看板一组 chart spec（维度/度量/聚合/图表类型），由 BI 搭建持久化。
# 默认种一个「实时大盘」，示例图表指向 ADS 真实产出表 ads_gmv_realtime；该表未产出
# 时前端优雅显示「暂无数据」。看板是用户数据，靠 _load 的 setdefault 补全，不参与
# flink_seed_version 迁移。
_DEFAULT_DASHBOARDS = [
    {"id": "dash_default", "name": "实时大盘", "charts": [
        {"table": "ads_gmv_realtime", "dimension": "city", "measure": "total_gmv",
         "agg": "SUM", "type": "bar", "title": "各城市 GMV"},
        {"table": "ads_gmv_realtime", "dimension": "city", "measure": "total_orders",
         "agg": "SUM", "type": "pie", "title": "各城市订单数占比"},
    ]},
]

_DEFAULT_STATE = {
    "stream": _DEFAULT_STREAM,
    "tasks": _DEFAULT_TASKS,
    "topic_meta": _DEFAULT_TOPIC_META,
    "mysql_conns": _DEFAULT_MYSQL_CONNS,
    "flink_files": _DEFAULT_FLINK_FILES,
    "flink_jobs": _DEFAULT_FLINK_JOBS,
    "flink_seed_version": _FLINK_SEED_VERSION,
    "dashboards": _DEFAULT_DASHBOARDS,
}


def _load() -> dict:
    config.ensure_data_dir()
    if not config.STATE_FILE.exists():
        _save(_DEFAULT_STATE)
        return json.loads(json.dumps(_DEFAULT_STATE))
    try:
        with open(config.STATE_FILE, "r", encoding="utf-8") as f:
            state = json.load(f)
    except (json.JSONDecodeError, OSError):
        state = json.loads(json.dumps(_DEFAULT_STATE))
    # 先取文件里的 Flink 种子版本（setdefault 会回填默认值，故须提前读）
    prev_flink_ver = state.get("flink_seed_version")
    # 补全缺失键
    for k, v in _DEFAULT_STATE.items():
        state.setdefault(k, json.loads(json.dumps(v)))
    # 迁移：早于「每任务 schema」的旧任务回填默认字段 schema（按 id），不破坏用户已建任务
    _default_schemas = {t["id"]: t["schema"] for t in _DEFAULT_TASKS}
    for t in state.get("tasks", []):
        if not t.get("schema") and t.get("id") in _default_schemas:
            t["schema"] = json.loads(json.dumps(_default_schemas[t["id"]]))
    # 迁移：Flink 种子版本落后则把 flink_files 与 flink_jobs 刷成新默认（修 seed bug /
    # 调整作业定义用），并落盘。运行态由 /metrics 实时对账，不依赖此处持久化。
    if prev_flink_ver != _FLINK_SEED_VERSION:
        state["flink_files"] = json.loads(json.dumps(_DEFAULT_FLINK_FILES))
        state["flink_jobs"] = json.loads(json.dumps(_DEFAULT_FLINK_JOBS))
        state["flink_seed_version"] = _FLINK_SEED_VERSION
        _save(state)
    return state


def _save(state: dict) -> None:
    config.ensure_data_dir()
    with open(config.STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


# ---------- 对外 API ----------
def get_stream() -> dict:
    with _lock:
        return _load()["stream"]


def save_stream(stream: dict) -> dict:
    with _lock:
        state = _load()
        state["stream"] = stream
        _save(state)
        return stream


def get_tasks() -> List[dict]:
    with _lock:
        return _load()["tasks"]


def save_tasks(tasks: List[dict]) -> List[dict]:
    with _lock:
        state = _load()
        state["tasks"] = tasks
        _save(state)
        return tasks


def get_topic_meta() -> dict:
    with _lock:
        return _load()["topic_meta"]


def get_conns() -> List[dict]:
    with _lock:
        return _load()["mysql_conns"]


def save_conns(conns: List[dict]) -> List[dict]:
    with _lock:
        state = _load()
        state["mysql_conns"] = conns
        _save(state)
        return conns


def get_flink_files() -> List[dict]:
    with _lock:
        return _load()["flink_files"]


def save_flink_files(files: List[dict]) -> List[dict]:
    with _lock:
        state = _load()
        state["flink_files"] = files
        _save(state)
        return files


def get_flink_jobs() -> List[dict]:
    with _lock:
        return _load()["flink_jobs"]


def save_flink_jobs(jobs: List[dict]) -> List[dict]:
    with _lock:
        state = _load()
        state["flink_jobs"] = jobs
        _save(state)
        return jobs


def get_dashboards() -> List[dict]:
    with _lock:
        return _load()["dashboards"]


def save_dashboards(dashboards: List[dict]) -> List[dict]:
    with _lock:
        state = _load()
        state["dashboards"] = dashboards
        _save(state)
        return dashboards
