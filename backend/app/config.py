"""集中配置：数据目录、Kafka 地址、默认参数。

全部可由环境变量覆盖，便于在不同机器 / docker 场景切换。
"""
import os
from pathlib import Path

# 持久化目录（首次运行自动创建）
DATA_DIR = Path(os.getenv("DWH_DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
STATE_FILE = DATA_DIR / "state.json"

# 真实 Kafka 写入目标（docker compose 宿主端口 19092）。
# 启动时探测可达性：可达则用 KafkaBus 写真实 topic，否则内存总线兜底。
KAFKA_BOOTSTRAP = os.getenv("DWH_KAFKA_BOOTSTRAP", "127.0.0.1:19092")
KAFKA_PROBE_TIMEOUT = float(os.getenv("DWH_KAFKA_PROBE_TIMEOUT", "0.6"))

# 真实 Flink 底座（docker compose 宿主端口）。Flink SQL 数据开发板块直连：
# - SQL Gateway REST(:8083)：建表 / 提交作业 / 取结果 / 校验
# - JobManager REST(:8081)：查作业状态与吞吐 / 取消作业
# - StarRocks(:9030, MySQL 协议)：BI 数据集读真实 ADS/DWS/DWD 产出
# 这些不可达时 Flink 板块显式提示「请先启动 docker 底座」（按设计不做模拟回退）。
FLINK_GATEWAY = os.getenv("DWH_FLINK_GATEWAY", "127.0.0.1:8083")
FLINK_REST = os.getenv("DWH_FLINK_REST", "127.0.0.1:8081")
FLINK_PROBE_TIMEOUT = float(os.getenv("DWH_FLINK_PROBE_TIMEOUT", "0.8"))
FLINK_HTTP_TIMEOUT = float(os.getenv("DWH_FLINK_HTTP_TIMEOUT", "10"))

STARROCKS_HOST = os.getenv("DWH_STARROCKS_HOST", "127.0.0.1")
STARROCKS_PORT = int(os.getenv("DWH_STARROCKS_PORT", "9030"))
STARROCKS_USER = os.getenv("DWH_STARROCKS_USER", "root")
STARROCKS_PASSWORD = os.getenv("DWH_STARROCKS_PASSWORD", "")
STARROCKS_DB = os.getenv("DWH_STARROCKS_DB", "dwh")
STARROCKS_PROBE_TIMEOUT = float(os.getenv("DWH_STARROCKS_PROBE_TIMEOUT", "0.8"))

# 允许跨域的前端静态站点来源（python -m http.server 8123）
ALLOW_ORIGINS = ["*"]

# 生成器默认参数
DEFAULT_RATE = 50          # 条/秒
GEN_TICK = 0.1             # 生成循环节拍（秒），每拍产出 round(rate*tick) 条
RING_SIZE = 200            # 每个 topic 保留的最近消息条数（喂预览）
RATE_WINDOW = 5.0          # 速率统计滑动窗口（秒）
MAX_RATE = 5000            # 单流速率上限，防止打挂浏览器

# MySQL 操作护栏（连接业务库做增删改查）
MYSQL_CONNECT_TIMEOUT = 5  # 建连超时（秒）
MYSQL_ROW_LIMIT_MAX = 500  # 单次浏览行数上限，防止一次拉太多


def ensure_data_dir() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
