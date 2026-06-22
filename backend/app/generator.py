"""异步生成引擎：按速率把记录打进总线。

每个运行中的「流」或「集成任务」对应一个 asyncio task，以 key 标识。
Runner 同时维护每个 key 的累计计数与滑动窗口速率（供按流 / 按任务的指标）。
"""
import asyncio
import random
import time
from collections import deque
from datetime import datetime, timezone
from typing import Callable, Dict, Optional

from . import config


class _Stat:
    def __init__(self):
        self.count = 0
        self.times = deque()

    def tick(self, n: int):
        self.count += n
        now = time.time()
        for _ in range(n):
            self.times.append(now)
        while self.times and now - self.times[0] > config.RATE_WINDOW:
            self.times.popleft()

    def rate(self) -> float:
        now = time.time()
        while self.times and now - self.times[0] > config.RATE_WINDOW:
            self.times.popleft()
        if not self.times:
            return 0.0
        span = max(now - self.times[0], 1e-6)
        return round(len(self.times) / min(span, config.RATE_WINDOW), 1)


class Runner:
    def __init__(self, bus):
        self.bus = bus
        self._tasks: Dict[str, asyncio.Task] = {}
        self._stats: Dict[str, _Stat] = {}

    def is_running(self, key: str) -> bool:
        t = self._tasks.get(key)
        return t is not None and not t.done()

    def running_keys(self):
        return [k for k in self._tasks if self.is_running(k)]

    def stat(self, key: str) -> _Stat:
        s = self._stats.get(key)
        if s is None:
            s = _Stat()
            self._stats[key] = s
        return s

    def start(self, key: str, topic: str, rate: int, factory: Callable) -> None:
        if self.is_running(key):
            return
        rate = max(1, min(int(rate or config.DEFAULT_RATE), config.MAX_RATE))
        self.bus.ensure_topics([topic])
        self.stat(key)  # 复用历史计数，体感连续
        self._tasks[key] = asyncio.create_task(self._loop(key, topic, rate, factory))

    async def stop(self, key: str) -> None:
        t = self._tasks.pop(key, None)
        if t and not t.done():
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass

    async def stop_all(self) -> None:
        for key in list(self._tasks):
            await self.stop(key)

    async def _loop(self, key: str, topic: str, rate: int, factory: Callable):
        stat = self.stat(key)
        carry = 0.0
        try:
            while True:
                carry += rate * config.GEN_TICK
                n = int(carry)
                carry -= n
                for _ in range(n):
                    self.bus.publish(topic, factory())
                if n:
                    stat.tick(n)
                await asyncio.sleep(config.GEN_TICK)
        except asyncio.CancelledError:
            raise


# ---------- CDC 模拟：把基础记录包成变更事件 ----------
def cdc_factory(base_factory: Callable) -> Callable:
    ops = ["c", "u", "u", "d"]  # 偏向更新

    def factory():
        op = random.choice(ops)
        after = base_factory()
        before = base_factory() if op in ("u", "d") else None
        return {
            "op": op,
            "before": None if op == "c" else before,
            "after": None if op == "d" else after,
            "ts_ms": int(time.time() * 1000),
        }

    return factory


# ---------- binlog 模拟：直接生成 binlog 格式变更事件（Debezium 风格 envelope） ----------
def _gtid() -> str:
    return "%08x-%04x-%04x-%04x-%012x" % (
        random.getrandbits(32), random.getrandbits(16), random.getrandbits(16),
        random.getrandbits(16), random.getrandbits(48),
    )


def binlog_factory(base_factory: Callable, db_name: str = "cdc", table: str = "rows",
                   style: str = "cdc") -> Callable:
    """schema 驱动地直接产出 binlog 格式变更事件。

    envelope 贴近真实 MySQL binlog / Debezium：含 source（库表 + binlog 坐标）、
    op(c/u/d)、before/after 行镜像、ts_ms。binlog 位点随每条事件递增。

    style 区分流转方式的信封形态：
    - "cdc"（Flink CDC）：精简信封（source 仅库表 + binlog 坐标）。
    - "debezium"：完整 Debezium 信封（source 含 version/connector/name/snapshot/row 等，
      并带顶层 op/ts_ms 与 transaction 占位），便于在预览里看出与 Flink CDC 的差异。
    """
    ops = ["c", "u", "u", "d"]  # 偏向更新
    state = {"pos": random.randint(4, 120000)}
    server_id = random.randint(1, 99)
    gtid_base = _gtid()
    debezium = style == "debezium"

    def factory():
        op = random.choice(ops)
        after = base_factory()
        before = base_factory() if op in ("u", "d") else None
        state["pos"] += random.randint(8, 96)
        now_ms = int(time.time() * 1000)
        if debezium:
            return {
                "op": op,  # c=INSERT, u=UPDATE, d=DELETE
                "ts_ms": now_ms,
                "before": None if op == "c" else before,
                "after": None if op == "d" else after,
                "source": {
                    "version": "2.5.0.Final",
                    "connector": "mysql",
                    "name": "dbserver1." + db_name,
                    "ts_ms": now_ms,
                    "snapshot": "false",
                    "db": db_name,
                    "table": table,
                    "server_id": server_id,
                    "file": "mysql-bin.000001",
                    "pos": state["pos"],
                    "row": 0,
                    "gtid": gtid_base + ":" + str(state["pos"]),
                },
                "transaction": None,
            }
        return {
            "source": {
                "db": db_name,
                "table": table,
                "server_id": server_id,
                "file": "mysql-bin.000001",
                "pos": state["pos"],
                "gtid": gtid_base + ":" + str(state["pos"]),
            },
            "op": op,  # c=INSERT, u=UPDATE, d=DELETE
            "before": None if op == "c" else before,
            "after": None if op == "d" else after,
            "ts_ms": now_ms,
        }

    return factory


# 集成任务里 MySQL CDC 源使用的默认行模板
_CDC_ROW_SCHEMA = [
    {"field": "id", "type": "int", "faker": "pyint(1,1000000)"},
    {"field": "user_id", "type": "int", "faker": "pyint(1,100000)"},
    {"field": "amount", "type": "double", "faker": "pyfloat(2)"},
    {"field": "pay_status", "type": "string", "faker": "random_element([CREATED,PAID,CANCELLED])"},
    {"field": "city", "type": "string", "faker": "city()"},
]


def default_cdc_schema() -> list:
    return [dict(f) for f in _CDC_ROW_SCHEMA]
