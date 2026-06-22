"""MessageBus —— 共享 topic 总线（跨页联动的核心）。

InMemoryBus：进程内 topic 注册表 + 累计计数 + 滑动窗口速率 + 最近 N 条环形缓冲
            + 订阅者队列（喂 SSE 预览）。始终可用。
KafkaBus  ：继承内存总线，publish 时额外写真实 Kafka；本地仍记账保证指标。
            仅当启动探测 bootstrap 可达时启用。
"""
import asyncio
import json
import socket
import time
from collections import deque
from typing import Dict, List, Optional

from . import config


class _Topic:
    def __init__(self, name: str):
        self.name = name
        self.count = 0
        self.ring = deque(maxlen=config.RING_SIZE)
        self.times = deque()  # 最近 publish 的时间戳，用于算速率
        self.subscribers: List[asyncio.Queue] = []

    def rate(self) -> float:
        now = time.time()
        while self.times and now - self.times[0] > config.RATE_WINDOW:
            self.times.popleft()
        if not self.times:
            return 0.0
        span = max(now - self.times[0], 1e-6)
        return round(len(self.times) / min(span, config.RATE_WINDOW), 1)


class InMemoryBus:
    kind = "memory"

    def __init__(self):
        self.topics: Dict[str, _Topic] = {}

    def _topic(self, name: str) -> _Topic:
        t = self.topics.get(name)
        if t is None:
            t = _Topic(name)
            self.topics[name] = t
        return t

    def ensure_topics(self, names) -> None:
        for n in names:
            self._topic(n)

    def publish(self, topic: str, record: dict) -> None:
        t = self._topic(topic)
        t.count += 1
        t.times.append(time.time())
        envelope = {"_topic": topic, "_offset": t.count, "_ts": time.time(), "value": record}
        t.ring.append(envelope)
        for q in list(t.subscribers):
            try:
                q.put_nowait(envelope)
            except asyncio.QueueFull:
                pass

    def subscribe(self, topic: str) -> asyncio.Queue:
        t = self._topic(topic)
        q: asyncio.Queue = asyncio.Queue(maxsize=500)
        t.subscribers.append(q)
        return q

    def unsubscribe(self, topic: str, q: asyncio.Queue) -> None:
        t = self.topics.get(topic)
        if t and q in t.subscribers:
            t.subscribers.remove(q)

    def recent(self, topic: str, limit: int = 50) -> List[dict]:
        t = self.topics.get(topic)
        if not t:
            return []
        return list(t.ring)[-limit:]

    def metrics(self) -> Dict[str, dict]:
        return {name: {"count": t.count, "rate": t.rate()} for name, t in self.topics.items()}

    def real_offsets(self, names) -> Dict[str, int]:
        """内存总线没有真实 Kafka，返回空（由调用方回退内存计数）。"""
        return {}

    def close(self) -> None:
        pass


class KafkaBus(InMemoryBus):
    kind = "kafka"

    def __init__(self, producer):
        super().__init__()
        self._producer = producer

    def publish(self, topic: str, record: dict) -> None:
        super().publish(topic, record)
        try:
            self._producer.send(topic, json.dumps(record, ensure_ascii=False).encode("utf-8"))
        except Exception:
            pass  # 真实 Kafka 抖动不应影响本地记账与预览

    def real_offsets(self, names) -> Dict[str, int]:
        """查真实 Kafka 各 topic 的累计消息数（各分区 end_offset 之和）。

        让 Flink 直写 Kafka 的产出（如 dwd_order_enrich）在 Kafka 配置 / 总览
        显示真实计数，而不仅是后端本进程发布过的量。失败静默回退（返回空）。
        """
        out: Dict[str, int] = {}
        try:
            from kafka import KafkaConsumer
            from kafka import TopicPartition
            consumer = KafkaConsumer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP,
                consumer_timeout_ms=1500, request_timeout_ms=3000,
            )
            try:
                for name in names:
                    parts = consumer.partitions_for_topic(name)
                    if not parts:
                        continue
                    tps = [TopicPartition(name, p) for p in parts]
                    ends = consumer.end_offsets(tps)
                    out[name] = int(sum(ends.values()))
            finally:
                consumer.close()
        except Exception:
            pass
        return out

    def close(self) -> None:
        try:
            self._producer.flush(timeout=2)
            self._producer.close(timeout=2)
        except Exception:
            pass


def _kafka_reachable(bootstrap: str, timeout: float) -> bool:
    try:
        host, port = bootstrap.split(":")
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except Exception:
        return False


def create_bus() -> InMemoryBus:
    """启动时探测 Kafka，可达则 KafkaBus，否则内存总线。"""
    if _kafka_reachable(config.KAFKA_BOOTSTRAP, config.KAFKA_PROBE_TIMEOUT):
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=config.KAFKA_BOOTSTRAP,
                acks=0, linger_ms=20, retries=0, request_timeout_ms=3000,
                # 新建集成任务常带新 topic：限制 send() 等元数据/缓冲的阻塞上限，
                # 避免未知 topic 把生成循环（asyncio 事件循环）卡满 60s 默认值。
                max_block_ms=2000,
            )
            print(f"[bus] KafkaBus 已启用 -> {config.KAFKA_BOOTSTRAP}")
            return KafkaBus(producer)
        except Exception as e:
            print(f"[bus] Kafka 连接失败，回退内存总线：{e}")
    print("[bus] 使用内存总线（Kafka 不可达）")
    return InMemoryBus()
