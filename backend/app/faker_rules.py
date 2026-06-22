"""把 schema 字段的 faker 规则串编译为可调用，不用 eval。

支持形如：
  pyint(1,100000)            -> 区间随机整数
  pyfloat(2)                 -> 两位小数随机浮点
  random_element([a,b,c])    -> 列表随机取一（元素免引号）
  name() / city() / word()   -> 透传到 Faker 对应方法
  unix_time()                -> epoch 秒
解析失败按字段 type 兜底。
"""
import random
import re
import time
from datetime import datetime, timezone
from typing import Callable

from faker import Faker

_fake = Faker()
_CALL_RE = re.compile(r"^\s*([A-Za-z_]\w*)\s*\((.*)\)\s*$", re.S)


def _split_args(raw: str):
    raw = raw.strip()
    if not raw:
        return []
    return [a.strip() for a in raw.split(",") if a.strip() != ""]


def _to_num(s: str):
    try:
        return int(s)
    except ValueError:
        try:
            return float(s)
        except ValueError:
            return None


def _type_fallback(ftype: str) -> Callable:
    if ftype == "int":
        return lambda: random.randint(1, 100000)
    if ftype == "double":
        return lambda: round(random.uniform(0, 1000), 2)
    if ftype == "boolean":
        return lambda: random.random() > 0.5
    if ftype == "timestamp":
        return lambda: datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    return lambda: _fake.word()


def compile_field(field: dict) -> Callable:
    """返回一个无参函数，每次调用产出该字段的一个随机值。"""
    rule = (field.get("faker") or "").strip()
    ftype = field.get("type", "string")
    fallback = _type_fallback(ftype)

    m = _CALL_RE.match(rule)
    if not m:
        return fallback

    func, inner = m.group(1), m.group(2)

    # random_element([a,b,c])
    if func == "random_element":
        items_raw = inner.strip()
        if items_raw.startswith("[") and items_raw.endswith("]"):
            items_raw = items_raw[1:-1]
        items = [x.strip().strip("'\"") for x in items_raw.split(",") if x.strip()]
        if not items:
            return fallback
        return lambda: random.choice(items)

    if func == "pyint":
        nums = [n for n in (_to_num(a) for a in _split_args(inner)) if n is not None]
        lo = int(nums[0]) if len(nums) >= 1 else 0
        hi = int(nums[1]) if len(nums) >= 2 else lo + 100000
        if lo > hi:
            lo, hi = hi, lo
        return lambda: random.randint(lo, hi)

    if func == "pyfloat":
        nums = [n for n in (_to_num(a) for a in _split_args(inner)) if n is not None]
        digits = int(nums[0]) if nums else 2
        return lambda: round(random.uniform(0, 1000), max(0, digits))

    if func == "unix_time":
        return lambda: int(time.time()) - random.randint(0, 86400)

    if func == "boolean":
        return lambda: random.random() > 0.5

    # 透传到 Faker：name()/city()/word()/email() 等
    method = getattr(_fake, func, None)
    if callable(method):
        args = [a for a in (_to_num(x) for x in _split_args(inner)) if a is not None]
        def call(m=method, a=args, fb=fallback):
            try:
                return m(*a) if a else m()
            except Exception:
                return fb()
        return call

    return fallback


def build_factory(schema: list) -> Callable:
    """根据 schema 编译出 record 工厂：调用即得一条 dict 记录。"""
    compiled = [(f["field"], compile_field(f)) for f in schema if f.get("field")]
    def factory():
        return {name: fn() for name, fn in compiled}
    return factory
