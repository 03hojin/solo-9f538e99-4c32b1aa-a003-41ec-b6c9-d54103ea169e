"""多轮演练共享的样例子进程总数名额池。

多轮关停演练共用一台机器，控制面能同时拉起的样例子进程总数有一个可配置的
硬上限（环境变量 ``DRILL_MAX_PROCESSES``，默认 8）。本模块负责：

1. 全局名额（slot）的统一记账：每拉起一个子进程前先占一个名额，
   只有在该子进程被确认退出（``wait()`` 回收）之后才归还名额；
2. 名额不足时按 FIFO 排队：等待可通过 GET 接口观察（drill 状态为
   ``queued``），名额释放后自动推进，等待本身不占用任何子进程名额，
   也不计入任何一轮的健康检查超时；
3. 排队期间可取消：取消通过 ``Drill.cancel_event`` 唤醒等待协程，
   取消生效后该轮不会再发起新的拉起。

并发模型：整个控制面只有一个 asyncio 事件循环；共享状态用
``asyncio.Lock`` 保护，锁只在检查/记账的短临界区内持有。等待采用
100ms 轮询而不是在 Condition 上做跨原语取消——CPython 3.11 中取消
``Condition.wait()`` 的内部 future 会破坏其锁记账，轮询则把取消
生效延迟限制在一个轮询间隔内，且实现简单可靠。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone

# 排队轮询间隔：取消请求最迟在该间隔内被观察到
_POLL_INTERVAL = 0.1


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class CapacityExceededError(RuntimeError):
    """单轮服务数超过整机样例子进程总数上限，拒绝启动。"""

    def __init__(self, requested: int, capacity: int) -> None:
        super().__init__(
            f"本轮需要 {requested} 个样例子进程名额，超过整机总数上限 "
            f"DRILL_MAX_PROCESSES={capacity}，拒绝启动。"
        )
        self.requested = requested
        self.capacity = capacity


@dataclass
class _Waiter:
    drill_id: str
    name: str
    enqueued_at: str
    queued_at_monotonic: float


class ProcessSlotPool:
    """跨演练共享的子进程名额池（容量在控制面启动时固定）。"""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("DRILL_MAX_PROCESSES 必须 >= 1")
        self.capacity = capacity
        self.used = 0
        # 懒初始化：asyncio 原语会记住首次使用时的事件循环；测试中每个
        # 用例用 asyncio.run 新建循环，按需在当前循环上创建锁。
        self._lock: asyncio.Lock | None = None
        # FIFO 等待队列：只登记“一个名额都还没拿到”的轮次；
        # 一旦拿到首个名额即出队，之后按可用名额逐个继续申请。
        self._queue: list[_Waiter] = []
        # drill_id -> 已占用名额数（排队中为 0 不入表）
        self._held: dict[str, int] = {}
        self._names: dict[str, str] = {}

    @property
    def lock(self) -> asyncio.Lock:
        if self._lock is None:
            self._lock = asyncio.Lock()
        return self._lock

    # ------------------------------------------------------------- 记账查询
    def held_by(self, drill_id: str) -> int:
        return self._held.get(drill_id, 0)

    def queue_position(self, drill_id: str) -> int | None:
        """返回 1 起始的排队位次；未在排队返回 None。"""
        for idx, waiter in enumerate(self._queue):
            if waiter.drill_id == drill_id:
                return idx + 1
        return None

    def snapshot(self) -> dict:
        """供 GET 接口展示的名额池快照。"""
        return {
            "capacity": self.capacity,
            "used": self.used,
            "available": self.capacity - self.used,
            "held_by_drill": [
                {"drill_id": did, "name": self._names.get(did, did), "slots": slots}
                for did, slots in self._held.items()
                if slots > 0
            ],
            "waiting": [
                {
                    "drill_id": w.drill_id,
                    "name": w.name,
                    "position": idx + 1,
                    "enqueued_at": w.enqueued_at,
                }
                for idx, w in enumerate(self._queue)
            ],
        }

    # ------------------------------------------------------------- 申请/归还
    async def acquire(self, drill_id: str, name: str, cancel_event: asyncio.Event) -> bool:
        """为某轮申请一个子进程名额，名额不足则排队等待。

        - 申请成功返回 True；等待期间 ``cancel_event`` 被置位则最迟在
          一个轮询间隔（100ms）内返回 False，调用方必须保证不再发起新拉起；
        - 首轮申请（该轮当前持有 0 个名额）时进入 FIFO 队尾，拿到首个
          名额后出队；后续申请在有名额空闲时即可继续，因此一轮可以与
          队头轮次交错推进，避免“大轮次阻塞小轮次”。
        """
        # 首轮申请先入队（短临界区）
        async with self.lock:
            if self.held_by(drill_id) == 0 and self.queue_position(drill_id) is None:
                self._queue.append(
                    _Waiter(
                        drill_id=drill_id,
                        name=name,
                        enqueued_at=now_iso(),
                        queued_at_monotonic=asyncio.get_running_loop().time(),
                    )
                )
                self._names[drill_id] = name

        while True:
            if cancel_event.is_set():
                async with self.lock:
                    self._discard_waiter(drill_id)
                return False

            async with self.lock:
                at_head = not self._queue or self._queue[0].drill_id == drill_id
                if self.used < self.capacity and at_head:
                    self._discard_waiter(drill_id)
                    self.used += 1
                    self._held[drill_id] = self._held.get(drill_id, 0) + 1
                    self._names[drill_id] = name
                    return True

            # 释放锁后等待：名额释放或取消都会在下个轮询周期被观察到
            await asyncio.sleep(_POLL_INTERVAL)

    async def release(self, drill_id: str) -> None:
        """归还一个名额（必须在对应子进程确认退出之后调用）。"""
        async with self.lock:
            held = self._held.get(drill_id, 0)
            if held <= 0:
                # 记账保护：重复归还直接忽略，避免 used 变负
                return
            self._held[drill_id] = held - 1
            self.used -= 1
            if self._held[drill_id] == 0:
                del self._held[drill_id]

    async def release_all(self, drill_id: str) -> int:
        """归还某轮持有的全部名额，返回归还数量。"""
        async with self.lock:
            held = self._held.pop(drill_id, 0)
            self.used = max(0, self.used - held)
            self._discard_waiter(drill_id)
            return held

    def _discard_waiter(self, drill_id: str) -> None:
        self._queue = [w for w in self._queue if w.drill_id != drill_id]
