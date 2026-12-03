"""全局子进程名额池 ProcessSlotPool 的单元测试（不拉起真实子进程）。

覆盖：
- 容量内直接授予、超额 FIFO 排队、释放后自动推进；
- 已持有名额的轮次可与队头轮次交错申请（大轮次不阻塞小轮次并行）；
- 排队等待可被 cancel_event 取消，取消后不占名额、后续轮次自动顶上；
- 归还记账幂等，不会出现 used 变负；
- 快照与排队位次。
"""

from __future__ import annotations

import asyncio

from app.slot_pool import ProcessSlotPool


async def _acquire(pool: ProcessSlotPool, did: str, name: str | None = None) -> bool:
    event = asyncio.Event()
    return await pool.acquire(did, name or did, event)


def test_grant_up_to_capacity_then_queue_fifo():
    async def scenario():
        pool = ProcessSlotPool(capacity=2)
        assert await _acquire(pool, "a")
        assert await _acquire(pool, "b")
        assert pool.snapshot()["used"] == 2

        # c 进入排队
        c_task = asyncio.create_task(_acquire(pool, "c"))
        await asyncio.sleep(0.25)
        assert pool.queue_position("c") == 1
        snap = pool.snapshot()
        assert snap["waiting"][0]["drill_id"] == "c"
        assert not c_task.done()

        # d 排在 c 后面
        d_task = asyncio.create_task(_acquire(pool, "d"))
        await asyncio.sleep(0.25)
        assert pool.queue_position("d") == 2

        # 释放 a 的名额 -> 队头 c 自动拿到
        await pool.release("a")
        assert await asyncio.wait_for(c_task, timeout=2) is True
        assert pool.held_by("c") == 1
        assert pool.queue_position("d") == 1
        assert not d_task.done()

        await pool.release("b")
        assert await asyncio.wait_for(d_task, timeout=2) is True
        assert pool.snapshot()["used"] == 2

    asyncio.run(scenario())


def test_holder_can_interleave_with_head_waiter():
    """已拿到首个名额的轮次继续申请时走容量轮询而不是重新排队：
    队头等待者优先拿释放的名额；持有者在队列清空后可直接继续，不被阻塞。"""
    async def scenario():
        pool = ProcessSlotPool(capacity=2)
        # big 先占满 2 个名额
        big_event = asyncio.Event()
        assert await pool.acquire("big", "big", big_event)
        assert await pool.acquire("big", "big", big_event)
        # small 排队等名额（FIFO 队头）
        small_task = asyncio.create_task(_acquire(pool, "small"))
        await asyncio.sleep(0.25)
        assert pool.queue_position("small") == 1

        # big 释放一个名额：队头 small 拿到
        await pool.release("big")
        assert await asyncio.wait_for(small_task, timeout=2) is True
        assert pool.held_by("big") == 1 and pool.held_by("small") == 1

        # big 再申请：它已持有名额，不重新进 FIFO 队列，只等容量空闲
        big_again = asyncio.create_task(
            pool.acquire("big", "big", big_event)
        )
        await asyncio.sleep(0.25)
        assert pool.queue_position("big") is None  # 持有者不排队
        assert not big_again.done()               # 但容量满，确实在等
        assert pool.snapshot()["used"] == 2

        # small 释放后 big 立即拿到，证明持有者可以无缝继续推进
        await pool.release("small")
        assert await asyncio.wait_for(big_again, timeout=2) is True
        assert pool.held_by("big") == 2

    asyncio.run(scenario())


def test_cancel_while_queued_releases_no_slot_and_advances_next():
    async def scenario():
        pool = ProcessSlotPool(capacity=2)
        # 占满容量，让 w 与 n 都进入排队
        h1_event = asyncio.Event()
        h2_event = asyncio.Event()
        assert await pool.acquire("h1", "h1", h1_event)
        assert await pool.acquire("h2", "h2", h2_event)

        waiter_event = asyncio.Event()
        waiter = asyncio.create_task(pool.acquire("w", "w", waiter_event))
        await asyncio.sleep(0.25)
        assert pool.queue_position("w") == 1

        # 取消等待者
        waiter_event.set()
        granted = await asyncio.wait_for(waiter, timeout=2)
        assert granted is False
        assert pool.held_by("w") == 0
        assert pool.queue_position("w") is None
        assert pool.snapshot()["used"] == 2  # h1/h2 的名额不受影响

        # 新等待者入队，并在持有者释放后顶上
        next_task = asyncio.create_task(_acquire(pool, "n"))
        await asyncio.sleep(0.25)
        assert pool.queue_position("n") == 1
        await pool.release("h1")
        assert await asyncio.wait_for(next_task, timeout=2) is True
        assert pool.held_by("n") == 1

    asyncio.run(scenario())


def test_release_accounting_is_idempotent_and_never_negative():
    async def scenario():
        pool = ProcessSlotPool(capacity=2)
        event = asyncio.Event()
        await pool.acquire("a", "a", event)
        await pool.acquire("a", "a", event)
        await pool.release("a")
        await pool.release("a")
        # 多还一次必须被忽略
        await pool.release("a")
        snap = pool.snapshot()
        assert snap["used"] == 0 and snap["available"] == 2
        assert pool.held_by("a") == 0

        returned = await pool.release_all("ghost")
        assert returned == 0

    asyncio.run(scenario())


def test_release_all_discards_queue_and_wakes_waiters():
    async def scenario():
        pool = ProcessSlotPool(capacity=2)
        e1 = asyncio.Event()
        e2 = asyncio.Event()
        await pool.acquire("a", "a", e1)
        await pool.acquire("a", "a", e2)
        w_task = asyncio.create_task(_acquire(pool, "w"))
        await asyncio.sleep(0.25)
        assert pool.queue_position("w") == 1
        released = await pool.release_all("a")
        assert released == 2
        assert await asyncio.wait_for(w_task, timeout=2) is True
        assert pool.held_by("w") == 1

    asyncio.run(scenario())
