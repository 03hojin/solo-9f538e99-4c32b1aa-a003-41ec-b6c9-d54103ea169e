"""跨轮次全局名额的真实子进程集成测试（直接驱动 DrillManager，不经过 HTTP）。

覆盖：
1. 单轮服务数超过全局上限 -> assert_can_start 抛 CapacityExceededError，不占任何名额；
2. 名额不足时轮次进入 queued，已在跑的轮次有子进程确认退出后自动推进，
   排队等待时间不计入健康检查超时；
3. 排队期间取消 -> 不拉起任何新子进程，终态 cancelled，名额全部归还；
4. 拉起期间取消 -> 已拉起的子进程被回收并在确认退出后归还名额；
5. 名额足够的两个轮次可以并行推进。
"""

from __future__ import annotations

import asyncio

import pytest

from app.orchestrator import DrillManager
from app.schemas import DrillCreate
from app.slot_pool import CapacityExceededError


def _cfg(name: str, services: list[str], startup_timeout: float = 20.0,
         finalize_delay: float = 0.2) -> DrillCreate:
    return DrillCreate(
        name=name,
        parallel_limit=2,
        startup_timeout_seconds=startup_timeout,
        services=[
            {"name": n, "grace_seconds": 10, "finalize_delay_seconds": finalize_delay}
            for n in services
        ],
        edges=[],
    )


def test_over_capacity_drill_rejected_before_spawn():
    manager = DrillManager(max_total_processes=2)
    drill = manager.create(_cfg("too-big", ["a", "b", "c"]))
    with pytest.raises(CapacityExceededError) as exc:
        manager.assert_can_start(drill)
    assert exc.value.requested == 3 and exc.value.capacity == 2
    # 拒绝后没有任何名额被占用
    assert manager.slot_pool.snapshot()["used"] == 0
    assert drill.status == "created"


def test_queue_advances_after_other_drill_exits_and_wait_not_counted_in_health_timeout():
    async def scenario():
        manager = DrillManager(max_total_processes=2)
        # A 占满 2 个名额；finalize 稍慢，制造 B 的排队窗口
        drill_a = manager.create(_cfg("drill-a", ["a1", "a2"], finalize_delay=1.0))
        drill_b = manager.create(
            # 故意把探活超时设得很短：B 排队约 1~2s，若排队时间被计入必然超时
            _cfg("drill-b", ["b1", "b2"], startup_timeout=2.0, finalize_delay=0.1)
        )

        task_a = asyncio.create_task(manager.run_pipeline(drill_a))
        # 等 A 的两个进程都跑起来并占满名额
        await asyncio.wait_for(_wait_status(drill_a, "running"), timeout=15)
        assert manager.slot_pool.snapshot()["used"] == 2

        task_b = asyncio.create_task(manager.run_pipeline(drill_b))
        # B 应进入可查询的排队状态
        await asyncio.wait_for(_wait_status(drill_b, "queued"), timeout=5)
        assert manager.slot_pool.queue_position(drill_b.id) == 1

        # A 关停、子进程陆续确认退出 -> 名额释放 -> B 自动推进
        await asyncio.wait_for(task_a, timeout=60)
        assert drill_a.status == "completed"
        await asyncio.wait_for(task_b, timeout=60)

        assert drill_b.status == "completed", drill_b.error
        # 排队确实发生过，且等待秒数大于 B 的探活超时但 B 仍成功 -> 等待未计入探活超时
        assert drill_b.queue_wait_seconds is not None and drill_b.queue_wait_seconds > 0.5
        for st in drill_b.services.values():
            assert st.status == "exited" and st.exit_code == 0
        # 全部结束后名额清零
        assert manager.slot_pool.snapshot()["used"] == 0

    asyncio.run(asyncio.wait_for(scenario(), timeout=120))


def test_cancel_while_queued_spawns_nothing_and_returns_slots():
    async def scenario():
        manager = DrillManager(max_total_processes=1)
        holder = manager.create(_cfg("holder", ["h"], finalize_delay=0.5))
        waiter = manager.create(_cfg("waiter", ["w1", "w2"]))

        task_h = asyncio.create_task(manager.run_pipeline(holder))
        await asyncio.wait_for(_wait_status(holder, "running"), timeout=15)

        task_w = asyncio.create_task(manager.run_pipeline(waiter))
        await asyncio.wait_for(_wait_status(waiter, "queued"), timeout=5)

        await manager.cancel(waiter)
        await asyncio.wait_for(task_w, timeout=10)

        assert waiter.status == "cancelled"
        # 排队中的轮次一个子进程都不应拉起
        assert all(st.proc is None for st in waiter.services.values())
        assert all(not st.slot_acquired for st in waiter.services.values())
        assert manager.slot_pool.held_by(waiter.id) == 0
        # holder 不受影响，正常跑完
        await asyncio.wait_for(task_h, timeout=60)
        assert holder.status == "completed"
        assert manager.slot_pool.snapshot()["used"] == 0

    asyncio.run(asyncio.wait_for(scenario(), timeout=120))


def test_cancel_during_spawn_reaps_and_releases():
    async def scenario():
        manager = DrillManager(max_total_processes=3)
        drill = manager.create(_cfg("cancel-mid-spawn", ["s1", "s2", "s3"]))

        task = asyncio.create_task(manager.run_pipeline(drill))
        # 等到至少一个子进程被真实拉起后立刻取消
        await asyncio.wait_for(_wait_one_process(drill), timeout=15)
        await manager.cancel(drill)
        await asyncio.wait_for(task, timeout=20)

        assert drill.status == "cancelled"
        # 取消生效后不再发起新的拉起：没有任何“取消之后”的 spawning 事件
        cancel_at = next(
            e["at"] for e in drill.events if e["event"] == "cancel_requested"
        )
        for st in drill.services.values():
            for ev in st.events:
                if ev["event"] == "spawning":
                    assert ev["at"] <= cancel_at
        # 已拉起的全部确认退出，名额全部归还
        for st in drill.services.values():
            if st.proc is not None:
                assert st.proc.returncode is not None
                assert st.slot_released
        assert manager.slot_pool.snapshot()["used"] == 0
        assert manager.slot_pool.held_by(drill.id) == 0

    asyncio.run(asyncio.wait_for(scenario(), timeout=90))


def test_two_drills_run_in_parallel_when_capacity_allows():
    async def scenario():
        manager = DrillManager(max_total_processes=4)
        d1 = manager.create(_cfg("parallel-1", ["p1", "p2"], finalize_delay=0.4))
        d2 = manager.create(_cfg("parallel-2", ["p3", "p4"], finalize_delay=0.4))

        t1 = asyncio.create_task(manager.run_pipeline(d1))
        t2 = asyncio.create_task(manager.run_pipeline(d2))
        await asyncio.wait_for(_wait_status(d1, "running"), timeout=15)
        await asyncio.wait_for(_wait_status(d2, "running"), timeout=15)

        # 两轮同时持有各自的 2 个名额（并行）
        assert manager.slot_pool.held_by(d1.id) == 2
        assert manager.slot_pool.held_by(d2.id) == 2
        assert manager.slot_pool.snapshot()["used"] == 4

        await asyncio.gather(
            asyncio.wait_for(t1, 60), asyncio.wait_for(t2, 60)
        )
        assert d1.status == "completed" and d2.status == "completed"
        assert manager.slot_pool.snapshot()["used"] == 0

    asyncio.run(asyncio.wait_for(scenario(), timeout=120))


# ------------------------------------------------------------------ 辅助
async def _wait_status(drill, status: str):
    while drill.status != status:
        if drill.status in ("failed", "cancelled", "completed"):
            raise AssertionError(
                f"等待 {status} 但演练已进入 {drill.status}: {drill.error}"
            )
        await asyncio.sleep(0.03)


async def _wait_one_process(drill):
    while all(st.proc is None for st in drill.services.values()):
        if drill.status in ("failed", "cancelled", "completed"):
            raise AssertionError(f"演练提前结束: {drill.status} {drill.error}")
        await asyncio.sleep(0.02)
