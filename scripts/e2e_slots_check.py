#!/usr/bin/env python3
"""多轮共享名额的端到端实测脚本（对正在运行的控制面发真实 HTTP 请求）。

前置：控制面必须以较小的 DRILL_MAX_PROCESSES 启动，例如：
    DRILL_MAX_PROCESSES=4 ./scripts/run_local.sh
用法：
    python3 scripts/e2e_slots_check.py [base_url]

覆盖（全部使用真实子进程）：
  0. /api/health 与 /api/drills 暴露名额池快照；
  1. 单轮服务数 > 全局上限 -> start 返回 409，不占名额、不拉起进程；
  2. 重复 start -> 409，不会拉起第二组进程（pid 集合不变）；
  3. 名额足够的两轮并行，同时各持名额；
  4. 名额不足时排队可查询，其他轮次有进程确认退出后自动推进
     （退出腾位），排队时间不计入探活超时；
  5. 排队期间取消：不拉起任何子进程，终态 cancelled，名额归还；
  6. 拉起期间取消：已拉起子进程全部确认退出后名额才归还；
  7. 结束后无残留进程、名额池归零。
"""

from __future__ import annotations

import subprocess
import sys
import time
from typing import Any

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
TIMEOUT = 90.0

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"  ❌ {name}" + (f" — {detail}" if detail else ""))


def wait_status(client: httpx.Client, drill_id: str, wanted: set[str],
                timeout: float = TIMEOUT) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = client.get(f"/api/drills/{drill_id}").json()
        if last["status"] in wanted:
            return last
        time.sleep(0.15)
    raise AssertionError(f"drill {drill_id} 未进入 {wanted}，最后状态={last and last['status']}")


def wait_terminal(client: httpx.Client, drill_id: str, timeout: float = TIMEOUT) -> dict[str, Any]:
    return wait_status(client, drill_id, {"completed", "failed", "cancelled"}, timeout)


def cfg(name: str, services: list[str], startup_timeout: float = 20.0,
        finalize_delay: float = 0.3) -> dict[str, Any]:
    return {
        "name": name,
        "parallel_limit": len(services),
        "startup_timeout_seconds": startup_timeout,
        "services": [
            {"name": n, "grace_seconds": 15, "finalize_delay_seconds": finalize_delay}
            for n in services
        ],
        "edges": [],
    }


def create(client: httpx.Client, payload: dict[str, Any]) -> str:
    r = client.post("/api/drills", json=payload)
    r.raise_for_status()
    return r.json()["id"]


def pids_of(drill: dict[str, Any]) -> set[int]:
    return {s["pid"] for s in drill["services"] if s.get("pid")}


def main() -> int:
    print(f"目标控制面: {BASE}")
    with httpx.Client(base_url=BASE, timeout=30) as client:
        for _ in range(40):
            try:
                h = client.get("/api/health")
                if h.status_code == 200:
                    break
            except Exception:
                time.sleep(0.5)
        else:
            print("控制面未就绪")
            return 2

        capacity = h.json()["max_total_processes"]
        print(f"全局子进程上限 DRILL_MAX_PROCESSES={capacity}")
        check("health 暴露名额池快照", h.json()["slot_pool"]["capacity"] == capacity)

        # ------------------------------------------------ 1. 超额拒绝
        print("\n[场景 1] 单轮服务数超过全局上限 -> 拒绝启动")
        over = create(client, cfg("over-capacity", [f"s{i}" for i in range(capacity + 1)]))
        r = client.post(f"/api/drills/{over}/start")
        check("超额 start 返回 409", r.status_code == 409, f"status={r.status_code}")
        detail = r.json()["detail"]
        check("409 明细含 requested/capacity/rejected",
              detail.get("rejected") is True
              and detail.get("requested") == capacity + 1
              and detail.get("capacity") == capacity,
              str(detail)[:160])
        got = client.get(f"/api/drills/{over}").json()
        check("超额演练保持 created 且未拉起任何进程",
              got["status"] == "created" and all(s["pid"] is None for s in got["services"]))
        check("拒绝后名额池仍为空", got["slot_pool"]["used"] == 0)

        # ------------------------------------------------ 2. 重复启动
        print("\n[场景 2] 重复启动不得拉起第二组进程")
        did = create(client, cfg("dup-start", ["d1", "d2"], finalize_delay=0.2))
        check("首次 start 200", client.post(f"/api/drills/{did}/start").status_code == 200)
        running = wait_status(client, did, {"running"})
        first_pids = pids_of(running)
        check("已拉起 2 个真实子进程", len(first_pids) == 2, f"pids={first_pids}")
        r2 = client.post(f"/api/drills/{did}/start")
        check("重复 start 返回 409", r2.status_code == 409, f"status={r2.status_code}")
        time.sleep(0.4)
        again = client.get(f"/api/drills/{did}").json()
        check("pid 集合不变（没有第二组进程）", pids_of(again) == first_pids)
        wait_terminal(client, did)
        check("重复启动演练正常 completed", client.get(f"/api/drills/{did}").json()["status"] == "completed")

        # ------------------------------------------------ 3. 并行 + 4. 排队推进/退出腾位
        print("\n[场景 3/4] 并行轮次 + 名额不足排队 + 退出腾位自动推进")
        # 用满全部名额的一轮（慢收尾，制造排队窗口）
        holder = create(
            client,
            cfg("slot-holder", [f"h{i}" for i in range(capacity)], finalize_delay=1.2),
        )
        client.post(f"/api/drills/{holder}/start").raise_for_status()
        wait_status(client, holder, {"running"})
        snap = client.get("/api/drills").json()["slot_pool"]
        check("占满名额的轮次持有全部容量", snap["used"] == capacity, f"snap={snap}")

        # 探活超时故意设 1.5s，排队必然超过它，用于证明等待不计入探活超时
        waiter = create(
            client,
            cfg("slot-waiter", ["w1", "w2"], startup_timeout=1.5, finalize_delay=0.1),
        )
        client.post(f"/api/drills/{waiter}/start").raise_for_status()
        queued = wait_status(client, waiter, {"queued"})
        check("名额不足时进入 queued 且可查询排队位次",
              queued["status"] == "queued" and queued.get("queue_position") == 1,
              f"status={queued['status']} pos={queued.get('queue_position')}")
        check("排队轮次不占名额、未拉起进程",
              queued["slots_held"] == 0 and all(s["pid"] is None for s in queued["services"]))

        # holder 跑完、子进程陆续确认退出 -> 名额释放 -> waiter 自动推进
        holder_final = wait_terminal(client, holder, timeout=60)
        check("占名额轮次 completed", holder_final["status"] == "completed")
        waiter_final = wait_terminal(client, waiter, timeout=60)
        check("排队轮次自动推进并 completed（等待未计入探活超时）",
              waiter_final["status"] == "completed",
              f"status={waiter_final['status']} error={waiter_final.get('error')}")
        check("排队轮次记录了排队等待时长",
              waiter_final.get("queue_wait_seconds") is not None
              and waiter_final["queue_wait_seconds"] > 0.3,
              f"waited={waiter_final.get('queue_wait_seconds')}")
        check("全部服务干净退出", all(
            s["status"] == "exited" and s["exit_code"] == 0 for s in waiter_final["services"]
        ))

        # 名额足够的两轮并行
        half = max(1, capacity // 2)
        p1 = create(client, cfg("parallel-1", [f"p1_{i}" for i in range(half)], finalize_delay=0.4))
        p2 = create(client, cfg("parallel-2", [f"p2_{i}" for i in range(half)], finalize_delay=0.4))
        client.post(f"/api/drills/{p1}/start").raise_for_status()
        client.post(f"/api/drills/{p2}/start").raise_for_status()
        wait_status(client, p1, {"running"})
        both = wait_status(client, p2, {"running"})
        check("名额足够时两轮并行 running",
              both["status"] == "running" and both["slot_pool"]["used"] == 2 * half,
              f"used={both['slot_pool']['used']}")
        wait_terminal(client, p1)
        wait_terminal(client, p2)
        check("两个并行轮次均 completed",
              client.get(f"/api/drills/{p1}").json()["status"] == "completed"
              and client.get(f"/api/drills/{p2}").json()["status"] == "completed")

        # ------------------------------------------------ 5. 排队中取消
        print("\n[场景 5] 排队期间取消：不拉起、终态 cancelled、名额归还")
        holder2 = create(
            client,
            cfg("cancel-holder", [f"c{i}" for i in range(capacity)], finalize_delay=0.8),
        )
        client.post(f"/api/drills/{holder2}/start").raise_for_status()
        wait_status(client, holder2, {"running"})
        q = create(client, cfg("cancel-while-queued", ["q1", "q2"]))
        client.post(f"/api/drills/{q}/start").raise_for_status()
        wait_status(client, q, {"queued"})
        rc = client.post(f"/api/drills/{q}/cancel")
        check("排队中 cancel 返回 200", rc.status_code == 200)
        qfinal = wait_terminal(client, q, timeout=15)
        check("排队取消终态为 cancelled", qfinal["status"] == "cancelled")
        check("排队取消没有拉起任何子进程", all(s["pid"] is None for s in qfinal["services"]))
        check("排队取消后不持有任何名额", qfinal["slots_held"] == 0)
        check("名额池里没有该轮的记账",
              all(h["drill_id"] != q for h in qfinal["slot_pool"]["held_by_drill"]))
        wait_terminal(client, holder2)

        # ------------------------------------------------ 6. 拉起中取消
        print("\n[场景 6] 拉起期间取消：回收已拉起进程，确认退出后才归还名额")
        m = create(client, cfg("cancel-mid-spawn", [f"m{i}" for i in range(capacity)]))
        client.post(f"/api/drills/{m}/start").raise_for_status()
        # 等到至少一个真实子进程出现
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            cur = client.get(f"/api/drills/{m}").json()
            if any(s.get("pid") for s in cur["services"]):
                break
            time.sleep(0.05)
        check("取消前已有真实子进程被拉起", any(s.get("pid") for s in cur["services"]),
              f"status={cur['status']}")
        client.post(f"/api/drills/{m}/cancel").raise_for_status()
        mfinal = wait_terminal(client, m, timeout=30)
        check("拉起中取消终态为 cancelled", mfinal["status"] == "cancelled",
              f"status={mfinal['status']} error={mfinal.get('error')}")
        spawned = [s for s in mfinal["services"] if s.get("pid")]
        not_spawned = [s for s in mfinal["services"] if not s.get("pid")]
        check("已拉起的子进程全部确认退出（SIGKILL 码 -9）",
            all(s["status"] == "exited" and s["exit_code"] == -9 for s in spawned),
            f"states={[(s['name'], s['status'], s['exit_code']) for s in spawned]}")
        # 未拉起分两种：拿到名额后取消(cancelled_before_spawn)、或压根没排到名额(pending)
        check("未拉起的服务处于 cancelled_before_spawn 或 pending 且无 pid",
            all(s["status"] in ("cancelled_before_spawn", "pending") for s in not_spawned),
            f"states={[(s['name'], s['status']) for s in not_spawned]}")
        check("每个被回收/未拉起的占名额服务都有名额归还事件",
              all(any(e["event"] == "slot_released" for e in s["events"])
                  for s in mfinal["services"] if s.get("pid") or
                  any(e["event"] == "slot_acquired" for e in s["events"])))
        check("取消后该轮名额归零", mfinal["slots_held"] == 0
              and all(h["drill_id"] != m for h in mfinal["slot_pool"]["held_by_drill"]))

        # ------------------------------------------------ 7. 收尾核对
        print("\n[收尾] 名额池归零且无残留进程")
        final_snap = client.get("/api/drills").json()["slot_pool"]
        check("名额池 used=0、waiting 为空",
              final_snap["used"] == 0 and final_snap["waiting"] == [], str(final_snap))
        try:
            out = subprocess.run(["pgrep", "-af", "sample_service.py"],
                                 capture_output=True, text=True, timeout=10)
            leftover = [ln for ln in out.stdout.splitlines() if "e2e_slots" not in ln]
            check("没有 sample_service.py 残留进程", not leftover, f"leftover={leftover}")
        except FileNotFoundError:
            print("  ⚠️  环境无 pgrep，跳过进程残留检查")

    print(f"\n==== 结果：{PASS} 通过 / {FAIL} 失败 ====")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
