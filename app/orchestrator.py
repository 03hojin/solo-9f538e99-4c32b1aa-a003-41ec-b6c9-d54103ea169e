"""演练编排核心。

职责：
1. 按配置为每个服务分配本地端口，并以“真实子进程”方式拉起 app/sample_service.py；
   多轮演练共享一台机器，所有轮次能同时拉起的样例子进程总数受全局名额池
   （ProcessSlotPool，容量由环境变量 DRILL_MAX_PROCESSES 配置）约束：
   拉起前先占名额，名额不足则 FIFO 排队等待，子进程确认退出（wait 回收）
   后才归还名额，等待名额的时间不计入健康检查超时；
2. 等待所有样例服务 /health 就绪（健康检查超时只统计实际开始拉起之后的时间）；
3. 按调用图调度关停：
   - 一个服务只有在它的全部 caller 进程都“实际退出并被 wait 回收”后才进入可关停集合；
   - asyncio.Semaphore(parallel_limit) 限制同一轮内同时处于 SIGTERM→退出确认区间的进程数，
     信号量在进程回收、状态落盘之后才释放；
   - 从发出 SIGTERM 的单调时刻起算宽限期，超时仍存活则发 SIGKILL；
   - 关停期间某个子进程确认退出后立即归还全局名额，可立刻交给其他轮次使用；
4. 采集样例服务回调的写入回执 / 收到的写入 / 退出原因，落盘 runs/<drill_id>/。
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from .graph import build_graph
from .schemas import DrillCreate, ServiceSpec
from .slot_pool import CapacityExceededError, ProcessSlotPool

BASE_DIR = Path(__file__).resolve().parent.parent
APP_DIR = Path(__file__).resolve().parent
RUNS_DIR = Path(os.environ.get("DRILL_RUNS_DIR", str(BASE_DIR / "runs")))
# 样例子进程回调控制面用的地址。容器内控制面与样例同容器，走 127.0.0.1。
ORCH_BASE_URL = os.environ.get("ORCHESTRATOR_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
# 多轮演练共享的样例子进程总数上限（整机口径，跨轮次生效），可通过环境变量配置。
MAX_TOTAL_PROCESSES = max(1, int(os.environ.get("DRILL_MAX_PROCESSES", "8")))
SAMPLE_SCRIPT = APP_DIR / "sample_service.py"


class DrillCancelledError(Exception):
    """排队/拉起阶段收到取消请求：不再发起新的拉起，转入回收流程。"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def iso_after_seconds(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(timespec="microseconds")


def free_tcp_port() -> int:
    """分配一个当前空闲的 127.0.0.1 端口（演练场景，极小概率竞态可忽略）。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


@dataclass
class ServiceState:
    spec: ServiceSpec
    port: int
    log_path: Path
    pid: int | None = None
    proc: asyncio.subprocess.Process | None = None
    log_handle: Any = None
    status: str = "pending"
    error: str | None = None
    started_at: str | None = None
    ready_at: str | None = None
    sigterm_at: str | None = None
    grace_deadline_at: str | None = None
    sigkill_at: str | None = None
    exit_at: str | None = None
    exit_code: int | None = None
    exit_reason: str | None = None
    finalize_started_at: str | None = None
    receipts: list[dict] = field(default_factory=list)
    received_writes: list[dict] = field(default_factory=list)
    report_received: bool = False
    events: list[dict] = field(default_factory=list)
    # 全局名额记账：slot_acquired=True 表示该服务已占用一个整机子进程名额，
    # 只有在子进程确认退出并归还名额后才置回 False，确保名额“确认退出才释放”。
    slot_acquired: bool = False
    slot_released: bool = False

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    def apply_report(self, payload: dict) -> None:
        if payload.get("receipts") is not None:
            self.receipts = list(payload["receipts"])
        if payload.get("received_writes") is not None:
            self.received_writes = list(payload["received_writes"])
        finalize = payload.get("finalize") or {}
        if finalize.get("started_at"):
            self.finalize_started_at = finalize["started_at"]
        self.report_received = True
        self.add_event("report_received", receipts=len(self.receipts),
                       received=len(self.received_writes))

    def to_dict(self) -> dict:
        return {
            "name": self.spec.name,
            "status": self.status,
            "pid": self.pid,
            "port": self.port,
            "config": self.spec.model_dump(),
            "error": self.error,
            "started_at": self.started_at,
            "ready_at": self.ready_at,
            "sigterm_at": self.sigterm_at,
            "grace_deadline_at": self.grace_deadline_at,
            "sigkill_at": self.sigkill_at,
            "exit_at": self.exit_at,
            "exit_code": self.exit_code,
            "exit_reason": self.exit_reason,
            "finalize_started_at": self.finalize_started_at,
            "write_receipts": self.receipts,
            "received_writes": self.received_writes,
            "report_received": self.report_received,
            "events": self.events,
        }


@dataclass
class Drill:
    id: str
    name: str
    config: DrillCreate
    created_at: str
    dir: Path
    services: dict[str, ServiceState]
    callers: dict[str, list[str]]
    callees: dict[str, list[str]]
    status: str = "created"
    error: str | None = None
    events: list[dict] = field(default_factory=list)
    task: asyncio.Task | None = None
    cancel_requested: bool = False
    started_at: str | None = None
    finished_at: str | None = None
    # 排队/拉起阶段取消用的事件：置位后名额等待立即唤醒，且不再发起新的拉起
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    queued_since: str | None = None
    queue_wait_seconds: float | None = None
    slots_held: int = 0

    def add_event(self, event: str, **detail: Any) -> None:
        self.events.append({"at": now_iso(), "event": event, **detail})

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "status": self.status,
            "error": self.error,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "cancel_requested": self.cancel_requested,
            "queued_since": self.queued_since,
            "queue_wait_seconds": self.queue_wait_seconds,
            "slots_held": self.slots_held,
            "parallel_limit": self.config.parallel_limit,
            "startup_timeout_seconds": self.config.startup_timeout_seconds,
            "edges": [e.model_dump() for e in self.config.edges],
            "callers": self.callers,
            "callees": self.callees,
            "orchestrator_base_url": ORCH_BASE_URL,
            "max_total_processes": MAX_TOTAL_PROCESSES,
            "run_dir": str(self.dir),
            "services": [s.to_dict() for s in self.services.values()],
            "events": self.events,
        }


class DrillManager:
    def __init__(self, max_total_processes: int = MAX_TOTAL_PROCESSES) -> None:
        self.drills: dict[str, Drill] = {}
        # 多轮演练共享的整机样例子进程名额池
        self.slot_pool = ProcessSlotPool(max_total_processes)

    # ------------------------------------------------------------------ 创建
    def create(self, config: DrillCreate) -> Drill:
        # 图校验失败会抛 GraphValidationError，由路由层转 400（整轮拒绝）
        callers, callees = build_graph(config)

        drill_id = uuid.uuid4().hex[:12]
        run_dir = RUNS_DIR / drill_id
        (run_dir / "logs").mkdir(parents=True, exist_ok=True)
        (run_dir / "reports").mkdir(parents=True, exist_ok=True)

        services: dict[str, ServiceState] = {}
        for spec in config.services:
            services[spec.name] = ServiceState(
                spec=spec,
                port=free_tcp_port(),
                log_path=run_dir / "logs" / f"{spec.name}.log",
            )

        drill = Drill(
            id=drill_id,
            name=config.name,
            config=config,
            created_at=now_iso(),
            dir=run_dir,
            services=services,
            callers=callers,
            callees=callees,
        )
        drill.add_event(
            "drill_created",
            service_count=len(services),
            edge_count=len(config.edges),
            parallel_limit=config.parallel_limit,
        )
        self.drills[drill_id] = drill
        self.persist(drill)
        return drill

    def get(self, drill_id: str) -> Drill | None:
        return self.drills.get(drill_id)

    def list_summaries(self) -> list[dict]:
        out = []
        for d in self.drills.values():
            out.append(
                {
                    "id": d.id,
                    "name": d.name,
                    "status": d.status,
                    "created_at": d.created_at,
                    "started_at": d.started_at,
                    "finished_at": d.finished_at,
                    "parallel_limit": d.config.parallel_limit,
                    "service_count": len(d.services),
                    "slots_held": self.slot_pool.held_by(d.id),
                    "queue_position": self.slot_pool.queue_position(d.id),
                    "services": [
                        {"name": s.spec.name, "status": s.status, "exit_reason": s.exit_reason}
                        for s in d.services.values()
                    ],
                }
            )
        return list(reversed(out))

    def slot_snapshot(self) -> dict:
        return self.slot_pool.snapshot()

    def assert_can_start(self, drill: Drill) -> None:
        """启动前准入校验：单轮服务数超过整机总数上限则拒绝启动。"""
        requested = len(drill.services)
        if requested > self.slot_pool.capacity:
            raise CapacityExceededError(requested, self.slot_pool.capacity)

    def persist(self, drill: Drill) -> None:
        """把当前状态快照写到 runs/<id>/drill.json，便于交付核对与排障。"""
        try:
            tmp = drill.dir / "drill.json.tmp"
            tmp.write_text(
                json.dumps(drill.to_dict(), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(drill.dir / "drill.json")
        except Exception:  # 落盘失败不应影响演练本身
            pass

    # ------------------------------------------------------------- 报告回调
    def apply_report(self, drill: Drill, name: str, payload: dict) -> bool:
        st = drill.services.get(name)
        if st is None:
            return False
        st.apply_report(payload)
        self.persist(drill)
        return True

    def apply_progress(self, drill: Drill, name: str, payload: dict) -> bool:
        st = drill.services.get(name)
        if st is None:
            return False
        if payload.get("event") == "finalize_started":
            st.finalize_started_at = payload.get("at") or now_iso()
            st.add_event("finalize_started", delay_seconds=payload.get("delay_seconds"))
            self.persist(drill)
        return True

    def read_log_tail(self, drill: Drill, name: str, tail: int = 200) -> list[str]:
        st = drill.services.get(name)
        if st is None or not st.log_path.exists():
            return []
        try:
            lines = st.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            return lines[-tail:]
        except Exception:
            return []

    # --------------------------------------------------------------- 启动流水线
    async def run_pipeline(self, drill: Drill) -> None:
        """后台任务：申请名额 → 排队（可观察/可取消）→ 拉起子进程 → 健康检查 → 调度关停。"""
        try:
            drill.started_at = now_iso()
            drill.add_event(
                "pipeline_started",
                orchestrator_base_url=ORCH_BASE_URL,
                max_total_processes=self.slot_pool.capacity,
            )
            self.persist(drill)

            await self._spawn_all(drill)

            drill.status = "running"
            drill.add_event("all_services_ready")
            self.persist(drill)

            await self._run_shutdown(drill)
        except DrillCancelledError:
            # 排队或拉起阶段被取消：先回收已拉起/正在拉起的子进程，
            # 确认退出并归还它们占用的全局名额之后，才把演练置为终态，
            # 保证 GET 看到 cancelled 时名额池已完成归还。
            drill.add_event("pipeline_cancelled_during_startup")
            await self._reap_and_release_all(drill)
            drill.status = "cancelled"
            drill.error = None
            drill.finished_at = now_iso()
            self.persist(drill)
        except asyncio.CancelledError:
            await self._reap_and_release_all(drill)
            drill.status = "cancelled"
            drill.finished_at = now_iso()
            self.persist(drill)
            raise
        except Exception as exc:  # 拉起/健康检查失败等
            # 启动失败同样先回收已经拉起和正在拉起的子进程，确认退出并
            # 归还名额之后才落 failed 终态
            await self._reap_and_release_all(drill)
            drill.status = "failed"
            drill.error = f"{type(exc).__name__}: {exc}"
            drill.finished_at = now_iso()
            drill.add_event("pipeline_failed", error=drill.error)
            self.persist(drill)

    async def _acquire_slot(self, drill: Drill, st: ServiceState) -> None:
        """申请一个全局子进程名额；名额不足时进入可观察、可取消的等待。"""
        if drill.cancel_event.is_set():
            raise DrillCancelledError(f"演练 {drill.id} 已取消，不再拉起服务 {st.spec.name}")

        first_slot = self.slot_pool.held_by(drill.id) == 0
        if first_slot:
            drill.queued_since = now_iso()
            drill.status = "queued"
            drill.add_event(
                "slot_wait_started",
                capacity=self.slot_pool.capacity,
                used=self.slot_pool.used,
                required=len(drill.services),
            )
            self.persist(drill)

        wait_started = asyncio.get_running_loop().time()
        granted = await self.slot_pool.acquire(drill.id, drill.name, drill.cancel_event)
        if not granted:
            raise DrillCancelledError(
                f"演练 {drill.id} 在等待全局名额期间被取消，服务 {st.spec.name} 未拉起"
            )

        waited = asyncio.get_running_loop().time() - wait_started
        if first_slot:
            # 首轮名额的等待时长（不含后续名额申请），用于核对“等待不计入探活超时”
            drill.queue_wait_seconds = round(waited, 6)
            drill.add_event(
                "slot_wait_finished",
                queue_wait_seconds=drill.queue_wait_seconds,
                used=self.slot_pool.used,
            )
        drill.status = "starting"
        st.slot_acquired = True
        drill.slots_held = self.slot_pool.held_by(drill.id)
        drill.add_event(
            "slot_acquired",
            service=st.spec.name,
            slots_held=drill.slots_held,
            capacity=self.slot_pool.capacity,
        )
        self.persist(drill)

    async def _release_slot(self, drill: Drill, st: ServiceState) -> None:
        """确认子进程退出后归还它占用的全局名额（每个名额只还一次）。"""
        if not st.slot_acquired or st.slot_released:
            return
        st.slot_released = True
        await self.slot_pool.release(drill.id)
        drill.slots_held = self.slot_pool.held_by(drill.id)
        st.add_event("slot_released", slots_held=drill.slots_held)
        self.persist(drill)

    async def _spawn_all(self, drill: Drill) -> None:
        """为每个服务先占全局名额、再启动一个真实 Python 子进程（样例 FastAPI 服务）。"""
        for st in drill.services.values():
            # 排队期间和拉起期间都可能被取消：取消生效后不再发起新的拉起
            if drill.cancel_event.is_set():
                raise DrillCancelledError(f"演练 {drill.id} 已取消，中止拉起 {st.spec.name}")

            await self._acquire_slot(drill, st)

            deps_env = [
                {"name": callee, "url": f"http://127.0.0.1:{drill.services[callee].port}"}
                for callee in drill.callees[st.spec.name]
            ]
            env = os.environ.copy()
            env.update(
                {
                    "SERVICE_NAME": st.spec.name,
                    "SERVICE_PORT": str(st.port),
                    "DRILL_ID": drill.id,
                    "ORCHESTRATOR_URL": ORCH_BASE_URL,
                    "DRILL_RUNS_DIR": str(RUNS_DIR),
                    "DEPS_JSON": json.dumps(deps_env, ensure_ascii=False),
                    "FINALIZE_DELAY_SECONDS": str(st.spec.finalize_delay_seconds),
                    "IGNORE_SIGTERM": "1" if st.spec.ignore_sigterm else "0",
                    "WRITE_ATTEMPTS": str(st.spec.write_attempts),
                    "WRITE_TIMEOUT_SECONDS": str(st.spec.write_timeout_seconds),
                    "PYTHONUNBUFFERED": "1",
                    "PYTHONPATH": str(BASE_DIR) + os.pathsep + env.get("PYTHONPATH", ""),
                }
            )

            st.log_path.parent.mkdir(parents=True, exist_ok=True)
            log_handle = st.log_path.open("wb")
            st.log_handle = log_handle
            st.started_at = now_iso()
            st.status = "starting"
            st.add_event("spawning", port=st.port, script=str(SAMPLE_SCRIPT))

            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    str(SAMPLE_SCRIPT),
                    cwd=str(BASE_DIR),
                    env=env,
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,  # 独立进程组，便于整组清理
                )
            except Exception as exc:
                st.status = "spawn_failed"
                st.error = f"{type(exc).__name__}: {exc}"
                st.add_event("spawn_failed", error=st.error)
                # 名额已占但进程没起来：立即归还该名额，其余子进程由上层统一回收
                await self._release_slot(drill, st)
                raise

            # 先把 proc 记账再检查取消：create_subprocess_exec 是 await 点，
            # 取消事件可能在“进程已创建、await 即将返回”的窗口内置位。
            # 若在赋值前就抛异常，会造成真实进程存在却不在 st.proc 中、
            # 无法被回收且名额泄露。
            st.proc = proc
            st.pid = proc.pid
            st.add_event("process_spawned", pid=proc.pid)
            self.persist(drill)

            if drill.cancel_event.is_set():
                raise DrillCancelledError(
                    f"演练 {drill.id} 已取消，服务 {st.spec.name} 已拉起(pid={proc.pid})，"
                    "停止后续拉起并转入回收"
                )

        # 健康检查超时从“全部子进程都已开始拉起”之后起算；
        # 之前等待全局名额（queued）的时间明确不计入探活超时。
        deadline = time.monotonic() + drill.config.startup_timeout_seconds
        drill.add_event(
            "health_check_started",
            startup_timeout_seconds=drill.config.startup_timeout_seconds,
            note="名额排队时间不计入该超时",
        )
        pending = dict(drill.services)
        async with httpx.AsyncClient(timeout=1.0) as client:
            while pending and time.monotonic() < deadline:
                if drill.cancel_event.is_set():
                    raise DrillCancelledError(f"演练 {drill.id} 在健康检查期间被取消")
                for name in list(pending):
                    st = pending[name]
                    if st.proc is not None and st.proc.returncode is not None:
                        # 取消会直接 SIGKILL 在途子进程：优先按取消处理，
                        # 避免把“被取消杀掉”误判成子进程自身提前退出而落到 failed
                        if drill.cancel_event.is_set():
                            raise DrillCancelledError(
                                f"演练 {drill.id} 已取消，服务 {name} 被回收"
                            )
                        tail = self.read_log_tail(drill, name, 60)
                        raise RuntimeError(
                            f"服务 {name} 子进程提前退出(exit={st.proc.returncode})。"
                            f"日志末尾: {' | '.join(tail[-12:])}"
                        )
                    try:
                        resp = await client.get(f"http://127.0.0.1:{st.port}/health")
                        if resp.status_code == 200 and resp.json().get("ok") is True:
                            st.ready_at = now_iso()
                            st.status = "running"
                            st.add_event("health_ok")
                            del pending[name]
                    except Exception:
                        await asyncio.sleep(0.15)

            if pending:
                names = ", ".join(pending)
                for name, st in pending.items():
                    st.error = "health check timeout"
                    st.add_event("health_timeout")
                raise TimeoutError(
                    f"以下服务在 {drill.config.startup_timeout_seconds}s 内未通过健康检查: {names}"
                )

    async def _reap_and_release_all(self, drill: Drill) -> None:
        """取消或启动失败时的统一回收：SIGKILL 全部残留子进程，wait 确认退出
        之后才归还它们占用的全局名额。已占名额但还没来得及拉起（proc 为
        None）的服务没有真实进程，直接归还其名额并标记为未拉起。"""
        for st in drill.services.values():
            if st.proc is not None and st.proc.returncode is None:
                try:
                    st.proc.send_signal(signal.SIGKILL)
                    st.add_event("cancel_cleanup_sigkill", pid=st.pid)
                except ProcessLookupError:
                    pass

        for st in drill.services.values():
            if st.proc is not None:
                try:
                    return_code = await asyncio.wait_for(st.proc.wait(), timeout=5)
                except Exception:
                    return_code = st.proc.returncode
                if st.exit_at is None:
                    st.exit_code = return_code
                    st.exit_at = now_iso()
                    if st.status not in ("exited", "spawn_failed"):
                        st.status = "exited"
                    if st.exit_reason is None and drill.cancel_requested:
                        st.exit_reason = "cancelled_by_user_sigkill"
                    st.add_event(
                        "cleanup_process_reaped",
                        exit_code=return_code,
                        exit_reason=st.exit_reason,
                    )
            elif st.slot_acquired and not st.slot_released:
                # 名额已占、取消在 create_subprocess_exec 之前生效：没有进程要回收，
                # 直接归还名额并留下明确痕迹，避免名额泄露。
                st.status = "cancelled_before_spawn"
                st.add_event("cancelled_before_process_spawn")

            # 无论进程是被本次回收、此前已自行退出，还是尚未拉起，
            # 名额都在“确认退出（或确认未拉起）”后归还
            await self._release_slot(drill, st)
            try:
                if st.log_handle is not None:
                    st.log_handle.close()
                    st.log_handle = None
            except Exception:
                pass

        drill.slots_held = self.slot_pool.held_by(drill.id)
        self.persist(drill)

    async def _terminate_all(self, drill: Drill) -> None:
        """控制面退出等兜底场景：尽力 SIGKILL 并 wait 回收，随后归还全部名额。"""
        for st in drill.services.values():
            if st.proc is not None and st.proc.returncode is None:
                try:
                    st.proc.send_signal(signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for st in drill.services.values():
            if st.proc is not None:
                try:
                    await asyncio.wait_for(st.proc.wait(), timeout=3)
                except Exception:
                    pass
            try:
                if st.log_handle is not None:
                    st.log_handle.close()
            except Exception:
                pass
        await self.slot_pool.release_all(drill.id)
        drill.slots_held = 0

    # ------------------------------------------------------------- 关停调度
    async def _run_shutdown(self, drill: Drill) -> None:
        """按 caller 退出驱动 + 并行名额上限调度整轮关停。"""
        semaphore = asyncio.Semaphore(drill.config.parallel_limit)
        exited: set[str] = set()
        launched: set[str] = set()
        tasks: dict[str, asyncio.Task] = {}

        drill.add_event(
            "shutdown_scheduler_started",
            parallel_limit=drill.config.parallel_limit,
            initial_eligible=[
                name
                for name in drill.services
                if not drill.callers.get(name)
            ],
        )
        self.persist(drill)

        try:
            while len(exited) < len(drill.services):
                # 找出“所有 caller 均已实际退出”且尚未下发关停任务的服务
                for name, st in drill.services.items():
                    if name in launched:
                        continue
                    waiting = drill.callers.get(name, [])
                    if all(caller in exited for caller in waiting):
                        launched.add(name)
                        task = asyncio.create_task(
                            self._shutdown_one(drill, st, semaphore, exited)
                        )
                        tasks[name] = task
                        # 任务在拿到名额后才会把状态置为 signaling；此处先标记排队
                        st.status = "queued"
                        st.add_event("scheduled", waiting_on_callers=waiting)

                if not tasks:
                    raise RuntimeError("调度停滞：图为 DAG 却没有可执行的关停任务")

                # 任一下发的关停任务完成（进程已回收、名额已释放）即重新评估
                done, _ = await asyncio.wait(
                    set(tasks.values()), return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    name = next(n for n, t in tasks.items() if t is task)
                    tasks.pop(name, None)
                    if task.cancelled():
                        drill.add_event("shutdown_task_cancelled", service=name)
                    elif task.exception() is not None:
                        drill.add_event(
                            "shutdown_task_error",
                            service=name,
                            error=repr(task.exception()),
                        )

            if tasks:
                await asyncio.gather(*tasks.values(), return_exceptions=True)

            drill.status = "cancelled" if drill.cancel_requested else "completed"
            drill.add_event(drill.status, exited_count=len(exited))
        except asyncio.CancelledError:
            drill.status = "cancelled"
            drill.add_event("scheduler_cancelled")
            raise
        except Exception as exc:
            drill.status = "failed"
            drill.error = f"{type(exc).__name__}: {exc}"
            drill.add_event("shutdown_scheduler_failed", error=drill.error)
        finally:
            drill.finished_at = now_iso()
            self.persist(drill)

    async def _shutdown_one(
        self,
        drill: Drill,
        st: ServiceState,
        semaphore: asyncio.Semaphore,
        exited: set[str],
    ) -> None:
        """单个服务的关停全过程：占名额 → SIGTERM → 宽限等待 → 超时 SIGKILL → 回收。"""
        name = st.spec.name
        try:
            # 名额从这里占用；async with 退出发生在进程回收与状态记录之后，
            # 从而保证“确认进程退出才腾出关停名额”。
            async with semaphore:
                st.status = "signaling"
                st.add_event("slot_acquired", parallel_limit=drill.config.parallel_limit)
                proc = st.proc

                if proc is None:
                    st.status = "exited"
                    st.exit_reason = "no_managed_process"
                    st.exit_at = now_iso()
                    exited.add(name)
                    # 防御性记账：没有受管子进程时直接归还（若占过）全局名额
                    await self._release_slot(drill, st)
                    return

                grace = st.spec.grace_seconds
                st.grace_deadline_at = iso_after_seconds(grace)
                term_delivered = True
                try:
                    proc.send_signal(signal.SIGTERM)
                except ProcessLookupError:
                    # 进程可能已被 cancel 流程的 SIGKILL 提前结束
                    term_delivered = False
                if term_delivered:
                    st.sigterm_at = now_iso()
                    st.add_event(
                        "sigterm_sent",
                        pid=st.pid,
                        grace_seconds=grace,
                        grace_deadline_at=st.grace_deadline_at,
                    )
                else:
                    st.add_event("sigterm_skipped_process_already_gone", pid=st.pid)
                self.persist(drill)

                # 单独持有 wait 任务，宽限超时只取消等待、不影响进程与后续回收
                wait_task = asyncio.create_task(proc.wait())
                grace_expired = False
                try:
                    await asyncio.wait_for(asyncio.shield(wait_task), timeout=grace)
                except asyncio.TimeoutError:
                    grace_expired = True
                    st.sigkill_at = now_iso()
                    try:
                        proc.send_signal(signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    st.add_event(
                        "sigkill_sent",
                        reason="grace_expired",
                        grace_seconds=grace,
                        sigkill_at=st.sigkill_at,
                    )
                    self.persist(drill)

                return_code = await wait_task
                st.exit_code = return_code
                st.exit_at = now_iso()

                # 读取样例进程落盘的报告作为 HTTP 回调之外的兜底通道
                self._merge_report_file(drill, st)

                st.exit_reason = self._classify_exit(
                    st,
                    return_code,
                    grace_expired,
                    drill.cancel_requested,
                    has_deps=bool(drill.callees.get(name)),
                )
                st.status = "exited"
                st.add_event(
                    "process_exited",
                    exit_code=return_code,
                    exit_reason=st.exit_reason,
                    grace_expired=grace_expired,
                )
                self.persist(drill)
                exited.add(name)
                # 进程已 wait 回收：立即归还全局名额，正在排队的其他轮次
                # 会被 ProcessSlotPool 自动唤醒并推进，无需等整轮关停结束
                await self._release_slot(drill, st)
        except asyncio.CancelledError:
            try:
                if st.proc is not None and st.proc.returncode is None:
                    st.proc.send_signal(signal.SIGKILL)
            except Exception:
                pass
            # 被外部取消时也要保证名额不泄露
            if st.proc is not None and st.proc.returncode is not None:
                await self._release_slot(drill, st)
            raise
        finally:
            try:
                if st.log_handle is not None:
                    st.log_handle.close()
                    st.log_handle = None
            except Exception:
                pass

    @staticmethod
    def _classify_exit(
        st: ServiceState,
        return_code: int,
        grace_expired: bool,
        cancel_requested: bool,
        has_deps: bool,
    ) -> str:
        if grace_expired:
            if st.spec.ignore_sigterm:
                return "sigkill_after_grace__sigterm_ignored"
            if st.finalize_started_at:
                return "sigkill_after_grace__finalize_incomplete"
            return "sigkill_after_grace__still_running"
        if cancel_requested and return_code == -signal.SIGKILL:
            return "cancelled_by_user_sigkill"
        if return_code == 0:
            receipts_ok = bool(st.receipts) and all(r.get("ok") for r in st.receipts)
            if receipts_ok or (not has_deps and not st.receipts):
                return "clean_exit_after_final_writes"
            return "clean_exit_but_receipts_incomplete"
        if return_code == 2:
            return "finalize_failed_write_not_acknowledged"
        if return_code < 0:
            return f"terminated_by_signal_{-return_code}"
        return f"exited_nonzero_code_{return_code}"

    def _merge_report_file(self, drill: Drill, st: ServiceState) -> None:
        # HTTP 回调已采集过报告时无需再用文件兜底（避免重复事件）
        if st.report_received:
            return
        report_path = drill.dir / "reports" / f"{st.spec.name}.json"
        if not report_path.exists():
            return
        try:
            payload = json.loads(report_path.read_text(encoding="utf-8"))
            st.apply_report(payload)
        except Exception:
            pass

    async def cancel(self, drill: Drill) -> Drill:
        """请求取消。

        - 排队等待全局名额时：置位 cancel_event，名额等待协程最迟在一个
          轮询间隔（100ms）内观察到并退出，不会再发起新的拉起；
        - 拉起/健康检查阶段：同样通过 cancel_event 中断，流水线进入
          DrillCancelledError 回收流程；
        - 关停阶段：对所有仍在运行的子进程直接发 SIGKILL，各关停协程自然
          wait 回收，回收确认后归还全局名额。

        取消不强制取消 asyncio 任务本身：统一走“信号/事件 → wait 回收 →
        归还名额”的路径，保证名额只在确认退出后释放。
        """
        drill.cancel_requested = True
        drill.cancel_event.set()
        drill.add_event("cancel_requested")
        for st in drill.services.values():
            if st.proc is not None and st.proc.returncode is None:
                try:
                    st.proc.send_signal(signal.SIGKILL)
                    st.add_event("cancel_sigkill")
                except ProcessLookupError:
                    pass
        self.persist(drill)
        return drill

    async def shutdown_all_processes(self) -> None:
        """控制面进程退出时的兜底清理，避免样例子进程成为孤儿。"""
        for drill in self.drills.values():
            await self._terminate_all(drill)
