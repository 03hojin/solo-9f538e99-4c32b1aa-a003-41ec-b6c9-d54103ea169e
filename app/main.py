"""FastAPI 控制面：关停演练的配置入口、编排触发与结果查询。

启动（本地）：
    python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
然后打开 http://127.0.0.1:8000/docs 填写配置。
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from .graph import GraphValidationError
from .orchestrator import DrillManager
from .schemas import DrillCreate, ProgressEvent, ServiceReport
from .slot_pool import CapacityExceededError

WEB_DIR = Path(__file__).resolve().parent.parent / "web"

EXAMPLE_PARALLEL: dict[str, Any] = {
    "name": "parallel-clean-drill",
    "parallel_limit": 2,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "web", "grace_seconds": 15, "finalize_delay_seconds": 1.2},
        {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
        {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
        {"name": "api", "grace_seconds": 15, "finalize_delay_seconds": 0.6},
        {"name": "db", "grace_seconds": 15, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "web", "callee": "api"},
        {"caller": "worker", "callee": "api"},
        {"caller": "ingest", "callee": "api"},
        {"caller": "api", "callee": "db"},
    ],
}

EXAMPLE_KILL: dict[str, Any] = {
    "name": "grace-timeout-kill-drill",
    "parallel_limit": 3,
    "startup_timeout_seconds": 20,
    "services": [
        {"name": "slow", "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
        {"name": "stubborn", "grace_seconds": 1.0, "finalize_delay_seconds": 0.0,
         "ignore_sigterm": True},
        {"name": "down", "grace_seconds": 10, "finalize_delay_seconds": 0.3},
        {"name": "store", "grace_seconds": 10, "finalize_delay_seconds": 0.0},
    ],
    "edges": [
        {"caller": "slow", "callee": "down"},
        {"caller": "down", "callee": "store"},
    ],
}

EXAMPLE_CYCLE_INVALID: dict[str, Any] = {
    "name": "cycle-must-be-rejected",
    "parallel_limit": 2,
    "services": [
        {"name": "a", "grace_seconds": 5},
        {"name": "b", "grace_seconds": 5},
    ],
    "edges": [
        {"caller": "a", "callee": "b"},
        {"caller": "b", "callee": "a"},
    ],
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    manager: DrillManager = app.state.manager
    try:
        yield
    finally:
        # 控制面退出时兜底杀掉本进程拉起的样例子进程，避免孤儿
        await manager.shutdown_all_processes()


app = FastAPI(
    title="服务关停演练平台 Shutdown Drill",
    version="1.1.0",
    description=(
        "检修前关停一组服务的本地演练，支持多轮演练共用一台机器：\n\n"
        "1. `POST /api/drills` 提交调用关系、各进程宽限期与单轮并行关停上限（成环返回 400）；\n"
        "2. `POST /api/drills/{id}/start` 申请全局子进程名额（受环境变量 "
        "`DRILL_MAX_PROCESSES` 约束），名额不足时进入 queued 排队，名额够了自动拉起；"
        "单轮服务数超过总数上限直接拒绝；\n"
        "3. `GET /api/drills/{id}` 轮询每个服务的发信号时刻、写入回执、退出原因与名额占用；\n"
        "4. `POST /api/drills/{id}/cancel` 在排队或拉起阶段也可取消，取消后不再发起新拉起，\n"
        "   已拉起的子进程会被 SIGKILL 并在确认退出后归还名额。\n\n"
        "方向约定：边 `caller -> callee` 表示 caller 调用 callee；"
        "caller 收尾时向 callee 写最后一笔数据，callee 等所有 caller 实际退出后才被关停。"
    ),
    lifespan=lifespan,
    openapi_tags=[
        {"name": "drills", "description": "演练的创建、启动、取消与结果查询"},
        {"name": "sample-callback", "description": "样例子进程回传报告/进度（由样例自动调用）"},
        {"name": "meta", "description": "健康检查与示例配置"},
    ],
)
app.state.manager = DrillManager()


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(WEB_DIR / "index.html")


@app.get("/api/health", tags=["meta"], summary="控制面健康检查（含全局子进程名额容量）")
async def health() -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    return {
        "ok": True,
        "service": "shutdown-drill-orchestrator",
        "time": datetime.now(timezone.utc).isoformat(),
        "max_total_processes": manager.slot_pool.capacity,
        "slot_pool": manager.slot_snapshot(),
    }


@app.get("/api/examples", tags=["meta"], summary="获取可直接粘贴的示例配置")
async def examples() -> dict[str, Any]:
    return {
        "parallel_clean": EXAMPLE_PARALLEL,
        "grace_timeout_and_ignore_kill": EXAMPLE_KILL,
        "cycle_rejected_invalid": EXAMPLE_CYCLE_INVALID,
        "note": "cycle_rejected_invalid 提交后应收到 400；前两个可直接创建并启动。",
    }


@app.post(
    "/api/drills",
    tags=["drills"],
    response_model=None,
    status_code=201,
    summary="创建一轮演练（校验调用图；成环整轮拒绝）",
)
async def create_drill(config: DrillCreate) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    try:
        drill = manager.create(config)
    except GraphValidationError as exc:
        raise HTTPException(
            status_code=400,
            detail={"message": str(exc), "cycle": exc.cycle, "rejected": True},
        ) from exc
    return drill.to_dict()


@app.get("/api/drills", tags=["drills"], summary="列出全部演练（摘要，含全局名额池快照）")
async def list_drills() -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    return {
        "drills": manager.list_summaries(),
        "slot_pool": manager.slot_snapshot(),
    }


@app.get(
    "/api/drills/{drill_id}",
    tags=["drills"],
    summary="查询一轮演练的完整状态与结果（含排队位次与名额池快照）",
)
async def get_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    payload = drill.to_dict()
    payload["queue_position"] = manager.slot_pool.queue_position(drill_id)
    payload["slot_pool"] = manager.slot_snapshot()
    return payload


@app.post(
    "/api/drills/{drill_id}/start",
    tags=["drills"],
    summary="启动演练：申请全局名额（不足则排队）→ 拉起子进程 → 按图调度关停",
)
async def start_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status != "created":
        raise HTTPException(
            status_code=409,
            detail=f"drill '{drill_id}' 当前状态为 {drill.status}，只有 created 状态可启动；"
            "重复启动不会拉起第二组进程",
        )
    # 单轮服务数超过整机样例子进程总数上限：拒绝启动（不创建任何子进程、不占名额）
    try:
        manager.assert_can_start(drill)
    except CapacityExceededError as exc:
        drill.add_event(
            "start_rejected_over_capacity",
            requested=exc.requested,
            capacity=exc.capacity,
        )
        manager.persist(drill)
        raise HTTPException(
            status_code=409,
            detail={
                "message": str(exc),
                "requested": exc.requested,
                "capacity": exc.capacity,
                "rejected": True,
            },
        ) from exc
    # 先同步翻转状态，保证并发的重复启动请求被上面的状态判断挡住（不拉起第二组进程）。
    # 用 starting 作为“流水线已派发、尚未拿到首个名额”的过渡态；真正因容量
    # 不足而阻塞时，编排器会把状态置为 queued（并可查 queue_position）。
    drill.status = "starting"
    drill.task = asyncio.create_task(manager.run_pipeline(drill))
    payload = drill.to_dict()
    payload["queue_position"] = manager.slot_pool.queue_position(drill_id)
    payload["slot_pool"] = manager.slot_snapshot()
    return payload


@app.post(
    "/api/drills/{drill_id}/cancel",
    tags=["drills"],
    summary="取消演练：排队/拉起/关停阶段均可取消，残留样例进程 SIGKILL，确认退出后归还名额",
)
async def cancel_drill(drill_id: str) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if drill.status in ("completed", "failed", "cancelled"):
        payload = drill.to_dict()
        payload["slot_pool"] = manager.slot_snapshot()
        return payload
    await manager.cancel(drill)
    payload = drill.to_dict()
    payload["queue_position"] = manager.slot_pool.queue_position(drill_id)
    payload["slot_pool"] = manager.slot_snapshot()
    return payload


@app.get(
    "/api/drills/{drill_id}/services/{name}/logs",
    tags=["drills"],
    summary="查看某个样例服务子进程的日志末尾",
)
async def service_logs(drill_id: str, name: str, tail: int = 200) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found in drill '{drill_id}'")
    return {"service": name, "tail": max(1, min(tail, 2000)),
            "lines": manager.read_log_tail(drill, name, max(1, min(tail, 2000)))}


@app.post(
    "/api/drills/{drill_id}/services/{name}/report",
    tags=["sample-callback"],
    summary="样例服务收尾报告回调（自动调用）",
)
async def service_report(drill_id: str, name: str, report: ServiceReport) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    payload = report.model_dump()
    manager.apply_report(drill, name, payload)
    return {"ok": True, "accepted": name, "receipts": len(report.receipts)}


@app.post(
    "/api/drills/{drill_id}/services/{name}/progress",
    tags=["sample-callback"],
    summary="样例服务进度回调（如收尾开始，自动调用）",
)
async def service_progress(drill_id: str, name: str, event: ProgressEvent) -> dict[str, Any]:
    manager: DrillManager = app.state.manager
    drill = manager.get(drill_id)
    if drill is None:
        raise HTTPException(status_code=404, detail=f"drill '{drill_id}' not found")
    if name not in drill.services:
        raise HTTPException(status_code=404, detail=f"service '{name}' not found")
    manager.apply_progress(drill, name, event.model_dump())
    return {"ok": True}


# 便于 `python -m app.main` 直接启动
if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="127.0.0.1", port=8000, log_level="info")
