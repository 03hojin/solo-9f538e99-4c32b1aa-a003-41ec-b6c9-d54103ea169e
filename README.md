# 服务关停演练平台（Shutdown Drill）

检修前关停一组服务、并保证调用方把最后一笔数据写出去的本地演练平台。
控制面用 **FastAPI**，配置（调用关系、各进程宽限期、并行关停上限）全部在
**`/docs` Swagger UI** 中填写；每个样例服务都是控制面拉起的**真实子进程**
（独立 Python 进程 + 自己的 FastAPI/uvicorn），可配置收尾延时或忽略 SIGTERM。

**多轮演练共用一台机器**：所有轮次能同时拉起的样例子进程总数受一个可配置的
全局上限 `DRILL_MAX_PROCESSES` 约束，跨轮次统一记账、FIFO 排队、退出即腾位。

## 1. 语义约定（重要）

调用关系边的方向统一为：

```
Edge(caller=A, callee=B)  ==  A 调用 B（A 是调用方，B 是被依赖方）
```

由此得到关停规则，与题目逐条对应：

| 规则 | 实现 |
| --- | --- |
| 调用方正常收尾时向各依赖发 HTTP 写入，收到成功回执才退出 | 样例进程收到 SIGTERM 后执行 `finalize()`：向每个 callee 的 `POST /internal/last-write` 写入，重试直到收到 `200 + {"ok": true}`；全部成功才置 `server.should_exit` 以码 0 退出；最终失败以码 2 退出 |
| 一个服务要等所有调用它的进程**实际退出**后才能停 | 调度器维护 `exited` 集合；服务 X 只有在其全部 `callers[X]` 都进入 `exited`（`proc.wait()` 回收之后）才会被下发 SIGTERM |
| 依赖成环拒绝整轮 | 创建演练时做 DFS 三色环检测（含自环），环存在则 `POST /api/drills` 直接返回 `400` 与环路径，不创建任何进程 |
| 宽限从发出 SIGTERM 起算，到期仍运行发 SIGKILL | 记录 `sigterm_at` 与 `grace_deadline_at`；用 `asyncio.wait_for(proc.wait(), timeout=grace)`，超时即 `send_signal(SIGKILL)` 并记录 `sigkill_at`，再回收 |
| 确认进程退出才腾出关停名额 | `asyncio.Semaphore(parallel_limit)` 在 `_shutdown_one` 中持有整个「SIGTERM → 宽限等待 → SIGKILL → wait 回收 → 状态落盘」区间，`async with` 退出（释放名额）发生在回收之后 |
| 结果按服务列出发信号时刻、写入回执、退出原因 | `GET /api/drills/{id}` 的每个 service 含 `sigterm_at / sigkill_at / exit_at / exit_code / exit_reason / write_receipts / received_writes / events` |

退出原因枚举：

- `clean_exit_after_final_writes` — 宽限期内干净退出（无依赖的服务无回执也算正常）；
- `clean_exit_but_receipts_incomplete` — 码 0 但回执不全（异常情况）；
- `finalize_failed_write_not_acknowledged` — 写入重试耗尽，样例以码 2 退出；
- `sigkill_after_grace__sigterm_ignored` — 配置忽略 SIGTERM，宽限到期被强杀（码 -9）；
- `sigkill_after_grace__finalize_incomplete` — 收尾延时过长，宽限到期时仍在收尾被强杀（码 -9）；
- `sigkill_after_grace__still_running` — 宽限到期进程仍在运行被强杀；
- `cancelled_by_user_sigkill` — 用户调用 cancel，控制面直接 SIGKILL。

### 1.1 多轮演练共享整机名额（DRILL_MAX_PROCESSES）

多轮演练跑在同一台机器上，控制面维护一个跨轮次的**全局样例子进程名额池**
（`app/slot_pool.py`），容量由环境变量 `DRILL_MAX_PROCESSES` 配置（默认 8，
`docker compose up` 时可用同名变量覆盖）。语义与题目逐条对应：

| 要求 | 实现 |
| --- | --- |
| 可配置的总数上限 | `DRILL_MAX_PROCESSES`（compose 透传、Dockerfile 默认值、`run_local.sh` 均可配）；`GET /api/health`、`GET /api/drills`、`GET /api/drills/{id}` 都返回名额池快照（capacity/used/available/各轮持有/排队位次） |
| 单轮服务数超过上限就拒绝启动 | `POST /start` 前 `assert_can_start` 校验，超限直接返回 **409**（明细含 requested/capacity/rejected），不创建任何子进程、不占名额，演练保持 `created` |
| 缺名额时可查等待状态 | 启动后状态置 `queued`，响应与查询接口返回 `queue_position`、`queued_since`，名额池快照的 `waiting` 列出排队轮次 |
| 名额够了自动推进 | 名额池在每个子进程确认退出（`wait()` 回收）后释放，排队轮次经轮询（100ms 间隔）自动获得名额继续拉起，无需人工干预 |
| 等待时间不计入探活超时 | 健康检查的 deadline 在**全部子进程开始拉起之后**才起算（事件 `health_check_started` 标注），排队（queued）耗时记录在 `queue_wait_seconds` 但不消耗 `startup_timeout_seconds` |
| 名额足够的轮次可并行 | 名额池只按容量记账，不限制轮次数；两个轮次各自有名额时可同时处于 running（实测见 6.2） |
| 关停中已退出进程腾出的名额即可给他轮 | 关停路径在每个子进程 `wait()` 回收后**立即** `_release_slot`，不必等整轮结束；实测一轮关停到一半（2/4 退出）排队轮次即拿到名额启动 |
| 每轮仍须全部探活成功再按原规则关停 | 流水线顺序不变：占名额→拉起→全部 `/health` 就绪→`_run_shutdown` 按 caller 退出驱动 + 单轮 `parallel_limit` 信号量关停 |
| 重复启动不拉起第二组进程 | `start` 先同步把状态从 `created` 翻走，重复请求收到 **409**；后台任务只创建一次，pid 集合不变（e2e 实测） |
| 排队和拉起期间都能取消，取消后不再拉起 | `cancel` 置位每轮的 `cancel_event`；名额等待与拉起循环每轮先检查该事件，置位后不会再调用 `create_subprocess_exec` |
| 取消/启动失败回收已拉起和正在拉起的进程，确认退出后才还名额 | 统一走 `_reap_and_release_all`：对存活进程 SIGKILL → `wait()` 确认回收 → 才 `_release_slot`；“名额已占但 exec 前被取消”的服务标记 `cancelled_before_spawn` 并直接还名额；终态 `cancelled/failed` 在回收完成**之后**才写入 |

> 设计细节：名额等待采用“短临界区 + 100ms 轮询”而不是在 `asyncio.Condition`
> 上做跨原语取消——CPython 3.11 中取消 `Condition.wait()` 的内部 future 会破坏
> 其锁记账；轮询把取消生效延迟限制在 100ms 内，实现简单且无锁状态损坏风险。

## 2. 架构与目录

```
.
├── app/
│   ├── main.py              # FastAPI 控制面：路由、/docs、静态仪表盘、生命周期清理
│   ├── schemas.py           # Pydantic 配置模型（带中文 description，直接体现在 /docs）
│   ├── graph.py             # 调用图校验与环检测（成环抛 GraphValidationError）
│   ├── slot_pool.py         # 跨轮次全局子进程名额池（DRILL_MAX_PROCESSES、FIFO 排队、取消感知）
│   ├── orchestrator.py      # DrillManager：名额申请/排队、分配端口、拉子进程、健康检查、调度、宽限/SIGKILL、回收还名额、落盘
│   └── sample_service.py    # 样例服务（真实子进程入口；FastAPI + 独立线程跑 uvicorn + 主线程管 SIGTERM）
├── web/index.html           # 单文件仪表盘（配置编辑、轮询结果、名额池/排队位次、时间线、日志），挂在 GET /
├── scripts/
│   ├── e2e_check.py         # 端到端实测脚本（3 场景 54 项硬断言）
│   ├── e2e_slots_check.py   # 多轮共享名额端到端实测脚本（7 场景 32 项硬断言）
│   └── run_local.sh         # 本地启动控制面的便捷脚本
├── tests/
│   ├── test_platform.py     # 图校验 + API（TestClient），含超额 409 用例
│   ├── test_slot_pool.py    # 名额池单元测试（FIFO、交错、取消、幂等记账）
│   ├── test_slots_integration.py  # 跨轮次名额的真实子进程集成测试（排队/取消回收/并行）
│   └── test_real_drill.py   # 直接驱动编排器的真实双子进程链路测试（1 个用例）
├── Dockerfile               # python:3.11-slim，装 requirements，非 root 运行，带 healthcheck
├── docker-compose.yml       # 一键启动控制面（样例在同一容器内由控制面拉成子进程）
├── requirements.txt         # 锁定版本
└── runs/                    # 运行产物（gitignore）：<drill_id>/drill.json、logs/*.log、reports/*.json
```

为什么样例服务要把 uvicorn 放到独立线程：Python 信号处理器只能在主线程注册/执行，
而 uvicorn 的 `capture_signals()` 仅在主线程安装自己的 SIGTERM 处理器
（非主线程直接 `yield`）。因此样例在主线程安装自定义 SIGTERM 处理器，
uvicorn 跑在专用线程的独立事件循环里；收到信号后用
`asyncio.run_coroutine_threadsafe(finalize(server), loop)` 把收尾协程投递进服务循环。
配置 `IGNORE_SIGTERM=1` 时处理器为空操作，进程只能被 SIGKILL。

## 3. 启动方式

### 方式 A：Docker Compose（题目要求的交付方式）

```bash
# 可选：覆盖整机样例子进程总数上限（默认 8）
export DRILL_MAX_PROCESSES=8
docker compose up --build
# 控制面：http://localhost:8000
# Swagger：http://localhost:8000/docs
# 仪表盘：http://localhost:8000/
```

容器内只有一个 `orchestrator` 服务；它会为配置中的每个服务在**同一容器内**
拉起一个真实 Python 子进程并分配 127.0.0.1 随机端口，样例之间、样例到控制面的
回调都走 loopback。多轮演练共享的子进程总数上限通过环境变量
`DRILL_MAX_PROCESSES` 注入容器。每轮演练的 `drill.json`、子进程日志和回执报告
通过命名卷 `drill-runs` 持久化到 `/app/runs/<drill_id>/`，容器重建后仍可核对。

> 本开发环境沙箱内没有任何容器运行时（无 docker/podman/containerd 与 docker.sock，
> 且非 root 无法安装），因此 Compose 未能在本机实际 `up`；已做的替代验证见第 6 节
> （YAML 解析通过、按 `requirements.txt` 在干净 virtualenv 中安装并运行同一套代码、
> 全部场景以真实子进程实测通过）。在有 Docker 的机器上按上面命令即可复现。

### 方式 B：本地直接运行（已在本环境实测）

```bash
python3 -m pip install -r requirements.txt
./scripts/run_local.sh            # 默认 127.0.0.1:8000，可用 HOST/PORT/DRILL_RUNS_DIR 覆盖
# 或：python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
```

## 4. 在 /docs 里完成一次演练

1. 打开 `http://localhost:8000/docs`，找到 **POST /api/drills**，点 “Try it out”；
2. 填入配置（也可以先 `GET /api/examples` 复制现成 JSON，或直接用首页仪表盘的按钮）；
3. Execute 创建演练：
   - 配置/图非法（含成环）→ `400`，响应 `detail.message` 说明原因、`detail.cycle` 给出环路径；
   - 成功 → `201`，返回 `id`，状态 `created`；
4. 调用 **POST /api/drills/{drill_id}/start**：
   - 单轮服务数 > `DRILL_MAX_PROCESSES` → 直接 **409 拒绝**（不占名额、不拉进程）；
   - 名额不足 → 演练进入 `queued`，可在 GET 接口看 `queue_position`，名额够了自动拉起；
   - 名额充足 → 控制面拉起全部子进程、等 `/health`，然后开始调度；
5. 轮询 **GET /api/drills/{drill_id}**（首页仪表盘每秒自动刷新）查看结果与名额池快照；
6. 可用 **GET /api/drills/{id}/services/{name}/logs?tail=300** 看子进程原始日志，
   或 **POST /api/drills/{id}/cancel** 在排队、拉起或关停阶段取消（SIGKILL 残留进程，
   确认退出后归还名额）。

### 示例一：并行正常收尾（parallel_limit=2，5 个服务）

```json
{
  "name": "parallel-clean-drill",
  "parallel_limit": 2,
  "startup_timeout_seconds": 20,
  "services": [
    {"name": "web",    "grace_seconds": 15, "finalize_delay_seconds": 1.2},
    {"name": "worker", "grace_seconds": 15, "finalize_delay_seconds": 0.8},
    {"name": "ingest", "grace_seconds": 15, "finalize_delay_seconds": 0.4},
    {"name": "api",    "grace_seconds": 15, "finalize_delay_seconds": 0.6},
    {"name": "db",     "grace_seconds": 15, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "web", "callee": "api"},
    {"caller": "worker", "callee": "api"},
    {"caller": "ingest", "callee": "api"},
    {"caller": "api", "callee": "db"}
  ]
}
```

### 示例二：超时强停 + 忽略 SIGTERM

```json
{
  "name": "grace-timeout-kill-drill",
  "parallel_limit": 3,
  "services": [
    {"name": "slow",      "grace_seconds": 1.2, "finalize_delay_seconds": 6.0},
    {"name": "stubborn",  "grace_seconds": 1.0, "ignore_sigterm": true},
    {"name": "down",      "grace_seconds": 10, "finalize_delay_seconds": 0.3},
    {"name": "store",     "grace_seconds": 10, "finalize_delay_seconds": 0.0}
  ],
  "edges": [
    {"caller": "slow", "callee": "down"},
    {"caller": "down", "callee": "store"}
  ]
}
```

`slow` 收尾延时 6s > 宽限 1.2s，会在收尾 sleep 中被 SIGKILL；`stubborn` 直接忽略
SIGTERM，1.0s 后被 SIGKILL；二者被回收后，下游 `down → store` 仍按顺序正常收尾，
证明“被强停的进程也算实际退出，照样解锁下游”。

### 示例三：成环（应被 400 拒绝整轮）

```json
{
  "name": "cycle",
  "parallel_limit": 2,
  "services": [{"name": "a", "grace_seconds": 5}, {"name": "b", "grace_seconds": 5}],
  "edges": [{"caller": "a", "callee": "b"}, {"caller": "b", "callee": "a"}]
}
```

## 5. API 一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 单文件仪表盘（含名额池用量与排队位次） |
| GET | `/docs`、`/openapi.json` | Swagger 文档与 OpenAPI 描述 |
| GET | `/api/health` | 控制面健康检查（含 `max_total_processes` 与名额池快照；Compose healthcheck 用） |
| GET | `/api/examples` | 三份可粘贴示例（含应被拒绝的环示例） |
| POST | `/api/drills` | 创建并校验演练（成环/非法 → 400） |
| GET | `/api/drills` | 演练摘要列表（含各轮持有名额、排队位次）+ 全局名额池快照 |
| GET | `/api/drills/{id}` | 完整状态与结果（每服务信号时刻/回执/退出原因 + `queue_position`/`slots_held`/名额池快照） |
| POST | `/api/drills/{id}/start` | 申请全局名额（不足则 queued 排队、够了自动拉起；单轮超限 → 409；非 created 重复启动 → 409） |
| POST | `/api/drills/{id}/cancel` | 排队/拉起/关停阶段均可取消：不再发起新拉起，SIGKILL 残留进程，确认退出后归还名额 |
| GET | `/api/drills/{id}/services/{name}/logs?tail=` | 子进程日志末尾 |
| POST | `/api/drills/{id}/services/{name}/report` | 样例回传收尾报告（自动） |
| POST | `/api/drills/{id}/services/{name}/progress` | 样例进度回调（如收尾开始，自动） |

回执数据有**双通道**：样例收尾后 HTTP 回调控制面；同时把报告写到
`runs/<id>/reports/<service>.json`，编排器在进程回收时若没收到 HTTP 回调会读文件兜底。

## 6. 实测记录（本环境真实执行）

环境：Linux 7.0 / Python 3.11.2 / FastAPI 0.165.0 / uvicorn 0.55.0 / httpx 0.29.0，
控制面以 `python3 -m uvicorn app.main:app --port 8000` 真实运行，样例为真实子进程。

### 6.1 自动化测试

- `python3 -m pytest tests/ -q` → **22 passed**：
  - 图环检测/方向映射、API 400/201/404/409、TestClient 文档可达、真实 `alpha→beta` 链路（原有用例）；
  - 名额池单元（`test_slot_pool.py`，5 项）：容量内授予、超额 FIFO 排队、释放自动推进、
    持有者交错申请不阻塞、排队取消不占名额且后续轮次顶上、归还幂等不会 used 变负；
  - 跨轮次名额真实子进程集成（`test_slots_integration.py`，5 项）：超额拒绝、
    排队自动推进且等待不计入探活超时、排队取消零拉起、拉起中取消回收还名额、双轮并行；
  - API 超额 409（`test_platform.py`）：返回 requested/capacity/rejected 且不占名额。
- `python3 scripts/e2e_check.py http://127.0.0.1:8000` → **54 通过 / 0 失败**（原三场景，无回归）。
- `DRILL_MAX_PROCESSES=4 python3 scripts/e2e_slots_check.py http://127.0.0.1:8000`
  → **32 通过 / 0 失败**，覆盖：health/列表名额快照；单轮超限 409 且零进程零占用；
  重复 start 409 且 pid 集合不变；占满名额→排队可查位次→他轮退出自动推进；
  双轮并行各持名额；排队取消零拉起零占用；拉起中取消全部回收、`slot_released`
  事件齐全、终态即名额归零；无残留进程。
- **取消竞态压测**：连续 20 次在拉起过程中的不同时刻 cancel，全部到达 `cancelled`
  时名额池即为 0（无泄露、无等待队列残留）。

### 6.2 多轮共享名额实测（DRILL_MAX_PROCESSES=4，真实子进程）

**(a) 排队等待不计入探活超时 + 自动推进。** 一轮 4 服务（慢收尾）先占满 4 个名额，
第二轮 `slot-waiter`（2 服务，`startup_timeout_seconds=1.5`）启动后进入 `queued`。
其落盘事件（`runs/<id>/drill.json`）：

| 事件 | 关键数据 |
| --- | --- |
| `slot_wait_started` | capacity=4, used=4, required=2 |
| `slot_wait_finished` | **queue_wait_seconds=1.704**，used=1 |
| `health_check_started` | startup_timeout_seconds=**1.5**，note=名额排队时间不计入该超时 |
| `all_services_ready` | 随后正常就绪，整轮 `completed` |

排队耗时 1.704s 已超过 1.5s 的探活超时，但因为 deadline 在排队结束、开始拉起之后
才起算，该轮仍成功完成，直接证明“等待时间不计入探活超时”。

**(b) 关停中途腾位给他轮。** holder（4 服务，收尾延时 2s）进入关停后，waiter
（2 服务）排队。实测在 **holder 仅 2/4 退出、整轮仍在关停** 时，waiter 已进入
`starting` 并持有名额（pool.used=4），无需等 holder 整轮结束；其
`slot_wait_finished` 时 used=3（holder 已还 1 个、waiter 开始占名额）。

**(c) 取消回收语义。** 排队中取消：所有服务 `pid=None`、`slots_held=0`、终态
`cancelled`；拉起中取消：已拉起服务全部 `exited` 码 -9 且带 `slot_released`
事件，“名额已占但 exec 前被取消”的服务标记 `cancelled_before_spawn`，
未排到名额的服务保持 `pending`；终态响应里名额池 `used=0`。

### 6.3 并行收尾实测时间线（drill `7551c1373fab`，limit=2，相对首个 SIGTERM）

| 服务 | SIGTERM | SIGKILL | 退出 | 退出码 | 退出原因 | 写入回执 |
| --- | --- | --- | --- | --- | --- | --- |
| web | 0 ms | — | 1632 ms | 0 | clean_exit_after_final_writes | → api 200 OK，56.4ms |
| worker | 1 ms | — | 1186 ms | 0 | clean_exit_after_final_writes | → api 200 OK，58.4ms |
| ingest | 1187 ms | — | 1974 ms | 0 | clean_exit_after_final_writes | → api 200 OK，45.8ms |
| api | 1976 ms | — | 3036 ms | 0 | clean_exit_after_final_writes | → db 200 OK，59.7ms |
| db | 3038 ms | — | 3423 ms | 0 | clean_exit_after_final_writes | 无下游 |

关键观测：

- `web` 与 `worker` 在 t≈0 同时收到 SIGTERM（相差 1ms）；`ingest` 因名额=2 排队，
  在 `worker` 于 1186ms 退出、名额释放后的 **1187ms** 才发出 SIGTERM —— 名额确在退出确认后复用；
- `api` 的 SIGTERM（1976ms）晚于最后一个 caller `ingest` 的退出（1974ms）；
  `db` 的 SIGTERM（3038ms）晚于 `api` 退出（3036ms）；
- 用 `[SIGTERM, exit]` 区间重建并发，峰值重叠 = 2，全程不超过 `parallel_limit=2`；
- `api` 实际收到 web/worker/ingest 三笔写入（回执序号 1/2/3），`db` 收到 api 一笔，
  与各服务回传的回执完全交叉吻合；所有写入均一次成功（本地 loopback 延迟约 46–62ms，
  其中主要是 httpx/uvicorn 连接与 JSON 开销）。

### 6.4 超时强停实测时间线（drill `e5768face4a2`，limit=3）

| 服务 | 配置 | SIGTERM | SIGKILL | 退出 | 码 | 退出原因 |
| --- | --- | --- | --- | --- | --- | --- |
| slow | grace=1.2s, delay=6s | 0 ms | 1201 ms | 1214 ms | -9 | sigkill_after_grace__finalize_incomplete |
| stubborn | grace=1.0s, ignore_sigterm | 1 ms | 1001 ms | 1013 ms | -9 | sigkill_after_grace__sigterm_ignored |
| down | grace=10s, delay=0.3s → store | 1216 ms | — | 1969 ms | 0 | clean_exit_after_final_writes（→ store 200 OK） |
| store | 无下游 | 1970 ms | — | 2355 ms | 0 | clean_exit_after_final_writes |

- `slow` 的 SIGTERM→SIGKILL 实测 **1.201s**（= 宽限 1.2s），日志停在
  “收尾延时 6.0s” 的 sleep 中，无任何回执；
- `stubborn` 记录 “收到 SIGTERM，但配置为 ignore_sigterm，已忽略”，
  SIGTERM→SIGKILL **1.000s**，码 -9；
- `down` 在 `slow` 被 SIGKILL 回收（1214ms）后的 1216ms 收到 SIGTERM 并正常完成写入；
  `store` 同理在 `down` 退出后启动 —— 强停路径同样正确推进图。
- 两轮 e2e 结束后 `pgrep -af sample_service.py` 无残留。

原始证据：`runs/<drill_id>/drill.json`（完整状态/事件/回执）与
`runs/<drill_id>/logs/*.log`（子进程原始日志）。

### 6.5 Docker 路径的已做验证与未做项

- `docker-compose.yml` 与 `Dockerfile` 已通过 YAML 解析与人工核对（含 `DRILL_MAX_PROCESSES` 透传/默认值）；
- 已按 `requirements.txt` 把锁定依赖安装到隔离目录并成功导入
  `fastapi/uvicorn/httpx/pydantic`（与本机实测版本一致），全部 pytest 与两套 e2e 均在该环境真实运行；
- **未做**：本沙箱无 docker/podman 运行时且无 root，无法实际 `docker compose up --build`。
  镜像内启动命令、Python 版本与依赖和本地实测完全一致，预期可直接运行；
  在装有 Docker 的环境执行 `DRILL_MAX_PROCESSES=8 docker compose up --build` 后，可用
  `python3 scripts/e2e_check.py http://localhost:8000` 与
  `python3 scripts/e2e_slots_check.py http://localhost:8000`（或在容器内对
  `http://127.0.0.1:8000`）复验。

## 7. 复现实验命令

```bash
# 终端 1：启动控制面（DRILL_MAX_PROCESSES 可覆盖全局子进程上限，默认 8）
DRILL_MAX_PROCESSES=4 ./scripts/run_local.sh

# 终端 2：自动化测试（22 项）
python3 -m pytest tests/ -q

# 终端 3：原有端到端三场景（54 项断言）
python3 scripts/e2e_check.py http://127.0.0.1:8000

# 终端 4：多轮共享名额端到端（32 项断言；建议控制面以较小上限启动）
python3 scripts/e2e_slots_check.py http://127.0.0.1:8000

# 或用 /docs / 浏览器仪表盘手工操作：
#   http://127.0.0.1:8000/docs
#   http://127.0.0.1:8000/
```

## 8. 做成了什么 / 待补

**已做成**

- FastAPI 控制面 + 中文 OpenAPI（/docs 可直接填写全部参数）+ 单文件实时仪表盘（含名额池/排队位次）；
- 配置驱动的真实子进程样例服务：可设收尾延时、可忽略 SIGTERM、依赖写入重试与成功回执校验；
- 严格的方向化关停顺序（caller 全部实际退出才停 callee）、DAG 环检测整轮 400 拒绝；
- 每服务独立宽限计时、到期 SIGKILL、信号时刻/截止时刻/强杀时刻/退出码/退出原因全采集；
- 单轮并行名额信号量与“回收后释放”语义，时间区间可证明并行度与上限；
- **多轮共享整机名额池**：`DRILL_MAX_PROCESSES` 可配上限、单轮超限 409 拒绝、FIFO 排队
  可查询、自动推进、排队不计入探活超时、名额足够的轮次并行、关停中退出即腾位给他轮；
- **取消/失败的严格回收**：排队与拉起阶段均可取消且不再发起新拉起，SIGKILL 后 wait
  确认退出才归还名额，覆盖“exec 前后取消”竞态（20 次压测零泄露）；重复启动 409 不拉第二组；
- 回执 HTTP 回调 + 报告文件双通道、接收侧写入留痕，可交叉核对；
- 每轮产物落盘 `runs/<id>/`（drill.json、日志、报告），提供日志查询 API；
- Dockerfile（非 root、healthcheck、层缓存）与 docker-compose.yml（卷持久化、上限可配）；
- 22 项 pytest + 54 项原 e2e + 32 项名额 e2e 断言全部通过，并实测了并行收尾、两类超时强停、
  排队推进、关停中途腾位与两类取消回收。

**待补 / 已知边界**

- 本环境无容器运行时，Docker Compose 仅完成静态校验与依赖干净安装验证，**未实际 `compose up`**；
  需在有 Docker 的机器上跑一次并回贴结果；
- 名额等待用 100ms 轮询实现（规避 CPython 3.11 取消 `Condition.wait()` 的锁记账问题），
  取消生效与名额推进有至多一个轮询间隔的延迟，对本地演练场景可忽略；
- 状态目前保存在控制面进程内存 + 落盘 JSON，控制面重启后不恢复可操作状态（文件仍在）；
- 暂未提供 SSE/WebSocket 推送（仪表盘靠 1s 轮询）、鉴权、多用户配额；
- 样例写入目标固定为同机 loopback；若要演练跨主机/跨容器网络，需要把端口与网络拓扑
  改成真实服务发现，并把编排器进程管理从本地 Popen 扩展为容器/远程进程适配器；
- “写入最终失败 → 码 2” 路径已有代码与分类，但 e2e 未专门构造一个持续拒绝写入的依赖场景；
- 未做 CI 配置（可加 GitHub Actions 跑 pytest + 两套 e2e + `docker compose config`/build）。
