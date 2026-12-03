#!/usr/bin/env bash
# 本地直接启动控制面（等价于 Docker 容器内的启动命令）。
set -euo pipefail
cd "$(dirname "$0")/.."

export DRILL_RUNS_DIR="${DRILL_RUNS_DIR:-$PWD/runs}"
export ORCHESTRATOR_BASE_URL="${ORCHESTRATOR_BASE_URL:-http://127.0.0.1:${PORT:-8000}}"
# 多轮演练共享的样例子进程总数上限（可用同名环境变量覆盖）
export DRILL_MAX_PROCESSES="${DRILL_MAX_PROCESSES:-8}"

echo "启动关停演练控制面: http://${HOST:-127.0.0.1}:${PORT:-8000}  (/docs)  全局子进程上限 DRILL_MAX_PROCESSES=${DRILL_MAX_PROCESSES}"
exec python3 -m uvicorn app.main:app --host "${HOST:-127.0.0.1}" --port "${PORT:-8000}"
