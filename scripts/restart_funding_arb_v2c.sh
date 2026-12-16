#!/usr/bin/env bash
# 启停 Production_v2C 跨所永续资金费率套利策略（默认 Step 2 Shadow 影子模拟盘常驻运行）。
#
# 用法：
#   ./scripts/restart_funding_arb_v2c.sh             # 编译(如需)并后台启动/重启 Shadow 模拟盘守护进程
#   ./scripts/restart_funding_arb_v2c.sh --status    # 查看 Redis 中当前 Shadow 持仓与三维归因总账
#   ./scripts/restart_funding_arb_v2c.sh --stop      # 优雅停止正在运行的进程
#   ./scripts/restart_funding_arb_v2c.sh --scan-once # 只执行一次即时全市场扫描并打印结果（不动后台进程）

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CONFIG="${CONFIG:-configs/config_production_v2c.yaml}"
PYTHON_BIN="${PYTHON_BIN:-$ROOT_DIR/.venv/bin/python}"
LOG_DIR="${ARB_LOG_DIR:-logs}"
OUT_FILE="${LOG_FILE:-$LOG_DIR/funding_arb_v2c_shadow.out}"
PID_FILE="${PID_FILE:-$LOG_DIR/funding_arb_v2c_shadow.pid}"
STOP_TIMEOUT="${STOP_TIMEOUT:-15}"

export ARB_LOG_DIR="$LOG_DIR"
export ARB_LOG_PREFIX="${ARB_LOG_PREFIX:-funding_arb_v2c}"
export ARB_LOG_KEEP_DAYS="${ARB_LOG_KEEP_DAYS:-3}"
export RUST_LOG="${RUST_LOG:-info}"

PROC_PATTERN='strategies/run_funding_arb_v2c\.py.*--shadow'

if [[ ! -x "$PYTHON_BIN" ]]; then
    echo "未找到虚拟环境 Python: $PYTHON_BIN" >&2
    exit 1
fi

case "${1:-}" in
    --status)
        exec "$PYTHON_BIN" strategies/run_funding_arb_v2c.py --config "$CONFIG" --status
        ;;
    --scan-once)
        exec "$PYTHON_BIN" strategies/run_funding_arb_v2c.py --config "$CONFIG" --once
        ;;
esac

find_pids() {
    {
        if [[ -f "$PID_FILE" ]]; then
            local pid
            pid="$(cat "$PID_FILE")"
            if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
                echo "$pid"
            fi
        fi
        pgrep -f "$PROC_PATTERN" 2>/dev/null || true
    } | sort -u
}

stop_existing() {
    local pids
    pids="$(find_pids)"
    if [[ -z "$pids" ]]; then
        echo "没有在跑的 funding_arb_v2c shadow 进程"
        rm -f "$PID_FILE"
        return
    fi

    echo "停止已有 funding_arb_v2c shadow 进程: $(echo $pids)"
    # shellcheck disable=SC2086
    kill -TERM $pids 2>/dev/null || true

    local waited=0
    while (( waited < STOP_TIMEOUT )); do
        local alive=()
        for pid in $pids; do
            if kill -0 "$pid" 2>/dev/null; then alive+=("$pid"); fi
        done
        if (( ${#alive[@]} == 0 )); then
            echo "已优雅停止"
            rm -f "$PID_FILE"
            return
        fi
        sleep 1
        waited=$((waited + 1))
    done

    echo "等待 ${STOP_TIMEOUT}s 仍未退出，发送 SIGKILL"
    # shellcheck disable=SC2086
    kill -KILL $pids 2>/dev/null || true
    rm -f "$PID_FILE"
}

if [[ "${1:-}" == "--stop" ]]; then
    stop_existing
    exit 0
fi

mkdir -p "$LOG_DIR"
stop_existing

echo "启动 funding_arb_v2c Shadow 影子模拟盘 (config=$CONFIG) ..."
nohup "$PYTHON_BIN" -u strategies/run_funding_arb_v2c.py \
    --config "$CONFIG" \
    --shadow \
    "$@" >> "$OUT_FILE" 2>&1 &

NEW_PID=$!
echo "$NEW_PID" > "$PID_FILE"
sleep 1
if kill -0 "$NEW_PID" 2>/dev/null; then
    echo "启动成功: pid=$NEW_PID"
    echo "  实时日志: tail -f $OUT_FILE"
    echo "  账单面板: ./scripts/restart_funding_arb_v2c.sh --status"
else
    echo "进程启动后立即退出，请检查日志: $OUT_FILE" >&2
    tail -n 30 "$OUT_FILE" >&2 || true
    exit 1
fi
