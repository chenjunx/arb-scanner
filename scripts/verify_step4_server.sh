#!/usr/bin/env bash
# Production_v2C Step 4 服务器只读联调自检脚本（对正在运行的 Shadow 模拟盘 100% 零干扰）。
#
# 验证内容：
#   1. 巡检后台正在运行的 Shadow 模拟盘进程 PID（全程不停止、不重启、不连写 Redis）
#   2. 脱敏检查四家永续交易所 API Key 环境变量就绪状态（绝不打印任何密钥内容）
#   3. 编译更新 Rust CLI 与 PyO3 扩展（`--skip-build` 可跳过编译直接跑自检）
#   4. 运行离线回归单测（`pytest tests_py`）
#   5. 运行链路 A：Rust 原生 CLI `arb-scanner check-perp-accounts`
#   6. 运行链路 B：Python PyO3 `scripts/check_perp_accounts.py`
#      （覆盖 `live=False` 写操作安全锁 + `verify_one_way_mode` + `perp_account_balance`
#       + `perp_positions` + 四所签名真实资金费账单 `funding_income`）
#   7. 二次确认后台 Shadow 模拟盘进程 PID 纹丝未动
#
# 用法：
#   ./scripts/verify_step4_server.sh                         # 默认编译并全量核验四所
#   ./scripts/verify_step4_server.sh --skip-build            # 跳过编译，直接复跑四所自检
#   ./scripts/verify_step4_server.sh --strict                # 缺任一所 API Key 也返回失败码
#   ./scripts/verify_step4_server.sh --venues binance,okx    # 只核验指定交易所
#   ./scripts/verify_step4_server.sh --env-file .env         # 可选：显式从指定 env 文件加载环境变量

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN="${PYTHON_BIN:-$ROOT_DIR/.venv/bin/python}"
SHADOW_PATTERN='strategies/run_funding_arb_v2c\.py.*--shadow'

SKIP_BUILD=0
ENV_FILE=""
FORWARD_ARGS=()

while (( $# > 0 )); do
    case "$1" in
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --env-file)
            if (( $# < 2 )); then
                echo "[错误] --env-file 需要指定文件路径" >&2
                exit 2
            fi
            ENV_FILE="$2"
            shift 2
            ;;
        -h|--help)
            sed -n '2,23p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            FORWARD_ARGS+=("$1")
            shift
            ;;
    esac
done

if [[ -n "$ENV_FILE" ]]; then
    if [[ ! -f "$ENV_FILE" ]]; then
        echo "[错误] 指定的环境变量文件不存在: $ENV_FILE" >&2
        exit 2
    fi
    echo "[环境] 加载环境变量文件: $ENV_FILE"
    set -a
    # shellcheck disable=SC1090
    source "$ENV_FILE"
    set +a
elif [[ -z "${BINANCE_API_KEY:-}${OKX_API_KEY:-}${GATE_API_KEY:-}${BITGET_API_KEY:-}" && -f "$ROOT_DIR/.env" ]]; then
    echo "[环境] 当前 Shell 未检测到四所 API Key，自动加载 $ROOT_DIR/.env"
    set -a
    # shellcheck disable=SC1091
    source "$ROOT_DIR/.env"
    set +a
fi

echo "================================================================"
echo "  Production_v2C Step 4 — 服务器真实 API Key 只读联调自检"
echo "================================================================"

# 1. 记录后台 Shadow 模拟盘 PID（全程不碰它）
SHADOW_PIDS_BEFORE="$(pgrep -f "$SHADOW_PATTERN" 2>/dev/null | sort -u | tr '\n' ' ' | sed 's/[[:space:]]*$//' || true)"
if [[ -n "$SHADOW_PIDS_BEFORE" ]]; then
    echo "[1/6] 检测到线上 Shadow 模拟盘正在后台运行 (PID: $SHADOW_PIDS_BEFORE)"
    echo "      本次自检 100% 只读、不读写 Redis、不重启该进程。"
else
    echo "[1/6] 当前后台未检测到运行中的 Shadow 模拟盘进程。"
fi

# 2. 脱敏巡检环境变量（只打印变量是否就绪，绝不输出任何值）
echo
echo "[2/6] 环境变量凭证就绪状态（脱敏检查）："
check_env_group() {
    local label="$1"
    shift
    local missing=()
    local total=$#
    for var_name in "$@"; do
        if [[ -z "${!var_name:-}" ]]; then
            missing+=("$var_name")
        fi
    done
    if (( ${#missing[@]} == 0 )); then
        printf "      %-18s : READY (%d/%d vars set)\n" "$label" "$total" "$total"
    elif (( ${#missing[@]} == total )); then
        printf "      %-18s : NOT SET (缺少 %s)\n" "$label" "${missing[*]}"
    else
        printf "      %-18s : INCOMPLETE (缺少 %s)\n" "$label" "${missing[*]}"
    fi
}
check_env_group "binance_futures" BINANCE_API_KEY BINANCE_API_SECRET
check_env_group "okx_futures"     OKX_API_KEY OKX_API_SECRET OKX_API_PASSPHRASE
check_env_group "gate_futures"    GATE_API_KEY GATE_API_SECRET
check_env_group "bitget_futures"  BITGET_API_KEY BITGET_API_SECRET BITGET_API_PASSPHRASE

if [[ ! -x "$PYTHON_BIN" ]]; then
    echo "[错误] 未找到虚拟环境 Python: $PYTHON_BIN" >&2
    exit 1
fi

# 3. 编译更新 & 离线单测
echo
if (( SKIP_BUILD == 0 )); then
    echo "[3/6] 编译更新 Rust CLI 与 PyO3 扩展（不影响内存中已在跑的 Shadow 进程）..."
    cargo build --release --no-default-features

    if [[ -x "$ROOT_DIR/.venv/bin/maturin" ]]; then
        "$ROOT_DIR/.venv/bin/maturin" develop --release
    elif command -v maturin >/dev/null 2>&1; then
        maturin develop --release
    else
        "$PYTHON_BIN" -m maturin develop --release
    fi
else
    echo "[3/6] 已指定 --skip-build，跳过编译阶段。"
fi

echo
echo "[4/6] 执行本地离线回归测试套件 (pytest tests_py)..."
"$PYTHON_BIN" -m pytest tests_py -q

# 4. 跑 Rust 原生 CLI 只读自检
RUST_RC=0
echo
echo "[5/6] 链路 A — 执行 Rust 原生 CLI 只读账户自检..."
if [[ -x "$ROOT_DIR/target/release/arb-scanner" ]]; then
    "$ROOT_DIR/target/release/arb-scanner" check-perp-accounts ${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"} || RUST_RC=$?
else
    cargo run --release --no-default-features -- check-perp-accounts ${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"} || RUST_RC=$?
fi

# 5. 跑 Python PyO3 全接口只读自检（含资金费账单与 live=False 写锁验证）
PY_RC=0
echo
echo "[6/6] 链路 B — 执行 Python PyO3 只读账户 + 资金费账单 + live=False 写锁自检..."
"$PYTHON_BIN" scripts/check_perp_accounts.py ${FORWARD_ARGS[@]+"${FORWARD_ARGS[@]}"} || PY_RC=$?

# 6. 二次核对 Shadow 进程存活状态
echo
echo "================================================================"
SHADOW_PIDS_AFTER="$(pgrep -f "$SHADOW_PATTERN" 2>/dev/null | sort -u | tr '\n' ' ' | sed 's/[[:space:]]*$//' || true)"
if [[ -n "$SHADOW_PIDS_BEFORE" ]]; then
    if [[ "$SHADOW_PIDS_BEFORE" == "$SHADOW_PIDS_AFTER" ]]; then
        echo "[保护确认] 线上 Shadow 模拟盘进程 (PID: $SHADOW_PIDS_AFTER) 全程正常运行，未受任何影响。"
    else
        echo "[提示] Shadow 模拟盘 PID 变化: before=[$SHADOW_PIDS_BEFORE] -> after=[$SHADOW_PIDS_AFTER]"
    fi
fi

if (( RUST_RC == 0 && PY_RC == 0 )); then
    echo "[结论] ✅ Step 4 服务器双链路只读联调自检全部通过！"
    echo "================================================================"
    exit 0
else
    echo "[结论] ❌ 自检发现需关注的项 (Rust CLI exit=$RUST_RC, Python PyO3 exit=$PY_RC)，请对照上方明细排查。"
    echo "================================================================"
    exit 1
fi
