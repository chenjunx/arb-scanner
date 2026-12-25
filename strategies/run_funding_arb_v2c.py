from __future__ import annotations

import argparse
from dataclasses import dataclass, field, replace
from decimal import Decimal
import os
import sys
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import arb_scanner  # noqa: E402
from strategies.funding_arb_v2c.config import (  # noqa: E402
    StrategyConfig,
    display_exchange_name,
    load_strategy_config,
)
from strategies.funding_arb_v2c.ledger import (  # noqa: E402
    InMemoryStrategyStore,
    StrategyLedger,
)
from strategies.funding_arb_v2c.notifier import (  # noqa: E402
    describe_rust_telegram_status,
    inject_dotenv_into_environ,
    send_test_notification_via_rust,
)
from strategies.funding_arb_v2c.scanner import FundingArbScannerStrategy  # noqa: E402
from strategies.funding_arb_v2c.strategy import (  # noqa: E402
    FundingArbShadowStrategy,
    format_shadow_status_report,
)


def build_demo_mock_runner() -> arb_scanner.MockRunner:
    """构建离线演示沙箱：包含 1 对命中全部 G1~G7 的异周期乘数合约 (Gate PEPE_USDT 1h vs Binance 1000PEPEUSDT 8h)，
    以及若干被 G1 同名异币指数偏差、G5 逆风基差拦截的对照合约。
    """
    now = arb_scanner.now_ms()
    next_1h = ((now // 3_600_000) + 1) * 3_600_000
    next_8h = now + 90 * 60_000

    binance = arb_scanner.MockVenueConfig("binanceusdm", tick_interval_ms=None)
    gate = arb_scanner.MockVenueConfig("gate", tick_interval_ms=None)
    okx = arb_scanner.MockVenueConfig("okx", tick_interval_ms=None)
    bitget = arb_scanner.MockVenueConfig("bitget", tick_interval_ms=None)

    binance.add_snapshot(
        "1000PEPE/USDT",
        mark_price="0.01200",
        index_price="0.01200",
        quote_volume_24h="85000000",
        price_unit="1000",
        qty_unit="1000",
        qty_step="1",
        min_qty="1",
        price_tick="0.00001",
    )
    binance.set_predicted_funding("1000PEPE/USDT", "0.0004", next_8h, 8)
    binance.set_recent_funding("1000PEPE/USDT", [("0.0003", now - 3 * 3_600_000)])
    binance.set_order_book(
        "1000PEPE/USDT",
        bids=[("0.01199", "800000"), ("0.01198", "1200000")],
        asks=[("0.01201", "800000"), ("0.01202", "1200000")],
    )

    gate.add_snapshot(
        "PEPE/USDT",
        mark_price="0.00001205",
        index_price="0.00001202",
        quote_volume_24h="24000000",
        price_unit="1",
        qty_unit="1000000",  # 1 张 = 1,000,000 PEPE ≈ $12.05，兼容 1kU ($100/腿) 与 10kU 档位
        qty_step="1",
        min_qty="1",
        price_tick="0.00000001",
        maker_bps="1.5",
        taker_bps="5",
    )
    gate.set_predicted_funding("PEPE/USDT", "0.0008", next_1h, 1)
    gate.set_recent_funding(
        "PEPE/USDT",
        [("0.0004", now - i * 3_600_000) for i in range(1, 9)],
    )
    gate.set_order_book(
        "PEPE/USDT",
        bids=[("0.00001204", "1200"), ("0.00001203", "2000")],
        asks=[("0.00001206", "1200"), ("0.00001207", "2000")],
    )

    okx.add_snapshot(
        "FAKE/USDT",
        mark_price="1.40",
        index_price="1.40",
        quote_volume_24h="5000000",
        price_unit="1",
        qty_unit="10",
        qty_step="1",
        min_qty="1",
    )
    okx.set_predicted_funding("FAKE/USDT", "0.0050", next_8h, 8)
    bitget.add_snapshot(
        "FAKE/USDT",
        mark_price="1.00",
        index_price="1.00",
        quote_volume_24h="5000000",
        price_unit="1",
        qty_unit="1",
        qty_step="1",
        min_qty="1",
    )
    bitget.set_predicted_funding("FAKE/USDT", "0.0001", next_8h, 8)

    okx.add_snapshot(
        "REV/USDT",
        mark_price="10.00",
        index_price="10.00",
        quote_volume_24h="6000000",
        price_unit="1",
        qty_unit="1",
        qty_step="1",
        min_qty="1",
    )
    okx.set_predicted_funding("REV/USDT", "0.0040", next_8h, 8)
    okx.set_recent_funding("REV/USDT", [("0.0025", now - 2 * 3_600_000)])
    okx.set_order_book("REV/USDT", bids=[("9.95", "2000")], asks=[("9.96", "2000")])

    bitget.add_snapshot(
        "REV/USDT",
        mark_price="10.02",
        index_price="10.01",
        quote_volume_24h="6000000",
        price_unit="1",
        qty_unit="1",
        qty_step="1",
        min_qty="1",
    )
    bitget.set_predicted_funding("REV/USDT", "0.0001", next_8h, 8)
    bitget.set_recent_funding("REV/USDT", [("0.0001", now - 2 * 3_600_000)])
    bitget.set_order_book("REV/USDT", bids=[("10.01", "2000")], asks=[("10.02", "2000")])

    return arb_scanner.MockRunner([binance, okx, gate, bitget], timer_interval_ms=200, max_runtime_ms=5000)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Production_v2C: 跨所永续资金费率套利扫描器 (Step 1) 与 Shadow 影子模拟盘 (Step 2)"
    )
    parser.add_argument(
        "--config",
        type=str,
        default=str(PROJECT_ROOT / "configs" / "config_production_v2c.yaml"),
        help="YAML 配置文件路径",
    )
    parser.add_argument(
        "--shadow",
        action="store_true",
        help="启用 Step 2 Shadow 影子模拟持仓闭环（按实时盘口虚拟开平仓并持久化至独立 Redis 命名空间，不发真单）",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="查看独立 Redis 策略命名空间中的 Shadow 账单，并只读巡检四所实盘合约账户金额、持仓模式与账单接口后退出",
    )
    parser.add_argument(
        "--no-accounts",
        action="store_true",
        help="配合 --status 使用：仅打印 Redis Shadow 模拟账单，跳过四所实盘合约账户只读查询",
    )
    parser.add_argument(
        "--reset-shadow",
        action="store_true",
        help="清空 Redis 中当前策略的 shadow 模拟账本数据（不影响底座任何订单/真实仓位 Key）后退出",
    )
    parser.add_argument(
        "--test-notify",
        action="store_true",
        help="同步发送一条 Telegram 通知连通性测试消息（附带当前 Shadow 账本快照）后立即退出",
    )
    parser.add_argument(
        "--redis-url",
        type=str,
        default=None,
        help="可选 Redis 连接地址（默认读取环境变量 REDIS_URL 或 redis://127.0.0.1:6379/）",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="执行单轮（扫描或 Shadow 首轮扫描+建仓）后立即退出",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="使用内置离线沙箱数据运行（无需联网、无需启动 Redis）",
    )
    parser.add_argument(
        "--proxy",
        type=str,
        default=None,
        help="可选 HTTP 代理地址，例如 127.0.0.1:7890（未传时自动读取环境变量）",
    )
    parser.add_argument(
        "--interval-sec",
        type=int,
        default=60,
        help="常驻模式普通时段扫描间隔秒数（默认 60s，整点前 30m 自动加密至 10s）",
    )
    parser.add_argument(
        "--dump-jsonl",
        type=str,
        default=None,
        help="纯扫描模式下可选将每轮命中的拟下单清单追加写入指定 JSONL 文件",
    )
    return parser.parse_args()


def _open_redis_shadow_ledger(config: StrategyConfig, redis_url: str | None) -> StrategyLedger:
    ns = config.strategy_redis_namespace("shadow")
    store = arb_scanner.StrategyRedisStore(ns, redis_url)
    return StrategyLedger(store)


def _clear_shadow_namespace(ledger: StrategyLedger) -> None:
    all_pos = ledger.list_all_positions()
    for p in all_pos:
        ledger.backend.delete(f"leg_audits:{p.position_id}")
        ledger.backend.delete(f"funding_flows:{p.position_id}")
    for sub in (
        StrategyLedger.SUBKEY_PAIRS,
        StrategyLedger.SUBKEY_ACTIVE_IDS,
        StrategyLedger.SUBKEY_COOLDOWNS,
        StrategyLedger.SUBKEY_SEQ,
        StrategyLedger.SUBKEY_SUMMARY,
    ):
        ledger.backend.delete(sub)


_REQUIRED_ENV_VARS: dict[str, tuple[str, ...]] = {
    "binance_futures": ("BINANCE_API_KEY", "BINANCE_API_SECRET"),
    "okx_futures": ("OKX_API_KEY", "OKX_API_SECRET", "OKX_API_PASSPHRASE"),
    "gate_futures": ("GATE_API_KEY", "GATE_API_SECRET"),
    "bitget_futures": ("BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_API_PASSPHRASE"),
}


@dataclass
class _VenueAccountSnapshot:
    venue: str
    status: str  # "PASS" | "SKIP" | "FAIL"
    reason: str = ""
    write_lock_ok: bool = False
    one_way_ok: bool = False
    balance: Optional[arb_scanner.PyPerpAccountBalance] = None
    positions: Optional[list[arb_scanner.PyPerpPosition]] = None
    funding_probe_symbol: str = "BTC/USDT"
    funding_records: Optional[list[arb_scanner.PyFundingIncome]] = None
    errors: list[str] = field(default_factory=list)


def _classify_venue_env(venue: str, environ: dict[str, str] | None = None) -> tuple[str, list[str]]:
    env_map = environ if environ is not None else os.environ
    required = _REQUIRED_ENV_VARS.get(venue, ())
    missing = [k for k in required if not env_map.get(k, "").strip()]
    if not missing:
        return "READY", []
    if len(missing) == len(required):
        return "ALL_MISSING", missing
    return "PARTIAL_MISSING", missing


class _ReadOnlyAccountStatusProbe:
    """仅在 `--status` 下运行一次即退出的 100% 只读实盘合约账户巡检器。"""

    name = "funding_arb_v2c_status_account_probe"

    def __init__(self, target_venues: list[str], lookback_hours: int = 168) -> None:
        self.target_venues = target_venues
        self.lookback_hours = lookback_hours
        self.snapshots: dict[str, _VenueAccountSnapshot] = {}

    def init(self, ctx: arb_scanner.StrategyContext) -> None:
        start_ms = max(0, ctx.now_ms() - self.lookback_hours * 3600 * 1000)

        for venue in self.target_venues:
            errs: list[str] = []
            write_lock_ok = True

            if not ctx.is_live:
                for fn_name, call in (
                    ("prepare_isolated_symbol", lambda v=venue: ctx.prepare_isolated_symbol(v, "BTC/USDT", 2)),
                    ("adjust_isolated_margin", lambda v=venue: ctx.adjust_isolated_margin(v, "BTC/USDT", "1")),
                ):
                    try:
                        call()
                        write_lock_ok = False
                        errs.append(f"安全锁异常: {fn_name} 在 live=False 下未被拦截")
                    except RuntimeError as exc:
                        if "disabled when EngineRunner(live=False)" not in str(exc):
                            write_lock_ok = False
                            errs.append(f"安全锁返回异常错误 ({fn_name}): {exc}")

            one_way_ok = False
            try:
                ctx.verify_one_way_mode(venue)
                one_way_ok = True
            except Exception as exc:  # noqa: BLE001
                errs.append(f"持仓模式核验未通过: {exc}")

            bal: Optional[arb_scanner.PyPerpAccountBalance] = None
            try:
                bal = ctx.perp_account_balance(venue)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"余额查询失败: {exc}")

            positions: Optional[list[arb_scanner.PyPerpPosition]] = None
            try:
                positions = ctx.perp_positions(venue)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"持仓查询失败: {exc}")

            probe_sym = positions[0].symbol if positions else "BTC/USDT"
            funding_records: Optional[list[arb_scanner.PyFundingIncome]] = None
            try:
                funding_records = ctx.funding_income(venue, probe_sym, start_ms=start_ms)
            except Exception as exc:  # noqa: BLE001
                errs.append(f"资金费账单查询失败({probe_sym}): {exc}")

            self.snapshots[venue] = _VenueAccountSnapshot(
                venue=venue,
                status="PASS" if not errs else "FAIL",
                write_lock_ok=write_lock_ok,
                one_way_ok=one_way_ok,
                balance=bal,
                positions=positions,
                funding_probe_symbol=probe_sym,
                funding_records=funding_records,
                errors=errs,
            )

        ctx.request_stop()


def format_live_perp_accounts_report(
    config: StrategyConfig,
    *,
    proxy: str | None = None,
    runner_override: object | None = None,
    environ: dict[str, str] | None = None,
) -> str:
    """只读查询已配置 API Key 的四家永续合约账户真实金额、单向模式、活跃持仓与资金费账单连通性。"""
    lines: list[str] = []
    lines.append("=" * 96)
    lines.append("[Step 4 四所实盘合约账户只读巡检面板] (100% 只读查询 | live=False 写锁开启)")

    if not hasattr(arb_scanner, "PyPerpAccountBalance"):
        lines.append("  [提示] 当前虚拟环境的 arb_scanner 扩展尚未编译包含 Step 4 账户接口，请先执行 maturin develop --release")
        lines.append("=" * 96)
        return "\n".join(lines)

    venues: list[str] = []
    for raw_v in config.enabled_venues:
        norm_v = arb_scanner.normalize_perp_venue(raw_v)
        if norm_v not in venues:
            venues.append(norm_v)

    ordered: dict[str, _VenueAccountSnapshot] = {}
    ready_venues: list[str] = []

    if runner_override is not None:
        ready_venues = list(venues)
    else:
        for venue in venues:
            env_state, missing = _classify_venue_env(venue, environ=environ)
            if env_state == "ALL_MISSING":
                ordered[venue] = _VenueAccountSnapshot(
                    venue=venue,
                    status="SKIP",
                    reason=f"未配置 API Key ({', '.join(missing)})",
                )
            elif env_state == "PARTIAL_MISSING":
                ordered[venue] = _VenueAccountSnapshot(
                    venue=venue,
                    status="FAIL",
                    errors=[f"环境变量缺失 ({', '.join(missing)})"],
                )
            else:
                ready_venues.append(venue)

    if ready_venues:
        probe = _ReadOnlyAccountStatusProbe(ready_venues)
        if runner_override is not None:
            runner_override.run(probe)  # type: ignore[attr-defined]
        else:
            cfgs = [arb_scanner.VenueConfig(v, symbols=[]) for v in ready_venues]
            runner = arb_scanner.EngineRunner(
                cfgs,
                live=False,
                proxy=proxy,
                report_interval_secs=0,
                funding_interval_secs=0,
                timer_interval_ms=None,
            )
            runner.run(probe)
        ordered.update(probe.snapshots)

    total_equity = Decimal("0")
    total_wallet = Decimal("0")
    total_avail = Decimal("0")
    total_upnl = Decimal("0")
    total_positions = 0
    queried_count = 0
    passed_count = skipped_count = failed_count = 0

    lines.append("-" * 96)
    for venue in venues:
        snap = ordered[venue]
        disp = display_exchange_name(venue)
        if snap.status == "SKIP":
            skipped_count += 1
            lines.append(f"  [SKIP] {disp:<12} ({venue}) | {snap.reason}")
            continue

        if snap.status == "PASS":
            passed_count += 1
        else:
            failed_count += 1

        mode_txt = "单向合规" if snap.one_way_ok else "模式需调整"
        if snap.balance is not None:
            b = snap.balance
            eq = Decimal(b.total_equity_usdt_str)
            wal = Decimal(b.wallet_balance_usdt_str)
            av = Decimal(b.available_usdt_str)
            up = Decimal(b.unrealized_pnl_usdt_str)
            queried_count += 1
            total_equity += eq
            total_wallet += wal
            total_avail += av
            total_upnl += up
            bal_txt = (
                f"总净值=${eq:.4f} | 钱包=${wal:.4f} | 可用=${av:.4f} | 浮盈亏=${up:+.4f} USDT"
            )
        else:
            bal_txt = "金额=查询失败"

        if snap.positions is not None:
            total_positions += len(snap.positions)
            pos_txt = f"实盘持仓={len(snap.positions)} 笔"
        else:
            pos_txt = "实盘持仓=查询失败"

        if snap.funding_records is not None:
            fsum = sum((Decimal(r.income_str) for r in snap.funding_records), Decimal("0"))
            bill_txt = f"7d账单({snap.funding_probe_symbol})={len(snap.funding_records)}笔(${fsum:+.4f})"
        else:
            bill_txt = f"7d账单({snap.funding_probe_symbol})=失败"

        lines.append(
            f"  [{snap.status}] {disp:<12} | {bal_txt} | {mode_txt} | {pos_txt} | {bill_txt}"
        )
        for err in snap.errors:
            lines.append(f"         !! {err}")
        if snap.positions:
            for pos in snap.positions:
                lev = f"{pos.leverage_str}x" if pos.leverage_str is not None else "-"
                iso = f"${Decimal(pos.isolated_margin_usdt_str):.4f}" if pos.isolated_margin_usdt_str is not None else "-"
                liq = pos.liquidation_price_str or "-"
                mr = f"{Decimal(pos.margin_ratio_str) * Decimal('100'):.2f}%" if pos.margin_ratio_str is not None else "-"
                lines.append(
                    f"         -> {pos.symbol:<14} 净数量={pos.net_qty_str} | 均价={pos.entry_price_str} "
                    f"| 标记价={pos.mark_price_str} | 浮盈亏=${Decimal(pos.unrealized_pnl_usdt_str):+.4f} "
                    f"| 模式={pos.margin_mode}({lev}) | 逐仓本金={iso} | 强平价={liq} | 风险度={mr}"
                )

    lines.append("-" * 96)
    if queried_count > 0:
        lines.append(
            f"四所实盘账户合计 ({queried_count}/{len(venues)} 所已接入): "
            f"总净值 = ${total_equity:.4f} USDT | 钱包总额 = ${total_wallet:.4f} USDT | "
            f"可用总额 = ${total_avail:.4f} USDT | 总浮盈亏 = ${total_upnl:+.4f} USDT | "
            f"实盘活跃持仓 = {total_positions} 笔"
        )
    lines.append(f"账户自检汇总: {passed_count} 通过 | {skipped_count} 未配Key跳过 | {failed_count} 需关注")
    lines.append("=" * 96)
    return "\n".join(lines)


def main() -> None:
    inject_dotenv_into_environ(PROJECT_ROOT / ".env")
    args = parse_args()
    cfg_path = Path(args.config)
    config: StrategyConfig = load_strategy_config(cfg_path) if cfg_path.exists() else StrategyConfig()

    if args.test_notify:
        probe_notif_cfg = replace(config.notifications, enabled=True)
        print(f"[Notifier 自检] {describe_rust_telegram_status(probe_notif_cfg, proxy=args.proxy)}")
        ledger_opt: StrategyLedger | None = None
        try:
            ledger_opt = _open_redis_shadow_ledger(config, args.redis_url)
        except Exception as exc:  # noqa: BLE001
            print(f"[Notifier 自检] Redis Shadow 账本未连接（仅测试 Rust TelegramChannel）: {exc}")
        ok, detail = send_test_notification_via_rust(
            config,
            proxy=args.proxy,
            ledger=ledger_opt,
        )
        if ok:
            print(f"[Notifier 自检] PASS — Rust TelegramChannel 发送成功 ({detail})，请在客户端查收！")
            return
        print(f"[Notifier 自检] FAIL — 发送失败: {detail}", file=sys.stderr)
        sys.exit(1)

    if args.reset_shadow:
        ledger = _open_redis_shadow_ledger(config, args.redis_url)
        _clear_shadow_namespace(ledger)
        print(f"已清空策略私有模拟账本命名空间: {ledger.namespace}")
        return

    if args.status:
        ledger = _open_redis_shadow_ledger(config, args.redis_url)
        print(format_shadow_status_report(ledger, config))
        if not args.no_accounts:
            print()
            print(format_live_perp_accounts_report(config, proxy=args.proxy))
        return

    if args.shadow:
        if args.mock:
            backend = InMemoryStrategyStore(config.strategy_redis_namespace("shadow"))
        else:
            backend = arb_scanner.StrategyRedisStore(
                config.strategy_redis_namespace("shadow"), args.redis_url
            )
            print(
                f"[Notifier 状态] {describe_rust_telegram_status(config.notifications, proxy=args.proxy)}",
                flush=True,
            )
        ledger = StrategyLedger(backend)
        strategy: object = FundingArbShadowStrategy(
            config,
            ledger,
            once=args.once,
            normal_scan_sec=args.interval_sec,
        )
    else:
        strategy = FundingArbScannerStrategy(
            config,
            once=args.once,
            normal_interval_sec=args.interval_sec,
            dump_jsonl_path=args.dump_jsonl,
        )

    if args.mock:
        runner = build_demo_mock_runner()
        runner.run(strategy)
        return

    venues = [arb_scanner.VenueConfig(v, symbols=[]) for v in config.enabled_venues]
    runner = arb_scanner.EngineRunner(
        venues,
        live=False,
        redis_url=args.redis_url,
        proxy=args.proxy,
        report_interval_secs=0,
        funding_interval_secs=0,
        timer_interval_ms=1000,
        enable_notifications=bool(args.shadow and config.notifications.enabled),
    )
    runner.run(strategy)


if __name__ == "__main__":
    main()
