from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import arb_scanner  # noqa: E402
from strategies.funding_arb_v2c.config import (  # noqa: E402
    StrategyConfig,
    load_strategy_config,
)
from strategies.funding_arb_v2c.ledger import (  # noqa: E402
    InMemoryStrategyStore,
    StrategyLedger,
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
        help="查看独立 Redis 策略命名空间中的当前 Shadow 活跃持仓、历史平仓与三维归因账单后立即退出",
    )
    parser.add_argument(
        "--reset-shadow",
        action="store_true",
        help="清空 Redis 中当前策略的 shadow 模拟账本数据（不影响底座任何订单/真实仓位 Key）后退出",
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


def main() -> None:
    args = parse_args()
    cfg_path = Path(args.config)
    config: StrategyConfig = load_strategy_config(cfg_path) if cfg_path.exists() else StrategyConfig()

    if args.reset_shadow:
        ledger = _open_redis_shadow_ledger(config, args.redis_url)
        _clear_shadow_namespace(ledger)
        print(f"已清空策略私有模拟账本命名空间: {ledger.namespace}")
        return

    if args.status:
        ledger = _open_redis_shadow_ledger(config, args.redis_url)
        print(format_shadow_status_report(ledger, config))
        return

    if args.shadow:
        if args.mock:
            backend = InMemoryStrategyStore(config.strategy_redis_namespace("shadow"))
        else:
            backend = arb_scanner.StrategyRedisStore(
                config.strategy_redis_namespace("shadow"), args.redis_url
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
    )
    runner.run(strategy)


if __name__ == "__main__":
    main()
