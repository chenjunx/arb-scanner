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
from strategies.funding_arb_v2c.scanner import FundingArbScannerStrategy  # noqa: E402


def build_demo_mock_runner() -> arb_scanner.MockRunner:
    """构建离线演示沙箱：包含 1 对命中全部 G1~G7 的异周期乘数合约 (Gate PEPE_USDT 1h vs Binance 1000PEPEUSDT 8h)，
    以及若干被 G1 同名异币指数偏差、G5 逆风基差拦截的对照合约。
    """
    now = arb_scanner.now_ms()
    next_1h = ((now // 3_600_000) + 1) * 3_600_000
    # 确保在 2.5h 窗口内：设下次 8h 结算在 1.5 小时后
    next_8h = now + 90 * 60_000

    binance = arb_scanner.MockVenueConfig("binanceusdm", tick_interval_ms=None)
    gate = arb_scanner.MockVenueConfig("gate", tick_interval_ms=None)
    okx = arb_scanner.MockVenueConfig("okx", tick_interval_ms=None)
    bitget = arb_scanner.MockVenueConfig("bitget", tick_interval_ms=None)

    # 1) 命中案例: PEPE — Gate (1h 周期, 单次 +0.08% => 折8h +0.64%) 空 vs Binance 1000PEPE (8h 周期, +0.04%) 多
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
        qty_unit="10000000",  # 1 张 = 10,000,000 PEPE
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
    # 1 张 = 1e7 PEPE ≈ $120.5, 100 张 ≈ $12,050 (> 5 * $1,000)
    gate.set_order_book(
        "PEPE/USDT",
        bids=[("0.00001204", "120"), ("0.00001203", "200")],
        asks=[("0.00001206", "120"), ("0.00001207", "200")],
    )

    # 2) 对照拦截案例 A: FAKE — 两所同名异币，现货指数价差 40% (> 1.5% 被 G1 拦截)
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

    # 3) 对照拦截案例 B: REV — 费率达标但空头价低于多头价（逆风基差被 G5 拦截，进入观察名单）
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
        description="Production_v2C Step 1: 跨所永续资金费率套利全市场只读信号扫描器（暂不下单）"
    )
    parser.add_argument(
        "--config",
        type=str,
        default=str(PROJECT_ROOT / "configs" / "config_production_v2c.yaml"),
        help="YAML 配置文件路径",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="执行单次全市场扫描打印结果后立即退出",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="使用内置离线沙箱数据运行（无需联网）",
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
        help="可选将每轮扫描命中的拟下单清单追加写入指定 JSONL 文件",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg_path = Path(args.config)
    config: StrategyConfig = load_strategy_config(cfg_path) if cfg_path.exists() else StrategyConfig()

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
        proxy=args.proxy,
        report_interval_secs=0,
        funding_interval_secs=0,
        timer_interval_ms=1000,
    )
    runner.run(strategy)


if __name__ == "__main__":
    main()
