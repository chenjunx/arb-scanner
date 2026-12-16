from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import arb_scanner
from strategies.funding_arb_v2c.config import load_strategy_config
from strategies.funding_arb_v2c.contracts import (
    build_venue_base_set,
    compute_matched_order_contracts,
    is_blacklisted_contract,
    resolve_canonical_coin,
    strip_multiplier_prefix,
)
from strategies.funding_arb_v2c.gates import (
    FundingPrediction,
    evaluate_funding_window_g7,
)
from strategies.funding_arb_v2c.scanner import FundingArbScannerStrategy

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_YAML = PROJECT_ROOT / "configs" / "config_production_v2c.yaml"


def test_config_yaml_loads_and_isolates_redis_namespace():
    cfg = load_strategy_config(DEFAULT_YAML)
    assert cfg.strategy_id == "funding_arb_prod_v2c_smallcap"
    assert cfg.capital.total_capital_usd == Decimal("1000")
    assert cfg.capital.slot_total_usd == Decimal("200")
    assert cfg.capital.single_leg_usd == Decimal("100")
    assert cfg.liquidity.min_24h_qvol_usd == Decimal("500000")
    assert cfg.strategy_redis_namespace("shadow") == "arb_scanner:strategy:funding_arb_prod_v2c_smallcap:shadow"
    assert cfg.strategy_redis_namespace("live") == "arb_scanner:strategy:funding_arb_prod_v2c_smallcap:live"
    assert is_blacklisted_contract("AI", "AI", "gate", cfg.liquidity.static_blacklist_pairs)
    assert is_blacklisted_contract("ALL", "ALL", "binance_futures", cfg.liquidity.static_blacklist_pairs)
    assert not is_blacklisted_contract("PEPE", "1000PEPE", "binanceusdm", cfg.liquidity.static_blacklist_pairs)


def test_multiplier_prefix_and_coexistence_veto():
    assert strip_multiplier_prefix("1000PEPE") == ("PEPE", Decimal("1000"))
    assert strip_multiplier_prefix("1MBABYDOGE") == ("BABYDOGE", Decimal("1000000"))
    assert strip_multiplier_prefix("1000000MOG") == ("MOG", Decimal("1000000"))
    assert strip_multiplier_prefix("1INCH") == ("1INCH", Decimal("1"))

    # 同所不存在 CAT 时正常剥离 1000CAT -> CAT (x1000)
    bases_only_1000 = build_venue_base_set(["BTC", "1000CAT"])
    assert resolve_canonical_coin("1000CAT", bases_only_1000) == ("CAT", Decimal("1000"))

    # 同所共存 1000CAT 与 CAT 时触发共存否决，严禁合并！
    bases_coexist = build_venue_base_set(["BTC", "CAT", "1000CAT"])
    assert resolve_canonical_coin("1000CAT", bases_coexist) == ("1000CAT", Decimal("1"))
    assert resolve_canonical_coin("CAT", bases_coexist) == ("CAT", Decimal("1"))


def test_compute_matched_order_contracts_across_multiplier_and_contract_size():
    # 空头 Gate PEPE_USDT: 1 张 = 10,000,000 PEPE, 步长 1 张; 多头 Binance 1000PEPEUSDT: 1 单位 = 1,000 PEPE, 步长 1
    plan = compute_matched_order_contracts(
        slot_total_usd=Decimal("2000"),
        price_coin_short=Decimal("0.00001204"),
        price_coin_long=Decimal("0.00001200"),
        lot_step_short=Decimal("1"),
        lot_step_long=Decimal("1"),
        min_qty_short=Decimal("1"),
        min_qty_long=Decimal("1"),
        coins_per_native_short=Decimal("10000000"),
        coins_per_native_long=Decimal("1000"),
        contract_size_short=Decimal("10000000"),
        contract_size_long=Decimal("1"),
        min_notional_short=Decimal("5"),
        min_notional_long=Decimal("5"),
        max_coin_mismatch_pct=Decimal("1.0"),
    )
    assert plan is not None
    # target_coins ≈ 2000 / 0.00002404 ≈ 83,194,675 => Gate 向下取 8 张 = 80,000,000 PEPE; Binance 匹配 80,000 个 1000PEPE = 80,000,000 PEPE
    assert plan.qty_short_native == Decimal("8")
    assert plan.qty_short_base == Decimal("80000000")
    assert plan.qty_long_native == Decimal("80000")
    assert plan.qty_long_base == Decimal("80000")
    assert plan.coins_short == Decimal("80000000")
    assert plan.coins_long == Decimal("80000000")
    assert plan.coin_mismatch_pct == Decimal("0")

    # 步长过粗导致双腿币量偏差 > 1% 时应返回 None
    bad = compute_matched_order_contracts(
        slot_total_usd=Decimal("200"),
        price_coin_short=Decimal("100"),
        price_coin_long=Decimal("100"),
        lot_step_short=Decimal("0.6"),
        lot_step_long=Decimal("0.4"),
        min_qty_short=Decimal("0.6"),
        min_qty_long=Decimal("0.4"),
        coins_per_native_short=Decimal("1"),
        coins_per_native_long=Decimal("1"),
        max_coin_mismatch_pct=Decimal("1.0"),
    )
    assert bad is None


def test_g7_cross_interval_funding_window():
    now_ms = 1_700_000_000_000
    # 正例：空头 1h (+0.08%/1h) 在 0.5h/1.5h/2.5h 结算 3 次 (+0.24%)，多头 8h (+0.05%/8h) 在 1.5h 付租 1 次 => 首笔 +0.08% > 0，2.5h 累计 +0.19% > 0
    s_pred = FundingPrediction("PEPE/USDT", Decimal("0.0008"), now_ms + 30 * 60_000, 1)
    l_pred = FundingPrediction("1000PEPE/USDT", Decimal("0.0005"), now_ms + 90 * 60_000, 8)
    ok = evaluate_funding_window_g7(
        now_ms=now_ms,
        short_pred=s_pred,
        long_pred=l_pred,
        max_window_hours=Decimal("2.5"),
    )
    assert ok.passed
    assert ok.first_net_pct == Decimal("0.08")
    assert ok.window_cum_net_pct == Decimal("0.19")

    # 反例 1：空头 8h 还要 5h 才结算，多头 4h 1h 后就要先付 0.05% 租金 => G7 必须拒绝！
    s_late = FundingPrediction("X/USDT", Decimal("0.0040"), now_ms + 5 * 3_600_000, 8)
    l_early = FundingPrediction("X/USDT", Decimal("0.0005"), now_ms + 1 * 3_600_000, 4)
    bad_first = evaluate_funding_window_g7(
        now_ms=now_ms,
        short_pred=s_late,
        long_pred=l_early,
        max_window_hours=Decimal("2.5"),
    )
    assert not bad_first.passed
    assert bad_first.first_net_pct < 0

    # 反例 2：双腿都在 4 小时后结算 (> 2.5h)
    s_far = FundingPrediction("Y/USDT", Decimal("0.0030"), now_ms + 4 * 3_600_000, 8)
    l_far = FundingPrediction("Y/USDT", Decimal("0.0001"), now_ms + 4 * 3_600_000, 8)
    bad_far = evaluate_funding_window_g7(
        now_ms=now_ms,
        short_pred=s_far,
        long_pred=l_far,
        max_window_hours=Decimal("2.5"),
    )
    assert not bad_far.passed


def test_mock_runner_full_funnel_scan_places_zero_orders():
    cfg = load_strategy_config(DEFAULT_YAML)
    now = arb_scanner.now_ms()
    next_1h = now + 30 * 60_000
    next_8h = now + 90 * 60_000

    binance = arb_scanner.MockVenueConfig("binanceusdm", tick_interval_ms=None)
    okx = arb_scanner.MockVenueConfig("okx", tick_interval_ms=None)
    gate = arb_scanner.MockVenueConfig("gate", tick_interval_ms=None)
    bitget = arb_scanner.MockVenueConfig("bitget", tick_interval_ms=None)

    # 1. PEPE: 全 7 道门卫通过
    binance.add_snapshot(
        "1000PEPE/USDT",
        mark_price="0.01200",
        index_price="0.01200",
        quote_volume_24h="50000000",
        price_unit="1000",
        qty_unit="1000",
        qty_step="1",
        min_qty="1",
    )
    binance.set_predicted_funding("1000PEPE/USDT", "0.0003", next_8h, 8)
    binance.set_recent_funding("1000PEPE/USDT", [("0.0002", now - 2 * 3_600_000)])
    binance.set_order_book(
        "1000PEPE/USDT",
        bids=[("0.01199", "900000")],
        asks=[("0.01200", "900000")],
    )

    gate.add_snapshot(
        "PEPE/USDT",
        mark_price="0.00001205",
        index_price="0.00001203",
        quote_volume_24h="20000000",
        price_unit="1",
        qty_unit="1000000",
        qty_step="1",
        min_qty="1",
        maker_bps="1.5",
        taker_bps="5",
    )
    gate.set_predicted_funding("PEPE/USDT", "0.0008", next_1h, 1)
    gate.set_recent_funding(
        "PEPE/USDT",
        [("0.0005", now - i * 3_600_000) for i in range(1, 9)],
    )
    gate.set_order_book(
        "PEPE/USDT",
        bids=[("0.00001204", "1000")],
        asks=[("0.00001206", "1000")],
    )

    # 2. AI: 静态黑名单 (AI, gate) 应被 G1 拦截
    binance.add_snapshot("AI/USDT", mark_price="0.50", index_price="0.50", quote_volume_24h="9000000", qty_step="1", min_qty="1")
    binance.set_predicted_funding("AI/USDT", "0.0001", next_8h, 8)
    gate.add_snapshot("AI/USDT", mark_price="0.51", index_price="0.50", quote_volume_24h="9000000", qty_step="1", min_qty="1")
    gate.set_predicted_funding("AI/USDT", "0.0050", next_8h, 8)

    # 3. DIFF: 指数价相差 5% (> 1.5%) 应被 G1 拦截
    binance.add_snapshot("DIFF/USDT", mark_price="1.00", index_price="1.00", quote_volume_24h="9000000", qty_step="1", min_qty="1")
    binance.set_predicted_funding("DIFF/USDT", "0.0001", next_8h, 8)
    gate.add_snapshot("DIFF/USDT", mark_price="1.05", index_price="1.05", quote_volume_24h="9000000", qty_step="1", min_qty="1")
    gate.set_predicted_funding("DIFF/USDT", "0.0050", next_8h, 8)

    orders_after: list[int] = []

    class AuditWrapper(FundingArbScannerStrategy):
        def on_stop(self, ctx):
            orders_after.append(len(ctx.all_orders(strategy_only=False)))

    strat = AuditWrapper(cfg, once=True)
    runner = arb_scanner.MockRunner([binance, okx, gate, bitget], timer_interval_ms=50, max_runtime_ms=3000)
    runner.run(strat)

    assert strat.scan_count == 1
    assert orders_after == [0]  # 绝对零下单
    rep = strat.last_report
    assert rep is not None
    assert rep.stats.rejected_g1_blacklist_or_status == 1
    assert rep.stats.rejected_g1_index_price == 1
    assert len(rep.selected_candidates) == 1

    cand = rep.selected_candidates[0]
    assert cand.canonical_coin == "PEPE"
    assert cand.short_leg.venue == "gate_futures"
    assert cand.long_leg.venue == "binance_futures"
    assert cand.order_plan.qty_short_native == Decimal("8")
    assert cand.order_plan.qty_long_native == Decimal("8000")
    assert cand.order_plan.coins_short == Decimal("8000000")
    assert cand.order_plan.coins_long == Decimal("8000000")
