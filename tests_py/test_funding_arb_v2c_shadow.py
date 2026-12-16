from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

import arb_scanner
from strategies.funding_arb_v2c.config import load_strategy_config
from strategies.funding_arb_v2c.execution import ShadowDriver
from strategies.funding_arb_v2c.gates import HOUR_MS
from strategies.funding_arb_v2c.guardian import (
    accrue_shadow_funding_for_position,
    evaluate_position_exit,
)
from strategies.funding_arb_v2c.ledger import InMemoryStrategyStore, StrategyLedger
from strategies.funding_arb_v2c.strategy import (
    FundingArbShadowStrategy,
    format_shadow_status_report,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_YAML = PROJECT_ROOT / "configs" / "config_production_v2c.yaml"


def _build_pepe_mock_venues(
    now_ms: int,
    *,
    gate_bid: str = "0.00001206",
    gate_ask: str = "0.00001207",
    binance_bid: str = "0.01199",
    binance_ask: str = "0.01200",
    gate_pred_rate: str = "0.0008",
    binance_pred_rate: str = "0.0003",
    next_settle_offset_min: int = 30,
    extra_gate_recent: list[tuple[str, int]] | None = None,
    extra_binance_recent: list[tuple[str, int]] | None = None,
) -> list[arb_scanner.MockVenueConfig]:
    next_1h = now_ms + next_settle_offset_min * 60_000
    next_8h = now_ms + 90 * 60_000

    binance = arb_scanner.MockVenueConfig("binanceusdm", tick_interval_ms=None)
    okx = arb_scanner.MockVenueConfig("okx", tick_interval_ms=None)
    gate = arb_scanner.MockVenueConfig("gate", tick_interval_ms=None)
    bitget = arb_scanner.MockVenueConfig("bitget", tick_interval_ms=None)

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
    binance.set_predicted_funding("1000PEPE/USDT", binance_pred_rate, next_8h, 8)
    b_hist = [("0.0002", now_ms - 2 * HOUR_MS)]
    if extra_binance_recent:
        b_hist.extend(extra_binance_recent)
    binance.set_recent_funding("1000PEPE/USDT", b_hist)
    binance.set_order_book(
        "1000PEPE/USDT",
        bids=[(binance_bid, "900000")],
        asks=[(binance_ask, "900000")],
    )

    gate.add_snapshot(
        "PEPE/USDT",
        mark_price="0.00001205",
        index_price="0.00001202",
        quote_volume_24h="20000000",
        price_unit="1",
        qty_unit="1000000",
        qty_step="1",
        min_qty="1",
        maker_bps="1.5",
        taker_bps="5",
    )
    gate.set_predicted_funding("PEPE/USDT", gate_pred_rate, next_1h, 1)
    g_hist = [("0.0005", now_ms - i * HOUR_MS) for i in range(1, 9)]
    if extra_gate_recent:
        g_hist.extend(extra_gate_recent)
    gate.set_recent_funding("PEPE/USDT", g_hist)
    gate.set_order_book(
        "PEPE/USDT",
        bids=[(gate_bid, "1000")],
        asks=[(gate_ask, "1000")],
    )
    return [binance, okx, gate, bitget]


def test_redis_namespace_guard_enforces_physical_isolation():
    # 无论是 Rust StrategyRedisStore 还是内存沙箱，均禁止使用底座 orders/positions 前缀
    for forbidden in ("arb_scanner:orders", "arb_scanner:positions", "arb_scanner:funding_cursor", "arb_scanner:strategy:"):
        with pytest.raises(ValueError):
            InMemoryStrategyStore(forbidden)
        with pytest.raises(ValueError):
            arb_scanner.StrategyRedisStore(forbidden, "redis://127.0.0.1:6379/")


def test_shadow_open_restart_dedup_funding_accrual_and_spread_tp_close():
    cfg = load_strategy_config(DEFAULT_YAML)
    backend = InMemoryStrategyStore(cfg.strategy_redis_namespace("shadow"))
    ledger = StrategyLedger(backend)
    t0 = arb_scanner.now_ms()

    # 1. 首轮运行：扫描命中 PEPE 并完成 Shadow 虚拟建仓，且绝不发任何真实订单
    real_orders_count: list[int] = []

    class OpenAuditStrategy(FundingArbShadowStrategy):
        def on_stop(self, ctx):
            real_orders_count.append(len(ctx.all_orders(strategy_only=False)))

    s1 = OpenAuditStrategy(cfg, ledger, once=True)
    arb_scanner.MockRunner(_build_pepe_mock_venues(t0), max_runtime_ms=3000).run(s1)

    assert real_orders_count == [0]
    active = ledger.list_active_positions()
    assert len(active) == 1
    pos = active[0]
    assert pos.canonical_coin == "PEPE"
    assert pos.status == "ACTIVE"
    assert len(ledger.list_leg_audits(pos.position_id)) == 2

    # 2. 模拟进程重启恢复：同一 ledger 下再次运行，应从 active_ids 恢复持仓，并通过 G3 拦截重复开仓
    s2 = FundingArbShadowStrategy(cfg, ledger, once=True)
    arb_scanner.MockRunner(_build_pepe_mock_venues(t0), max_runtime_ms=3000).run(s2)
    assert len(ledger.list_active_positions()) == 1
    assert s2.opened_positions == []

    # 3. 模拟持仓满 9 小时：期间结算了正租金，且跨所顺风基差闭合 (Gate 价格回落至 <= Binance，价差收敛 >= +0.35%)
    pos = ledger.get_position(pos.position_id)
    assert pos is not None
    # 将开仓时间回拨 9 小时模拟持仓时长
    pos.entry_time_ms = t0 - 9 * HOUR_MS
    pos.last_settled_ts_short_ms = pos.entry_time_ms
    pos.last_settled_ts_long_ms = pos.entry_time_ms
    ledger.save_position(pos)

    # Gate (空头) 在 t0 - 30m 结算 +0.12% (收租)，Binance (多头) 在 t0 - 30m 结算 +0.02% (付租) => 净收 +0.10%
    # 同时盘口价差闭合：Gate 回落到 0.00001199 / 0.00001200，Binance 升到 0.01202 / 0.01203
    venues_tp = _build_pepe_mock_venues(
        t0,
        gate_bid="0.00001199",
        gate_ask="0.00001200",
        binance_bid="0.01202",
        binance_ask="0.01203",
        extra_gate_recent=[("0.0012", t0 - 10 * 60_000)],
        extra_binance_recent=[("0.0002", t0 - 10 * 60_000)],
    )

    class CheckTpRunner:
        name = "test_tp_runner"

        def init(self, ctx):
            loaded = ledger.list_active_positions()[0]
            flows_first = accrue_shadow_funding_for_position(ctx, loaded, ledger, t0)
            # 幂等性校验：同一时间点再调一次不会重复记账
            flows_second = accrue_shadow_funding_for_position(ctx, loaded, ledger, t0)
            assert len(flows_first) >= 2
            assert flows_second == []
            assert loaded.realized_funding_usd > Decimal("0")

            decision = evaluate_position_exit(ctx, loaded, ledger, cfg, t0)
            assert decision.should_exit is True
            assert decision.reason == "spread_tp"

            driver = ShadowDriver(cfg, ledger)
            closed = driver.close_pair(
                ctx,
                loaded,
                decision.reason,
                t0,
                force_double_taker=decision.force_double_taker,
                books=decision.books,
            )
            assert closed is not None
            ctx.request_stop()

    arb_scanner.MockRunner(venues_tp, max_runtime_ms=3000).run(CheckTpRunner())

    assert ledger.list_active_positions() == []
    closed_pos = ledger.get_position(pos.position_id)
    assert closed_pos is not None
    assert closed_pos.status == "CLOSED"
    assert closed_pos.exit_reason == "spread_tp"
    assert len(ledger.list_leg_audits(pos.position_id)) == 4
    # 三维精确归因恒等式校验：净盈亏 == 租金 + 价差 - 四笔手续费 > 0
    assert closed_pos.net_pnl_usd == (
        closed_pos.realized_funding_usd + closed_pos.realized_price_pnl_usd - closed_pos.realized_fee_usd
    )
    assert closed_pos.net_pnl_usd > Decimal("0")

    report_txt = format_shadow_status_report(ledger, cfg, t0)
    assert "spread_tp" in report_txt
    assert "PEPE" in report_txt


def test_p2_emergency_stop_loss_ignores_min_hold_and_sets_cooldown():
    cfg = load_strategy_config(DEFAULT_YAML)
    ledger = StrategyLedger(InMemoryStrategyStore(cfg.strategy_redis_namespace("shadow")))
    t0 = arb_scanner.now_ms()

    s1 = FundingArbShadowStrategy(cfg, ledger, once=True)
    arb_scanner.MockRunner(_build_pepe_mock_venues(t0), max_runtime_ms=3000).run(s1)
    pos = ledger.list_active_positions()[0]

    # 仅持仓 0.5h (< 8h min_hold)，但空头所单边暴涨 5% 触发 P2 (-3.5% 跨所脱锚止损)
    pos.entry_time_ms = t0 - 30 * 60_000
    ledger.save_position(pos)

    venues_sl = _build_pepe_mock_venues(
        t0,
        gate_bid="0.00001265",
        gate_ask="0.00001268",
        binance_bid="0.01199",
        binance_ask="0.01200",
    )

    class CheckSlRunner:
        name = "test_sl_runner"

        def init(self, ctx):
            loaded = ledger.list_active_positions()[0]
            decision = evaluate_position_exit(ctx, loaded, ledger, cfg, t0)
            assert decision.should_exit is True
            assert decision.reason == "emergency_sl"
            assert decision.force_double_taker is True

            driver = ShadowDriver(cfg, ledger)
            driver.close_pair(
                ctx,
                loaded,
                decision.reason,
                t0,
                force_double_taker=decision.force_double_taker,
                books=decision.books,
            )
            ctx.request_stop()

    arb_scanner.MockRunner(venues_sl, max_runtime_ms=3000).run(CheckSlRunner())
    assert ledger.list_active_positions() == []
    assert "PEPE" in ledger.active_cooldown_coins(t0)


def test_p4_pre_settlement_inversion_and_max_hold_exit():
    cfg = load_strategy_config(DEFAULT_YAML)
    ledger = StrategyLedger(InMemoryStrategyStore(cfg.strategy_redis_namespace("shadow")))
    t0 = arb_scanner.now_ms()

    s1 = FundingArbShadowStrategy(cfg, ledger, once=True)
    arb_scanner.MockRunner(_build_pepe_mock_venues(t0), max_runtime_ms=3000).run(s1)
    pos = ledger.list_active_positions()[0]

    # 持仓满 10h，距下次结算仅 10m (<= 15m)，且空头 Gate 预测费率翻负 (-0.05%/1h => -0.40%/8h) 明显倒挂
    pos.entry_time_ms = t0 - 10 * HOUR_MS
    ledger.save_position(pos)

    venues_invert = _build_pepe_mock_venues(
        t0,
        gate_pred_rate="-0.0005",
        binance_pred_rate="0.0002",
        next_settle_offset_min=10,
    )

    class CheckPreSettleRunner:
        name = "test_presettle_runner"

        def init(self, ctx):
            loaded = ledger.list_active_positions()[0]
            decision = evaluate_position_exit(ctx, loaded, ledger, cfg, t0)
            assert decision.should_exit is True
            assert decision.reason == "fr_pre_settle"

            # 再测试满 73h (> 72h max_hold) 到期轮换
            loaded.entry_time_ms = t0 - 73 * HOUR_MS
            decision_max = evaluate_position_exit(ctx, loaded, ledger, cfg, t0)
            assert decision_max.should_exit is True
            assert decision_max.reason == "max_hold"
            ctx.request_stop()

    arb_scanner.MockRunner(venues_invert, max_runtime_ms=3000).run(CheckPreSettleRunner())
