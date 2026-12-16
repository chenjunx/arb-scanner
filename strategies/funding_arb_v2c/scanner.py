from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from .config import StrategyConfig, display_exchange_name
from .contracts import native_qty_unit_label
from .gates import ArbitrageCandidate, ScanReport, run_full_market_scan


def _fmt_price(val: Decimal) -> str:
    if val >= Decimal("100"):
        return f"{val:.4f}"
    if val >= Decimal("1"):
        return f"{val:.6f}"
    return f"{val:.8f}".rstrip("0").rstrip(".")


def should_use_fast_scan_interval(now_ms: int) -> bool:
    """规格书第 5 节：普通时段每 60 秒扫一次，在整点结算前 30 分钟内自动加密至每 10 秒扫一次。"""
    minute_in_hour = (now_ms // 60_000) % 60
    return minute_in_hour >= 30


def format_scan_report(report: ScanReport, config: StrategyConfig) -> str:
    dt_utc = datetime.fromtimestamp(report.scan_ts_ms / 1000.0, tz=timezone.utc)
    dt_local = dt_utc.astimezone()
    st = report.stats

    lines: list[str] = []
    lines.append("=" * 96)
    lines.append(
        f"[Step 1 Dry-Run 信号扫描] {config.strategy_id} | "
        f"UTC {dt_utc:%Y-%m-%d %H:%M:%S} (Local {dt_local:%H:%M:%S}) | 耗时 {report.elapsed_ms} ms"
    )
    lines.append(
        f"资金预算: 总本金=${config.capital.total_capital_usd:,.0f} | 最大槽位={config.capital.max_positions} | "
        f"单槽双边=${config.capital.slot_total_usd:,.0f} | 单腿下单额 S_leg=${config.capital.single_leg_usd:,.0f} | "
        f"成本口径={config.execution.execution_style}"
    )
    lines.append("-" * 96)

    venue_parts: list[str] = []
    for v in config.enabled_venues:
        disp = display_exchange_name(v)
        if v in st.venue_errors:
            venue_parts.append(f"{disp}: 拉取失败({st.venue_errors[v]})")
        else:
            tot = st.venue_contract_counts.get(v, 0)
            trd = st.venue_trading_counts.get(v, 0)
            fr_cnt = st.venue_funding_counts.get(v, 0)
            venue_parts.append(f"{disp}: 合约={trd}/{tot}, 费率={fr_cnt}")
    lines.append("四所快照: " + " | ".join(venue_parts))

    lines.append(
        f"漏斗统计: 跨所同币={st.cross_venue_coins} | 候选配对={st.total_directed_pairs} "
        f"-> [G1合规/状态 -{st.rejected_g1_blacklist_or_status}] "
        f"-> [G1指数偏差>1.5% -{st.rejected_g1_index_price}] "
        f"-> [G2成交额 -{st.rejected_g2_macro_qvol}] "
        f"-> [G3已持仓/冷却 -{st.rejected_g3_active_or_cooldown}] "
        f"-> [G4当期费率 -{st.rejected_g4_t0_fr}] "
        f"-> [G7结算窗口 -{st.rejected_g7_window}] "
        f"=> 粗筛通过={st.passed_coarse_stage}"
    )
    lines.append(
        f"精筛统计: 粗筛={st.passed_coarse_stage} "
        f"-> [G4前8h确认 -{st.rejected_g4_prev_confirm}] "
        f"-> [盘口异常 -{st.rejected_orderbook_error}] "
        f"-> [G2前10档深度 -{st.rejected_g2_micro_depth}] "
        f"-> [G5顺风基差 -{st.rejected_g5_spread}] "
        f"-> [等币量凑整 -{st.rejected_lot_matching}] "
        f"-> [G6成本1.25x -{st.rejected_g6_cost_coverage}] "
        f"=> 达标币种={st.passed_unique_coins} (本轮拟录取槽位={st.selected_slots}/{config.capital.max_positions})"
    )
    lines.append("-" * 96)

    if not report.selected_candidates:
        lines.append("本轮结论: 当前时刻暂无同时满足 G1~G7 全部 7 道门卫的套利合约（暂不下单）。")
    else:
        lines.append(f"本轮拟下单套利合约清单（共 {len(report.selected_candidates)} 对，仅扫描展示、不发真实订单）：")
        for idx, c in enumerate(report.selected_candidates, start=1):
            lines.extend(_format_candidate_block(idx, c, config))

        if report.overflow_candidates:
            overflow_names = ", ".join(
                f"{c.canonical_coin}({display_exchange_name(c.short_leg.venue)}->{display_exchange_name(c.long_leg.venue)} score={c.net_edge_score_pct:+.3f}%)"
                for c in report.overflow_candidates
            )
            lines.append(f"  [候补溢出信号 (因满 {config.capital.max_positions} 槽位未录取)]: {overflow_names}")

    if report.near_misses:
        lines.append("-" * 96)
        lines.append("高费率观察名单（已过 G1 指数校验与 G2 成交额，展示未进场原因供核对）：")
        for nm in report.near_misses:
            lines.append(
                f"  • {nm.canonical_coin:<10} | 空 {nm.short_venue}({nm.short_native_symbol}) / "
                f"多 {nm.long_venue}({nm.long_native_symbol}) | "
                f"ΔFR_t0={nm.delta_fr_t0_8h_pct:+.3f}%/8h | 拦截于 [{nm.failed_gate}]: {nm.detail}"
            )

    lines.append("=" * 96)
    return "\n".join(lines)


def _format_candidate_block(slot_idx: int, c: ArbitrageCandidate, config: StrategyConfig) -> list[str]:
    s_disp = display_exchange_name(c.short_leg.venue)
    l_disp = display_exchange_name(c.long_leg.venue)
    s_unit = native_qty_unit_label(c.short_leg.venue, c.short_leg.raw_base)
    l_unit = native_qty_unit_label(c.long_leg.venue, c.long_leg.raw_base)
    plan = c.order_plan
    maker_role_s = "MAKER挂单腿" if c.thin_leg == "short" else "TAKER对冲腿"
    maker_role_l = "MAKER挂单腿" if c.thin_leg == "long" else "TAKER对冲腿"

    return [
        f"  [{slot_idx}] {c.canonical_coin} | Net_Edge_Score = {c.net_edge_score_pct:+.4f}% "
        f"(Gross={c.gross_edge_pct:+.4f}% vs {config.gates.cost_coverage_mult}x*Cost={config.gates.cost_coverage_mult * c.active_cost_4leg_pct:.4f}%)",
        f"      • 方向配对 : 空(SHORT) {s_disp} [{c.short_leg.native_symbol}]  <==>  多(LONG) {l_disp} [{c.long_leg.native_symbol}]",
        f"      • 指数锚定 : Idx_S={_fmt_price(c.short_leg.index_price_coin)} vs Idx_L={_fmt_price(c.long_leg.index_price_coin)} "
        f"(单币指数偏差={c.index_diff_pct:.3f}% <= {config.liquidity.max_index_price_diff_pct:.2f}%)",
        f"      • 费率与窗口: 空 {c.short_pred.raw_rate_pct:+.4f}%/{c.short_pred.interval_hours}h (折8h={c.short_fr_8h_pct:+.3f}%) | "
        f"多 {c.long_pred.raw_rate_pct:+.4f}%/{c.long_pred.interval_hours}h (折8h={c.long_fr_8h_pct:+.3f}%) | "
        f"ΔFR_t0={c.delta_fr_t0_8h_pct:+.3f}%, ΔFR_t-1={c.delta_fr_prev_8h_pct:+.3f}% | "
        f"距首笔收租={c.hours_to_next_funding:.2f}h (首笔={c.first_settlement_net_pct:+.3f}%, 2.5h累计={c.window_cum_net_pct:+.3f}%)",
        f"      • 盘口与摩擦: Spread_open={c.spread_open_pct:+.3f}% | Top10深度 S=${c.top10_bid_short_usd:,.0f} / L=${c.top10_ask_long_usd:,.0f} | "
        f"吃单滑点 S={c.slip_taker_short_pct:.3f}% / L={c.slip_taker_long_pct:.3f}% | "
        f"四笔总摩擦: maker_taker={c.cost_4leg_maker_taker_pct:.3f}% / double_taker={c.cost_4leg_double_taker_pct:.3f}%",
        f"      • 拟下空单 : SELL {s_disp:<11} {c.short_leg.native_symbol:<18} 原生数量={plan.qty_short_native} {s_unit} "
        f"(base_qty={plan.qty_short_base}, 底层币={plan.coins_short} {c.canonical_coin}, 名义≈${plan.notional_short_usd:.2f}, {maker_role_s})",
        f"      • 拟下多单 : BUY  {l_disp:<11} {c.long_leg.native_symbol:<18} 原生数量={plan.qty_long_native} {l_unit} "
        f"(base_qty={plan.qty_long_base}, 底层币={plan.coins_long} {c.canonical_coin}, 名义≈${plan.notional_long_usd:.2f}, {maker_role_l})",
        f"      • 等币核验 : 双腿底层币数误差 = {plan.coin_mismatch_pct:.4f}% (上限 <= {config.liquidity.max_coin_lot_mismatch_pct:.2f}%)",
    ]


def candidate_to_dict(c: ArbitrageCandidate) -> dict[str, Any]:
    return {
        "canonical_coin": c.canonical_coin,
        "short_exchange": display_exchange_name(c.short_leg.venue),
        "short_symbol": c.short_leg.symbol,
        "short_native_symbol": c.short_leg.native_symbol,
        "long_exchange": display_exchange_name(c.long_leg.venue),
        "long_symbol": c.long_leg.symbol,
        "long_native_symbol": c.long_leg.native_symbol,
        "index_diff_pct": str(round(c.index_diff_pct, 4)),
        "delta_fr_t0_8h_pct": str(round(c.delta_fr_t0_8h_pct, 4)),
        "delta_fr_prev_8h_pct": str(round(c.delta_fr_prev_8h_pct, 4)),
        "hours_to_next_funding": str(round(c.hours_to_next_funding, 3)),
        "spread_open_pct": str(round(c.spread_open_pct, 4)),
        "active_cost_4leg_pct": str(round(c.active_cost_4leg_pct, 4)),
        "net_edge_score_pct": str(round(c.net_edge_score_pct, 4)),
        "qty_short_native": str(c.order_plan.qty_short_native),
        "qty_long_native": str(c.order_plan.qty_long_native),
        "qty_short_base": str(c.order_plan.qty_short_base),
        "qty_long_base": str(c.order_plan.qty_long_base),
        "coins_short": str(c.order_plan.coins_short),
        "coins_long": str(c.order_plan.coins_long),
        "coin_mismatch_pct": str(round(c.order_plan.coin_mismatch_pct, 4)),
        "notional_short_usd": str(round(c.order_plan.notional_short_usd, 2)),
        "notional_long_usd": str(round(c.order_plan.notional_long_usd, 2)),
    }


class FundingArbScannerStrategy:
    """Step 1 只读全市场套利信号扫描策略：只输出拟下单合约清单，绝不调用任何下单接口。"""

    def __init__(
        self,
        config: StrategyConfig,
        *,
        once: bool = False,
        normal_interval_sec: int = 60,
        fast_interval_sec: int = 10,
        dump_jsonl_path: str | Path | None = None,
    ) -> None:
        self.config = config
        self.name = f"{config.strategy_id}_scanner"
        self.once = once
        self.normal_interval_ms = max(1, normal_interval_sec) * 1000
        self.fast_interval_ms = max(1, fast_interval_sec) * 1000
        self.dump_jsonl_path = Path(dump_jsonl_path) if dump_jsonl_path else None
        self._last_scan_ms: int = 0
        self.last_report: ScanReport | None = None
        self.scan_count: int = 0

    def init(self, ctx: Any) -> None:
        # 启动即执行首轮全市场扫描，--once 模式下扫完直接通知引擎优雅退出
        self._execute_scan(ctx)
        if self.once:
            ctx.request_stop()

    def on_timer(self, ctx: Any, now_ms: int) -> None:
        if self.once:
            ctx.request_stop()
            return
        interval_ms = (
            self.fast_interval_ms
            if should_use_fast_scan_interval(now_ms)
            else self.normal_interval_ms
        )
        if now_ms - self._last_scan_ms < interval_ms:
            return
        self._execute_scan(ctx)

    def _execute_scan(self, ctx: Any) -> None:
        report = run_full_market_scan(ctx, self.config)
        self.last_report = report
        self.scan_count += 1
        self._last_scan_ms = report.scan_ts_ms

        rendered = format_scan_report(report, self.config)
        print(rendered, flush=True)

        if self.dump_jsonl_path is not None:
            self.dump_jsonl_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "scan_ts_ms": report.scan_ts_ms,
                "elapsed_ms": report.elapsed_ms,
                "selected": [candidate_to_dict(c) for c in report.selected_candidates],
                "overflow": [candidate_to_dict(c) for c in report.overflow_candidates],
            }
            with self.dump_jsonl_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(payload, ensure_ascii=False) + "\n")
