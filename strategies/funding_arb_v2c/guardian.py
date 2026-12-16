from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from .config import StrategyConfig
from .execution import simulate_leg_fill_on_book
from .gates import HOUR_MS, FundingPrediction
from .ledger import FundingCashflow, PairPosition, StrategyLedger

HUNDRED = Decimal("100")
ZERO = Decimal("0")


@dataclass(frozen=True)
class ExitDecision:
    should_exit: bool
    reason: str | None = None
    force_double_taker: bool = False
    hours_held: Decimal = ZERO
    single_leg_price_pnl_pct: Decimal = ZERO
    rem_spread_pct: Decimal = ZERO
    est_net_pnl_usd: Decimal = ZERO
    books: tuple[Any, Any] | None = None


def accrue_shadow_funding_for_position(
    ctx: Any,
    pos: PairPosition,
    ledger: StrategyLedger,
    now_ms: int,
    *,
    mark_prices_cache: dict[tuple[str, str], Decimal] | None = None,
) -> list[FundingCashflow]:
    """拉取两所真实已结算历史资金费率，将持仓期间新过期的结算点记入 `{ns}:funding_flows:{position_id}`。
    通过 `last_settled_ts_short_ms` / `last_settled_ts_long_ms` 保证断电重启绝不漏记或重复记账。
    """
    new_flows: list[FundingCashflow] = []

    def _resolve_mark_coin(venue: str, symbol: str, prefix_mult: Decimal, fallback_coin: Decimal) -> Decimal:
        if mark_prices_cache and (venue, symbol) in mark_prices_cache:
            return mark_prices_cache[(venue, symbol)]
        try:
            book = ctx.fetch_order_book(venue, symbol, 5)
            bb = book.best_bid_str
            ba = book.best_ask_str
            if bb and ba:
                return ((Decimal(str(bb[0])) + Decimal(str(ba[0]))) / Decimal("2")) / prefix_mult
        except Exception:
            pass
        return fallback_coin

    # 1. 空头腿结算：正费率 = 空头收钱 (+rate * notional)
    try:
        s_recs = sorted(
            ctx.recent_funding_rates(pos.short_venue, pos.short_symbol, 12),
            key=lambda r: int(r.funding_time_ms),
        )
    except Exception:
        s_recs = []

    s_cursor = max(pos.entry_time_ms, pos.last_settled_ts_short_ms)
    s_new = [r for r in s_recs if s_cursor < int(r.funding_time_ms) <= now_ms]
    if s_new:
        s_mark = _resolve_mark_coin(
            pos.short_venue, pos.short_symbol, pos.short_prefix_mult, pos.entry_price_coin_short
        )
        for rec in s_new:
            rate = Decimal(str(rec.rate_str))
            t_ms = int(rec.funding_time_ms)
            notional = pos.coins_short * s_mark
            cash = rate * notional
            flow = FundingCashflow(
                position_id=pos.position_id,
                leg="SHORT",
                venue=pos.short_venue,
                symbol=pos.short_symbol,
                settlement_time_ms=t_ms,
                recorded_at_ms=now_ms,
                funding_rate=rate,
                mark_price_coin=s_mark,
                coins=pos.coins_short,
                notional_usd=notional,
                cashflow_usd=cash,
                source="SHADOW_SETTLEMENT",
            )
            ledger.append_funding_flow(flow)
            new_flows.append(flow)
            pos.realized_funding_usd += cash
            pos.last_settled_ts_short_ms = max(pos.last_settled_ts_short_ms, t_ms)
            pos.settlement_count += 1

    # 2. 多头腿结算：正费率 = 多头付钱 (-rate * notional)
    try:
        l_recs = sorted(
            ctx.recent_funding_rates(pos.long_venue, pos.long_symbol, 12),
            key=lambda r: int(r.funding_time_ms),
        )
    except Exception:
        l_recs = []

    l_cursor = max(pos.entry_time_ms, pos.last_settled_ts_long_ms)
    l_new = [r for r in l_recs if l_cursor < int(r.funding_time_ms) <= now_ms]
    if l_new:
        l_mark = _resolve_mark_coin(
            pos.long_venue, pos.long_symbol, pos.long_prefix_mult, pos.entry_price_coin_long
        )
        for rec in l_new:
            rate = Decimal(str(rec.rate_str))
            t_ms = int(rec.funding_time_ms)
            notional = pos.coins_long * l_mark
            cash = -rate * notional
            flow = FundingCashflow(
                position_id=pos.position_id,
                leg="LONG",
                venue=pos.long_venue,
                symbol=pos.long_symbol,
                settlement_time_ms=t_ms,
                recorded_at_ms=now_ms,
                funding_rate=rate,
                mark_price_coin=l_mark,
                coins=pos.coins_long,
                notional_usd=notional,
                cashflow_usd=cash,
                source="SHADOW_SETTLEMENT",
            )
            ledger.append_funding_flow(flow)
            new_flows.append(flow)
            pos.realized_funding_usd += cash
            pos.last_settled_ts_long_ms = max(pos.last_settled_ts_long_ms, t_ms)
            pos.settlement_count += 1

    if new_flows:
        pos.net_pnl_usd = pos.realized_funding_usd + pos.realized_price_pnl_usd - pos.realized_fee_usd
        ledger.save_position(pos)

    return new_flows


def evaluate_position_exit(
    ctx: Any,
    pos: PairPosition,
    ledger: StrategyLedger,
    config: StrategyConfig,
    now_ms: int,
    *,
    predicted_cache: dict[tuple[str, str], FundingPrediction] | None = None,
) -> ExitDecision:
    """按规格书第 7 节优先级检查活跃持仓是否满足退出条件（Step 2 激活 P2 / P3 / P4，Step 4 补齐 P0 / P1）。"""
    hours_held = max(ZERO, Decimal(now_ms - pos.entry_time_ms) / Decimal(HOUR_MS))

    try:
        s_book = ctx.fetch_order_book(pos.short_venue, pos.short_symbol, 20)
        l_book = ctx.fetch_order_book(pos.long_venue, pos.long_symbol, 20)
    except Exception:
        return ExitDecision(should_exit=False, hours_held=hours_held)

    s_bb = s_book.best_bid_str
    s_ba = s_book.best_ask_str
    l_bb = l_book.best_bid_str
    l_ba = l_book.best_ask_str
    if not (s_bb and s_ba and l_bb and l_ba):
        return ExitDecision(should_exit=False, hours_held=hours_held)

    bid_coin_s = Decimal(str(s_bb[0])) / pos.short_prefix_mult
    ask_coin_s = Decimal(str(s_ba[0])) / pos.short_prefix_mult
    bid_coin_l = Decimal(str(l_bb[0])) / pos.long_prefix_mult
    ask_coin_l = Decimal(str(l_ba[0])) / pos.long_prefix_mult

    mid_coin_s = (bid_coin_s + ask_coin_s) / Decimal("2")
    mid_coin_l = (bid_coin_l + ask_coin_l) / Decimal("2")
    if mid_coin_s <= ZERO or mid_coin_l <= ZERO:
        return ExitDecision(should_exit=False, hours_held=hours_held)

    # 规格书 7 P2 公式: SingleLegPricePnL(%) = ((P_entry_S - P_ask_S) + (P_bid_L - P_entry_L)) / (0.5*(P_entry_S + P_entry_L)) * 100
    avg_entry_coin = (pos.entry_price_coin_short + pos.entry_price_coin_long) / Decimal("2")
    single_leg_price_pnl_pct = (
        ((pos.entry_price_coin_short - ask_coin_s) + (bid_coin_l - pos.entry_price_coin_long))
        / avg_entry_coin
    ) * HUNDRED
    rem_spread_pct = ((mid_coin_s - mid_coin_l) / mid_coin_l) * HUNDRED

    # 估算当前平仓后的净盈亏
    is_mt = config.execution.execution_style == "maker_taker"
    s_close = simulate_leg_fill_on_book(
        book=s_book,
        side="buy",
        qty_base=pos.qty_short_base,
        coins=pos.coins_short,
        prefix_mult=pos.short_prefix_mult,
        contract_size=pos.short_contract_size,
        maker_bps=pos.short_maker_bps,
        taker_bps=pos.short_taker_bps,
        as_maker=is_mt and pos.thin_leg == "short",
        apply_hedge_latency_buffer=is_mt and pos.thin_leg != "short",
    )
    l_close = simulate_leg_fill_on_book(
        book=l_book,
        side="sell",
        qty_base=pos.qty_long_base,
        coins=pos.coins_long,
        prefix_mult=pos.long_prefix_mult,
        contract_size=pos.long_contract_size,
        maker_bps=pos.long_maker_bps,
        taker_bps=pos.long_taker_bps,
        as_maker=is_mt and pos.thin_leg == "long",
        apply_hedge_latency_buffer=is_mt and pos.thin_leg != "long",
    )
    if s_close is not None and l_close is not None:
        est_price_pnl = (pos.entry_price_coin_short - s_close.fill_coin) * pos.coins_short + (
            l_close.fill_coin - pos.entry_price_coin_long
        ) * pos.coins_long
        est_exit_fee = s_close.fee_usd + l_close.fee_usd
    else:
        est_price_pnl = (pos.entry_price_coin_short - ask_coin_s) * pos.coins_short + (
            bid_coin_l - pos.entry_price_coin_long
        ) * pos.coins_long
        est_exit_fee = pos.entry_fee_usd
    est_net_pnl_usd = pos.realized_funding_usd + est_price_pnl - pos.entry_fee_usd - est_exit_fee

    books_pair = (s_book, l_book)

    # 1. P2（跨所脱锚止损网，无视最小持仓时间，强制 double_taker 平仓）
    if single_leg_price_pnl_pct <= config.risk.sl_single_leg_price_pct:
        return ExitDecision(
            should_exit=True,
            reason="emergency_sl",
            force_double_taker=True,
            hours_held=hours_held,
            single_leg_price_pnl_pct=single_leg_price_pnl_pct,
            rem_spread_pct=rem_spread_pct,
            est_net_pnl_usd=est_net_pnl_usd,
            books=books_pair,
        )

    # 2. P3（持仓满 min_hold_hours 后：顺风基差闭合提前止盈锁利）
    single_leg_budget = pos.slot_total_margin_usd / Decimal("2")
    min_tp_net_usd = (config.risk.tp_min_net_profit_pct / HUNDRED) * single_leg_budget
    if (
        config.risk.enable_spread_tp
        and hours_held >= config.risk.min_hold_hours
        and rem_spread_pct <= config.risk.tp_max_rem_spread_pct
        and single_leg_price_pnl_pct >= config.risk.tp_single_leg_price_pct
        and est_net_pnl_usd >= min_tp_net_usd
    ):
        return ExitDecision(
            should_exit=True,
            reason="spread_tp",
            force_double_taker=False,
            hours_held=hours_held,
            single_leg_price_pnl_pct=single_leg_price_pnl_pct,
            rem_spread_pct=rem_spread_pct,
            est_net_pnl_usd=est_net_pnl_usd,
            books=books_pair,
        )

    # 3. P4-a（达到最大持仓时间 72h 到期轮换）
    if hours_held >= config.risk.max_hold_hours:
        return ExitDecision(
            should_exit=True,
            reason="max_hold",
            force_double_taker=False,
            hours_held=hours_held,
            single_leg_price_pnl_pct=single_leg_price_pnl_pct,
            rem_spread_pct=rem_spread_pct,
            est_net_pnl_usd=est_net_pnl_usd,
            books=books_pair,
        )

    # 4. P4-b（满 min_hold_hours 后：过去 8h 滚动实际到手净资金费转负）
    if hours_held >= config.risk.min_hold_hours:
        flows = ledger.list_funding_flows(pos.position_id)
        window_start = now_ms - 8 * HOUR_MS - 120_000
        recent_flows = [f for f in flows if f.settlement_time_ms > window_start]
        if recent_flows:
            rolling_8h_usd = sum((f.cashflow_usd for f in recent_flows), ZERO)
            min_fr_usd = (config.risk.exit_fr_8h_pct / HUNDRED) * single_leg_budget
            if rolling_8h_usd < min_fr_usd:
                return ExitDecision(
                    should_exit=True,
                    reason="fr_decay",
                    force_double_taker=False,
                    hours_held=hours_held,
                    single_leg_price_pnl_pct=single_leg_price_pnl_pct,
                    rem_spread_pct=rem_spread_pct,
                    est_net_pnl_usd=est_net_pnl_usd,
                    books=books_pair,
                )

    # 5. P4-c（倒挂抢跑开关：已持仓 >= min_hold_hours 且距下次结算 <= 15m、预测 8h 等效费率差 <= -0.05%）
    if config.risk.enable_pre_settlement_exit and hours_held >= config.risk.min_hold_hours:
        s_pred = _lookup_pred(ctx, pos.short_venue, pos.short_symbol, predicted_cache)
        l_pred = _lookup_pred(ctx, pos.long_venue, pos.long_symbol, predicted_cache)
        if s_pred is not None and l_pred is not None:
            next_fr_diff_8h = s_pred.rate_8h_pct() - l_pred.rate_8h_pct()
            upcoming_times = [
                t for t in (s_pred.next_funding_time_ms, l_pred.next_funding_time_ms) if t > now_ms
            ]
            if upcoming_times:
                mins_to_settle = Decimal(min(upcoming_times) - now_ms) / Decimal(60_000)
                if (
                    Decimal("0") <= mins_to_settle <= config.risk.pre_settlement_window_minutes
                    and next_fr_diff_8h <= config.risk.pre_settlement_exit_fr_8h_pct
                ):
                    return ExitDecision(
                        should_exit=True,
                        reason="fr_pre_settle",
                        force_double_taker=False,
                        hours_held=hours_held,
                        single_leg_price_pnl_pct=single_leg_price_pnl_pct,
                        rem_spread_pct=rem_spread_pct,
                        est_net_pnl_usd=est_net_pnl_usd,
                        books=books_pair,
                    )

    return ExitDecision(
        should_exit=False,
        hours_held=hours_held,
        single_leg_price_pnl_pct=single_leg_price_pnl_pct,
        rem_spread_pct=rem_spread_pct,
        est_net_pnl_usd=est_net_pnl_usd,
        books=books_pair,
    )


def _lookup_pred(
    ctx: Any,
    venue: str,
    symbol: str,
    cache: dict[tuple[str, str], FundingPrediction] | None,
) -> FundingPrediction | None:
    if cache is not None and (venue, symbol) in cache:
        return cache[(venue, symbol)]
    try:
        for p in ctx.predicted_funding_rates(venue):
            if str(p.symbol) == symbol:
                fp = FundingPrediction(
                    symbol=symbol,
                    raw_rate=Decimal(str(p.rate_str)),
                    next_funding_time_ms=int(p.next_funding_time_ms),
                    interval_hours=int(p.funding_interval_hours),
                )
                if cache is not None:
                    cache[(venue, symbol)] = fp
                return fp
    except Exception:
        return None
    return None
