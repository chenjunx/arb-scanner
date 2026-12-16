from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from .config import StrategyConfig
from .gates import ArbitrageCandidate
from .ledger import LegOrderAudit, PairPosition, StrategyLedger, format_utc_ts

HUNDRED = Decimal("100")
TEN_THOUSAND = Decimal("10000")
MAKER_TAKER_HEDGE_BUFFER = Decimal("0.0001")  # 规格书 4.2.3: Taker 对冲腿 0.01% 延迟滑点缓冲
ZERO = Decimal("0")


@dataclass(frozen=True)
class SimulatedLegFill:
    mid_coin: Decimal
    fill_coin: Decimal
    slippage_pct: Decimal
    fee_usd: Decimal
    role: str                    # "MAKER_LEG" | "TAKER_HEDGE"


def simulate_leg_fill_on_book(
    *,
    book: Any,
    side: str,                   # "buy" | "sell"
    qty_base: Decimal,
    coins: Decimal,
    prefix_mult: Decimal,
    contract_size: Decimal,
    maker_bps: Decimal,
    taker_bps: Decimal,
    as_maker: bool,
    apply_hedge_latency_buffer: bool,
) -> SimulatedLegFill | None:
    """按实时 Top 20 盘口计算单腿真实模拟成交均价、滑点与手续费。"""
    bb = book.best_bid_str
    ba = book.best_ask_str
    if bb is None or ba is None:
        return None

    bid1_coin = Decimal(str(bb[0])) / prefix_mult
    ask1_coin = Decimal(str(ba[0])) / prefix_mult
    mid_coin = (bid1_coin + ask1_coin) / Decimal("2")
    if mid_coin <= ZERO:
        return None

    side_norm = side.lower()
    if as_maker:
        role = "MAKER_LEG"
        # Post-Only 挂在盘口己方一档（卖单挂卖一 ask1，买单挂买一 bid1），不穿越价差
        fill_coin = ask1_coin if side_norm == "sell" else bid1_coin
        slip_pct = ZERO
        fee_bps = maker_bps
    else:
        role = "TAKER_HEDGE"
        if side_norm == "sell":
            raw_vwap = book.vwap_sell_base(str(qty_base), str(contract_size))
            if raw_vwap is None:
                return None
            vwap_coin = Decimal(str(raw_vwap)) / prefix_mult
            fill_coin = (
                vwap_coin * (Decimal("1") - MAKER_TAKER_HEDGE_BUFFER)
                if apply_hedge_latency_buffer
                else vwap_coin
            )
            slip_pct = max(ZERO, ((mid_coin - fill_coin) / mid_coin) * HUNDRED)
        else:
            raw_vwap = book.vwap_buy_base(str(qty_base), str(contract_size))
            if raw_vwap is None:
                return None
            vwap_coin = Decimal(str(raw_vwap)) / prefix_mult
            fill_coin = (
                vwap_coin * (Decimal("1") + MAKER_TAKER_HEDGE_BUFFER)
                if apply_hedge_latency_buffer
                else vwap_coin
            )
            slip_pct = max(ZERO, ((fill_coin - mid_coin) / mid_coin) * HUNDRED)
        fee_bps = taker_bps

    notional_usd = coins * fill_coin
    fee_usd = notional_usd * (fee_bps / TEN_THOUSAND)
    return SimulatedLegFill(
        mid_coin=mid_coin,
        fill_coin=fill_coin,
        slippage_pct=slip_pct,
        fee_usd=fee_usd,
        role=role,
    )


class ShadowDriver:
    """Step 2 影子模拟盘执行驱动器（不向交易所发任何真实订单，按真实盘口深度模拟建平仓并写入策略私有 Redis）。"""

    def __init__(self, config: StrategyConfig, ledger: StrategyLedger) -> None:
        self.config = config
        self.ledger = ledger

    def open_pair(self, ctx: Any, cand: ArbitrageCandidate, now_ms: int) -> PairPosition | None:
        s_book = ctx.fetch_order_book(cand.short_leg.venue, cand.short_leg.symbol, 20)
        l_book = ctx.fetch_order_book(cand.long_leg.venue, cand.long_leg.symbol, 20)

        style = self.config.execution.execution_style
        is_mt = style == "maker_taker"
        short_is_maker = is_mt and (cand.thin_leg == "short")
        long_is_maker = is_mt and (cand.thin_leg == "long")

        plan = cand.order_plan
        s_fill = simulate_leg_fill_on_book(
            book=s_book,
            side="sell",
            qty_base=plan.qty_short_base,
            coins=plan.coins_short,
            prefix_mult=cand.short_leg.prefix_mult,
            contract_size=cand.short_leg.contract_size,
            maker_bps=cand.short_leg.maker_bps,
            taker_bps=cand.short_leg.taker_bps,
            as_maker=short_is_maker,
            apply_hedge_latency_buffer=is_mt and not short_is_maker,
        )
        l_fill = simulate_leg_fill_on_book(
            book=l_book,
            side="buy",
            qty_base=plan.qty_long_base,
            coins=plan.coins_long,
            prefix_mult=cand.long_leg.prefix_mult,
            contract_size=cand.long_leg.contract_size,
            maker_bps=cand.long_leg.maker_bps,
            taker_bps=cand.long_leg.taker_bps,
            as_maker=long_is_maker,
            apply_hedge_latency_buffer=is_mt and not long_is_maker,
        )
        if s_fill is None or l_fill is None:
            return None

        pos_id = self.ledger.next_position_id(cand.canonical_coin, now_ms)
        entry_spread_pct = ((s_fill.fill_coin - l_fill.fill_coin) / l_fill.fill_coin) * HUNDRED
        entry_fee_usd = s_fill.fee_usd + l_fill.fee_usd

        pos = PairPosition(
            position_id=pos_id,
            mode="SHADOW",
            canonical_coin=cand.canonical_coin,
            short_venue=cand.short_leg.venue,
            long_venue=cand.long_leg.venue,
            short_symbol=cand.short_leg.symbol,
            long_symbol=cand.long_leg.symbol,
            short_native_symbol=cand.short_leg.native_symbol,
            long_native_symbol=cand.long_leg.native_symbol,
            short_prefix_mult=cand.short_leg.prefix_mult,
            long_prefix_mult=cand.long_leg.prefix_mult,
            short_contract_size=cand.short_leg.contract_size,
            long_contract_size=cand.long_leg.contract_size,
            short_maker_bps=cand.short_leg.maker_bps,
            short_taker_bps=cand.short_leg.taker_bps,
            long_maker_bps=cand.long_leg.maker_bps,
            long_taker_bps=cand.long_leg.taker_bps,
            status="ACTIVE",
            execution_style=style,
            thin_leg=cand.thin_leg,
            matched_coins=plan.matched_coins,
            coins_short=plan.coins_short,
            coins_long=plan.coins_long,
            qty_short_native=plan.qty_short_native,
            qty_long_native=plan.qty_long_native,
            qty_short_base=plan.qty_short_base,
            qty_long_base=plan.qty_long_base,
            slot_total_margin_usd=self.config.capital.slot_total_usd,
            entry_time_ms=now_ms,
            entry_time_utc=format_utc_ts(now_ms),
            entry_price_coin_short=s_fill.fill_coin,
            entry_price_coin_long=l_fill.fill_coin,
            entry_spread_pct=entry_spread_pct,
            entry_fee_usd=entry_fee_usd,
            realized_fee_usd=entry_fee_usd,
            net_pnl_usd=-entry_fee_usd,
            last_settled_ts_short_ms=now_ms,
            last_settled_ts_long_ms=now_ms,
            settlement_count=0,
        )
        self.ledger.save_position(pos)

        self.ledger.append_leg_audit(
            LegOrderAudit(
                order_id=f"SHDW-{pos_id}-OPEN-S",
                position_id=pos_id,
                action="OPEN",
                leg="SHORT",
                venue=pos.short_venue,
                symbol=pos.short_symbol,
                side="sell",
                role=s_fill.role,
                qty_native=pos.qty_short_native,
                coins=pos.coins_short,
                mid_price_coin_at_submit=s_fill.mid_coin,
                avg_fill_price_coin=s_fill.fill_coin,
                realized_slippage_pct=s_fill.slippage_pct,
                fee_usd=s_fill.fee_usd,
                fill_latency_ms=0,
                ts_ms=now_ms,
            )
        )
        self.ledger.append_leg_audit(
            LegOrderAudit(
                order_id=f"SHDW-{pos_id}-OPEN-L",
                position_id=pos_id,
                action="OPEN",
                leg="LONG",
                venue=pos.long_venue,
                symbol=pos.long_symbol,
                side="buy",
                role=l_fill.role,
                qty_native=pos.qty_long_native,
                coins=pos.coins_long,
                mid_price_coin_at_submit=l_fill.mid_coin,
                avg_fill_price_coin=l_fill.fill_coin,
                realized_slippage_pct=l_fill.slippage_pct,
                fee_usd=l_fill.fee_usd,
                fill_latency_ms=0,
                ts_ms=now_ms,
            )
        )
        return pos

    def close_pair(
        self,
        ctx: Any,
        pos: PairPosition,
        exit_reason: str,
        now_ms: int,
        *,
        force_double_taker: bool = False,
        books: tuple[Any, Any] | None = None,
    ) -> PairPosition | None:
        if books is not None:
            s_book, l_book = books
        else:
            s_book = ctx.fetch_order_book(pos.short_venue, pos.short_symbol, 20)
            l_book = ctx.fetch_order_book(pos.long_venue, pos.long_symbol, 20)

        is_mt = (not force_double_taker) and (self.config.execution.execution_style == "maker_taker")
        short_is_maker = is_mt and (pos.thin_leg == "short")
        long_is_maker = is_mt and (pos.thin_leg == "long")

        # 平仓方向相反：空头腿买入平空 (buy)，多头腿卖出平多 (sell)
        s_close = simulate_leg_fill_on_book(
            book=s_book,
            side="buy",
            qty_base=pos.qty_short_base,
            coins=pos.coins_short,
            prefix_mult=pos.short_prefix_mult,
            contract_size=pos.short_contract_size,
            maker_bps=pos.short_maker_bps,
            taker_bps=pos.short_taker_bps,
            as_maker=short_is_maker,
            apply_hedge_latency_buffer=is_mt and not short_is_maker,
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
            as_maker=long_is_maker,
            apply_hedge_latency_buffer=is_mt and not long_is_maker,
        )
        if s_close is None or l_close is None:
            return None

        exit_fee_usd = s_close.fee_usd + l_close.fee_usd
        short_pnl = (pos.entry_price_coin_short - s_close.fill_coin) * pos.coins_short
        long_pnl = (l_close.fill_coin - pos.entry_price_coin_long) * pos.coins_long
        price_pnl_usd = short_pnl + long_pnl
        total_fee_usd = pos.entry_fee_usd + exit_fee_usd
        net_pnl_usd = pos.realized_funding_usd + price_pnl_usd - total_fee_usd

        pos.status = "CLOSED"
        pos.exit_time_ms = now_ms
        pos.exit_time_utc = format_utc_ts(now_ms)
        pos.exit_reason = exit_reason
        pos.exit_price_coin_short = s_close.fill_coin
        pos.exit_price_coin_long = l_close.fill_coin
        pos.exit_spread_pct = ((s_close.fill_coin - l_close.fill_coin) / l_close.fill_coin) * HUNDRED
        pos.exit_fee_usd = exit_fee_usd
        pos.realized_price_pnl_usd = price_pnl_usd
        pos.realized_fee_usd = total_fee_usd
        pos.net_pnl_usd = net_pnl_usd
        self.ledger.save_position(pos)

        if exit_reason in ("proactive_derisk", "emergency_sl"):
            cooldown_ms = int(self.config.risk.derisk_cooldown_hours * Decimal(3_600_000))
            if cooldown_ms > 0:
                self.ledger.set_cooldown(pos.canonical_coin, now_ms + cooldown_ms)

        self.ledger.append_leg_audit(
            LegOrderAudit(
                order_id=f"SHDW-{pos.position_id}-CLOSE-S",
                position_id=pos.position_id,
                action="CLOSE",
                leg="SHORT",
                venue=pos.short_venue,
                symbol=pos.short_symbol,
                side="buy",
                role=s_close.role,
                qty_native=pos.qty_short_native,
                coins=pos.coins_short,
                mid_price_coin_at_submit=s_close.mid_coin,
                avg_fill_price_coin=s_close.fill_coin,
                realized_slippage_pct=s_close.slippage_pct,
                fee_usd=s_close.fee_usd,
                fill_latency_ms=0,
                ts_ms=now_ms,
            )
        )
        self.ledger.append_leg_audit(
            LegOrderAudit(
                order_id=f"SHDW-{pos.position_id}-CLOSE-L",
                position_id=pos.position_id,
                action="CLOSE",
                leg="LONG",
                venue=pos.long_venue,
                symbol=pos.long_symbol,
                side="sell",
                role=l_close.role,
                qty_native=pos.qty_long_native,
                coins=pos.coins_long,
                mid_price_coin_at_submit=l_close.mid_coin,
                avg_fill_price_coin=l_close.fill_coin,
                realized_slippage_pct=l_close.slippage_pct,
                fee_usd=l_close.fee_usd,
                fill_latency_ms=0,
                ts_ms=now_ms,
            )
        )
        return pos
