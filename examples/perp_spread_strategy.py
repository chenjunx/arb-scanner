"""
跨所永续合约价差策略示例（Python 策略层 + Rust `arb_scanner` 底座）

支持三种运行方式：
1. 离线沙箱验证（无需联网、无需 API Key、无需 Redis，走完整风控/执行/订单流闭环）：
   .venv\\Scripts\\python.exe examples/perp_spread_strategy.py --mock

2. 真实交易所模拟盘（连真实公共 WS 订单簿 + 拉历史 1h K 线 + 查合约精度，触发时只打印不下单）：
   .venv\\Scripts\\python.exe examples/perp_spread_strategy.py --long-venue binance --short-venue okx --symbol BTC/USDT

3. 实盘执行（需配置对应交易所 API Key 环境变量及本地 Redis）：
   .venv\\Scripts\\python.exe examples/perp_spread_strategy.py --long-venue binance --short-venue okx --symbol BTC/USDT --live
"""

from __future__ import annotations

import argparse
import statistics
from decimal import Decimal
from typing import Optional

import arb_scanner as arb


def spread_bp(long_per_coin: float, short_per_coin: float) -> float:
    return (long_per_coin - short_per_coin) / short_per_coin * 10_000.0


class PerpSpreadStrategy:
    """在 long_venue 做多、short_venue 做空同一币种永续合约，当可成交 VWAP 价差低于目标阈值时双腿市价建仓。"""

    name = "py_perp_spread"

    def __init__(
        self,
        long_venue: str,
        long_symbol: str,
        short_venue: str,
        short_symbol: str,
        coins: Decimal,
        target_bp: Optional[float] = None,
        auto_stop_after_fill: bool = False,
    ) -> None:
        self.long_venue = arb.normalize_perp_venue(long_venue)
        self.short_venue = arb.normalize_perp_venue(short_venue)
        self.long_symbol = arb.parse_perp_symbol(self.long_venue, long_symbol)
        self.short_symbol = arb.parse_perp_symbol(self.short_venue, short_symbol)
        self.coins = coins
        self.target_bp = target_bp
        self.auto_stop_after_fill = auto_stop_after_fill

        self.long_price_unit = 1.0
        self.short_price_unit = 1.0
        self.long_base_qty = Decimal("0")
        self.short_base_qty = Decimal("0")

        self.books: dict[tuple[str, str], arb.PyOrderBook] = {}
        self.pending_orders: dict[str, str] = {}  # client_order_id -> "long" | "short"
        self.filled_legs: dict[str, tuple[str, str]] = {}  # leg -> (filled_qty, avg_price)
        self.triggered = False
        self.tick_count = 0

    def init(self, ctx: arb.StrategyContext) -> None:
        # 1. 查询两边合约规格与下单精度，把“实际币数”换算成各所“合约 base 下单量”并对齐步进
        long_spec = ctx.perp_contract_spec(self.long_venue, self.long_symbol)
        short_spec = ctx.perp_contract_spec(self.short_venue, self.short_symbol)
        self.long_price_unit = long_spec.price_unit_f64
        self.short_price_unit = short_spec.price_unit_f64

        raw_long_qty = long_spec.coins_to_base(self.coins)
        raw_short_qty = short_spec.coins_to_base(self.coins)
        self.long_base_qty = Decimal(ctx.round_qty(self.long_venue, self.long_symbol, raw_long_qty, "market"))
        self.short_base_qty = Decimal(ctx.round_qty(self.short_venue, self.short_symbol, raw_short_qty, "market"))

        # 2. 拉取最近 48 根 1h 已收盘 K 线，计算历史小时收盘价差均值与标准差
        long_klines = {k.open_time_ms: k.close / self.long_price_unit for k in ctx.klines(self.long_venue, self.long_symbol, "1h", 48)}
        short_klines = {k.open_time_ms: k.close / self.short_price_unit for k in ctx.klines(self.short_venue, self.short_symbol, "1h", 48)}
        overlap = sorted(set(long_klines) & set(short_klines))
        hist_spreads = [spread_bp(long_klines[t], short_klines[t]) for t in overlap if short_klines[t] > 0]

        if hist_spreads and self.target_bp is None:
            mean_bp = statistics.fmean(hist_spreads)
            std_bp = statistics.stdev(hist_spreads) if len(hist_spreads) >= 2 else 0.0
            self.target_bp = mean_bp - 0.5 * std_bp
            print(
                f"[{self.name}] 历史 {len(hist_spreads)}h 价差: mean={mean_bp:.2f}bp, std={std_bp:.2f}bp "
                f"-> 自动设定目标价差 target={self.target_bp:.2f}bp"
            )
        elif self.target_bp is None:
            self.target_bp = 0.0

        print(
            f"[{self.name}] init 完成 (live={ctx.is_live}): "
            f"多腿 {self.long_venue} {self.long_symbol} qty={self.long_base_qty} | "
            f"空腿 {self.short_venue} {self.short_symbol} qty={self.short_base_qty} | "
            f"target={self.target_bp:.2f}bp"
        )

        # 3. 订阅两边多档订单簿
        ctx.subscribe_order_book(self.long_venue, self.long_symbol)
        ctx.subscribe_order_book(self.short_venue, self.short_symbol)

    def on_order_book(self, ctx: arb.StrategyContext, venue: str, symbol: str, book: arb.PyOrderBook) -> None:
        self.books[(venue, symbol)] = book
        self.tick_count += 1
        if self.triggered:
            return

        long_book = self.books.get((self.long_venue, self.long_symbol))
        short_book = self.books.get((self.short_venue, self.short_symbol))
        if long_book is None or short_book is None:
            return

        # 直接在 Rust 侧扫盘口计算本次目标下单量的吃单 VWAP（无需将整本盘口深拷贝到 Python）
        long_vwap = long_book.vwap_buy(self.long_base_qty)
        short_vwap = short_book.vwap_sell(self.short_base_qty)
        if long_vwap is None or short_vwap is None:
            return

        exec_bp = spread_bp(long_vwap / self.long_price_unit, short_vwap / self.short_price_unit)
        if self.tick_count % 20 == 1:
            print(
                f"[{self.name}] tick#{self.tick_count} 可成交 VWAP 价差={exec_bp:.2f}bp "
                f"(target={self.target_bp:.2f}bp, long_ask_vwap={long_vwap:.4f}, short_bid_vwap={short_vwap:.4f})"
            )

        assert self.target_bp is not None
        if exec_bp <= self.target_bp:
            self.triggered = True
            if not ctx.is_live:
                print(
                    f"[{self.name}] [模拟盘触发] VWAP 价差 {exec_bp:.2f}bp <= {self.target_bp:.2f}bp，不发真实订单。"
                )
                if self.auto_stop_after_fill:
                    ctx.request_stop()
                return

            group_id = f"py-pair-{ctx.now_ms()}"
            long_cid = ctx.submit_market_order(
                self.long_venue,
                self.long_symbol,
                "buy",
                base_qty=self.long_base_qty,
                group_id=group_id,
            )
            short_cid = ctx.submit_market_order(
                self.short_venue,
                self.short_symbol,
                "sell",
                base_qty=self.short_base_qty,
                group_id=group_id,
            )
            self.pending_orders[long_cid] = "long"
            self.pending_orders[short_cid] = "short"
            print(f"[{self.name}] 已提交双腿市价单: long_cid={long_cid}, short_cid={short_cid}")

    def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
        cid = event.client_order_id
        leg = self.pending_orders.get(cid or "")
        if leg is None:
            return

        print(f"[{self.name}] 订单事件 leg={leg} kind={event.kind} cid={cid} qty={event.filled_qty} px={event.avg_price}")
        if event.kind == "filled":
            self.filled_legs[leg] = (event.filled_qty or "0", event.avg_price or "0")
            if len(self.filled_legs) == 2:
                long_pos = ctx.local_position(self.long_venue, self.long_symbol)
                short_pos = ctx.local_position(self.short_venue, self.short_symbol)
                print(
                    f"[{self.name}] 双腿建仓完成! filled={self.filled_legs} | "
                    f"本地账本持仓: long={long_pos}, short={short_pos}"
                )
                if self.auto_stop_after_fill:
                    ctx.request_stop()
        elif event.is_terminal:
            order = ctx.find_order_by_client_id(cid) if cid else None
            print(f"[{self.name}] 警告: {leg} 腿异常终止 reason={event.reason}, 权威订单={order}")
            if self.auto_stop_after_fill:
                ctx.request_stop()

    def on_timer(self, ctx: arb.StrategyContext, now_ms: int) -> None:
        ctx.publish_report_snapshot(
            f"ticks={self.tick_count} triggered={self.triggered} filled_legs={list(self.filled_legs.keys())} ts={now_ms}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Python 跨所永续合约价差策略示例")
    parser.add_argument("--mock", action="store_true", help="使用纯内存离线沙箱验证整条下单与成交回报链路")
    parser.add_argument("--live", action="store_true", help="真实连接私有 WS 与 Redis 下单流水线")
    parser.add_argument("--long-venue", default="binance", help="多腿永续交易所 (binance/gate/okx/bitget)")
    parser.add_argument("--short-venue", default="okx", help="空腿永续交易所 (binance/gate/okx/bitget)")
    parser.add_argument("--symbol", default="BTC/USDT", help="统一交易对，如 BTC/USDT")
    parser.add_argument("--coins", default="0.01", help="目标开仓币数")
    parser.add_argument("--target-bp", type=float, default=None, help="触发开仓的目标价差(bp)，不传则按历史 K 线自动计算")
    args = parser.parse_args()

    if args.mock:
        strategy = PerpSpreadStrategy(
            long_venue=args.long_venue,
            long_symbol=args.symbol,
            short_venue=args.short_venue,
            short_symbol=args.symbol,
            coins=Decimal(args.coins),
            # 沙箱里做多腿 mid=49950、做空腿 mid=50050，初始价差约 -20bp <= 0bp，立即触发完整建仓闭环
            target_bp=0.0 if args.target_bp is None else args.target_bp,
            auto_stop_after_fill=True,
        )
        runner = arb.MockRunner(
            venues=[
                arb.MockVenueConfig(args.long_venue, [args.symbol], initial_mid="49950", volatility=0.0),
                arb.MockVenueConfig(args.short_venue, [args.symbol], initial_mid="50050", volatility=0.0),
            ],
            timer_interval_ms=100,
            max_runtime_ms=5000,
        )
        runner.run(strategy)
        return

    strategy = PerpSpreadStrategy(
        long_venue=args.long_venue,
        long_symbol=args.symbol,
        short_venue=args.short_venue,
        short_symbol=args.symbol,
        coins=Decimal(args.coins),
        target_bp=args.target_bp,
    )
    runner = arb.EngineRunner(
        venues=[
            arb.VenueConfig(args.long_venue, symbols=[args.symbol]),
            arb.VenueConfig(args.short_venue, symbols=[args.symbol]),
        ],
        live=args.live,
    )
    runner.run(strategy)


if __name__ == "__main__":
    main()
