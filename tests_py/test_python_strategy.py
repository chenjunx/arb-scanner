from decimal import Decimal
import pytest

import arb_scanner as arb


def test_venue_and_symbol_helpers() -> None:
    assert arb.normalize_perp_venue("binance") == "binance_futures"
    assert arb.normalize_perp_venue("OKX_FUTURES") == "okx_futures"
    assert arb.normalize_perp_venue("gate") == "gate_futures"
    assert arb.normalize_perp_venue("bitget") == "bitget_futures"

    assert arb.parse_perp_symbol("binance", "1000PEPEUSDT") == "1000PEPE/USDT"
    assert arb.parse_perp_symbol("gate", "PEPE_USDT") == "PEPE/USDT"
    assert arb.parse_perp_symbol("okx", "PEPE-USDT-SWAP") == "PEPE/USDT"
    assert arb.parse_perp_symbol("bitget", "BTC/USDT") == "BTC/USDT"

    with pytest.raises(ValueError):
        arb.normalize_perp_venue("unknown_dex")


def test_venue_config_rejects_float_limits() -> None:
    cfg = arb.VenueConfig(
        "binance",
        symbols=["1000PEPEUSDT", "1000PEPE/USDT"],
        max_order_amount=Decimal("1000"),
        max_position="5000",
    )
    assert cfg.venue == "binance_futures"
    assert cfg.symbols == ["1000PEPE/USDT"]

    with pytest.raises(TypeError, match="float is rejected"):
        arb.VenueConfig("binance", symbols=["BTC/USDT"], max_order_amount=12.34)  # type: ignore[arg-type]


def test_market_order_roundtrip_and_contract_spec() -> None:
    events_seen: list[tuple[str, str | None, str | None]] = []
    checks: dict[str, object] = {}

    class TwoLegTestStrategy:
        name = "pytest_two_leg"

        def init(self, ctx: arb.StrategyContext) -> None:
            spec = ctx.perp_contract_spec("binance", "1000PEPEUSDT")
            checks["price_unit"] = spec.price_unit
            checks["base_qty"] = spec.coins_to_base(Decimal("5000"))  # 5000 coins / 1000 = 5
            checks["rounded_qty"] = ctx.round_qty("binance", "1000PEPE/USDT", "5.9", "market")
            checks["rounded_price"] = ctx.round_price("binance", "1000PEPE/USDT", "0.012349")
            checks["klines_len"] = len(ctx.klines("binance", "1000PEPE/USDT", "1h", 5))
            ctx.subscribe_order_book("binance", "1000PEPE/USDT")

        def on_order_book(self, ctx: arb.StrategyContext, venue: str, symbol: str, book: arb.PyOrderBook) -> None:
            if "submitted_cid" in checks:
                return
            assert venue == "binance_futures"
            assert symbol == "1000PEPE/USDT"
            checks["vwap_buy"] = book.vwap_buy_str(Decimal("5"))

            # float 下单量必须被拒绝，防止浮点毛刺进入真实订单
            with pytest.raises(TypeError, match="float is rejected"):
                ctx.submit_market_order(venue, symbol, "buy", base_qty=5.0)  # type: ignore[arg-type]

            # 运行期禁止再调 subscribe_*
            with pytest.raises(RuntimeError, match="Strategy.init"):
                ctx.subscribe_quote(venue, symbol)

            cid = ctx.submit_market_order(venue, symbol, "buy", base_qty=Decimal("5"), group_id="g1")
            checks["submitted_cid"] = cid

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            events_seen.append((event.kind, event.client_order_id, event.filled_qty))
            if event.kind == "filled":
                order = ctx.find_order_by_client_id(event.client_order_id or "")
                assert order is not None
                checks["order_strategy_id"] = order.strategy_id
                checks["order_status"] = order.status
                checks["local_pos"] = ctx.local_position("binance", "1000PEPE/USDT")
                checks["perp_pos"] = ctx.perp_position("binance", "1000PEPE/USDT")
                ctx.request_stop()

        def on_stop(self, ctx: arb.StrategyContext) -> None:
            checks["stopped"] = True

    runner = arb.MockRunner(
        venues=[
            arb.MockVenueConfig(
                "binance",
                ["1000PEPE/USDT"],
                initial_mid="0.0120",
                volatility=0.0,
                price_unit="1000",
                qty_unit="1000",
                qty_step="1",
                min_qty="1",
                price_tick="0.0001",
            )
        ],
        max_runtime_ms=3000,
    )
    runner.run(TwoLegTestStrategy())

    assert checks["price_unit"] == "1000"
    assert checks["base_qty"] == "5"
    assert checks["rounded_qty"] == "5"
    assert checks["rounded_price"] == "0.0123"
    assert checks["klines_len"] == 5
    assert checks["vwap_buy"] is not None
    assert checks["order_strategy_id"] == "pytest_two_leg"
    assert checks["order_status"] == "filled"
    assert checks["local_pos"] == "5"
    assert checks["perp_pos"] == "5"
    assert checks["stopped"] is True
    assert [e[0] for e in events_seen] == ["accepted", "filled"]


def test_gtc_limit_cancel_and_risk_rejection() -> None:
    terminal_events: dict[str, tuple[str, str | None]] = {}

    class LimitAndRiskStrategy:
        name = "pytest_limit_risk"

        def __init__(self) -> None:
            self.step = 0
            self.resting_cid: str | None = None

        def init(self, ctx: arb.StrategyContext) -> None:
            ctx.subscribe_quote("okx", "BTC-USDT-SWAP")

        def on_timer(self, ctx: arb.StrategyContext, _now_ms: int) -> None:
            if self.step == 0:
                self.step = 1
                ctx.publish_mock_quote("okx", "BTC/USDT", bid="50000", ask="50010")
                # 1) 超出 max_order_amount=1 的市价单，应收到 rejected_by_risk
                ctx.submit_market_order("okx", "BTC/USDT", "buy", base_qty="2", client_order_id="cid-risk-reject")
                # 2) 远离盘口的 post_only GTC 限价买单，挂单成功后再主动撤单
                self.resting_cid = ctx.submit_limit_order(
                    "okx",
                    "BTC/USDT",
                    "buy",
                    base_qty="0.5",
                    price="49000",
                    post_only=True,
                    client_order_id="cid-gtc-cancel",
                )
            elif self.step == 1 and self.resting_cid is not None:
                order = ctx.find_order_by_client_id(self.resting_cid)
                if order is not None and order.exchange_order_id is not None:
                    self.step = 2
                    ctx.cancel_order("okx", self.resting_cid)

        def on_quote(self, _ctx: arb.StrategyContext, _venue: str, _symbol: str, _quote: arb.PyQuote) -> None:
            pass

        def on_order_event(self, ctx: arb.StrategyContext, event: arb.PyOrderEvent) -> None:
            if event.is_terminal and event.client_order_id is not None:
                terminal_events[event.client_order_id] = (event.kind, event.reason)
                if len(terminal_events) >= 2:
                    ctx.request_stop()

    runner = arb.MockRunner(
        venues=[
            arb.MockVenueConfig(
                "okx",
                ["BTC/USDT"],
                tick_interval_ms=0,
                max_order_amount="1",
            )
        ],
        timer_interval_ms=25,
        max_runtime_ms=3000,
    )
    runner.run(LimitAndRiskStrategy())

    assert terminal_events["cid-risk-reject"][0] == "rejected_by_risk"
    assert "exceeds max_order_amount" in (terminal_events["cid-risk-reject"][1] or "")
    assert terminal_events["cid-gtc-cancel"][0] == "cancelled"


def test_init_exception_aborts_engine_startup() -> None:
    class BrokenInitStrategy:
        name = "broken_init"

        def init(self, _ctx: arb.StrategyContext) -> None:
            raise ValueError("bad config in python init")

    runner = arb.MockRunner(venues=[arb.MockVenueConfig("binance", ["BTC/USDT"], tick_interval_ms=0)])
    with pytest.raises(RuntimeError, match="bad config in python init"):
        runner.run(BrokenInitStrategy())
